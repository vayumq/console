// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! Moving partitions: what the planner (plan.rs) needs to know, moves in progress, submitting and
//! cancelling, and the replication speed limit with its clean-up, all over the Kafka protocol
//! (as kafka-reassign-partitions.sh: AlterPartitionReassignments and the throttle configs).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Result, bail};
use serde_json::{Value, json};
use tokio::task::JoinSet;
use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::StrBytes;

use super::cluster::{BOOTSTRAP, Cluster, MAINTENANCE};
use super::ops;
use super::plan::{How, Move, Node, Part, Pick, World};

/// Partitions per AlterPartitionReassignments request.
const BATCH: usize = 100;
/// Topics per DescribeConfigs / IncrementalAlterConfigs request.
const TOPICS: usize = 500;
const WATCH_EVERY: Duration = Duration::from_secs(3);

const RATES: [&str; 2] = [
    "leader.replication.throttled.rate",
    "follower.replication.throttled.rate",
];
const LISTS: [&str; 2] = [
    "leader.replication.throttled.replicas",
    "follower.replication.throttled.replicas",
];

/// Bytes of each copy: (topic, partition) -> broker -> bytes.
type Sizes = HashMap<(String, i32), BTreeMap<i32, i64>>;

/// A partition on its way.
pub struct Moving {
    pub topic: String,
    pub p: i32,
    pub from: Vec<i32>,
    pub to: Vec<i32>,
    pub adding: Vec<i32>,
}

/// One throttle config that is set on the cluster.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Limit {
    /// On a broker (the rate), else on a topic (which copies).
    pub broker: bool,
    pub name: String,
    pub key: String,
    pub value: String,
}

fn sb(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

fn ids(v: &[BrokerId]) -> Vec<i32> {
    v.iter().map(|b| b.0).collect()
}

/// Where the partition is and where it goes, whether or not the broker lists the new copies in
/// `replicas` already (Kafka does).
fn from_to(replicas: &[i32], adding: &[i32], removing: &[i32]) -> (Vec<i32>, Vec<i32>) {
    let merged = |more: &[i32], less: &[i32]| {
        let mut v: Vec<i32> = vec![];
        for b in replicas.iter().chain(more) {
            if !less.contains(b) && !v.contains(b) {
                v.push(*b);
            }
        }
        v
    };
    (merged(removing, adding), merged(adding, removing))
}

/// `{mode, brokers?, broker?, copies?, select: [{topic, partitions?}]}`
pub fn parse_plan(v: &Value) -> Result<(Vec<Pick>, How), String> {
    let id = |x: &Value| x.as_i64().and_then(|n| i32::try_from(n).ok());
    let list = |x: &Value| -> Option<Vec<i32>> { x.as_array()?.iter().map(id).collect() };
    let how = match v["mode"].as_str() {
        Some("spread") => How::Spread,
        Some("only") => How::Only(list(&v["brokers"]).ok_or("Choose at least one broker.")?),
        Some("empty") => How::Empty(id(&v["broker"]).ok_or("Choose the broker to empty.")?),
        Some("copies") => How::Copies(
            id(&v["copies"])
                .and_then(|n| usize::try_from(n).ok())
                .ok_or("Copies must be a whole number, at least 1.")?,
        ),
        _ => return Err("mode must be spread, only, empty or copies".into()),
    };
    let mut select = vec![];
    for x in v["select"].as_array().into_iter().flatten() {
        let t = x["topic"].as_str().ok_or("select needs a topic")?;
        let ps = match &x["partitions"] {
            Value::Null => None,
            ps => Some(list(ps).ok_or("partitions must be a list of numbers")?),
        };
        select.push((t.to_string(), ps));
    }
    Ok((select, how))
}

/// `[{topic, partition, from, to}]`; `to` is null when the cluster picks the brokers.
pub fn parse_moves(v: &Value) -> Option<Vec<Move>> {
    let id = |x: &Value| x.as_i64().and_then(|n| i32::try_from(n).ok());
    let list = |x: &Value| -> Option<Vec<i32>> {
        match x {
            Value::Null => Some(vec![]),
            x => x.as_array()?.iter().map(id).collect(),
        }
    };
    v.as_array()?
        .iter()
        .map(|m| {
            Some(Move {
                topic: m["topic"].as_str()?.to_string(),
                p: id(&m["partition"])?,
                from: list(&m["from"])?,
                to: list(&m["to"])?,
            })
        })
        .collect()
}

/// The configs that limit these moves to `rate` bytes/s per broker: existing copies are the
/// sending side, new ones the receiving side.
fn limits_for(moves: &[Move], rate: u64) -> Vec<Limit> {
    let mut lists: BTreeMap<&str, [Vec<String>; 2]> = BTreeMap::new();
    let mut brokers = BTreeSet::new();
    for m in moves.iter().filter(|m| m.adding().next().is_some()) {
        let l = lists.entry(&m.topic).or_default();
        l[0].extend(m.from.iter().map(|b| format!("{}:{b}", m.p)));
        l[1].extend(m.adding().map(|b| format!("{}:{b}", m.p)));
        brokers.extend(m.from.iter().copied().chain(m.adding()));
    }
    let limit = |broker, name: String, key: &str, value: String| Limit {
        broker,
        name,
        key: key.into(),
        value,
    };
    let mut out = vec![];
    for (t, l) in lists {
        for (key, l) in LISTS.iter().zip(l) {
            out.push(limit(false, t.into(), key, l.join(",")));
        }
    }
    for b in brokers {
        for key in RATES {
            out.push(limit(true, b.to_string(), key, rate.to_string()));
        }
    }
    out
}

impl Cluster {
    /// Moves in progress, from the controller.
    pub async fn moving(&self) -> Result<Vec<Moving>> {
        let r = self
            .call(
                BOOTSTRAP,
                ListPartitionReassignmentsRequest::default().with_timeout_ms(10_000),
            )
            .await?;
        if r.error_code != 0 {
            bail!("{}", ops::err_name(r.error_code));
        }
        let mut out = vec![];
        for t in &r.topics {
            for p in &t.partitions {
                let adding = ids(&p.adding_replicas);
                let (from, to) = from_to(&ids(&p.replicas), &adding, &ids(&p.removing_replicas));
                out.push(Moving {
                    topic: t.name.0.to_string(),
                    p: p.partition_index,
                    from,
                    to,
                    adding,
                });
            }
        }
        out.sort_by(|a, b| (&a.topic, a.p).cmp(&(&b.topic, b.p)));
        Ok(out)
    }

    /// Size of every copy (of `only`, or of everything), and the brokers that gave no answer.
    async fn copy_sizes(
        self: &Arc<Self>,
        brokers: &[i32],
        only: Option<&[Moving]>,
    ) -> (Sizes, BTreeSet<i32>) {
        use describe_log_dirs_request::DescribableLogDirTopic;
        let (mut sizes, mut silent) = (Sizes::new(), BTreeSet::new());
        if !self.supports(ApiKey::DescribeLogDirs) {
            return (sizes, silent);
        }
        let topics = only.map(|only| {
            let mut by: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for m in only {
                by.entry(&m.topic).or_default().push(m.p);
            }
            by.into_iter()
                .map(|(t, ps)| {
                    DescribableLogDirTopic::default()
                        .with_topic(vayumq_client::topic_name(t))
                        .with_partitions(ps)
                })
                .collect::<Vec<_>>()
        });
        let mut calls = JoinSet::new();
        for b in brokers.iter().copied() {
            let (me, topics) = (self.clone(), topics.clone());
            calls.spawn(async move {
                let rq = DescribeLogDirsRequest::default().with_topics(topics);
                (b, me.call(b, rq).await)
            });
        }
        while let Some(Ok((b, r))) = calls.join_next().await {
            let Ok(r) = r else {
                silent.insert(b);
                continue;
            };
            for t in r
                .results
                .iter()
                .filter(|d| d.error_code == 0)
                .flat_map(|d| &d.topics)
            {
                for p in t.partitions.iter().filter(|p| !p.is_future_key) {
                    let k = (t.name.0.to_string(), p.partition_index);
                    *sizes.entry(k).or_default().entry(b).or_default() += p.partition_size;
                }
            }
        }
        (sizes, silent)
    }

    /// Everything a plan depends on, read now.
    pub async fn world(self: &Arc<Self>) -> Result<World> {
        let m = self.meta_fresh().await?;
        let kind = self.kind(&m);
        let moving: BTreeSet<(String, i32)> = self
            .moving()
            .await?
            .into_iter()
            .map(|x| (x.topic, x.p))
            .collect();
        let all: Vec<i32> = m.brokers.iter().map(|b| b.id).collect();
        let (sizes, silent) = self.copy_sizes(&all, None).await;
        let names: Vec<String> = all.iter().map(i32::to_string).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let resting = match kind {
            "vayumq" => self.configs_of(4, &names, &[MAINTENANCE]).await,
            _ => HashMap::new(),
        };
        let offline: BTreeSet<i32> = m
            .topics
            .iter()
            .flat_map(|t| &t.parts)
            .flat_map(|p| p.offline.iter().copied())
            .collect();
        let down = |id: i32| {
            let rest = resting
                .get(&id.to_string())
                .and_then(|c| c.get(MAINTENANCE));
            if silent.contains(&id) {
                Some("is not answering")
            } else if offline.contains(&id) {
                Some("is down or has a failed disk")
            } else if rest.is_some_and(|v| v == "true") {
                Some("is in maintenance")
            } else {
                None
            }
        };
        let mut nodes: Vec<Node> = m
            .brokers
            .iter()
            .map(|b| Node {
                id: b.id,
                rack: b.rack.clone().filter(|r| !r.is_empty()),
                down: down(b.id).map(str::to_string),
            })
            .collect();
        nodes.sort_by_key(|n| n.id);
        let mut parts: Vec<Part> = vec![];
        for t in &m.topics {
            for p in &t.parts {
                let k = (t.name.clone(), p.p);
                let size = sizes.get(&k);
                parts.push(Part {
                    leader: p.leader,
                    replicas: p.replicas.clone(),
                    isr: p.isr.clone(),
                    bytes: size
                        .and_then(|s| s.get(&p.leader).or(s.values().max()))
                        .copied(),
                    moving: moving.contains(&k),
                    topic: k.0,
                    p: k.1,
                });
            }
        }
        parts.sort_by(|a, b| (&a.topic, a.p).cmp(&(&b.topic, b.p)));
        Ok(World {
            nodes,
            parts,
            redpanda: kind == "redpanda",
        })
    }

    /// Moves in progress with how much of each new copy is there. `total` and `copied` are null
    /// when the brokers do not report sizes.
    // ponytail: every open page asks every broker each 2 s while something moves; share one
    // sample per cluster if many people watch at once.
    pub async fn moves(self: &Arc<Self>) -> Result<Value> {
        let moving = self.moving().await?;
        let m = self.meta().await?;
        // Brokers that hold copies but have left the cluster, with how many.
        let mut gone: BTreeMap<i32, usize> = BTreeMap::new();
        for b in m
            .topics
            .iter()
            .flat_map(|t| &t.parts)
            .flat_map(|p| &p.replicas)
        {
            if m.brokers.iter().all(|x| x.id != *b) {
                *gone.entry(*b).or_default() += 1;
            }
        }
        let gone: Vec<Value> = gone
            .iter()
            .map(|(b, n)| json!({"id": b, "replicas": n}))
            .collect();
        if moving.is_empty() {
            return Ok(json!({ "moving": [], "gone": gone }));
        }
        let all: Vec<i32> = m.brokers.iter().map(|b| b.id).collect();
        let (sizes, _) = self.copy_sizes(&all, Some(&moving)).await;
        let rows: Vec<Value> = moving
            .iter()
            .map(|x| {
                let s = sizes.get(&(x.topic.clone(), x.p));
                let whole = s.and_then(|s| x.from.iter().filter_map(|b| s.get(b)).max().copied());
                let there = whole.and_then(|whole| {
                    let s = s?;
                    // A new copy the broker does not list yet has nothing so far.
                    let n = |b: &i32| s.get(b).copied().unwrap_or(0).min(whole);
                    Some(x.adding.iter().map(n).sum::<i64>())
                });
                json!({"topic": x.topic, "partition": x.p, "from": x.from, "to": x.to, "adding": x.adding,
                       "total": whole.map(|w| w * x.adding.len() as i64), "copied": there})
            })
            .collect();
        Ok(json!({ "moving": rows, "gone": gone }))
    }

    /// Submit moves (`to: None` cancels). One result per partition, in order: None = accepted.
    pub async fn submit(&self, moves: &[(String, i32, Option<Vec<i32>>)]) -> Vec<Option<String>> {
        use alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
        let mut out: Vec<Option<String>> = vec![];
        for batch in moves.chunks(BATCH) {
            let mut by: BTreeMap<&str, Vec<ReassignablePartition>> = BTreeMap::new();
            for (t, p, to) in batch {
                by.entry(t).or_default().push(
                    ReassignablePartition::default()
                        .with_partition_index(*p)
                        .with_replicas(
                            to.as_ref()
                                .map(|v| v.iter().map(|b| BrokerId(*b)).collect()),
                        ),
                );
            }
            let topics = by.into_iter().map(|(t, ps)| {
                ReassignableTopic::default()
                    .with_name(vayumq_client::topic_name(t))
                    .with_partitions(ps)
            });
            let rq = AlterPartitionReassignmentsRequest::default()
                .with_timeout_ms(10_000)
                .with_topics(topics.collect());
            let r = match self.call(self.controller().await, rq).await {
                Ok(r) => r,
                Err(e) => {
                    let why = format!("no answer, it may have been accepted: {e:#}");
                    out.extend(batch.iter().map(|_| Some(why.clone())));
                    let rest = moves.len() - out.len();
                    out.extend((0..rest).map(|_| Some("not sent".to_string())));
                    return out;
                }
            };
            let why = |code: i16, m: &Option<StrBytes>| {
                (code != 0).then(|| match m.as_deref() {
                    // A bare code ("no_reassignment_in_progress") says less than ours.
                    Some(m) if m.contains(' ') => m.to_string(),
                    _ => ops::err_name(code),
                })
            };
            let mut got = HashMap::new();
            for t in &r.responses {
                for p in &t.partitions {
                    let e = why(p.error_code, &p.error_message);
                    got.insert((t.name.0.to_string(), p.partition_index), e);
                }
            }
            let top = why(r.error_code, &r.error_message);
            out.extend(batch.iter().map(|(t, p, _)| {
                top.clone().or_else(|| {
                    got.remove(&(t.clone(), *p))
                        .unwrap_or_else(|| Some("the cluster gave no result".into()))
                })
            }));
        }
        out
    }

    /// Topics (of `names`) whose min.insync.replicas is above `copies`: producers with acks=all
    /// would be refused. A default counts for nothing: it is 1, and VayuMQ's follows the number of
    /// copies. Fails when a topic's settings cannot be read, rather than guess.
    pub async fn min_insync_above(
        &self,
        names: &[&str],
        copies: usize,
    ) -> Result<Vec<(String, usize)>> {
        let key = "min.insync.replicas";
        let c = self.configs_from(2, names, &[key]).await;
        if let Some(t) = names.iter().find(|t| !c.contains_key(**t)) {
            bail!(
                "Could not read {key} of {t}, so it is not safe to remove copies. Nothing was moved."
            );
        }
        let mut v: Vec<(String, usize)> = c
            .into_iter()
            .filter_map(|(t, c)| c.get(key).filter(|v| v.1 != 5).map(|v| (t, v.0.clone())))
            .filter_map(|(t, v)| Some((t, v.parse().ok()?)))
            .filter(|(_, min)| *min > copies)
            .collect();
        v.sort();
        Ok(v)
    }

    // -----------------------------------------------------------------------
    // Speed limit

    /// Redpanda takes the throttle configs of a topic and ignores them.
    pub async fn is_redpanda(&self) -> Result<bool> {
        Ok(self.kind(&*self.meta().await?) == "redpanda")
    }

    /// Every replication throttle set on the cluster, by anyone. Fails rather than miss one.
    pub async fn limits(&self) -> Result<Vec<Limit>> {
        use describe_configs_request::DescribeConfigsResource;
        let m = self.meta_fresh().await?;
        let rq = |kind: i8, names: &[String], keys: &[&str]| {
            let one = |n: &String| {
                DescribeConfigsResource::default()
                    .with_resource_type(kind)
                    .with_resource_name(sb(n))
                    .with_configuration_keys(Some(keys.iter().map(|k| sb(k)).collect()))
            };
            DescribeConfigsRequest::default().with_resources(names.iter().map(one).collect())
        };
        let mut asks = vec![];
        let topics: Vec<String> = m.topics.iter().map(|t| t.name.clone()).collect();
        for names in topics.chunks(TOPICS) {
            asks.push((BOOTSTRAP, rq(2, names, &LISTS)));
        }
        for b in &m.brokers {
            asks.push((b.id, rq(4, &[b.id.to_string()], &RATES)));
        }
        let mut out = vec![];
        for (node, rq) in asks {
            for x in self.call(node, rq).await?.results {
                match x.error_code {
                    0 => {}
                    3 => continue, // the topic is gone
                    c => bail!("{}: {}", x.resource_name, ops::err_name(c)),
                }
                for c in x.configs {
                    let value = c.value.map(|v| v.to_string()).unwrap_or_default();
                    // 1 = set on the topic, 2-4 = set on the broker, 5 = built-in default.
                    if !value.is_empty() && (1..=4).contains(&c.config_source) {
                        out.push(Limit {
                            broker: x.resource_type == 4,
                            name: x.resource_name.to_string(),
                            key: c.name.to_string(),
                            value,
                        });
                    }
                }
            }
        }
        out.sort_by(|a, b| (a.broker, &a.name, &a.key).cmp(&(b.broker, &b.name, &b.key)));
        Ok(out)
    }

    /// Set (or unset) these configs. Tries all of them; the error names the ones that failed.
    async fn put_limits(&self, limits: &[Limit], set: bool) -> Result<()> {
        use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
        let mut by: BTreeMap<(bool, &str), Vec<AlterableConfig>> = BTreeMap::new();
        for l in limits {
            by.entry((l.broker, &l.name)).or_default().push(
                AlterableConfig::default()
                    .with_name(sb(&l.key))
                    .with_config_operation(i8::from(!set))
                    .with_value(set.then(|| sb(&l.value))),
            );
        }
        let mut wrong = vec![];
        let (brokers, topics): (Vec<_>, Vec<_>) = by.into_iter().partition(|((b, _), _)| *b);
        // A broker answers for its own configs only.
        for group in topics.chunks(TOPICS).chain(brokers.chunks(1)) {
            let node = match group[0].0 {
                (true, name) => name.parse()?,
                _ => BOOTSTRAP,
            };
            let one = |((broker, name), c): &((bool, &str), Vec<AlterableConfig>)| {
                AlterConfigsResource::default()
                    .with_resource_type(if *broker { 4 } else { 2 })
                    .with_resource_name(sb(name))
                    .with_configs(c.clone())
            };
            let rq = IncrementalAlterConfigsRequest::default()
                .with_resources(group.iter().map(one).collect());
            match self.call(node, rq).await {
                Err(e) => wrong.push(format!("{}: {e:#}", group[0].0.1)),
                Ok(r) => wrong.extend(r.responses.iter().filter(|x| x.error_code != 0).map(|x| {
                    let why = x.error_message.as_deref().map(str::to_string);
                    let why = why.unwrap_or_else(|| ops::err_name(x.error_code));
                    format!("{}: {why}", x.resource_name)
                })),
            }
        }
        if !wrong.is_empty() {
            bail!("{}", wrong.join("; "));
        }
        Ok(())
    }

    /// Remove these limits where they still have the value given, so nobody else's is touched.
    /// Returns what is still set afterwards.
    pub async fn clear_limits(&self, limits: &[Limit]) -> Result<Vec<Limit>> {
        let mut mine = self.limits().await?;
        mine.retain(|l| limits.contains(l));
        if mine.is_empty() {
            return Ok(vec![]);
        }
        self.put_limits(&mine, false).await?;
        let mut left = self.limits().await?;
        left.retain(|l| mine.contains(l));
        Ok(left)
    }

    /// Limit these moves to `rate` bytes/s per broker. Call it before submitting them, and only
    /// when `limits` is empty. Undone if any part of it fails.
    pub async fn set_limits(&self, w: &World, moves: &[Move], rate: u64) -> Result<Vec<Limit>> {
        let mut limits = limits_for(moves, rate);
        // A broker that is down sends nothing, and cannot be asked to change its settings.
        let up = |id: &str| {
            let mut live = w.nodes.iter().filter(|n| n.down.is_none());
            live.any(|n| n.id.to_string() == id)
        };
        limits.retain(|l| !l.broker || up(&l.name));
        if let Err(e) = self.put_limits(&limits, true).await {
            if let Err(e2) = self.clear_limits(&limits).await {
                bail!("{e:#}. Part of the limit may still be set: {e2:#}");
            }
            return Err(e);
        }
        Ok(limits)
    }

    /// Remove `limits` once none of `parts` is moving any more. Ends early if the console stops or
    /// the session of the person who started it does (its password is dropped then); the page
    /// shows a limit that was left behind.
    pub fn clear_when_done(self: &Arc<Self>, limits: Vec<Limit>, parts: BTreeSet<(String, i32)>) {
        self.limiting.store(true, Ordering::Relaxed);
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut wait = WATCH_EVERY;
            loop {
                tokio::time::sleep(wait).await;
                let Some(me) = me.upgrade() else { return };
                let r = match me.moving().await {
                    Ok(m) if m.iter().any(|x| parts.contains(&(x.topic.clone(), x.p))) => continue,
                    Ok(_) => me.clear_limits(&limits).await,
                    Err(e) => Err(e),
                };
                match r {
                    Ok(left) => {
                        me.limiting.store(false, Ordering::Relaxed);
                        tracing::info!(
                            "console: moves finished on {}, speed limit removed ({} settings left)",
                            me.name,
                            left.len()
                        );
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "console: speed limit on {} not removed yet: {e:#}",
                            me.name
                        );
                        wait = Duration::from_secs(30);
                    }
                }
            }
        });
    }

    pub fn limiting(&self) -> bool {
        self.limiting.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_and_to_of_a_move() {
        // Kafka lists the new copy among the replicas.
        assert_eq!(from_to(&[3, 1, 2], &[3], &[1]), (vec![1, 2], vec![3, 2]));
        // Another broker might not list new or leaving copies.
        assert_eq!(from_to(&[1, 2], &[3], &[1]), (vec![1, 2], vec![2, 3]));
        assert_eq!(from_to(&[3, 2], &[3], &[1]), (vec![2, 1], vec![3, 2]));
    }

    #[test]
    fn limit_names_senders_and_receivers() {
        let m = |p, from: &[i32], to: &[i32]| Move {
            topic: "a".into(),
            p,
            from: from.into(),
            to: to.into(),
        };
        let l = limits_for(&[m(0, &[1, 2], &[1, 3]), m(1, &[1, 2], &[2, 1])], 5_000_000);
        let show: Vec<String> = l
            .iter()
            .map(|l| format!("{} {}={}", l.name, l.key, l.value))
            .collect();
        assert_eq!(
            show[..2],
            [
                "a leader.replication.throttled.replicas=0:1,0:2",
                "a follower.replication.throttled.replicas=0:3"
            ]
        );
        assert_eq!(show.len(), 2 + 3 * 2, "two rates on brokers 1, 2 and 3");
        assert!(
            limits_for(&[m(1, &[1, 2], &[2, 1])], 5).is_empty(),
            "nothing is copied"
        );
    }

    #[test]
    fn requests_are_read_strictly() {
        let p = |v: Value| parse_plan(&v);
        assert_eq!(
            p(
                json!({"mode": "only", "brokers": [1, 2], "select": [{"topic": "a"}, {"topic": "b", "partitions": [3]}]})
            ),
            Ok((
                vec![("a".into(), None), ("b".into(), Some(vec![3]))],
                How::Only(vec![1, 2])
            ))
        );
        for bad in [
            json!({}),
            json!({"mode": "only"}),
            json!({"mode": "only", "brokers": ["1"]}),
            json!({"mode": "empty"}),
            json!({"mode": "copies", "copies": -1}),
            json!({"mode": "copies", "copies": 1.5}),
            json!({"mode": "spread", "select": [{"topic": "a", "partitions": "all"}]}),
            json!({"mode": "spread", "select": [{"partitions": [1]}]}),
        ] {
            assert!(p(bad.clone()).is_err(), "{bad}");
        }
        assert!(
            parse_moves(&json!([{"topic": "a", "partition": 0, "from": [1], "to": null}]))
                .is_some()
        );
        assert!(
            parse_moves(&json!([{"topic": "a", "partition": 0, "from": [1], "to": ["2"]}]))
                .is_none()
        );
        assert!(parse_moves(&json!({})).is_none());
    }
}
