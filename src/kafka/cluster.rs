// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! A cluster reached over the Kafka protocol: Apache Kafka, Redpanda, VayuMQ or anything else
//! that speaks Kafka. Copied from the VayuMQ broker's console/remote.rs; moves into vayumq-client.
//! One connection per broker (conn.rs, TLS + SASL), requests routed
//! to partition leaders and group coordinators as Kafka's AdminClient does
//! (reference/kafka/clients/.../admin/KafkaAdminClient.java: ListOffsets to leaders, group APIs
//! to the coordinator found with FindCoordinator, ListGroups to every broker).
//!
//! Throughput has no broker counters here: it is the change of each partition's end offset
//! (messages in) and of the groups' committed offsets (messages consumed) between samples.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::watch;
use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::{Request, StrBytes};
use vayumq_client::kafka_protocol::records::Record;

use super::ops;
use vayumq_client::{self as client, Conn};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const CALL_TIMEOUT: Duration = Duration::from_secs(15);
const META_TTL: Duration = Duration::from_secs(3);
const SIZES_TTL: Duration = Duration::from_secs(15);
const SAMPLE_EVERY: Duration = Duration::from_secs(3);
const HISTORY: usize = 200;
/// Groups whose committed offsets the sampler follows (busiest clusters: the first ones).
const SAMPLE_GROUPS: usize = 50;
/// A connection quiet for longer than this is not used again.
const MAX_IDLE: Duration = Duration::from_secs(60);
const MAX_LISTED: usize = 1000;
pub(super) const BOOTSTRAP: i32 = i32::MIN;
/// VayuMQ broker config naming the broker in maintenance (cluster/meta.rs).
pub(super) const MAINTENANCE: &str = "vayu.maintenance";

fn quorum_request() -> DescribeQuorumRequest {
    use describe_quorum_request::{PartitionData, TopicData};
    DescribeQuorumRequest::default().with_topics(vec![
        TopicData::default()
            .with_topic_name(client::topic_name("__cluster_metadata"))
            .with_partitions(vec![PartitionData::default().with_partition_index(0)]),
    ])
}

pub struct BrokerMeta {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

pub struct PartMeta {
    pub p: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline: Vec<i32>,
}

pub struct TopicMeta {
    pub name: String,
    pub id: String,
    pub internal: bool,
    pub parts: Vec<PartMeta>,
}

pub struct Meta {
    pub cluster_id: Option<String>,
    pub controller: i32,
    pub brokers: Vec<BrokerMeta>,
    pub topics: Vec<TopicMeta>,
}

impl Meta {
    pub fn topic(&self, name: &str) -> Option<&TopicMeta> {
        self.topics.iter().find(|t| t.name == name)
    }

    fn part(&self, topic: &str, p: i32) -> Option<&PartMeta> {
        self.topic(topic)?.parts.iter().find(|x| x.p == p)
    }
}

/// A connection and when it last answered.
type Kept = Option<(Conn, Instant)>;
type Slot = Arc<tokio::sync::Mutex<Kept>>;

/// A value and when it was read.
type Cached<T> = Mutex<Option<(Instant, Arc<T>)>>;

pub struct Cluster {
    /// For log lines.
    pub name: String,
    /// host:port[,host:port...]
    pub bootstrap: String,
    sec: client::Security,
    slots: Mutex<HashMap<i32, Slot>>,
    addrs: Mutex<HashMap<i32, String>>,
    meta: Cached<Meta>,
    sizes: Cached<HashMap<(String, i32), i64>>,
    coords: Mutex<HashMap<String, i32>>,
    /// API keys the bootstrap broker offers (for the feature checks and the cluster card).
    apis: Mutex<Vec<i16>>,
    // Live throughput, sampled only while a browser watches.
    tx: watch::Sender<Arc<str>>,
    history: Mutex<VecDeque<Value>>,
    running: AtomicBool,
    /// This console set a replication speed limit and removes it when the moves end (moves.rs).
    pub(super) limiting: AtomicBool,
}

/// COORDINATOR_NOT_AVAILABLE and NOT_COORDINATOR: another broker looks after the group now.
fn moved(code: i16) -> bool {
    matches!(code, 15 | 16)
}

/// Messages after `committed`. None: the partition gives no answer. Of a deleted topic, nothing is left to read.
fn lag(
    m: &Meta,
    ends: &HashMap<(String, i32), i64>,
    t: &str,
    p: i32,
    committed: i64,
) -> Option<i64> {
    match ends.get(&(t.to_string(), p)) {
        Some(e) => Some((e - committed).max(0)),
        None => m.part(t, p).is_none().then_some(0),
    }
}

impl Cluster {
    pub fn new(name: &str, bootstrap: &str, sec: client::Security) -> Arc<Cluster> {
        let (tx, _) = watch::channel(Arc::<str>::from("{}"));
        Arc::new(Cluster {
            name: name.to_string(),
            bootstrap: bootstrap.to_string(),
            sec,
            slots: Mutex::default(),
            addrs: Mutex::default(),
            meta: Mutex::default(),
            sizes: Mutex::default(),
            coords: Mutex::default(),
            apis: Mutex::default(),
            tx,
            history: Mutex::default(),
            running: AtomicBool::new(false),
            limiting: AtomicBool::new(false),
        })
    }

    // -----------------------------------------------------------------------
    // Connections

    fn slot(&self, node: i32) -> Slot {
        self.slots.lock().unwrap().entry(node).or_default().clone()
    }

    async fn connect(&self, node: i32) -> Result<Conn> {
        let targets: Vec<String> = match node {
            BOOTSTRAP => self
                .bootstrap
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            n => vec![
                self.addrs
                    .lock()
                    .unwrap()
                    .get(&n)
                    .cloned()
                    .with_context(|| format!("broker {n} is not in the cluster metadata"))?,
            ],
        };
        let mut last = anyhow!("no bootstrap servers");
        for addr in targets {
            match tokio::time::timeout(CONNECT_TIMEOUT, Conn::connect_with(&addr, &self.sec)).await
            {
                Ok(Ok(c)) => {
                    if node == BOOTSTRAP {
                        *self.apis.lock().unwrap() = c.api_keys();
                    }
                    return Ok(c);
                }
                Ok(Err(e)) => last = e,
                Err(_) => {
                    last = anyhow!(
                        "connect to {addr}: no answer within {} s",
                        CONNECT_TIMEOUT.as_secs()
                    )
                }
            }
        }
        Err(last)
    }

    /// The connection to `node` (BOOTSTRAP = any broker), held for one request at a time.
    async fn conn(&self, node: i32) -> Result<tokio::sync::OwnedMutexGuard<Kept>> {
        let mut g = self.slot(node).lock_owned().await;
        // Brokers and firewalls drop a quiet connection without a word, and the next request on it
        // would fail. A new one costs milliseconds.
        if g.as_ref().is_none_or(|(_, at)| at.elapsed() > MAX_IDLE) {
            *g = None;
            *g = Some((self.connect(node).await?, Instant::now()));
        }
        Ok(g)
    }

    /// Only a connection whose answer was read to the end goes back for the next call. The caller
    /// takes it out first, so a failed call, a timeout, or a browser that left half-way (which
    /// drops the whole future) loses it, and the next call reconnects instead of reading an
    /// answer meant for somebody else.
    fn finish<T>(
        g: &mut Kept,
        conn: Conn,
        r: Result<Result<T>, tokio::time::error::Elapsed>,
    ) -> Result<T> {
        match r {
            Ok(Ok(v)) => {
                *g = Some((conn, Instant::now()));
                Ok(v)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => bail!(
                "the broker did not answer within {} s",
                CALL_TIMEOUT.as_secs()
            ),
        }
    }

    pub(super) async fn call<R: Request + Send>(&self, node: i32, req: R) -> Result<R::Response> {
        let mut g = self.conn(node).await?;
        let (mut c, _) = g.take().unwrap();
        let r = tokio::time::timeout(CALL_TIMEOUT, c.call(req)).await;
        Self::finish(&mut g, c, r)
    }

    /// The broker for changes to the cluster. Kafka and VayuMQ forward them from any broker, but
    /// Redpanda refuses them everywhere except on the controller.
    pub(super) async fn controller(&self) -> i32 {
        match self.meta().await {
            Ok(m) if m.brokers.iter().any(|b| b.id == m.controller) => m.controller,
            _ => BOOTSTRAP,
        }
    }

    /// Build the request for the version the broker speaks (None = it doesn't offer the API).
    async fn call_v<R: Request + Send>(
        &self,
        node: i32,
        mk: impl FnOnce(i16) -> R,
    ) -> Result<R::Response> {
        let mut g = self.conn(node).await?;
        let v = g.as_ref().unwrap().0.version::<R>().ok_or_else(|| {
            anyhow!(
                "this cluster does not support {:?}",
                ApiKey::try_from(R::KEY).ok()
            )
        })?;
        let (mut c, _) = g.take().unwrap();
        let r = tokio::time::timeout(CALL_TIMEOUT, c.call(mk(v))).await;
        Self::finish(&mut g, c, r)
    }

    /// Names of the Kafka APIs the bootstrap broker offers that the console speaks.
    pub fn api_names(&self) -> Vec<String> {
        let keys = self.apis.lock().unwrap().clone();
        keys.into_iter()
            .map(|k| ApiKey::try_from(k).map_or(format!("api {k}"), |a| format!("{a:?}")))
            .collect()
    }

    pub fn supports(&self, key: ApiKey) -> bool {
        self.apis.lock().unwrap().contains(&(key as i16))
    }

    // -----------------------------------------------------------------------
    // Metadata

    pub async fn meta(&self) -> Result<Arc<Meta>> {
        if let Some((at, m)) = &*self.meta.lock().unwrap()
            && at.elapsed() < META_TTL
        {
            return Ok(m.clone());
        }
        self.meta_fresh().await
    }

    pub(super) async fn meta_fresh(&self) -> Result<Arc<Meta>> {
        let r = self
            .call(
                BOOTSTRAP,
                MetadataRequest::default()
                    .with_topics(None)
                    .with_allow_auto_topic_creation(false),
            )
            .await?;
        let m = Arc::new(Meta {
            cluster_id: r.cluster_id.map(|s| s.to_string()),
            controller: r.controller_id.0,
            brokers: r
                .brokers
                .iter()
                .map(|b| BrokerMeta {
                    id: b.node_id.0,
                    host: b.host.to_string(),
                    port: b.port,
                    rack: b.rack.as_ref().map(|r| r.to_string()),
                })
                .collect(),
            topics: r
                .topics
                .iter()
                .filter(|t| t.error_code == 0)
                .filter_map(|t| {
                    let mut parts: Vec<PartMeta> = t
                        .partitions
                        .iter()
                        .map(|p| PartMeta {
                            p: p.partition_index,
                            leader: p.leader_id.0,
                            replicas: p.replica_nodes.iter().map(|b| b.0).collect(),
                            isr: p.isr_nodes.iter().map(|b| b.0).collect(),
                            offline: p.offline_replicas.iter().map(|b| b.0).collect(),
                        })
                        .collect();
                    parts.sort_by_key(|p| p.p);
                    Some(TopicMeta {
                        name: t.name.as_ref()?.0.to_string(),
                        id: t.topic_id.to_string(),
                        internal: t.is_internal,
                        parts,
                    })
                })
                .collect(),
        });
        {
            let mut a = self.addrs.lock().unwrap();
            for b in &m.brokers {
                let addr = format!("{}:{}", b.host, b.port);
                if a.get(&b.id) != Some(&addr) {
                    a.insert(b.id, addr);
                    self.slots.lock().unwrap().remove(&b.id);
                }
            }
        }
        *self.meta.lock().unwrap() = Some((Instant::now(), m.clone()));
        Ok(m)
    }

    pub(super) fn kind(&self, m: &Meta) -> &'static str {
        ops::detect_kind(m.cluster_id.as_deref())
    }

    /// Offsets of many partitions at once, one ListOffsets per leader. ts: -2 earliest, -1 latest.
    /// ListOffsets(`ts`: -2 earliest, -1 latest, else a timestamp) from each partition's leader;
    /// partitions without a leader or with an error are missing from the result, which is not the
    /// same as 0: say that they are not known. A leader can change at any moment, so those that
    /// gave no answer are asked once more, wherever they are by then.
    pub async fn offsets(
        &self,
        m: &Meta,
        tps: &[(String, i32)],
        ts: i64,
    ) -> HashMap<(String, i32), i64> {
        let mut out = self.offsets_once(m, tps, ts).await;
        let led = |(t, p): &&(String, i32)| m.part(t, *p).is_some_and(|x| x.leader >= 0);
        let silent: Vec<_> = tps
            .iter()
            .filter(led)
            .filter(|k| !out.contains_key(*k))
            .cloned()
            .collect();
        if !silent.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if let Ok(m) = self.meta_fresh().await {
                out.extend(self.offsets_once(&m, &silent, ts).await);
            }
        }
        out
    }

    async fn offsets_once(
        &self,
        m: &Meta,
        tps: &[(String, i32)],
        ts: i64,
    ) -> HashMap<(String, i32), i64> {
        use list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
        let mut by: HashMap<i32, BTreeMap<&str, Vec<i32>>> = HashMap::new();
        for (t, p) in tps {
            let leader = m.part(t, *p).map_or(-1, |x| x.leader);
            if leader >= 0 {
                by.entry(leader)
                    .or_default()
                    .entry(t.as_str())
                    .or_default()
                    .push(*p);
            }
        }
        let mut out = HashMap::new();
        // Limit: one leader at a time; join the requests if clusters with many brokers feel slow.
        for (leader, topics) in by {
            let req = ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_topics(
                    topics
                        .into_iter()
                        .map(|(t, ps)| {
                            ListOffsetsTopic::default()
                                .with_name(client::topic_name(t))
                                .with_partitions(
                                    ps.into_iter()
                                        .map(|p| {
                                            ListOffsetsPartition::default()
                                                .with_partition_index(p)
                                                .with_timestamp(ts)
                                        })
                                        .collect(),
                                )
                        })
                        .collect(),
                );
            let Ok(r) = self.call(leader, req).await else {
                continue;
            };
            for t in r.topics {
                for p in t.partitions.into_iter().filter(|p| p.error_code == 0) {
                    out.insert((t.name.0.to_string(), p.partition_index), p.offset);
                }
            }
        }
        out
    }

    fn all_tps(m: &Meta, limit: usize) -> Vec<(String, i32)> {
        m.topics
            .iter()
            .flat_map(|t| t.parts.iter().map(move |p| (t.name.clone(), p.p)))
            .take(limit)
            .collect()
    }

    /// First and next offset of every partition that answers.
    pub async fn spans(&self) -> Result<HashMap<(String, i32), (i64, i64)>> {
        let m = self.meta().await?;
        let tps = Self::all_tps(&m, usize::MAX);
        let (starts, ends) = tokio::join!(self.offsets(&m, &tps, -2), self.offsets(&m, &tps, -1));
        let span = |(k, end)| starts.get(&k).map(|start| (k.clone(), (*start, end)));
        Ok(ends.into_iter().filter_map(span).collect())
    }

    /// Bytes per partition from DescribeLogDirs (leader replica), if the cluster offers it.
    async fn sizes(&self, m: &Meta) -> Option<Arc<HashMap<(String, i32), i64>>> {
        if let Some((at, s)) = &*self.sizes.lock().unwrap()
            && at.elapsed() < SIZES_TTL
        {
            return Some(s.clone());
        }
        if !self.supports(ApiKey::DescribeLogDirs) {
            return None;
        }
        let leaders: HashMap<(&str, i32), i32> = m
            .topics
            .iter()
            .flat_map(|t| {
                t.parts
                    .iter()
                    .map(move |p| ((t.name.as_str(), p.p), p.leader))
            })
            .collect();
        let mut out = HashMap::new();
        for b in &m.brokers {
            let Ok(r) = self
                .call(b.id, DescribeLogDirsRequest::default().with_topics(None))
                .await
            else {
                continue;
            };
            for d in r.results.iter().filter(|d| d.error_code == 0) {
                for t in &d.topics {
                    for p in &t.partitions {
                        if !p.is_future_key
                            && leaders.get(&(t.name.0.as_str(), p.partition_index)) == Some(&b.id)
                        {
                            out.insert((t.name.0.to_string(), p.partition_index), p.partition_size);
                        }
                    }
                }
            }
        }
        let out = Arc::new(out);
        *self.sizes.lock().unwrap() = Some((Instant::now(), out.clone()));
        Some(out)
    }

    // -----------------------------------------------------------------------
    // Screens

    /// Connect and describe the cluster (Settings → Test connection).
    pub async fn probe(&self) -> Result<Value> {
        let t0 = Instant::now();
        let m = self.meta_fresh().await?;
        let kind = self.kind(&m);
        Ok(
            json!({"ok": true, "kind": kind, "kind_label": ops::kind_label(kind), "cluster_id": m.cluster_id, "brokers": m.brokers.len(),
                  "topics": m.topics.len(), "ms": t0.elapsed().as_millis() as u64, "apis": self.apis.lock().unwrap().len()}),
        )
    }

    pub async fn overview(&self) -> Result<Value> {
        let m = self.meta().await?;
        let kind = self.kind(&m);
        let parts: usize = m.topics.iter().map(|t| t.parts.len()).sum();
        let under: usize = m
            .topics
            .iter()
            .flat_map(|t| &t.parts)
            .filter(|p| p.isr.len() < p.replicas.len())
            .count();
        let offline: usize = m
            .topics
            .iter()
            .flat_map(|t| &t.parts)
            .filter(|p| p.leader < 0)
            .count();
        let sizes = self.sizes(&m).await;
        Ok(json!({
            "kind": kind, "kind_label": ops::kind_label(kind), "cluster_id": m.cluster_id,
            "brokers": m.brokers.len(), "controller": m.controller, "topics": m.topics.len(), "partitions": parts,
            "under_replicated": under, "offline": offline, "data_bytes": sizes.map(|s| s.values().sum::<i64>()),
        }))
    }

    pub async fn topics(&self) -> Result<Value> {
        let m = self.meta().await?;
        let tps = Self::all_tps(&m, 20_000);
        let (starts, ends) = (
            self.offsets(&m, &tps, -2).await,
            self.offsets(&m, &tps, -1).await,
        );
        let sizes = self.sizes(&m).await;
        let cfgs = self
            .configs_of(
                2,
                &m.topics
                    .iter()
                    .take(MAX_LISTED)
                    .map(|t| t.name.as_str())
                    .collect::<Vec<_>>(),
                &["retention.ms", "retention.bytes", "cleanup.policy"],
            )
            .await;
        let list: Vec<Value> = m
            .topics
            .iter()
            .take(MAX_LISTED)
            .map(|t| {
                let k = |p: i32| (t.name.clone(), p);
                // None as soon as one partition gives no answer: a part of them would look like all.
                let msgs: Option<i64> = t.parts.iter().map(|p| Some(ends.get(&k(p.p))? - starts.get(&k(p.p))?)).sum();
                let c = cfgs.get(&t.name);
                let get = |n: &str| c.and_then(|c| c.get(n)).cloned();
                json!({"name": t.name, "partitions": t.parts.len(), "messages": msgs.map(|n| n.max(0)),
                       "bytes": sizes.as_ref().map(|s| t.parts.iter().map(|p| s.get(&k(p.p)).copied().unwrap_or(0)).sum::<i64>()),
                       "retention_ms": get("retention.ms"), "retention_bytes": get("retention.bytes"), "cleanup_policy": get("cleanup.policy"),
                       "internal": t.internal || t.name.starts_with("__") || t.name.starts_with('_'),
                       "replication": t.parts.first().map_or(0, |p| p.replicas.len()),
                       "under_replicated": t.parts.iter().filter(|p| p.isr.len() < p.replicas.len()).count()})
            })
            .collect();
        Ok(json!({"topics": list, "total": m.topics.len()}))
    }

    /// A few configs of many resources in one DescribeConfigs.
    pub(super) async fn configs_of(
        &self,
        resource_type: i8,
        names: &[&str],
        keys: &[&str],
    ) -> HashMap<String, HashMap<String, String>> {
        let all = self.configs_from(resource_type, names, keys).await;
        let values = |c: HashMap<String, (String, i8)>| c.into_iter().map(|(k, v)| (k, v.0));
        all.into_iter()
            .map(|(n, c)| (n, values(c).collect()))
            .collect()
    }

    /// The same with where each value comes from: 5 is a default that nobody set.
    pub(super) async fn configs_from(
        &self,
        resource_type: i8,
        names: &[&str],
        keys: &[&str],
    ) -> HashMap<String, HashMap<String, (String, i8)>> {
        if names.is_empty() {
            return HashMap::new();
        }
        let req = DescribeConfigsRequest::default().with_resources(
            names
                .iter()
                .map(|t| {
                    describe_configs_request::DescribeConfigsResource::default()
                        .with_resource_type(resource_type)
                        .with_resource_name(StrBytes::from_string(t.to_string()))
                        .with_configuration_keys(Some(
                            keys.iter()
                                .map(|k| StrBytes::from_string(k.to_string()))
                                .collect(),
                        ))
                })
                .collect(),
        );
        let Ok(r) = self.call(BOOTSTRAP, req).await else {
            return HashMap::new();
        };
        r.results
            .into_iter()
            .filter(|x| x.error_code == 0)
            .map(|x| {
                (
                    x.resource_name.to_string(),
                    x.configs
                        .into_iter()
                        .map(|c| {
                            (
                                c.name.to_string(),
                                (
                                    c.value.map(|v| v.to_string()).unwrap_or_default(),
                                    c.config_source,
                                ),
                            )
                        })
                        .collect(),
                )
            })
            .collect()
    }

    /// All configs of a topic (2) or broker (4), with source and documentation.
    pub async fn describe_configs(
        &self,
        resource_type: i8,
        name: &str,
        node: i32,
    ) -> Result<Vec<Value>> {
        let r = self
            .call_v(node, |v| {
                DescribeConfigsRequest::default()
                    .with_include_documentation(v >= 3)
                    .with_include_synonyms(v >= 1)
                    .with_resources(vec![
                        describe_configs_request::DescribeConfigsResource::default()
                            .with_resource_type(resource_type)
                            .with_resource_name(StrBytes::from_string(name.to_string()))
                            .with_configuration_keys(None),
                    ])
            })
            .await?;
        let x = r
            .results
            .into_iter()
            .next()
            .context("empty DescribeConfigs response")?;
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| ops::err_name(x.error_code))
            );
        }
        Ok(x.configs.into_iter().map(ops::config_row).collect())
    }

    pub async fn topic(&self, name: &str) -> Result<Option<Value>> {
        let m = self.meta().await?;
        let Some(t) = m.topic(name) else {
            return Ok(None);
        };
        let tps: Vec<(String, i32)> = t.parts.iter().map(|p| (name.to_string(), p.p)).collect();
        let (starts, ends) = (
            self.offsets(&m, &tps, -2).await,
            self.offsets(&m, &tps, -1).await,
        );
        let sizes = self.sizes(&m).await;
        let configs = self
            .describe_configs(2, name, BOOTSTRAP)
            .await
            .unwrap_or_default();
        let cfg = |n: &str| {
            configs
                .iter()
                .find(|c| c["name"] == n)
                .and_then(|c| c["value"].as_str().map(str::to_string))
        };
        // Older messages of this topic may only be in object storage; -4 is where the brokers' own copy starts.
        let local = if cfg("remote.storage.enable").as_deref() == Some("true") {
            self.offsets(&m, &tps, -4).await
        } else {
            HashMap::new()
        };
        let parts: Vec<Value> = t
            .parts
            .iter()
            .take(MAX_LISTED)
            .map(|p| {
                let k = (name.to_string(), p.p);
                json!({"partition": p.p, "start": starts.get(&k), "end": ends.get(&k), "local": local.get(&k),
                       "bytes": sizes.as_ref().and_then(|s| s.get(&k).copied()), "segments": null, "rates": null,
                       "segment_bases": [], "cleaned_to": null,
                       "leader": p.leader, "replicas": p.replicas, "isr": p.isr, "offline": p.offline})
            })
            .collect();
        let msgs: Option<i64> = parts
            .iter()
            .map(|p| Some(p["end"].as_i64()? - p["start"].as_i64()?))
            .sum();
        Ok(Some(json!({
            "name": name, "id": t.id, "partitions": t.parts.len(), "messages": msgs.map(|n| n.max(0)),
            "bytes": sizes.as_ref().map(|_| parts.iter().map(|p| p["bytes"].as_i64().unwrap_or(0)).sum::<i64>()),
            "retention_ms": cfg("retention.ms"), "retention_bytes": cfg("retention.bytes"), "cleanup_policy": cfg("cleanup.policy"),
            "internal": t.internal || name.starts_with("__"), "replication": t.parts.first().map_or(0, |p| p.replicas.len()),
            "partition_list": parts, "configs": configs,
        })))
    }

    /// Fetch one partition from its leader, starting at `at`.
    pub async fn read(&self, m: &Meta, topic: &str, p: i32, mut at: i64) -> Result<Vec<Record>> {
        let leader = m
            .topic(topic)
            .and_then(|t| t.parts.iter().find(|x| x.p == p))
            .map(|x| x.leader)
            .filter(|l| *l >= 0)
            .context("partition has no leader")?;
        let mut g = self.conn(leader).await?;
        loop {
            let (mut c, _) = g.take().unwrap();
            let r = tokio::time::timeout(CALL_TIMEOUT, c.fetch(topic, &[(p, at)], 0)).await;
            let Some(x) = Self::finish(&mut g, c, r)?.pop() else {
                return Ok(vec![]);
            };
            match x.next {
                // Only transaction markers or compacted-away batches here: not the end yet.
                Some(n) if x.records.is_empty() && n > at => at = n,
                _ => return Ok(x.records),
            }
        }
    }

    /// Produce one batch to a partition's leader; returns the base offset.
    pub async fn produce(&self, topic: &str, p: i32, batch: Bytes) -> Result<i64> {
        let m = self.meta().await?;
        let t = m
            .topic(topic)
            .with_context(|| format!("no topic {topic}"))?;
        let leader = t
            .parts
            .iter()
            .find(|x| x.p == p)
            .map(|x| x.leader)
            .filter(|l| *l >= 0)
            .context("partition has no leader")?;
        let mut g = self.conn(leader).await?;
        let (mut c, _) = g.take().unwrap();
        let r = tokio::time::timeout(CALL_TIMEOUT, c.produce(topic, p, batch, -1)).await;
        Self::finish(&mut g, c, r)
    }

    /// Partition count of a topic.
    pub async fn partitions(&self, topic: &str) -> Result<i32> {
        let m = self.meta().await?;
        Ok(m.topic(topic)
            .with_context(|| format!("no topic {topic}"))?
            .parts
            .len() as i32)
    }

    pub async fn create_topic(&self, v: &Value) -> Result<Value> {
        use create_topics_request::{CreatableTopic, CreatableTopicConfig};
        let name = v["name"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .context("name is required")?
            .to_string();
        let parts = v["partitions"].as_i64().unwrap_or(-1) as i32;
        let rf = v["replication_factor"].as_i64().unwrap_or(-1) as i16;
        let mut configs = vec![];
        for (k, val) in v["configs"].as_object().into_iter().flatten() {
            let val = val
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| val.to_string());
            ops::validate_config(k, &val).map_err(|e| anyhow!(e))?;
            configs.push(
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_string(k.clone()))
                    .with_value(Some(StrBytes::from_string(val))),
            );
        }
        let req = CreateTopicsRequest::default()
            .with_timeout_ms(30_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(client::topic_name(&name))
                    .with_num_partitions(parts)
                    .with_replication_factor(rf)
                    .with_configs(configs),
            ]);
        let r = self.call(self.controller().await, req).await?;
        let x = r.topics.first().context("empty CreateTopics response")?;
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| ops::err_name(x.error_code))
            );
        }
        self.meta_fresh().await.ok();
        Ok(json!({"created": name, "partitions": x.num_partitions}))
    }

    pub async fn delete_topic(&self, name: &str) -> Result<Value> {
        {
            let mut g = self.conn(self.controller().await).await?;
            let (mut c, _) = g.take().unwrap();
            let r = tokio::time::timeout(CALL_TIMEOUT, c.delete_topic(name)).await;
            Self::finish(&mut g, c, r)?;
        } // release the connection before meta_fresh() needs it again (it would wait on itself)
        self.meta_fresh().await.ok();
        Ok(json!({"deleted": name}))
    }

    pub async fn alter_configs(&self, resource_type: i8, name: &str, v: &Value) -> Result<Value> {
        let req = ops::alter_configs_request(resource_type, name, v)?;
        let node = if resource_type == 4 {
            name.parse().unwrap_or(BOOTSTRAP)
        } else {
            BOOTSTRAP
        };
        ops::alter_configs_result(self.call(node, req).await?)
    }

    pub async fn add_partitions(&self, topic: &str, count: i64) -> Result<Value> {
        let r = ops::create_partitions_result(
            self.call(
                self.controller().await,
                ops::create_partitions_request(topic, count)?,
            )
            .await?,
        );
        self.meta_fresh().await.ok();
        r
    }

    // -----------------------------------------------------------------------
    // Consumer groups

    async fn coordinator(&self, group: &str) -> Result<i32> {
        if let Some(n) = self.coords.lock().unwrap().get(group) {
            return Ok(*n);
        }
        let r = self
            .call_v(BOOTSTRAP, |v| {
                let req = FindCoordinatorRequest::default().with_key_type(0);
                if v >= 4 {
                    req.with_coordinator_keys(vec![StrBytes::from_string(group.to_string())])
                } else {
                    req.with_key(StrBytes::from_string(group.to_string()))
                }
            })
            .await?;
        let (code, node, host, port) = match r.coordinators.first() {
            Some(c) => (c.error_code, c.node_id.0, c.host.to_string(), c.port),
            None => (r.error_code, r.node_id.0, r.host.to_string(), r.port),
        };
        client::check(code, &format!("find the coordinator of group {group}"))?;
        self.addrs
            .lock()
            .unwrap()
            .entry(node)
            .or_insert(format!("{host}:{port}"));
        self.coords.lock().unwrap().insert(group.to_string(), node);
        Ok(node)
    }

    pub(super) async fn group_call<R: Request + Clone + Send>(
        &self,
        group: &str,
        req: R,
        code: fn(&R::Response) -> i16,
    ) -> Result<R::Response> {
        let node = self.coordinator(group).await?;
        match self.call(node, req.clone()).await {
            Ok(r) if !moved(code(&r)) => Ok(r),
            // The coordinator moved (or the connection broke): look it up again once.
            _ => {
                self.coords.lock().unwrap().remove(group);
                let node = self.coordinator(group).await?;
                let r = self.call(node, req).await?;
                if moved(code(&r)) {
                    // Still moving. The next request must not trust this answer.
                    self.coords.lock().unwrap().remove(group);
                }
                Ok(r)
            }
        }
    }

    async fn committed(&self, g: &str) -> Result<Vec<(String, i32, i64)>> {
        let r = self
            .group_call(
                g,
                OffsetFetchRequest::default()
                    .with_group_id(GroupId(StrBytes::from_string(g.to_string())))
                    .with_topics(None),
                |r| r.error_code,
            )
            .await?;
        client::check(r.error_code, &format!("fetch offsets of group {g}"))?;
        let mut v: Vec<_> = r
            .topics
            .into_iter()
            .flat_map(|t| {
                let name = t.name.0.to_string();
                t.partitions
                    .into_iter()
                    .filter(|p| p.error_code == 0 && p.committed_offset >= 0)
                    .map(move |p| (name.clone(), p.partition_index, p.committed_offset))
            })
            .collect();
        v.sort();
        Ok(v)
    }

    /// Where a group of any kind is, for each partition it has read.
    async fn position(&self, g: &str, kind: &str) -> Result<Vec<(String, i32, i64)>> {
        if kind == "share" {
            self.share_starts(g).await
        } else {
            self.committed(g).await
        }
    }

    pub async fn groups(&self) -> Result<Value> {
        let m = self.meta().await?;
        let ids = self.list_groups(&m).await;
        let mut rows = vec![];
        let mut all = vec![];
        let mut unread = vec![];
        for (g, kind) in ids.iter().take(MAX_LISTED) {
            let Ok(d) = self.describe_group(g, Some(kind)).await else {
                unread.push(g);
                continue;
            };
            let committed = self.position(g, &d.kind).await.unwrap_or_default();
            all.extend(committed.iter().map(|c| (c.0.clone(), c.1)));
            rows.push((g, d, committed, self.coordinator(g).await.ok()));
        }
        all.sort();
        all.dedup();
        let ends = self.offsets(&m, &all, -1).await;
        let out: Vec<Value> = rows
            .into_iter()
            .map(|(g, d, committed, coordinator)| {
                let mut topics: Vec<&str> = committed.iter().map(|c| c.0.as_str()).collect();
                topics.dedup();
                let lag: Option<i64> = committed.iter().map(|(t, p, o)| lag(&m, &ends, t, *p, *o)).sum();
                json!({"group": g, "state": d.state, "protocol_type": d.kind, "protocol": d.protocol, "coordinator": coordinator, "members": d.members.len(), "topics": topics, "lag": lag, "committed": committed.iter().map(|c| c.2.max(0)).sum::<i64>()})
            })
            .collect();
        Ok(json!({"groups": out, "total": ids.len(), "unread": unread}))
    }

    pub async fn group(&self, g: &str) -> Result<Option<Value>> {
        let m = self.meta().await?;
        let d = match self.describe_group(g, None).await {
            Ok(d) => d,
            Err(e) if e.to_string().contains("GROUP_ID_NOT_FOUND") => return Ok(None),
            Err(e) => return Err(e),
        };
        let committed = self.position(g, &d.kind).await?;
        if d.state == "Dead" && committed.is_empty() {
            return Ok(None);
        }
        let mut owner: HashMap<(String, i32), String> = HashMap::new();
        let members: Vec<Value> = d
            .members
            .iter()
            .take(MAX_LISTED)
            .map(|mm| {
                for (t, ps) in &mm.assigned {
                    for p in ps {
                        owner.insert((t.clone(), *p), mm.id.clone());
                    }
                }
                json!({"member_id": mm.id, "instance_id": mm.instance, "client_id": mm.client, "host": mm.host,
                       "assigned": mm.assigned.iter().map(|(t, ps)| json!({"topic": t, "partitions": ps})).collect::<Vec<_>>()})
            })
            .collect();
        let tps: Vec<(String, i32)> = committed.iter().map(|c| (c.0.clone(), c.1)).collect();
        let ends = self.offsets(&m, &tps, -1).await;
        let mut total = Some(0);
        let offsets: Vec<Value> = committed
            .into_iter()
            .take(MAX_LISTED)
            .map(|(t, p, o)| {
                let end = ends.get(&(t.clone(), p)).copied();
                let lag = lag(&m, &ends, &t, p, o);
                total = total.zip(lag).map(|(a, b)| a + b);
                json!({"topic": t, "partition": p, "committed": o, "end": end, "lag": lag, "member": owner.get(&(t.clone(), p))})
            })
            .collect();
        Ok(Some(
            json!({"group": g, "state": d.state, "protocol_type": d.kind, "protocol": d.protocol, "coordinator": self.coordinator(g).await.ok(), "members": members, "offsets": offsets, "lag": total}),
        ))
    }

    /// Plan (and with `execute: true`, apply) an offset reset. See ops::reset_target.
    pub async fn reset(&self, g: &str, v: &Value, execute: bool) -> Result<Value> {
        let m = self.meta().await?;
        let to = ops::ResetTo::parse(v)?;
        let state = match self.describe_group(g, None).await {
            Ok(d) if matches!(d.kind.as_str(), "share" | "streams") => bail!(
                "The console cannot move a {} group. Use Kafka's own tool for it.",
                if d.kind == "share" {
                    "share"
                } else {
                    "Streams"
                }
            ),
            Ok(d) => d.state,
            Err(e) if e.to_string().contains("GROUP_ID_NOT_FOUND") => String::new(),
            Err(e) => return Err(e),
        };
        let committed = self.committed(g).await?;
        let tps = ops::reset_scope(v, &committed, |t| {
            m.topic(t).map(|t| t.parts.iter().map(|p| p.p).collect())
        })?;
        let (starts, ends) = (
            self.offsets(&m, &tps, -2).await,
            self.offsets(&m, &tps, -1).await,
        );
        let by_time = match to {
            ops::ResetTo::Time(ts) => self.offsets(&m, &tps, ts).await,
            _ => HashMap::new(),
        };
        let plan = ops::reset_plan(&to, &tps, &committed, &starts, &ends, &by_time)?;
        if execute {
            ops::check_resettable(g, &state)?;
            let r = self
                .group_call(g, ops::commit_request(g, &plan.1), |r| {
                    let mut p = r.topics.iter().flat_map(|t| &t.partitions);
                    p.find(|p| p.error_code != 0).map_or(0, |p| p.error_code)
                })
                .await?;
            ops::commit_result(&r)?;
            tracing::info!(
                "console: reset offsets of group {g} on {} ({} partitions)",
                self.name,
                plan.1.len()
            );
        }
        Ok(
            json!({"group": g, "state": state, "resettable": ops::check_resettable(g, &state).is_ok(), "executed": execute, "rows": plan.0}),
        )
    }

    pub async fn delete_group(&self, g: &str) -> Result<Value> {
        let r = self
            .group_call(
                g,
                DeleteGroupsRequest::default()
                    .with_groups_names(vec![GroupId(StrBytes::from_string(g.to_string()))]),
                |r| r.results.first().map_or(0, |g| g.error_code),
            )
            .await?;
        self.coords.lock().unwrap().remove(g);
        ops::delete_group_result(&r)
    }

    pub async fn delete_offsets(&self, g: &str, v: &Value) -> Result<Value> {
        let topic = v["topic"].as_str().context("send the topic")?;
        let parts: Vec<i32> = self
            .committed(g)
            .await?
            .into_iter()
            .filter(|x| x.0 == topic)
            .map(|x| x.1)
            .collect();
        if parts.is_empty() {
            bail!("group {g} has no committed offsets on {topic}");
        }
        let r = self
            .group_call(g, ops::offset_delete_request(g, topic, &parts), |r| {
                r.error_code
            })
            .await?;
        let out = ops::offset_delete_result(&r, topic)?;
        tracing::info!(
            "console: deleted offsets of group {g} on {topic} on {}",
            self.name
        );
        Ok(out)
    }

    /// DeleteRecords goes to each partition's leader.
    pub async fn delete_records(&self, topic: &str, v: &Value) -> Result<Value> {
        let m = self.meta_fresh().await?;
        let t = m
            .topic(topic)
            .with_context(|| format!("no topic {topic}"))?;
        let spec = ops::delete_records_spec(v, &t.parts.iter().map(|p| p.p).collect::<Vec<_>>())?;
        let mut by_leader: BTreeMap<i32, Vec<(i32, i64)>> = BTreeMap::new();
        for (p, o) in spec {
            let leader = t.parts.iter().find(|x| x.p == p).map_or(-1, |x| x.leader);
            if leader < 0 {
                bail!("partition {p} has no leader");
            }
            by_leader.entry(leader).or_default().push((p, o));
        }
        let mut all = DeleteRecordsResponse::default();
        for (leader, spec) in by_leader {
            let r = self
                .call(leader, ops::delete_records_request(topic, &spec))
                .await?;
            all.topics.extend(r.topics);
        }
        let out = ops::delete_records_result(&all)?;
        tracing::info!("console: deleted records of {topic} on {}", self.name);
        Ok(out)
    }

    pub async fn reassign(&self, topic: &str, v: &Value) -> Result<Value> {
        let r = self
            .call(self.controller().await, ops::reassign_request(topic, v)?)
            .await?;
        let out = ops::reassign_result(&r)?;
        tracing::info!(
            "console: reassigned {topic}-{} to {} on {}",
            v["partition"],
            v["replicas"],
            self.name
        );
        Ok(out)
    }

    // -----------------------------------------------------------------------
    // Brokers and security

    pub async fn brokers(&self) -> Result<Value> {
        let m = self.meta_fresh().await?;
        let mut fenced: HashMap<i32, bool> = HashMap::new();
        if self.supports(ApiKey::DescribeCluster)
            && let Ok(r) = self
                .call(BOOTSTRAP, DescribeClusterRequest::default())
                .await
        {
            fenced = r
                .brokers
                .iter()
                .map(|b| (b.broker_id.0, b.is_fenced))
                .collect();
        }
        let mut disk: HashMap<i32, (i64, i64, i64)> = HashMap::new();
        if self.supports(ApiKey::DescribeLogDirs) {
            for b in &m.brokers {
                if let Ok(r) = self
                    .call(b.id, DescribeLogDirsRequest::default().with_topics(None))
                    .await
                {
                    let e = disk.entry(b.id).or_default();
                    for d in r.results.iter().filter(|d| d.error_code == 0) {
                        e.0 += d
                            .topics
                            .iter()
                            .flat_map(|t| &t.partitions)
                            .map(|p| p.partition_size)
                            .sum::<i64>();
                        e.1 += d.total_bytes.max(0);
                        e.2 += d.usable_bytes.max(0);
                    }
                }
            }
        }
        let parts: Vec<&PartMeta> = m.topics.iter().flat_map(|t| &t.parts).collect();
        // A broker that is off is no longer in the metadata, but partitions still name it, and in
        // VayuMQ so does the quorum.
        let mut off: BTreeSet<i32> = parts
            .iter()
            .flat_map(|p| p.replicas.iter().copied())
            .collect();
        // VayuMQ brokers that only store data. The others also vote on who controls the cluster.
        let mut storing: BTreeSet<i32> = BTreeSet::new();
        if self.kind(&m) == "vayumq"
            && let Ok(r) = self.call(BOOTSTRAP, quorum_request()).await
        {
            for p in r.topics.iter().flat_map(|t| &t.partitions) {
                off.extend(p.current_voters.iter().map(|r| r.replica_id.0));
                storing.extend(p.observers.iter().map(|r| r.replica_id.0));
            }
        }
        off.extend(&storing);
        off.retain(|id| *id >= 0 && !m.brokers.iter().any(|b| b.id == *id));
        let maintenance = if self.kind(&m) == "vayumq" {
            let ids: Vec<_> = m
                .brokers
                .iter()
                .map(|b| b.id)
                .chain(off.iter().copied())
                .map(|id| id.to_string())
                .collect();
            self.configs_of(
                4,
                &ids.iter().map(String::as_str).collect::<Vec<_>>(),
                &[MAINTENANCE],
            )
            .await
        } else {
            HashMap::new()
        };
        let out = |id: i32| {
            maintenance
                .get(&id.to_string())
                .and_then(|c| c.get(MAINTENANCE))
                .map(|v| v == "true")
        };
        let copies = |id: i32| parts.iter().filter(|p| p.replicas.contains(&id)).count();
        let mut brokers: Vec<Value> = m
            .brokers
            .iter()
            .map(|b| {
                let d = disk.get(&b.id);
                json!({"id": b.id, "host": b.host, "port": b.port, "rack": b.rack, "controller": b.id == m.controller,
                       "leaders": parts.iter().filter(|p| p.leader == b.id).count(), "replicas": copies(b.id),
                       "bytes": d.map(|d| d.0), "disk_total": d.map(|d| d.1).filter(|x| *x > 0), "disk_usable": d.map(|d| d.2).filter(|x| *x > 0),
                       "maintenance": out(b.id), "stores_only": storing.contains(&b.id),
                       "fenced": fenced.get(&b.id)})
            })
            .collect();
        brokers.extend(off.iter().map(|id| {
            json!({"id": id, "host": "", "port": 0, "rack": null, "controller": false, "leaders": 0, "replicas": copies(*id),
                   "bytes": null, "disk_total": null, "disk_usable": null, "maintenance": out(*id), "stores_only": storing.contains(id), "fenced": true})
        }));
        let kind = self.kind(&m);
        Ok(
            json!({"cluster_id": m.cluster_id, "controller": m.controller, "kind": kind, "kind_label": ops::kind_label(kind), "brokers": brokers,
                  "partitions": parts.len(), "under_replicated": parts.iter().filter(|p| p.isr.len() < p.replicas.len()).count(),
                  "offline": parts.iter().filter(|p| p.leader < 0).count()}),
        )
    }

    /// VayuMQ's maintenance mode: the broker hands its work to the others, so it can be restarted
    /// without anyone noticing. The cluster refuses it when that would not be safe, and says why.
    pub async fn set_maintenance(&self, id: i32, on: bool) -> Result<Value> {
        let m = self.meta_fresh().await?;
        if self.kind(&m) != "vayumq" || (on && !m.brokers.iter().any(|b| b.id == id)) {
            bail!("this cluster has no maintenance mode for broker {id}");
        }
        let v = json!({"set": {MAINTENANCE: if on { "true" } else { "false" }}});
        let req = ops::alter_configs_request(4, &id.to_string(), &v)?;
        // Not to the broker itself: it may be down.
        ops::alter_configs_result(self.call(self.controller().await, req).await?)
    }

    pub async fn broker_configs(&self, id: i32) -> Result<Value> {
        self.meta().await?;
        Ok(json!({"configs": self.describe_configs(4, &id.to_string(), id).await?}))
    }

    /// ACLs that apply to `topic`; `authorizer: false` when the cluster has none.
    pub async fn topic_acls(&self, topic: &str) -> Result<Value> {
        let r = self.call(BOOTSTRAP, ops::topic_acls_request(topic)).await?;
        match r.error_code {
            0 => Ok(json!({"authorizer": true, "acls": ops::acl_rows_named(&r)})),
            54 => Ok(json!({"authorizer": false, "acls": []})),
            c => bail!(
                "{}",
                r.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| ops::err_name(c))
            ),
        }
    }

    /// Create a SCRAM user or change their password.
    pub async fn upsert_user(&self, v: &Value) -> Result<Value> {
        let node = self.controller().await;
        ops::scram_result(&self.call(node, ops::scram_upsert_request(v)?).await?)
    }

    /// Delete one mechanism of a user, or all of them when `mechanism` is None.
    pub async fn delete_user(&self, name: &str, mechanism: Option<&str>) -> Result<Value> {
        let mechs: Vec<i8> = match mechanism {
            Some(m) => vec![
                client::scram::Mechanism::from_name(m)
                    .with_context(|| format!("unknown mechanism {m}"))?
                    .wire(),
            ],
            None => {
                let r = self
                    .call(
                        BOOTSTRAP,
                        DescribeUserScramCredentialsRequest::default().with_users(Some(vec![
                            describe_user_scram_credentials_request::UserName::default()
                                .with_name(StrBytes::from_string(name.to_string())),
                        ])),
                    )
                    .await?;
                r.results
                    .iter()
                    .filter(|x| x.error_code == 0)
                    .flat_map(|x| x.credential_infos.iter().map(|c| c.mechanism))
                    .collect()
            }
        };
        if mechs.is_empty() {
            bail!("no SCRAM user {name}");
        }
        let node = self.controller().await;
        // Kafka refuses the same user twice in one request: one call per mechanism.
        for m in mechs {
            ops::scram_result(&self.call(node, ops::scram_delete_request(name, m)).await?)?;
        }
        Ok(json!({"ok": true}))
    }

    pub async fn quotas(&self) -> Result<Value> {
        self.meta().await?; // connects to the bootstrap broker, which fills `apis`
        if !self.supports(ApiKey::DescribeClientQuotas) {
            return Ok(json!({"quotas": [], "unsupported": true}));
        }
        let r = self.call(BOOTSTRAP, ops::describe_quotas_request()).await?;
        Ok(json!({"quotas": ops::quota_rows(&r)?}))
    }

    // -----------------------------------------------------------------------
    // Live samples (offset deltas)

    /// Subscribe to live samples; starts the sampler if nobody was watching.
    pub fn watch(self: &Arc<Self>) -> (Vec<Value>, watch::Receiver<Arc<str>>) {
        let rx = self.tx.subscribe();
        if !self.running.swap(true, Ordering::SeqCst) {
            tokio::spawn(self.clone().sampler());
        }
        (self.history.lock().unwrap().iter().cloned().collect(), rx)
    }

    async fn sampler(self: Arc<Self>) {
        let mut prev: Option<(Instant, HashMap<String, i64>)> = None;
        // Consumers commit every few seconds (auto.commit.interval.ms is 5 s by default), so the
        // consumed rate is measured over the last ~15 s instead of one 3 s step, or it flickers to 0.
        let mut outs_hist: std::collections::VecDeque<(Instant, HashMap<String, i64>)> =
            Default::default();
        let mut known: HashMap<(String, i32), i64> = HashMap::new();
        let mut idle_since: Option<Instant> = None;
        let mut tick = tokio::time::interval(SAMPLE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            // Nobody watching for a while: stop polling the cluster.
            if self.tx.receiver_count() == 0 {
                let since = *idle_since.get_or_insert_with(Instant::now);
                if since.elapsed() > Duration::from_secs(30) {
                    break;
                }
                continue;
            }
            idle_since = None;
            let Ok(m) = self.meta().await else { continue };
            let tps = Self::all_tps(&m, 20_000);
            let mut ends = self.offsets(&m, &tps, -1).await;
            // One that gives no answer stays where it was, or its return would look like a burst.
            for k in tps {
                if let (false, Some(e)) = (ends.contains_key(&k), known.get(&k)) {
                    ends.insert(k, *e);
                }
            }
            known = ends;
            let mut ins: HashMap<String, i64> = HashMap::new();
            for ((t, _), e) in &known {
                // Internal topics (__consumer_offsets, ...) would top "busiest topics" with offset commits.
                if t.starts_with("__") {
                    continue;
                }
                *ins.entry(t.clone()).or_default() += e;
            }
            let mut outs: HashMap<String, i64> = HashMap::new();
            for (g, _) in self.list_groups(&m).await.iter().take(SAMPLE_GROUPS) {
                for (t, _, o) in self.committed(g).await.unwrap_or_default() {
                    *outs.entry(t).or_default() += o;
                }
            }
            let now = Instant::now();
            if let (Some((t0, pin)), Some((t1, pout))) = (&prev, outs_hist.front()) {
                let secs = now.duration_since(*t0).as_secs_f64().max(1e-3);
                let osecs = now.duration_since(*t1).as_secs_f64().max(1e-3);
                let rate = |a: i64, b: Option<&i64>| {
                    b.map_or(0.0, |b| ((a - b).max(0) as f64 / secs).round())
                };
                let orate = |a: i64, b: Option<&i64>| {
                    b.map_or(0.0, |b| ((a - b).max(0) as f64 / osecs).round())
                };
                let mut topics: Vec<(String, [Value; 4])> = ins
                    .iter()
                    .map(|(t, e)| {
                        let o = outs.get(t).map_or(0.0, |x| orate(*x, pout.get(t)));
                        (
                            t.clone(),
                            [
                                json!(rate(*e, pin.get(t))),
                                Value::Null,
                                json!(o),
                                Value::Null,
                            ],
                        )
                    })
                    .filter(|(_, r)| r[0].as_f64() > Some(0.0) || r[2].as_f64() > Some(0.0))
                    .collect();
                topics.sort_by(|a, b| {
                    (b.1[0].as_f64().unwrap_or(0.0) + b.1[2].as_f64().unwrap_or(0.0)).total_cmp(
                        &(a.1[0].as_f64().unwrap_or(0.0) + a.1[2].as_f64().unwrap_or(0.0)),
                    )
                });
                topics.truncate(200);
                let sum = |i: usize| {
                    topics
                        .iter()
                        .map(|t| t.1[i].as_f64().unwrap_or(0.0))
                        .sum::<f64>()
                };
                let sample = json!({"t": client::now_ms(), "in": [sum(0), null], "out": [sum(2), null], "p50": null, "p99": null, "conns": null,
                                    "topics": topics.into_iter().map(|(t, r)| (t, json!(r))).collect::<serde_json::Map<_, _>>(), "every": SAMPLE_EVERY.as_millis() as u64});
                {
                    let mut h = self.history.lock().unwrap();
                    if h.len() >= HISTORY {
                        h.pop_front();
                    }
                    h.push_back(sample.clone());
                }
                let _ = self.tx.send(Arc::from(sample.to_string()));
            }
            if outs_hist.len() >= 5 {
                outs_hist.pop_front();
            }
            outs_hist.push_back((now, outs));
            prev = Some((now, ins));
        }
        self.running.store(false, Ordering::SeqCst);
    }
}
