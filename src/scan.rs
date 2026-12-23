// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Message browsing: filters, scans bounded in records, bytes and time, live tail, rendering of
//! one record as JSON, and the produce form. Ported from the VayuMQ broker's console/ops.rs.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use vayumq_client::kafka_protocol::protocol::StrBytes;
use vayumq_client::kafka_protocol::records::Record;

use crate::kafka::{Cluster, Headers, Meta, now_ms};
use crate::mask::Masker;

/// Partitions read at most by one scan.
const MAX_PARTITIONS: usize = 1000;

pub const MAX_RECORDS: usize = 500;
pub const DEFAULT_RECORDS: usize = 50;
pub const MAX_BYTES: usize = 1 << 20;
pub const DEFAULT_VALUE_BYTES: usize = 4 << 10;
pub const MAX_VALUE_BYTES: usize = 64 << 10;
/// Records looked at per request when a filter is set (and at most), and the time allowed.
const DEFAULT_SCAN: usize = 10_000;
const MAX_SCAN: usize = 200_000;
const SCAN_TIME: Duration = Duration::from_secs(8);

// ---------------------------------------------------------------------------
// Message filters

/// What a message must contain to be shown. Query: q (text, case-insensitive), in = any | key |
/// value | headers, path + eq (JSON field equals; path alone = field exists), until (epoch ms).
#[derive(Default, Debug)]
pub struct Filter {
    text: Option<String>,
    scope: Scope,
    path: Option<Vec<String>>,
    eq: Option<Value>,
    eq_raw: Option<String>,
    until: Option<i64>,
}

#[derive(Default, Debug, PartialEq, Clone, Copy)]
enum Scope {
    #[default]
    Any,
    Key,
    Value,
    Headers,
}

impl Filter {
    pub fn from_query(q: &HashMap<String, String>) -> Result<Filter> {
        let get = |k: &str| q.get(k).map(|s| s.trim()).filter(|s| !s.is_empty());
        let scope = match get("in") {
            None | Some("any") => Scope::Any,
            Some("key") => Scope::Key,
            Some("value") => Scope::Value,
            Some("headers") => Scope::Headers,
            Some(o) => bail!("in must be any, key, value or headers (got {o})"),
        };
        let path = get("path").map(|p| {
            p.trim_start_matches("$.")
                .split('.')
                .map(str::to_string)
                .collect()
        });
        let eq_raw = q.get("eq").filter(|s| !s.is_empty()).cloned();
        let until = get("until")
            .map(|s| s.parse::<i64>())
            .transpose()
            .map_err(|_| anyhow::anyhow!("until must be epoch milliseconds"))?;
        Ok(Filter {
            text: get("q").map(str::to_lowercase),
            scope,
            path,
            eq: eq_raw
                .as_deref()
                .map(|s| serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string()))),
            eq_raw,
            until,
        })
    }

    pub fn active(&self) -> bool {
        self.text.is_some() || self.path.is_some() || self.until.is_some()
    }

    // A number/bool field must equal the filter text as written (`amount=499`), so compare its JSON text.
    #[allow(clippy::cmp_owned)]
    pub fn matches(&self, r: &Record) -> bool {
        if self.until.is_some_and(|u| r.timestamp > u) {
            return false;
        }
        if let Some(t) = &self.text {
            let has = |b: &Option<Bytes>| b.as_deref().is_some_and(|b| contains_ci(b, t));
            let found = match self.scope {
                Scope::Key => has(&r.key),
                Scope::Value => has(&r.value),
                Scope::Headers => r
                    .headers
                    .iter()
                    .any(|(k, v)| contains_ci(k.as_bytes(), t) || has(v)),
                Scope::Any => {
                    has(&r.key)
                        || has(&r.value)
                        || r.headers
                            .iter()
                            .any(|(k, v)| contains_ci(k.as_bytes(), t) || has(v))
                }
            };
            if !found {
                return false;
            }
        }
        if let Some(path) = &self.path {
            let Some(v) = r
                .value
                .as_deref()
                .and_then(|b| serde_json::from_slice::<Value>(b).ok())
            else {
                return false;
            };
            let Some(found) = walk(&v, path) else {
                return false;
            };
            if let Some(eq) = &self.eq {
                let raw = self.eq_raw.as_deref().unwrap_or("");
                return found == eq
                    || found.as_str() == Some(raw)
                    || (!found.is_string() && found.to_string() == raw);
            }
        }
        true
    }
}

fn walk<'a>(v: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(v, |v, seg| match v {
        Value::Array(a) => a.get(seg.parse::<usize>().ok()?),
        _ => v.get(seg),
    })
}

/// Case-insensitive substring test on (lossy) UTF-8; `needle` is already lower case.
fn contains_ci(hay: &[u8], needle: &str) -> bool {
    String::from_utf8_lossy(hay).to_lowercase().contains(needle)
}

// ---------------------------------------------------------------------------
// Scanning partitions

/// Reads one partition from an offset (the backend's Fetch).
pub type ReadFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Record>>> + Send + 'a>>;

/// What the caller does to each tail batch before it is sent (decode, then drop `wire`).
pub type Post = dyn Fn(Vec<Value>) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<Value>> + Send>>
    + Sync;

/// Largest key or value kept whole for the registry decoder.
const MAX_WIRE: usize = 1 << 20;

/// Keys and values in the registry wire format (magic byte 0, then a schema id) also carry
/// their whole, unmasked bytes as `wire` (base64), so the caller can decode them with the
/// Schema Registry. The caller must remove `wire` before the record leaves the server.
fn with_wire(mut rec: Value, raw: &(Option<Bytes>, Option<Bytes>)) -> Value {
    use base64::Engine;
    for (k, b) in [("key", &raw.0), ("value", &raw.1)] {
        if let Some(b) = b
            && b.len() > 5
            && b.len() <= MAX_WIRE
            && b[0] == 0
            && rec[k].is_object()
        {
            rec[k]["wire"] = json!(base64::engine::general_purpose::STANDARD.encode(b));
        }
    }
    rec
}

pub struct ScanOpts {
    pub limit: usize,
    pub value_bytes: usize,
    pub budget: usize,
    /// `from=latest`: keep the newest matches and list them newest first.
    pub newest_first: bool,
    pub filter: Filter,
}

impl ScanOpts {
    pub fn from_query(q: &HashMap<String, String>) -> Result<ScanOpts> {
        let num = |k: &str| {
            q.get(k)
                .filter(|s| !s.is_empty())
                .map(|s| {
                    s.parse::<i64>()
                        .map_err(|_| anyhow::anyhow!("{k} must be a number"))
                })
                .transpose()
        };
        let filter = Filter::from_query(q)?;
        let limit =
            num("limit")?.map_or(DEFAULT_RECORDS, |n| n.clamp(1, MAX_RECORDS as i64) as usize);
        Ok(ScanOpts {
            limit,
            value_bytes: num("value_bytes")?.map_or(DEFAULT_VALUE_BYTES, |n| {
                n.clamp(16, MAX_VALUE_BYTES as i64) as usize
            }),
            budget: num("scan")?.map_or(if filter.active() { DEFAULT_SCAN } else { limit }, |n| {
                (n.max(1) as usize).clamp(limit, MAX_SCAN)
            }),
            newest_first: q.get("from").is_none_or(|f| f == "latest"),
            filter,
        })
    }

    /// Where `from=latest` starts in a partition: far enough back to find `limit` matches.
    pub fn latest_start(&self, start: i64, end: i64, partitions: usize) -> i64 {
        let window = if self.filter.active() {
            (self.budget / partitions.max(1)).max(self.limit)
        } else {
            self.limit
        };
        (end - window as i64).max(start)
    }
}

/// Read each (partition, from, end) forward with `read(partition, offset)`, mask, filter and render
/// the records. Bounded by the record budget, a time limit and the response byte cap.
pub async fn scan<'r>(
    topic: &str,
    starts: Vec<(i32, i64, i64)>,
    o: &ScanOpts,
    mask: &Masker,
    mut read: impl FnMut(i32, i64) -> ReadFut<'r>,
) -> Result<Value> {
    let deadline = Instant::now() + SCAN_TIME;
    let (mut out, mut bytes, mut scanned, mut stopped) = (Vec::new(), 0usize, 0usize, None::<&str>);
    let mut next = serde_json::Map::new();
    // Unfiltered, each partition reads at most `limit` records: let every partition have its turn.
    let budget = if o.filter.active() {
        o.budget
    } else {
        o.limit * starts.len().max(1)
    };
    for (p, mut pos, end) in starts {
        let mut got: VecDeque<(Value, usize)> = VecDeque::new();
        'part: while pos < end && (o.newest_first || got.len() < o.limit) {
            if scanned >= budget {
                stopped.get_or_insert("budget");
                break;
            }
            if Instant::now() > deadline {
                stopped = Some("time");
                break;
            }
            let recs = read(p, pos).await?;
            if recs.is_empty() {
                break;
            }
            for r in recs {
                if r.offset < pos {
                    continue;
                }
                if r.offset >= end || scanned >= budget || (!o.newest_first && got.len() >= o.limit)
                {
                    break 'part;
                }
                pos = r.offset + 1;
                scanned += 1;
                let raw = (r.key.clone(), r.value.clone());
                let r = mask.apply(topic, r);
                if !o.filter.matches(&r) {
                    continue;
                }
                let rec = with_wire(record(p, &r, o.value_bytes), &raw);
                let size = rec.to_string().len();
                got.push_back((rec, size));
                bytes += size;
                if o.newest_first && got.len() > o.limit {
                    bytes -= got.pop_front().map_or(0, |g| g.1);
                }
                if bytes > MAX_BYTES {
                    stopped = Some("bytes");
                    break 'part;
                }
            }
        }
        next.insert(p.to_string(), json!(pos));
        out.extend(got.into_iter().map(|g| g.0));
        if stopped == Some("bytes") || stopped == Some("time") {
            break;
        }
    }
    let key = |r: &Value| {
        (
            r["timestamp"].as_i64(),
            r["offset"].as_i64(),
            r["partition"].as_i64(),
        )
    };
    if o.newest_first {
        out.sort_by_key(|r| std::cmp::Reverse(key(r)));
    } else {
        out.sort_by_key(key);
    }
    out.truncate(o.limit);
    Ok(
        json!({"topic": topic, "count": out.len(), "records": out, "next": next, "truncated": stopped == Some("bytes"),
              "max_bytes": MAX_BYTES, "scanned": scanned, "stopped": stopped, "filtered": o.filter.active()}),
    )
}

/// One record as JSON: text when UTF-8, else base64; cut at `max` bytes with the full size kept.
pub fn record(p: i32, r: &Record, max: usize) -> Value {
    let bytes = |b: &Option<Bytes>| b.as_deref().map_or(Value::Null, |b| render(b, max));
    let headers: Vec<Value> = r
        .headers
        .iter()
        .map(|(k, v)| json!([k.to_string(), bytes(v)]))
        .collect();
    json!({"partition": p, "offset": r.offset, "timestamp": r.timestamp, "key": bytes(&r.key), "value": bytes(&r.value), "headers": headers})
}

pub fn render(b: &[u8], max: usize) -> Value {
    use base64::Engine;
    let cut = &b[..b.len().min(max)];
    let text = match std::str::from_utf8(cut) {
        Ok(s) => Some(s),
        // Cut in the middle of a multi-byte character: keep the valid prefix.
        Err(e) if e.error_len().is_none() && cut.len() < b.len() => {
            std::str::from_utf8(&cut[..e.valid_up_to()]).ok()
        }
        Err(_) => None,
    };
    let mut v = match text {
        Some(s) => json!({"text": s}),
        None => json!({"b64": base64::engine::general_purpose::STANDARD.encode(cut)}),
    };
    v["size"] = json!(b.len());
    if cut.len() < b.len() {
        v["cut"] = json!(true);
    }
    v
}

pub fn value_bytes(q: &HashMap<String, String>) -> usize {
    q.get("value_bytes")
        .and_then(|s| s.parse::<usize>().ok())
        .map_or(DEFAULT_VALUE_BYTES, |n| n.clamp(16, MAX_VALUE_BYTES))
}

const TAIL_FOR: Duration = Duration::from_secs(30 * 60);
const TAIL_BATCH: usize = 200;

/// Live tail over SSE: poll each partition from `pos`, push new matching records as events
/// (`data: {"records": [...], "skipped": n}`), until the browser goes away (or 30 minutes).
/// What the live tail shows of each record: which topic's mask rules, the filter, value size.
pub struct View<'a> {
    pub topic: &'a str,
    pub filter: &'a Filter,
    pub mask: &'a Masker,
    pub value_bytes: usize,
}

pub async fn tail(
    v: View<'_>,
    mut pos: Vec<(i32, i64)>,
    tx: &mpsc::Sender<Bytes>,
    mut read: impl FnMut(i32, i64) -> ReadFut<'static>,
    post: &Post,
) -> Result<()> {
    let until = Instant::now() + TAIL_FOR;
    let mut ping = Instant::now();
    if tx
        .send(Bytes::from(format!(
            "retry: 3000\nevent: start\ndata: {}\n\n",
            json!({"partitions": pos.len()})
        )))
        .await
        .is_err()
    {
        return Ok(());
    }
    while Instant::now() < until {
        let (mut batch, mut skipped, mut read_any) = (vec![], 0usize, false);
        for (p, at) in pos.iter_mut() {
            let recs = match read(*p, *at).await {
                Ok(r) => r,
                Err(e) => {
                    let _ = tx
                        .send(Bytes::from(format!(
                            "event: problem\ndata: {}\n\n",
                            json!({"error": format!("{e:#}")})
                        )))
                        .await;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            for r in recs {
                if r.offset < *at {
                    continue;
                }
                *at = r.offset + 1;
                read_any = true;
                let raw = (r.key.clone(), r.value.clone());
                let r = v.mask.apply(v.topic, r);
                if !v.filter.matches(&r) {
                    continue;
                }
                if batch.len() < TAIL_BATCH {
                    batch.push(with_wire(record(*p, &r, v.value_bytes), &raw))
                } else {
                    skipped += 1
                }
            }
        }
        if !batch.is_empty() || skipped > 0 {
            let batch = post(batch).await;
            let msg = format!(
                "data: {}\n\n",
                json!({"records": batch, "skipped": skipped})
            );
            if tx.send(Bytes::from(msg)).await.is_err() {
                return Ok(());
            }
            ping = Instant::now();
        } else if ping.elapsed() > Duration::from_secs(15) {
            if tx.send(Bytes::from_static(b": ping\n\n")).await.is_err() {
                return Ok(());
            }
            ping = Instant::now();
        }
        if !read_any {
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Producing one message from the console

/// Key, value and headers of the Produce dialog. `headers` is {"name": "value"} or
/// [["name", "value"], ...] (repeats allowed); `tombstone: true` sends a null value.
pub fn produce_parts(v: &Value) -> Result<(Option<Bytes>, Option<Bytes>, Headers)> {
    let s = |k: &str| v[k].as_str().map(|s| Bytes::from(s.to_string()));
    let mut headers = Headers::new();
    let mut add = |k: &str, val: &Value| {
        let val = if val.is_null() {
            None
        } else {
            Some(Bytes::from(
                val.as_str().map_or_else(|| val.to_string(), String::from),
            ))
        };
        headers.insert(StrBytes::from_string(k.to_string()), val);
    };
    match &v["headers"] {
        Value::Object(m) => m.iter().for_each(|(k, val)| add(k, val)),
        Value::Array(a) => {
            for pair in a {
                let k = pair[0]
                    .as_str()
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("each header needs a name"))?;
                add(k, &pair[1]);
            }
        }
        Value::Null => {}
        _ => bail!("headers must be an object or a list of [name, value]"),
    }
    let value = if v["tombstone"].as_bool() == Some(true) {
        None
    } else {
        Some(s("value").unwrap_or_default())
    };
    Ok((s("key").filter(|k| !k.is_empty()), value, headers))
}

/// Explicit partition, else by key hash (Kafka's default partitioner, murmur2), else any.
pub fn pick_partition(v: &Value, key: Option<&Bytes>, n: i32) -> Result<i32> {
    let n = n.max(1);
    Ok(match (v["partition"].as_i64(), key) {
        (Some(p), _) => i32::try_from(p)
            .ok()
            .filter(|p| (0..n).contains(p))
            .ok_or_else(|| anyhow::anyhow!("partition {p} does not exist"))?,
        (None, Some(k)) => (murmur2(k) & 0x7fff_ffff) % n,
        (None, None) => (now_ms() % n as i64) as i32,
    })
}

// ---------------------------------------------------------------------------
// Reading a topic from the cluster

async fn positions(
    c: &Cluster,
    m: &Meta,
    topic: &str,
    q: &HashMap<String, String>,
    o: &ScanOpts,
) -> Result<Vec<(i32, i64, i64)>> {
    let t = m
        .topic(topic)
        .with_context(|| format!("no topic {topic}"))?;
    let parts: Vec<i32> = match q.get("partition").filter(|s| !s.is_empty()) {
        Some(p) => {
            let p: i32 = p.parse().context("partition must be a number")?;
            if !t.parts.iter().any(|x| x.p == p) {
                bail!(
                    "partition {p} does not exist ({topic} has {})",
                    t.parts.len()
                );
            }
            vec![p]
        }
        None => t.parts.iter().map(|x| x.p).take(MAX_PARTITIONS).collect(),
    };
    let tps: Vec<(String, i32)> = parts.iter().map(|p| (topic.to_string(), *p)).collect();
    let (starts, ends) = (c.offsets(m, &tps, -2).await, c.offsets(m, &tps, -1).await);
    let at = q
        .get("at")
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<i64>())
        .transpose()
        .context("at must be a number")?;
    let from = q.get("from").map_or("latest", String::as_str);
    let by_time = match (from, at) {
        ("time", Some(ts)) => c.offsets(m, &tps, ts).await,
        _ => HashMap::new(),
    };
    parts
        .iter()
        .map(|p| {
            let k = (topic.to_string(), *p);
            let (s, e) = (
                starts.get(&k).copied().unwrap_or(0),
                ends.get(&k).copied().unwrap_or(0),
            );
            let pos = match (from, at) {
                ("earliest", _) => s,
                ("offset", Some(o)) => o.clamp(s, e),
                ("time", Some(_)) => by_time
                    .get(&k)
                    .copied()
                    .filter(|o| *o >= 0)
                    .unwrap_or(e)
                    .clamp(s, e),
                ("latest", _) => o.latest_start(s, e, parts.len()),
                _ => bail!("from must be latest, earliest, offset (with at) or time (with at)"),
            };
            Ok((*p, pos, e))
        })
        .collect()
}

/// One page of messages (GET /topics/{t}/messages).
pub async fn messages(
    c: &Cluster,
    topic: &str,
    q: &HashMap<String, String>,
    mask: &Masker,
) -> Result<Value> {
    let m = c.meta().await?;
    let o = ScanOpts::from_query(q)?;
    let starts = positions(c, &m, topic, q, &o).await?;
    scan(topic, starts, &o, mask, |p, at| {
        Box::pin(c.read(&m, topic, p, at))
    })
    .await
}

/// Live tail: new records from now on, pushed as they arrive.
pub async fn tail_topic(
    c: Arc<Cluster>,
    topic: String,
    q: HashMap<String, String>,
    mask: Masker,
    tx: &mpsc::Sender<Bytes>,
    post: &Post,
) -> Result<()> {
    let m = c.meta().await?;
    let mut q2 = q.clone();
    q2.insert("from".into(), "latest".into());
    q2.insert("limit".into(), "1".into());
    let o = ScanOpts::from_query(&q2)?;
    let pos: Vec<(i32, i64)> = positions(&c, &m, &topic, &q2, &o)
        .await?
        .into_iter()
        .map(|(p, _, e)| (p, e))
        .collect();
    let f = Filter::from_query(&q)?;
    let (me, t) = (c.clone(), topic.clone());
    let view = View {
        topic: &topic,
        filter: &f,
        mask: &mask,
        value_bytes: value_bytes(&q),
    };
    tail(
        view,
        pos,
        tx,
        move |p, at| {
            let (me, t) = (me.clone(), t.clone());
            Box::pin(async move {
                let m = me.meta().await?;
                me.read(&m, &t, p, at).await
            })
        },
        post,
    )
    .await
}

/// Kafka's murmur2 (clients/.../common/utils/Utils.java), so keyed records land in
/// the same partition as with Kafka's default partitioner.
pub fn murmur2(data: &[u8]) -> i32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let (chunks, rest) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c).wrapping_mul(M);
        k ^= k >> 24;
        h = h.wrapping_mul(M) ^ k.wrapping_mul(M);
    }
    if !rest.is_empty() {
        for (i, b) in rest.iter().enumerate() {
            h ^= (*b as u32) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    (h ^ (h >> 15)) as i32
}

/// VayuMQ scheduled delivery: the message goes to this topic with these headers, and the broker
/// delivers it to the target topic when due (VayuMQ src/schedule.rs).
const SCHEDULE_TOPIC: &str = "vayu.schedule";
const H_TARGET: &str = "vayu-target";
const H_AT: &str = "vayu-deliver-at";
const H_AFTER: &str = "vayu-deliver-after";

/// Produce one message from the console's form; `deliver_at` (epoch ms or ISO-8601) or
/// `deliver_after_ms` schedules it on VayuMQ.
pub async fn produce(c: &Cluster, topic: &str, v: &Value) -> Result<Value> {
    let (key, value, mut headers) = produce_parts(v)?;
    let text = |x: &Value| x.as_str().map_or_else(|| x.to_string(), String::from);
    let when = match (&v["deliver_at"], &v["deliver_after_ms"]) {
        (Value::Null, Value::Null) => None,
        (at, Value::Null) => Some((H_AT, text(at))),
        (Value::Null, after) => Some((H_AFTER, text(after))),
        _ => bail!("give only one of deliver_at and deliver_after_ms"),
    };
    let mut pv = v.clone();
    let dest = match &when {
        Some((h, val)) => {
            headers.insert(
                StrBytes::from_static_str(H_TARGET),
                Some(Bytes::from(topic.to_string())),
            );
            headers.insert(StrBytes::from_static_str(h), Some(Bytes::from(val.clone())));
            pv["partition"] = Value::Null;
            SCHEDULE_TOPIC
        }
        None => topic,
    };
    let n = c.partitions(dest).await.with_context(|| {
        if when.is_some() {
            "scheduled delivery needs VayuMQ with the scheduler on"
        } else {
            "produce"
        }
    })?;
    let p = pick_partition(&pv, key.as_ref(), n)?;
    let batch = crate::kafka::encode_records([(key, value, headers)], now_ms())?;
    let offset = c.produce(dest, p, batch).await?;
    Ok(json!({"topic": dest, "partition": p, "offset": offset, "scheduled": when.is_some()}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vayumq_client::kafka_protocol::indexmap::IndexMap;

    fn rec(off: i64, key: &str, value: &str) -> Record {
        let mut headers = IndexMap::new();
        headers.insert(
            StrBytes::from_static_str("trace"),
            Some(Bytes::from_static(b"abc-123")),
        );
        Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: vayumq_client::kafka_protocol::records::TimestampType::Creation,
            offset: off,
            sequence: -1,
            timestamp: 1000 + off,
            key: Some(Bytes::from(key.to_string())),
            value: Some(Bytes::from(value.to_string())),
            headers,
        }
    }

    fn q(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn filters() {
        let r = rec(
            1,
            "order-7",
            r#"{"status": "PAID", "total": 499, "items": [{"sku": "A1"}]}"#,
        );
        let m = |kv: &[(&str, &str)]| Filter::from_query(&q(kv)).unwrap().matches(&r);
        assert!(m(&[]));
        assert!(m(&[("q", "paid")]));
        assert!(m(&[("q", "ORDER"), ("in", "key")]));
        assert!(!m(&[("q", "order"), ("in", "value")]));
        assert!(m(&[("q", "abc-1"), ("in", "headers")]));
        assert!(m(&[("q", "trace"), ("in", "headers")]));
        assert!(m(&[("path", "status"), ("eq", "PAID")]));
        assert!(m(&[("path", "$.total"), ("eq", "499")]));
        assert!(!m(&[("path", "total"), ("eq", "500")]));
        assert!(m(&[("path", "items.0.sku"), ("eq", "A1")]));
        assert!(m(&[("path", "items.0.sku")]));
        assert!(!m(&[("path", "missing")]));
        assert!(m(&[("until", "1001")]));
        assert!(!m(&[("until", "1000")]));
        assert!(Filter::from_query(&q(&[("in", "nope")])).is_err());
        assert!(!Filter::from_query(&q(&[])).unwrap().active());
    }

    #[tokio::test]
    async fn scan_latest_keeps_newest_matches() {
        let o = ScanOpts::from_query(&q(&[("limit", "2"), ("q", "hit")])).unwrap();
        assert!(o.newest_first);
        let log: Vec<Record> = (0..10)
            .map(|i| rec(i, "k", if i % 3 == 0 { "hit" } else { "miss" }))
            .collect();
        let start = o.latest_start(0, 10, 1);
        let v = scan(
            "t",
            vec![(0, start, 10)],
            &o,
            &Masker::default(),
            |_, at| {
                let v: Vec<Record> = log
                    .iter()
                    .filter(|r| r.offset >= at)
                    .take(4)
                    .cloned()
                    .collect();
                Box::pin(async move { Ok(v) })
            },
        )
        .await
        .unwrap();
        let offs: Vec<i64> = v["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["offset"].as_i64().unwrap())
            .collect();
        assert_eq!(offs, vec![9, 6]);
        assert_eq!(v["scanned"], 10);
        assert_eq!(v["next"]["0"], 10);
        // Oldest first stops after `limit` matches.
        let o = ScanOpts::from_query(&q(&[("limit", "2"), ("q", "hit"), ("from", "earliest")]))
            .unwrap();
        let v = scan("t", vec![(0, 0, 10)], &o, &Masker::default(), |_, at| {
            let v: Vec<Record> = log
                .iter()
                .filter(|r| r.offset >= at)
                .take(4)
                .cloned()
                .collect();
            Box::pin(async move { Ok(v) })
        })
        .await
        .unwrap();
        let offs: Vec<i64> = v["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["offset"].as_i64().unwrap())
            .collect();
        assert_eq!(offs, vec![0, 3]);
        assert_eq!(v["next"]["0"], 4);
    }

    #[tokio::test]
    async fn scan_latest_reads_every_partition() {
        // Unfiltered: the newest page comes from all partitions, not the first one only.
        let o = ScanOpts::from_query(&q(&[("limit", "2")])).unwrap();
        let log: Vec<Record> = (0..10).map(|i| rec(i, "k", "v")).collect();
        let starts = (0..3).map(|p| (p, o.latest_start(0, 10, 3), 10)).collect();
        let v = scan("t", starts, &o, &Masker::default(), |p, at| {
            let v: Vec<Record> = log
                .iter()
                .filter(|r| r.offset >= at)
                .map(|r| Record {
                    timestamp: r.offset * 10 + p as i64,
                    ..r.clone()
                })
                .collect();
            Box::pin(async move { Ok(v) })
        })
        .await
        .unwrap();
        let got: Vec<(i64, i64)> = v["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["partition"].as_i64().unwrap(),
                    r["offset"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(got, vec![(2, 9), (1, 9)]);
        assert_eq!(v["scanned"], 6);
        assert_eq!(v["stopped"], Value::Null);
    }

    #[test]
    fn render_cuts() {
        assert_eq!(render(b"hi", 10), json!({"text": "hi", "size": 2}));
        assert_eq!(render(&[0xff, 0, 1], 10), json!({"b64": "/wAB", "size": 3}));
        assert_eq!(
            render(b"hello world", 5),
            json!({"text": "hello", "size": 11, "cut": true})
        );
    }
    #[test]
    fn murmur2_matches_kafka() {
        // Vectors from Kafka's UtilsTest.testMurmur2.
        for (k, h) in [
            ("21", -973932308),
            ("foobar", -790332482),
            ("a-little-bit-long-string", -985981536),
            ("abc", 479470107),
        ] {
            assert_eq!(murmur2(k.as_bytes()), h, "{k}");
        }
    }
}
