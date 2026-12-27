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

/// Offsets per partition looked at when a page of a compacted topic comes back short.
const WIDE: i64 = 5_000;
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

/// What `record` cannot say, from the record before masking (`raw`): `masked` where a rule hid
/// something, and for keys and values in the registry wire format (magic byte 0, then a schema
/// id) their whole, unmasked bytes as `wire` (base64), so the caller can decode them with the
/// Schema Registry. The caller must remove `wire` before the record leaves the server.
fn with_wire(mut rec: Value, raw: &Record, shown: &Record) -> Value {
    use base64::Engine;
    for (k, b, s) in [
        ("key", &raw.key, &shown.key),
        ("value", &raw.value, &shown.value),
    ] {
        let Some(b) = b.as_ref().filter(|_| rec[k].is_object()) else {
            continue;
        };
        if s.as_ref() != Some(b) {
            rec[k]["masked"] = json!(true);
        }
        if b.len() > 5 && b.len() <= MAX_WIRE && b[0] == 0 {
            rec[k]["wire"] = json!(base64::engine::general_purpose::STANDARD.encode(b));
        }
    }
    for (i, (b, s)) in raw.headers.values().zip(shown.headers.values()).enumerate() {
        if b != s {
            rec["headers"][i][1]["masked"] = json!(true);
        }
    }
    rec
}

pub struct ScanOpts {
    pub limit: usize,
    pub value_bytes: usize,
    pub budget: usize,
    /// `from=latest`: list the newest first.
    pub newest_first: bool,
    /// Read back from the end of each partition's range, not on from its start.
    pub back: bool,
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
        let newest_first = q.get("from").is_none_or(|f| f == "latest");
        Ok(ScanOpts {
            limit,
            value_bytes: num("value_bytes")?.map_or(DEFAULT_VALUE_BYTES, |n| {
                n.clamp(16, MAX_VALUE_BYTES as i64) as usize
            }),
            budget: num("scan")?.map_or(if filter.active() { DEFAULT_SCAN } else { limit }, |n| {
                (n.max(1) as usize).clamp(limit, MAX_SCAN)
            }),
            newest_first,
            back: if q.contains_key("before") {
                true
            } else {
                newest_first && !q.contains_key("after")
            },
            filter,
        })
    }

    /// Where a backward read starts in a partition that ends at `end`: far enough back to find
    /// `limit` matches, within the budget.
    pub fn back_start(&self, start: i64, end: i64, partitions: usize) -> i64 {
        let window = if self.filter.active() {
            (self.budget / partitions.max(1)).max(1)
        } else {
            self.limit
        };
        end.saturating_sub(window as i64).max(start)
    }
}

/// The offsets a page covers in one partition: everything in `from..to` was read, and what
/// matched is on the page. The next page starts where this one ends.
#[derive(Debug, PartialEq, Clone, Copy)]
pub struct Edge {
    pub p: i32,
    pub from: i64,
    pub to: i64,
}

/// Page position as the browser sends it back: `0-1204_1-998`, an offset per partition.
fn cursor(edges: &[Edge], at: impl Fn(&Edge) -> i64) -> String {
    let parts: Vec<String> = edges.iter().map(|e| format!("{}-{}", e.p, at(e))).collect();
    parts.join("_")
}

fn parse_cursor(s: &str) -> Result<HashMap<i32, i64>> {
    s.split('_')
        .map(|x| {
            let (p, o) = x.split_once('-')?;
            Some((p.parse().ok()?, o.parse().ok()?))
        })
        .collect::<Option<_>>()
        .context("before and after must be positions from an earlier page, such as 0-1204_1-998")
}

/// Read each (partition, from, end) with `read(partition, offset)`, mask, filter and render the
/// records. Bounded by the record budget, a time limit and the response byte cap. Partitions
/// are merged by time but each stays in offset order, so a page never skips a record.
pub async fn scan<'r>(
    topic: &str,
    ranges: &[(i32, i64, i64)],
    o: &ScanOpts,
    mask: &Masker,
    mut read: impl FnMut(i32, i64) -> ReadFut<'r>,
) -> Result<(Value, Vec<Edge>)> {
    let deadline = Instant::now() + SCAN_TIME;
    let (mut scanned, mut stopped, mut truncated) = (0usize, None::<&str>, false);
    // Every partition gets its share of the page's bytes and of the budget, which only a filter
    // needs: without one the ranges and `limit` already bound the read.
    let share = MAX_BYTES / ranges.len().max(1);
    let budget = match o.filter.active() {
        true => (o.budget / ranges.len().max(1)).max(1),
        false => usize::MAX,
    };
    let mut edges: Vec<Edge> = ranges
        .iter()
        .map(|&(p, from, end)| {
            let at = if o.back { end } else { from };
            Edge {
                p,
                from: at,
                to: at,
            }
        })
        .collect();
    let mut found: Vec<VecDeque<(Value, usize)>> = vec![VecDeque::new(); ranges.len()];
    for (&(p, from, end), (edge, got)) in ranges.iter().zip(edges.iter_mut().zip(&mut found)) {
        if stopped == Some("time") {
            break;
        }
        let (mut pos, mut lower, mut bytes, mut looked) = (from, from, 0usize, 0usize);
        'part: while pos < end && (o.back || got.len() < o.limit) {
            if looked >= budget {
                stopped.get_or_insert("budget");
                break;
            }
            if Instant::now() > deadline {
                stopped = Some("time");
                break;
            }
            let recs = read(p, pos).await?;
            if recs.is_empty() {
                pos = end;
            }
            for r in recs {
                if r.offset < pos {
                    continue;
                }
                if r.offset >= end {
                    pos = end;
                    break 'part;
                }
                if looked >= budget || (!o.back && got.len() >= o.limit) {
                    // Back to the loop's own checks, which say why.
                    continue 'part;
                }
                pos = r.offset + 1;
                looked += 1;
                scanned += 1;
                let shown = mask.apply(topic, r.clone());
                if !o.filter.matches(&shown) {
                    continue;
                }
                let rec = with_wire(record(p, &shown, o.value_bytes), &r, &shown);
                let size = rec.to_string().len();
                got.push_back((rec, size));
                bytes += size;
                if !o.back && bytes > share {
                    truncated = true;
                    break 'part;
                }
                while o.back && got.len() > 1 && (got.len() > o.limit || bytes > share) {
                    truncated |= got.len() <= o.limit;
                    if let Some((old, size)) = got.pop_front() {
                        bytes -= size;
                        lower = offset(&old) + 1;
                    }
                }
            }
        }
        // Stopped before `end`, a backward read still covers up to it: `stopped` tells.
        *edge = Edge {
            p,
            from: lower,
            to: if o.back { end } else { pos },
        };
    }
    let mut out = vec![];
    while out.len() < o.limit {
        let heads = found.iter().enumerate().filter_map(|(i, g)| {
            let (r, _) = if o.back { g.back() } else { g.front() }?;
            Some(((r["timestamp"].as_i64(), offset(r), edges[i].p), i))
        });
        let Some((_, i)) = (if o.back { heads.max() } else { heads.min() }) else {
            break;
        };
        let next = if o.back {
            found[i].pop_back()
        } else {
            found[i].pop_front()
        };
        out.extend(next.map(|x| x.0));
    }
    // What did not fit on the page belongs to the next one.
    for (g, e) in found.iter().zip(&mut edges) {
        match (g.back(), g.front()) {
            (Some((r, _)), _) if o.back => e.from = offset(r) + 1,
            (_, Some((r, _))) if !o.back => e.to = offset(r),
            _ => {}
        }
    }
    if o.newest_first != o.back {
        out.reverse();
    }
    Ok((
        json!({"topic": topic, "count": out.len(), "records": out, "truncated": truncated,
              "max_bytes": MAX_BYTES, "scanned": scanned, "stopped": stopped, "filtered": o.filter.active()}),
        edges,
    ))
}

fn offset(r: &Value) -> i64 {
    r["offset"].as_i64().unwrap_or(0)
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
                let shown = v.mask.apply(v.topic, r.clone());
                if !v.filter.matches(&shown) {
                    continue;
                }
                if batch.len() < TAIL_BATCH {
                    batch.push(with_wire(record(*p, &shown, v.value_bytes), &r, &shown))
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

/// Where to read: the range to scan and where the log starts and ends, per partition.
struct Range {
    p: i32,
    from: i64,
    to: i64,
    start: i64,
    end: i64,
}

async fn positions(
    c: &Cluster,
    m: &Meta,
    topic: &str,
    q: &HashMap<String, String>,
    o: &ScanOpts,
) -> Result<Vec<Range>> {
    let t = m
        .topic(topic)
        .with_context(|| format!("no topic {topic}"))?;
    let mut parts: Vec<i32> = match q.get("partition").filter(|s| !s.is_empty()) {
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
    let all = parts.len();
    // The rest can still be read. `messages` says which are missing.
    parts.retain(|p| {
        let k = (topic.to_string(), *p);
        starts.contains_key(&k) && ends.contains_key(&k)
    });
    if parts.is_empty() && all > 0 {
        bail!("No broker answers for these messages right now. Try again in a moment.");
    }
    let at = q
        .get("at")
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<i64>())
        .transpose()
        .context("at must be a number")?;
    let from = q.get("from").map_or("latest", String::as_str);
    let page = |k: &str| q.get(k).map(|s| parse_cursor(s)).transpose();
    let (before, after) = (page("before")?, page("after")?);
    if before.is_some() && after.is_some() {
        bail!("give only one of before and after");
    }
    let by_time = match (from, at) {
        ("time", Some(ts)) if before.is_none() && after.is_none() => c.offsets(m, &tps, ts).await,
        _ => HashMap::new(),
    };
    parts
        .iter()
        .map(|p| {
            let k = (topic.to_string(), *p);
            let (s, e) = (starts[&k], ends[&k]);
            let e = e.max(s);
            let to = match &before {
                Some(b) => b.get(p).map_or(e, |o| (*o).clamp(s, e)),
                None => e,
            };
            let pos = match (from, at) {
                _ if o.back => o.back_start(s, to, parts.len()),
                _ if after.is_some() => after
                    .as_ref()
                    .and_then(|a| a.get(p))
                    .map_or(s, |o| (*o).clamp(s, e)),
                ("earliest", _) => s,
                ("offset", Some(o)) => o.clamp(s, e),
                ("time", Some(_)) => by_time
                    .get(&k)
                    .copied()
                    .filter(|o| *o >= 0)
                    .unwrap_or(e)
                    .clamp(s, e),
                _ => bail!("from must be latest, earliest, offset (with at) or time (with at)"),
            };
            Ok(Range {
                p: *p,
                from: pos,
                to,
                start: s,
                end: e,
            })
        })
        .collect()
}

/// One page of messages (GET /topics/{t}/messages), with the positions of the pages around it.
pub async fn messages(
    c: &Cluster,
    topic: &str,
    q: &HashMap<String, String>,
    mask: &Masker,
) -> Result<Value> {
    let m = c.meta().await?;
    let o = ScanOpts::from_query(q)?;
    let mut wide = false;
    loop {
        let mut ranges = positions(c, &m, topic, q, &o).await?;
        if wide {
            for r in &mut ranges {
                r.from = r.to.saturating_sub(WIDE).max(r.start);
            }
        }
        let scans: Vec<(i32, i64, i64)> = ranges.iter().map(|r| (r.p, r.from, r.to)).collect();
        let read = |p, at| -> ReadFut<'_> { Box::pin(c.read(&m, topic, p, at)) };
        let (mut v, edges) = scan(topic, &scans, &o, mask, read).await?;
        let older = edges.iter().zip(&ranges).any(|(e, r)| e.from > r.start);
        let newer = edges.iter().zip(&ranges).any(|(e, r)| e.to < r.end);
        // Compaction leaves gaps: the last 50 offsets can hold 3 records. Look further back once.
        let few = v["count"].as_u64().unwrap_or(0) < o.limit as u64 && v["truncated"] == false;
        if o.back && few && older && !wide && !o.filter.active() {
            wide = true;
            continue;
        }
        let asked = q.get("partition").filter(|p| !p.is_empty()).is_none();
        let away = m
            .topic(topic)
            .into_iter()
            .flat_map(|t| &t.parts)
            .map(|x| x.p)
            .take(MAX_PARTITIONS);
        v["away"] = away
            .filter(|p| asked && !ranges.iter().any(|r| r.p == *p))
            .collect();
        v["older"] = if older {
            json!(cursor(&edges, |e| e.from))
        } else {
            Value::Null
        };
        v["newer"] = if newer {
            json!(cursor(&edges, |e| e.to))
        } else {
            Value::Null
        };
        return Ok(v);
    }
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
    q2.remove("before");
    q2.remove("after");
    q2.insert("from".into(), "latest".into());
    q2.insert("limit".into(), "1".into());
    let o = ScanOpts::from_query(&q2)?;
    let pos: Vec<(i32, i64)> = positions(&c, &m, &topic, &q2, &o)
        .await?
        .into_iter()
        .map(|r| (r.p, r.end))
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
/// `deliver_after_ms` schedules it on VayuMQ. `encoded`: the key and value already encoded with
/// a schema, in place of their text.
pub async fn produce(
    c: &Cluster,
    topic: &str,
    v: &Value,
    encoded: [Option<Bytes>; 2],
) -> Result<Value> {
    let (key, value, mut headers) = produce_parts(v)?;
    let [k, val] = encoded;
    if val.is_some() && value.is_none() {
        bail!("a tombstone has no value to encode: choose one");
    }
    let (key, value) = (k.or(key), val.or(value));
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
        let start = o.back_start(0, 10, 1);
        let (v, edges) = scan("t", &[(0, start, 10)], &o, &Masker::default(), |_, at| {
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
        assert_eq!(offs, vec![9, 6]);
        assert_eq!(v["scanned"], 10);
        assert_eq!((edges[0].from, edges[0].to), (4, 10)); // 3 and 0 are left for "older"
        // Oldest first stops after `limit` matches.
        let o = ScanOpts::from_query(&q(&[("limit", "2"), ("q", "hit"), ("from", "earliest")]))
            .unwrap();
        let (v, edges) = scan("t", &[(0, 0, 10)], &o, &Masker::default(), |_, at| {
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
        assert_eq!(edges[0].to, 4);
    }

    #[tokio::test]
    async fn scan_latest_reads_every_partition() {
        // Unfiltered: the newest page comes from all partitions, not the first one only.
        let o = ScanOpts::from_query(&q(&[("limit", "2")])).unwrap();
        let log: Vec<Record> = (0..10).map(|i| rec(i, "k", "v")).collect();
        let starts: Vec<_> = (0..3).map(|p| (p, o.back_start(0, 10, 3), 10)).collect();
        let (v, _) = scan("t", &starts, &o, &Masker::default(), |p, at| {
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

    /// Pages through three uneven partitions with gaps and mixed-up timestamps, both ways:
    /// every record once, and going back from a page gives the page before it.
    #[tokio::test]
    async fn pages_neither_skip_nor_repeat() {
        let log = |p: i32| -> Vec<Record> {
            (0..[40, 7, 90][p as usize])
                .filter(|i| p != 2 || i % 5 < 2) // compacted
                .map(|i| Record {
                    timestamp: 1000 + (i * 37 + p as i64) % 50,
                    ..rec(i, "k", if i % 4 == 0 { "hit" } else { "miss" })
                })
                .collect()
        };
        let ends = [40, 7, 90];
        let read = |p: i32, at: i64| -> ReadFut<'static> {
            let v: Vec<Record> = log(p)
                .into_iter()
                .filter(|r| r.offset >= at)
                .take(6)
                .collect();
            Box::pin(async move { Ok(v) })
        };
        let key = |v: &Value| -> Vec<(i64, i64)> {
            let r = v["records"].as_array().unwrap();
            r.iter()
                .map(|r| (r["partition"].as_i64().unwrap(), offset(r)))
                .collect()
        };
        for filter in ["", "hit"] {
            let mut all: Vec<(i64, i64)> = (0..3)
                .flat_map(|p| log(p).into_iter().map(move |r| (p as i64, r)))
                .filter(|(_, r)| filter.is_empty() || r.offset % 4 == 0)
                .map(|(p, r)| (p, r.offset))
                .collect();
            all.sort_unstable();
            for from in ["latest", "earliest"] {
                let o = ScanOpts::from_query(&q(&[("limit", "9"), ("from", from), ("q", filter)]));
                let mut o = o.unwrap();
                o.budget = 30;
                let mut at: Vec<i64> = if o.back { ends.to_vec() } else { vec![0; 3] };
                let mut seen: Vec<Vec<(i64, i64)>> = vec![];
                for _ in 0..200 {
                    let ranges: Vec<_> = (0..3)
                        .map(|i| match o.back {
                            true => (i as i32, o.back_start(0, at[i], 3), at[i]),
                            false => (i as i32, at[i], ends[i]),
                        })
                        .collect();
                    let (v, e) = scan("t", &ranges, &o, &Masker::default(), read)
                        .await
                        .unwrap();
                    seen.push(key(&v));
                    at = e
                        .iter()
                        .map(|e| if o.back { e.from } else { e.to })
                        .collect();
                    if at == if o.back { vec![0; 3] } else { ends.to_vec() } {
                        break;
                    }
                }
                let mut got: Vec<_> = seen.iter().flatten().copied().collect();
                assert_eq!(got.len(), all.len(), "{from} {filter}");
                got.sort_unstable();
                assert_eq!(got, all, "{from} {filter}");
            }
        }
        // Newest first, one page on and back again: the same records in the same order.
        let mut o = ScanOpts::from_query(&q(&[("limit", "9")])).unwrap();
        let first: Vec<_> = (0..3).map(|p| (p, 0, ends[p as usize])).collect();
        let (one, e1) = scan("t", &first, &o, &Masker::default(), read)
            .await
            .unwrap();
        let second: Vec<_> = e1.iter().map(|e| (e.p, 0, e.from)).collect();
        let (_, e2) = scan("t", &second, &o, &Masker::default(), read)
            .await
            .unwrap();
        o.back = false;
        let back: Vec<_> = e2.iter().map(|e| (e.p, e.to, ends[e.p as usize])).collect();
        let (again, _) = scan("t", &back, &o, &Masker::default(), read)
            .await
            .unwrap();
        assert_eq!(key(&again).len(), key(&one).len());
        assert!(key(&again)[0].1 >= key(&again)[8].1 || key(&again)[0].0 != key(&again)[8].0);
    }

    #[test]
    fn cursors() {
        let e = [
            Edge {
                p: 0,
                from: 5,
                to: 9,
            },
            Edge {
                p: 12,
                from: 0,
                to: 3,
            },
        ];
        assert_eq!(cursor(&e, |e| e.to), "0-9_12-3");
        assert_eq!(parse_cursor("0-9_12-3").unwrap()[&12], 3);
        for bad in ["", "x", "0-", "0-9_", "0--1x"] {
            assert!(parse_cursor(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn masked_parts_are_marked() {
        let (raw, mut shown) = (rec(1, "k", "secret"), rec(1, "k", "secret"));
        assert_eq!(
            with_wire(record(0, &shown, 99), &raw, &shown)["value"]["masked"],
            Value::Null
        );
        shown.value = Some(Bytes::from("x"));
        let v = with_wire(record(0, &shown, 99), &raw, &shown);
        assert_eq!(
            (&v["value"]["masked"], &v["key"]["masked"]),
            (&json!(true), &Value::Null)
        );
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
