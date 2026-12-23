// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Scheduled messages (VayuMQ): totals and next due time from each node's admin port
//! (`/v1/schedule`), and pending messages per target topic from a capped read of `vayu.schedule`
//! (the admin port counts per schedule partition only).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use serde_json::{Value, json};

use crate::api::admin_all;
use crate::kafka::now_ms;
use crate::web::{ApiError, App, Ctx};

const TOPIC: &str = "vayu.schedule";
/// Most records read from vayu.schedule per request, and the time allowed for it.
const SCAN_RECORDS: usize = 50_000;
const SCAN_TIME: Duration = Duration::from_secs(4);

pub async fn schedule(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(c): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let cx = app.ctx(&headers, &c)?;
    let nodes: Vec<Value> = if cx.t.cfg.admin.is_empty() {
        vec![]
    } else {
        admin_all(&cx, "/v1/schedule")
            .await
            .into_iter()
            .map(|r| r.unwrap_or_else(|e| json!({"error": e})))
            .collect()
    };
    let topics = by_topic(&cx).await?;
    Ok(Json(
        json!({"admin": !cx.t.cfg.admin.is_empty(), "nodes": nodes, "now": now_ms(), "scan": topics}),
    ))
}

/// Pending (due in the future) records per target topic. A record past its due time is
/// delivered or about to be, so it is not counted.
async fn by_topic(cx: &Ctx) -> Result<Value, ApiError> {
    let m = cx.kafka.meta().await?;
    let Some(t) = m.topic(TOPIC) else {
        return Ok(json!({"exists": false, "topics": []}));
    };
    let tps: Vec<(String, i32)> = t.parts.iter().map(|p| (TOPIC.to_string(), p.p)).collect();
    let (starts, ends) = (
        cx.kafka.offsets(&m, &tps, -2).await,
        cx.kafka.offsets(&m, &tps, -1).await,
    );
    let now = now_ms();
    let t0 = Instant::now();
    let mut per: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    let (mut read, mut complete) = (0usize, true);
    'parts: for (_, p) in &tps {
        let (Some(&start), Some(&end)) = (
            starts.get(&(TOPIC.into(), *p)),
            ends.get(&(TOPIC.into(), *p)),
        ) else {
            complete = false;
            continue;
        };
        let mut at = start;
        while at < end {
            if read >= SCAN_RECORDS || t0.elapsed() > SCAN_TIME {
                complete = false;
                break 'parts;
            }
            let recs = cx.kafka.read(&m, TOPIC, *p, at).await?;
            let Some(last) = recs.last() else { break };
            at = last.offset + 1;
            for r in recs.iter().filter(|r| !r.control) {
                read += 1;
                let h = |k: &str| {
                    r.headers
                        .get(k.as_bytes())
                        .and_then(|v| v.as_ref())
                        .map(|b| String::from_utf8_lossy(b).trim().to_string())
                };
                let due = match (h("vayu-deliver-at"), h("vayu-deliver-after")) {
                    (Some(a), _) => parse_time(&a),
                    (None, Some(d)) => d.parse::<i64>().ok().map(|d| r.timestamp + d),
                    _ => None,
                };
                let (Some(target), Some(due)) = (h("vayu-target"), due) else {
                    continue;
                };
                if due > now {
                    let e = per.entry(target).or_insert((0, i64::MAX));
                    e.0 += 1;
                    e.1 = e.1.min(due);
                }
            }
        }
    }
    let topics: Vec<Value> = per
        .into_iter()
        .map(|(t, (n, next))| json!({"topic": t, "pending": n, "next_due": next}))
        .collect();
    Ok(json!({"exists": true, "topics": topics, "read": read, "complete": complete}))
}

/// Epoch ms, or ISO-8601 like `2026-12-24T10:00:00Z`, `2026-12-24T15:30:00.250+05:30`.
fn parse_time(s: &str) -> Option<i64> {
    if let Ok(n) = s.parse::<i64>() {
        return Some(n);
    }
    let num = |a: usize, b: usize| s.get(a..b)?.parse::<i64>().ok();
    let (y, mo, d, h, mi, se) = (
        num(0, 4)?,
        num(5, 7)?,
        num(8, 10)?,
        num(11, 13)?,
        num(14, 16)?,
        num(17, 19)?,
    );
    let mut rest = &s[19..];
    let mut ms = 0;
    if let Some(f) = rest.strip_prefix('.') {
        let digits = f.find(|c: char| !c.is_ascii_digit()).unwrap_or(f.len());
        ms = format!("{:0<3}", &f[..digits.min(3)]).parse().ok()?;
        rest = &f[digits..];
    }
    let off = match rest {
        "Z" | "z" | "" => 0,
        o if o.len() == 6 => {
            let sign = if o.starts_with('-') { -1 } else { 1 };
            sign * (o[1..3].parse::<i64>().ok()? * 60 + o[4..6].parse::<i64>().ok()?)
        }
        _ => return None,
    };
    // Days from 1970-01-01 (Howard Hinnant's days_from_civil).
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let doy = (153 * (mo + if mo > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some(((days * 86_400 + h * 3600 + mi * 60 + se) - off * 60) * 1000 + ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn due_times() {
        assert_eq!(parse_time("1766570400000"), Some(1_766_570_400_000));
        assert_eq!(parse_time("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_time("2026-12-24T10:00:00.250Z"),
            Some(1_798_106_400_250)
        );
        assert_eq!(
            parse_time("2026-12-24T15:30:00+05:30"),
            Some(1_798_106_400_000)
        );
        assert_eq!(parse_time("2000-03-01T00:00:00Z"), Some(951_868_800_000));
        assert_eq!(parse_time("soon"), None);
    }
}
