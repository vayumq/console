// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Moving partitions between brokers: moves in progress, planning (a read), applying a reviewed
//! plan, cancelling, and the speed limit.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use crate::kafka::moves::{Limit, parse_moves, parse_plan};
use crate::kafka::plan::{self, How, Move, No, World};
use crate::web::{ApiError, App, Ctx, bad};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;

fn conflict(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::CONFLICT, msg.into())
}

pub async fn moves(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    Ok(Json(cx.kafka.moves().await?))
}

/// What a plan does to each broker: copies and first choices as leader, before and after.
fn effect(w: &World, moves: &[Move]) -> Vec<Value> {
    let mut n: BTreeMap<i32, [i64; 5]> = w.nodes.iter().map(|x| (x.id, [0; 5])).collect();
    let mut count = |replicas: &[i32], side: usize, by: i64| {
        for (i, b) in replicas.iter().enumerate() {
            let e = n.entry(*b).or_default();
            e[side] += by;
            e[side + 2] += if i == 0 { by } else { 0 };
        }
    };
    for x in &w.parts {
        count(&x.replicas, 0, 1);
        count(&x.replicas, 1, 1);
    }
    for m in moves {
        count(&m.from, 1, -1);
        count(&m.to, 1, 1);
    }
    for m in moves {
        let bytes = size(w, m).unwrap_or(0);
        for b in m.adding() {
            n.entry(b).or_default()[4] += bytes;
        }
    }
    n.into_iter()
        .map(|(id, e)| {
            let rack = w
                .nodes
                .iter()
                .find(|x| x.id == id)
                .and_then(|x| x.rack.as_ref());
            json!({"id": id, "rack": rack, "replicas": [e[0], e[1]], "incoming": e[4],
                   // Redpanda balances leaders itself, whatever the order of the copies.
                   "leaders": (!w.redpanda).then_some([e[2], e[3]])})
        })
        .collect()
}

fn size(w: &World, m: &Move) -> Option<i64> {
    let i = w
        .parts
        .binary_search_by(|x| (&x.topic, x.p).cmp(&(&m.topic, m.p)));
    w.parts[i.ok()?].bytes
}

/// `{mode: spread|only|empty|copies, brokers?, broker?, copies?, select: [{topic, partitions?}]}`:
/// what would move. Changes nothing.
pub async fn make_plan(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let (select, how) = parse_plan(&v).map_err(bad)?;
    let w = Arc::new(cx.kafka.world().await?);
    let moves = {
        let (w, how) = (w.clone(), how.clone());
        // Large clusters take a while: not on a thread that serves requests.
        tokio::task::spawn_blocking(move || plan::plan(&w, &select, &how))
            .await
            .map_err(|e| anyhow::anyhow!("the planner failed: {e}"))?
            .map_err(bad)?
    };
    let copies = match how {
        How::Copies(n) => Some(n),
        _ => None,
    };
    if let Some(n) = copies {
        enough_copies(&cx, &moves, n).await?;
    }
    let by_cluster = w.redpanda && copies.is_some();
    let new_copies = |m: &Move| match (by_cluster, copies) {
        (true, Some(n)) => n.saturating_sub(m.from.len()),
        _ => m.adding().count(),
    };
    let to_copy = |m: &Move| match new_copies(m) {
        0 => Some(0),
        n => size(&w, m).map(|b| b * n as i64),
    };
    let topics: BTreeSet<&str> = moves.iter().map(|m| m.topic.as_str()).collect();
    let short: BTreeSet<&str> = w
        .parts
        .iter()
        .filter(|x| x.isr.len() < x.replicas.len())
        .map(|x| x.topic.as_str())
        .filter(|t| topics.contains(t))
        .collect();
    let rows: Vec<Value> = moves
        .iter()
        .map(|m| {
            json!({"topic": m.topic, "partition": m.p, "from": m.from,
                   "to": (!m.to.is_empty()).then_some(&m.to), "copy": to_copy(m)})
        })
        .collect();
    Ok(Json(json!({
        "moves": rows,
        "copies": by_cluster.then_some(copies).flatten(),
        "copying": moves.iter().filter(|m| new_copies(m) > 0).count(),
        // One unknown size makes the total unknown.
        "copy": moves.iter().map(to_copy).sum::<Option<i64>>(),
        "under_replicated": short,
        "brokers": if by_cluster { vec![] } else { effect(&w, &moves) },
    })))
}

/// Fewer copies than min.insync.replicas would stop producers that wait for all copies.
async fn enough_copies(cx: &Ctx, moves: &[Move], n: usize) -> Result<(), ApiError> {
    let losing = moves.iter().filter(|m| m.from.len() > n);
    let topics: BTreeSet<&str> = losing.map(|m| m.topic.as_str()).collect();
    let topics: Vec<&str> = topics.into_iter().collect();
    match cx.kafka.min_insync_above(&topics, n).await?.first() {
        None => Ok(()),
        Some((t, min)) => Err(bad(format!(
            "{t} needs {min} copies in sync for every write (min.insync.replicas), so with {n} its producers using acks=all would fail. Lower that setting first."
        ))),
    }
}

/// `{moves: [{topic, partition, from, to}], copies?, limit?}`: do what `make_plan` answered, if the
/// cluster is still as it was. `limit` is bytes/s per broker.
pub async fn apply(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let moves = parse_moves(&v["moves"]).ok_or_else(|| bad("send the moves of a plan"))?;
    let copies = match &v["copies"] {
        Value::Null => None,
        n => Some(
            n.as_u64()
                .ok_or_else(|| bad("copies must be a whole number"))? as usize,
        ),
    };
    let limit = match &v["limit"] {
        Value::Null => None,
        n => Some(
            n.as_u64()
                .filter(|n| (100_000..=100_000_000_000).contains(n))
                .ok_or_else(|| bad("The speed limit must be between 0.1 and 100,000 MB/s."))?,
        ),
    };
    let topics: BTreeSet<&str> = moves.iter().map(|m| m.topic.as_str()).collect();
    if limit.is_some() {
        cx.write("cluster.throttle", "set")?;
    }
    for t in &topics {
        cx.write("cluster.reassign", t)?;
    }
    let w = cx.kafka.world().await?;
    if copies.is_some() && !w.redpanda {
        return Err(bad(
            "copies is only for clusters that place copies themselves",
        ));
    }
    plan::check(&w, &moves, copies).map_err(|e| match e {
        No::Bad(m) => bad(m),
        No::Stale(m) => conflict(m),
    })?;
    // The same check as at planning time, for topics that lose copies.
    if let Some(n) = copies {
        enough_copies(&cx, &moves, n).await?;
    }
    for n in 1..moves.iter().map(|m| m.from.len()).max().unwrap_or(0) {
        let fewer = |m: &&Move| m.to.len() == n && m.to.len() < m.from.len();
        let shrinking: Vec<Move> = moves.iter().filter(fewer).cloned().collect();
        enough_copies(&cx, &shrinking, n).await?;
    }

    if let Some(n) = copies {
        // Redpanda: one setting per topic, and it places the copies.
        let mut failed: BTreeMap<&str, String> = BTreeMap::new();
        for t in &topics {
            let set = json!({"set": {"replication.factor": n.to_string()}});
            if let Err(e) = cx.kafka.alter_configs(2, t, &set).await {
                failed.insert(t, format!("{e:#}"));
            }
        }
        let errors = moves.iter().map(|m| failed.get(m.topic.as_str()).cloned());
        return Ok(Json(results(&moves, errors)));
    }

    let mut limited = None;
    if let Some(rate) = limit.filter(|_| moves.iter().any(|m| m.adding().next().is_some())) {
        if w.redpanda {
            return Err(bad(
                "Redpanda does not take a speed limit over the Kafka protocol.",
            ));
        }
        if !cx.kafka.limits().await?.is_empty() {
            return Err(conflict(
                "A speed limit is already set on this cluster, and this would overwrite it. Remove it first, or start without a limit. Nothing was moved.",
            ));
        }
        let set = cx.kafka.set_limits(&w, &moves, rate).await;
        limited = Some(set.map_err(|e| {
            anyhow::anyhow!("The speed limit could not be set, so nothing was moved: {e:#}")
        })?);
    }
    let send: Vec<_> = moves
        .iter()
        .map(|m| (m.topic.clone(), m.p, Some(m.to.clone())))
        .collect();
    let errors = cx.kafka.submit(&send).await;
    if let Some(limits) = limited {
        let parts = send.into_iter().map(|(t, p, _)| (t, p)).collect();
        cx.kafka.clear_when_done(limits, parts);
    }
    Ok(Json(results(&moves, errors.into_iter())))
}

fn results(moves: &[Move], errors: impl Iterator<Item = Option<String>>) -> Value {
    let rows: Vec<Value> = moves
        .iter()
        .zip(errors)
        .map(|(m, e)| json!({"topic": m.topic, "partition": m.p, "error": e}))
        .collect();
    let failed = rows.iter().filter(|r| !r["error"].is_null()).count();
    json!({"started": rows.len() - failed, "failed": failed, "results": rows})
}

/// `{moves: [{topic, partition}]}`: stop these moves; the partitions stay where they were.
pub async fn cancel(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let moves = parse_moves(&v["moves"])
        .filter(|m| !m.is_empty() && m.len() <= plan::MAX_MOVES)
        .ok_or_else(|| bad("send the moves to cancel"))?;
    for t in moves
        .iter()
        .map(|m| m.topic.as_str())
        .collect::<BTreeSet<_>>()
    {
        cx.write("cluster.reassign", t)?;
    }
    let send: Vec<_> = moves.iter().map(|m| (m.topic.clone(), m.p, None)).collect();
    let errors = cx.kafka.submit(&send).await;
    Ok(Json(results(&moves, errors.into_iter())))
}

/// The speed limit set on the cluster now, by this console or anyone else.
pub async fn limit(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    if cx.kafka.is_redpanda().await? {
        return Ok(Json(json!({"supported": false, "set": [], "ours": false})));
    }
    let set = cx.kafka.limits().await?;
    Ok(Json(
        json!({"supported": true, "set": set, "ours": cx.kafka.limiting()}),
    ))
}

/// `{set: [...]}` as `limit` answered: remove these where they still have that value.
pub async fn remove_limit(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let set: Vec<Limit> =
        serde_json::from_value(v["set"].clone()).map_err(|_| bad("send the limits to remove"))?;
    cx.write("cluster.throttle", "remove")?;
    // Only throttle settings that are really set match, whatever was sent.
    let left = cx.kafka.clear_limits(&set).await?;
    Ok(Json(json!({ "left": left })))
}
