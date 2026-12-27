// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The JSON API the single-page app calls (docs/DESIGN.md §2). Every cluster route runs as the
//! session's login for that cluster (web.rs `Ctx`); changes check `Ctx::write` first.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;

use crate::web::{ApiError, App, Ctx, bad, basic};
use crate::{api_connect, api_groups, api_moves, api_schedule, api_schemas, api_security, scan};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;
type Q = Query<HashMap<String, String>>;

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/session", get(session))
        .route("/clusters/{c}/login", post(login))
        .route("/clusters/{c}/logout", post(logout))
        .route("/clusters/{c}/overview", get(overview))
        .route("/clusters/{c}/live", get(live))
        .route("/clusters/{c}/brokers", get(brokers))
        .route("/clusters/{c}/brokers/{id}", get(broker))
        .route("/clusters/{c}/brokers/{id}/maintenance", post(maintenance))
        .route("/clusters/{c}/topics", get(topics).post(create_topic))
        .route("/clusters/{c}/topics/{t}", get(topic).delete(delete_topic))
        .route(
            "/clusters/{c}/topics/{t}/configs",
            axum::routing::patch(alter_topic_configs),
        )
        .route("/clusters/{c}/topics/{t}/partitions", post(add_partitions))
        .route(
            "/clusters/{c}/topics/{t}/delete-records",
            post(delete_records),
        )
        .route("/clusters/{c}/topics/{t}/reassign", post(reassign))
        .route("/clusters/{c}/topics/{t}/consumers", get(topic_consumers))
        .route("/clusters/{c}/topics/{t}/acls", get(topic_acls))
        .route("/clusters/{c}/topics/{t}/messages", get(messages))
        .route("/clusters/{c}/topics/{t}/tail", get(tail))
        .route("/clusters/{c}/topics/{t}/produce", post(produce))
        .route("/clusters/{c}/schemas/{id}/messages", get(schema_messages))
        .route("/clusters/{c}/groups", get(groups))
        .route(
            "/clusters/{c}/groups/{g}",
            get(api_groups::group).delete(api_groups::delete_group),
        )
        .route("/clusters/{c}/groups/{g}/reset", post(api_groups::reset))
        .route(
            "/clusters/{c}/groups/{g}/offsets/delete",
            post(api_groups::delete_offsets),
        )
        .route(
            "/clusters/{c}/registry/{*rest}",
            axum::routing::any(api_schemas::registry),
        )
        .route(
            "/clusters/{c}/acls",
            get(api_security::acls).post(api_security::create_acls),
        )
        .route("/clusters/{c}/acls/delete", post(api_security::delete_acls))
        .route(
            "/clusters/{c}/users",
            get(api_security::users).post(api_security::upsert_user),
        )
        .route(
            "/clusters/{c}/users/{u}",
            axum::routing::delete(api_security::delete_user),
        )
        .route("/clusters/{c}/schemas", get(api_schemas::subjects))
        .route(
            "/clusters/{c}/quotas",
            get(api_security::quotas).post(api_security::alter_quota),
        )
        .route(
            "/clusters/{c}/quotas/options",
            get(api_security::quota_options),
        )
        .route("/clusters/{c}/schedule", get(api_schedule::schedule))
        .route("/clusters/{c}/moves", get(api_moves::moves))
        .route("/clusters/{c}/moves/plan", post(api_moves::make_plan))
        .route("/clusters/{c}/moves/apply", post(api_moves::apply))
        .route("/clusters/{c}/moves/cancel", post(api_moves::cancel))
        .route("/clusters/{c}/moves/limit", get(api_moves::limit))
        .route(
            "/clusters/{c}/moves/limit/remove",
            post(api_moves::remove_limit),
        )
        .merge(api_connect::routes())
}

fn ok(v: Value) -> Res {
    Ok(Json(v))
}

// ---------------------------------------------------------------------------
// Session

async fn session(State(app): St, headers: HeaderMap) -> Res {
    let clusters: Vec<Value> = app
        .targets
        .iter()
        .map(|t| {
            let c = &t.cfg;
            let login = if c.login() { app.login_of(&headers, &c.id) } else { None };
            let user = if c.login() { login.as_ref().map(|l| l.name().to_string()) } else { c.username.clone() };
            let person = login.as_ref().and_then(|l| l.person.as_ref());
            // What the buttons show. `Ctx::write` decides.
            let may = |action| c.writes && person.is_none_or(|p| p.may(action).is_ok());
            json!({"id": c.id, "name": c.name, "bootstrap": c.bootstrap, "login": c.login(), "user": user,
                   "role": person.map(|p| p.role()), "sasl": c.sasl, "tls": c.tls,
                   "only": person.map_or(vec![], |p| p.only()), "writes": may("topic.create"), "manages": may("acl.create"),
                   "registry": c.registry.is_some(), "connect": !c.connect.is_empty(), "admin": !c.admin.is_empty()})
        })
        .collect();
    ok(
        json!({"version": env!("CARGO_PKG_VERSION"), "enterprise": app.enterprise, "clusters": clusters}),
    )
}

async fn login(
    State(app): St,
    ci: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Result<Response, ApiError> {
    let (Some(u), Some(p)) = (
        v["username"].as_str().filter(|s| !s.is_empty()),
        v["password"].as_str(),
    ) else {
        return Err(bad("send {\"username\": ..., \"password\": ...}"));
    };
    let cookie = app.login(&headers, ci.0.ip(), &c, u, p).await?;
    let mut r = Json(json!({"user": u})).into_response();
    if let Some(c) = cookie {
        r.headers_mut().insert(
            header::SET_COOKIE,
            c.parse().expect("invariant: cookie is ASCII"),
        );
    }
    Ok(r)
}

async fn logout(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    app.logout(&headers, &c);
    ok(json!({"user": null}))
}

// ---------------------------------------------------------------------------
// VayuMQ admin ports

/// GET `path` from every admin port of the cluster, as the session's user. One result per node.
pub(crate) async fn admin_all(cx: &Ctx, path: &str) -> Vec<Result<Value, String>> {
    let calls = cx.t.cfg.admin.iter().map(|base| {
        let url = format!("{}{path}", base.trim_end_matches('/'));
        let mut rq = cx.t.http.get(&url);
        if let Some((u, p)) = &cx.creds {
            rq = rq.header(header::AUTHORIZATION, basic(u, p));
        }
        async move {
            let r = rq.send().await.map_err(|e| format!("{url}: {e}"))?;
            let status = r.status();
            let v: Value = r.json().await.map_err(|e| format!("{url}: {e}"))?;
            if !status.is_success() {
                return Err(format!(
                    "{url}: {}",
                    v["error"].as_str().unwrap_or(status.as_str())
                ));
            }
            Ok(v)
        }
    });
    futures_join(calls).await
}

async fn futures_join<F: std::future::Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
    let handles: Vec<_> = fs.collect();
    let mut out = Vec::with_capacity(handles.len());
    // ponytail: sequential awaits of already-built futures; admin ports answer from memory.
    for f in handles {
        out.push(f.await);
    }
    out
}

// ---------------------------------------------------------------------------
// Cluster

async fn overview(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut v = cx.kafka.overview().await?;
    v["name"] = json!(cx.t.cfg.name);
    v["bootstrap"] = json!(cx.t.cfg.bootstrap);
    if !cx.t.cfg.admin.is_empty() {
        let nodes = admin_all(&cx, "/v1/overview").await;
        v["nodes"] = nodes
            .iter()
            .map(|n| n.clone().unwrap_or_else(|e| json!({"error": e})))
            .collect();
        if let Some(n) = nodes.iter().flatten().next() {
            v["version"] = n["version"].clone();
            v["fsync_before_ack"] = n["fsync_before_ack"].clone();
            v["ack_before_fsync_topics"] = n["ack_before_fsync_topics"].clone();
        }
    }
    ok(v)
}

/// Sum the newest-aligned samples of several nodes (VayuMQ /v1/live) into one series.
fn merge_live(nodes: &[Vec<Value>]) -> Vec<Value> {
    let len = nodes.iter().map(Vec::len).max().unwrap_or(0);
    (0..len)
        .map(|i| {
            let mut s = json!({"in": [0.0, 0.0], "out": [0.0, 0.0], "p50": null, "p99": null, "conns": 0, "topics": {}, "t": 0});
            for n in nodes {
                let Some(x) = (n.len() + i).checked_sub(len).and_then(|j| n.get(j)) else { continue };
                for k in ["in", "out"] {
                    for j in 0..2 {
                        s[k][j] = json!(s[k][j].as_f64().unwrap_or(0.0) + x[k][j].as_f64().unwrap_or(0.0));
                    }
                }
                for k in ["p50", "p99"] {
                    if let Some(f) = x[k].as_f64()
                        && s[k].as_f64().is_none_or(|g| f > g)
                    {
                        s[k] = json!(f);
                    }
                }
                s["conns"] = json!(s["conns"].as_i64().unwrap_or(0) + x["conns"].as_i64().unwrap_or(0));
                s["t"] = json!(s["t"].as_i64().unwrap_or(0).max(x["t"].as_i64().unwrap_or(0)));
                for (t, r) in x["topics"].as_object().into_iter().flatten() {
                    let cur = s["topics"].get(t).cloned().unwrap_or(json!([0.0, 0.0, 0.0, 0.0]));
                    let sum: Vec<f64> = (0..4).map(|j| cur[j].as_f64().unwrap_or(0.0) + r[j].as_f64().unwrap_or(0.0)).collect();
                    s["topics"][t] = json!(sum);
                }
            }
            s
        })
        .collect()
}

fn sse_response(rx: mpsc::Receiver<Bytes>) -> Response {
    let body =
        Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok::<_, Infallible>));
    (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        body,
    )
        .into_response()
}

/// Live traffic as Server-Sent Events: `event: history` first, then one sample per message.
/// VayuMQ with admin ports: the brokers' own counters every second. Otherwise: the change in
/// end offsets and committed offsets every 3 s (kafka::Cluster::watch).
async fn live(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
) -> Result<Response, ApiError> {
    let cx = app.ctx(&headers, &c)?;
    let (tx, rx) = mpsc::channel::<Bytes>(8);
    let ev = |name: Option<&str>, v: &Value| {
        Bytes::from(match name {
            Some(n) => format!("retry: 2000\nevent: {n}\ndata: {v}\n\n"),
            None => format!("data: {v}\n\n"),
        })
    };
    if cx.t.cfg.admin.is_empty() {
        let (history, mut w) = cx.kafka.watch();
        tokio::spawn(async move {
            if tx
                .send(ev(Some("history"), &Value::Array(history)))
                .await
                .is_err()
            {
                return;
            }
            w.mark_unchanged();
            while w.changed().await.is_ok() {
                let s: Value = serde_json::from_str(&w.borrow_and_update()).unwrap_or_default();
                if tx.send(ev(None, &s)).await.is_err() {
                    return;
                }
            }
        });
    } else {
        tokio::spawn(async move {
            let hist: Vec<Vec<Value>> = admin_all(&cx, "/v1/live")
                .await
                .into_iter()
                .map(|r| {
                    r.ok()
                        .and_then(|v| v["history"].as_array().cloned())
                        .unwrap_or_default()
                })
                .collect();
            if tx
                .send(ev(Some("history"), &Value::Array(merge_live(&hist))))
                .await
                .is_err()
            {
                return;
            }
            let mut last = 0;
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            while !tx.is_closed() {
                tick.tick().await;
                let now: Vec<Vec<Value>> = admin_all(&cx, "/v1/live?history=false")
                    .await
                    .into_iter()
                    .map(|r| {
                        r.ok()
                            .map(|v| vec![v["latest"].clone()])
                            .filter(|v| !v[0].is_null())
                            .unwrap_or_default()
                    })
                    .collect();
                let Some(s) = merge_live(&now).pop() else {
                    continue;
                };
                let t = s["t"].as_i64().unwrap_or(0);
                if t != last {
                    last = t;
                    if tx.send(ev(None, &s)).await.is_err() {
                        return;
                    }
                }
            }
        });
    }
    Ok(sse_response(rx))
}

async fn brokers(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut v = cx.kafka.brokers().await?;
    v["apis"] = json!(cx.kafka.api_names());
    ok(v)
}

async fn broker(State(app): St, headers: HeaderMap, Path((c, id)): Path<(String, i32)>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ok(cx.kafka.broker_configs(id).await?)
}

// ---------------------------------------------------------------------------
// Topics

async fn topics(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ok(cx.kafka.topics().await?)
}

async fn topic(State(app): St, headers: HeaderMap, Path((c, t)): Path<(String, String)>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    match cx.kafka.topic(&t).await? {
        Some(v) => ok(v),
        None => Err(ApiError(StatusCode::NOT_FOUND, format!("no topic {t}"))),
    }
}

async fn create_topic(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.create", v["name"].as_str().unwrap_or(""))?;
    ok(cx.kafka.create_topic(&v).await?)
}

async fn delete_topic(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.delete", &t)?;
    ok(cx.kafka.delete_topic(&t).await?)
}

/// `{on}`: take a broker out of work for a restart, or give it work again.
async fn maintenance(
    State(app): St,
    headers: HeaderMap,
    Path((c, id)): Path<(String, i32)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let Some(on) = v["on"].as_bool() else {
        return Err(bad("send {\"on\": true or false}"));
    };
    cx.write("broker.maintenance", &format!("broker {id}"))?;
    ok(cx.kafka.set_maintenance(id, on).await?)
}

async fn alter_topic_configs(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.configs", &t)?;
    crate::kafka::ops::alter_configs_request(2, &t, &v).map_err(|e| bad(format!("{e:#}")))?;
    ok(cx.kafka.alter_configs(2, &t, &v).await?)
}

async fn add_partitions(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.partitions", &t)?;
    ok(cx
        .kafka
        .add_partitions(&t, v["count"].as_i64().unwrap_or(0))
        .await?)
}

async fn delete_records(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.delete_records", &t)?;
    ok(cx.kafka.delete_records(&t, &v).await?)
}

/// Move one partition's replicas: {"partition": 0, "replicas": [1, 2, 3]}, or null replicas to cancel.
async fn reassign(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("cluster.reassign", &t)?;
    ok(cx.kafka.reassign(&t, &v).await?)
}

async fn topic_acls(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ok(cx.kafka.topic_acls(&t).await?)
}

/// Groups with committed offsets on this topic, with their lag on it.
async fn topic_consumers(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let all = cx.kafka.groups().await?;
    let mut out = vec![];
    for g in all["groups"].as_array().into_iter().flatten().filter(|g| {
        g["topics"]
            .as_array()
            .is_some_and(|ts| ts.iter().any(|x| x == &json!(t)))
    }) {
        let Some(d) = cx.kafka.group(g["group"].as_str().unwrap_or("")).await? else {
            continue;
        };
        let offsets: Vec<&Value> = d["offsets"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|o| o["topic"] == json!(t))
            .collect();
        let lag: i64 = offsets.iter().map(|o| o["lag"].as_i64().unwrap_or(0)).sum();
        out.push(json!({"group": d["group"], "state": d["state"], "members": d["members"].as_array().map_or(0, Vec::len), "lag": lag, "offsets": offsets}));
    }
    ok(json!({"groups": out}))
}

async fn messages(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Query(q): Q,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut v = scan::messages(&cx.kafka, &t, &q, &app.masker(&cx))
        .await
        .map_err(|e| bad(format!("{e:#}")))?;
    if let Some(recs) = v["records"].as_array_mut() {
        crate::registry::decode_records(&app, &cx, &t, recs).await;
    }
    ok(v)
}

async fn tail(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Query(q): Q,
) -> Result<Response, ApiError> {
    let cx = app.ctx(&headers, &c)?;
    let (tx, rx) = mpsc::channel::<Bytes>(8);
    let mask = app.masker(&cx);
    let (a, c2, t2) = (app.clone(), cx.clone(), t.clone());
    let post = move |mut batch: Vec<Value>| -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<Value>> + Send>> {
        let (a, c2, t2) = (a.clone(), c2.clone(), t2.clone());
        Box::pin(async move {
            crate::registry::decode_records(&a, &c2, &t2, &mut batch).await;
            batch
        })
    };
    tokio::spawn(async move {
        if let Err(e) = scan::tail_topic(cx.kafka.clone(), t, q, mask, &tx, &post).await {
            let _ = tx
                .send(Bytes::from(format!(
                    "event: problem\ndata: {}\n\n",
                    json!({"error": format!("{e:#}")})
                )))
                .await;
        }
    });
    Ok(sse_response(rx))
}

async fn produce(
    State(app): St,
    headers: HeaderMap,
    Path((c, t)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("topic.produce", &t)?;
    let mut encoded = [None, None];
    for (i, part) in ["key", "value"].into_iter().enumerate() {
        let how = &v[format!("{part}_schema")];
        if how.is_null() {
            continue;
        }
        let text = v[part].as_str().unwrap_or_default();
        let b = crate::registry::encode(&app, &cx, how, text)
            .await
            .map_err(|e| bad(format!("Not sent, the {part} could not be encoded. {e}")))?;
        encoded[i] = Some(b);
    }
    ok(scan::produce(&cx.kafka, &t, &v, encoded)
        .await
        .map_err(|e| bad(format!("{e:#}")))?)
}

/// The Protobuf messages of a registered schema: `{"messages": ["shop.Order", ...]}`.
async fn schema_messages(
    State(app): St,
    headers: HeaderMap,
    Path((c, id)): Path<(String, i64)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let m = crate::registry::message_names(&app, &cx, id)
        .await
        .map_err(bad)?;
    ok(json!({"messages": m}))
}

// ---------------------------------------------------------------------------
// Groups

async fn groups(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ok(cx.kafka.groups().await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_samples_add_up() {
        let a = vec![
            json!({"t": 1, "in": [10, 100], "out": [1, 2], "p50": 1.0, "p99": 3.0, "conns": 2, "topics": {"x": [1, 2, 3, 4]}}),
        ];
        let b = vec![
            json!({"t": 0, "in": [5, 5], "out": [0, 0], "conns": 1}),
            json!({"t": 2, "in": [1, 1], "out": [0, 0], "p99": 5.0, "conns": 1, "topics": {"x": [1, 1, 1, 1]}}),
        ];
        let m = merge_live(&[a, b]);
        assert_eq!(m.len(), 2);
        assert_eq!(m[1]["in"], json!([11.0, 101.0]));
        assert_eq!(m[1]["p99"], json!(5.0));
        assert_eq!(m[1]["conns"], json!(3));
        assert_eq!(m[1]["topics"]["x"], json!([2.0, 3.0, 4.0, 5.0]));
        assert_eq!(m[0]["in"], json!([5.0, 5.0]));
    }
}
