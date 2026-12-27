// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Kafka Connect: connectors, their tasks, configs and offsets (docs/DESIGN.md §3 for who may do
//! what). Typed operations only: nothing here passes a path or a query through to the worker.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde_json::{Map, Value, json};

use crate::connect::{Worker, check_name, passwords, path};
use crate::connect_secrets::{
    Conf, Defs, MASK, has_reference, literals, resolve, scrub, show, show_all,
};
use crate::web::{ApiError, App, Ctx, bad};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;

/// Longest trace sent to the browser.
const MAX_TRACE: usize = 64 << 10;

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/clusters/{c}/connect", get(list))
        .route("/clusters/{c}/connect/{k}/plugins", get(plugins))
        .route("/clusters/{c}/connect/{k}/validate", post(validate))
        .route("/clusters/{c}/connect/{k}/connectors", post(create))
        .route(
            "/clusters/{c}/connect/{k}/connectors/{n}",
            get(connector).delete(delete),
        )
        .route(
            "/clusters/{c}/connect/{k}/connectors/{n}/config",
            put(update),
        )
        .route(
            "/clusters/{c}/connect/{k}/connectors/{n}/state",
            post(set_state),
        )
        .route(
            "/clusters/{c}/connect/{k}/connectors/{n}/offsets",
            get(offsets).patch(alter_offsets).delete(reset_offsets),
        )
}

// ---------------------------------------------------------------------------
// Who may do what

fn worker<'a>(cx: &'a Ctx, id: &str) -> Result<&'a Worker, ApiError> {
    cx.t.connect.iter().find(|w| w.cfg.id == id).ok_or_else(|| {
        ApiError(
            StatusCode::NOT_FOUND,
            format!("this cluster has no Kafka Connect {id}: add it with --connect URL or a [[cluster.connect]] entry in the config file"),
        )
    })
}

/// The worker cannot tell the console's users apart, so changes also need its own `writes = true`.
fn open(cx: &Ctx, w: &Worker) -> Result<(), ApiError> {
    if cx.t.cfg.writes && !w.cfg.writes {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            format!(
                "changes are off for Kafka Connect {0}: set writes = true in its [[cluster.connect]] entry",
                w.cfg.name
            ),
        ));
    }
    Ok(())
}

/// Before every change: allowed here, allowed for this person, and in the audit log.
fn change(cx: &Ctx, w: &Worker, action: &str, name: &str) -> Result<(), ApiError> {
    check_name(name)?;
    open(cx, w)?;
    cx.write(action, &format!("{}/{name}", w.cfg.id))
}

// ---------------------------------------------------------------------------
// Reading

fn conf(v: &Value) -> Conf {
    v.as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
        .collect()
}

fn trace(v: &Value, secrets: &[String]) -> Value {
    let Some(t) = v["trace"].as_str().filter(|t| !t.is_empty()) else {
        return Value::Null;
    };
    // Cut after hiding: half a secret at the cut would not be recognised.
    let mut t = scrub(t, secrets);
    if t.len() > MAX_TRACE {
        t.truncate(t.floor_char_boundary(MAX_TRACE));
        t.push_str("\n(cut here: the rest is in the worker's log)");
    }
    json!(t)
}

/// A connector's status with secrets taken out of the traces.
fn status(s: &Value, secrets: &[String]) -> Value {
    let tasks: Vec<Value> = s["tasks"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|t| json!({"id": t["id"], "state": t["state"], "worker": t["worker_id"], "trace": trace(t, secrets)}))
        .collect();
    json!({"kind": s["type"], "state": s["connector"]["state"], "worker": s["connector"]["worker_id"],
           "trace": trace(&s["connector"], secrets), "tasks": tasks})
}

/// The topics a connector has used: from the worker, or for a sink from its config.
async fn topics(w: &Worker, name: &str, c: &Conf) -> Vec<String> {
    if let Some(t) = c.get("topics") {
        return t
            .split(',')
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
    }
    // Off on some workers (topic.tracking.enable): then there is nothing to show.
    let Ok(v) = w.call(Method::GET, &path(name, "/topics"), None, &[]).await else {
        return vec![];
    };
    let mut t: Vec<String> = v[name]["topics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t.as_str().map(str::to_string))
        .collect();
    t.sort();
    t
}

/// One Connect cluster's connectors.
async fn connectors(w: &Worker) -> Result<Vec<Value>, ApiError> {
    let all = w.get("/connectors?expand=status&expand=info").await?;
    let mut out = vec![];
    for (name, v) in all.as_object().into_iter().flatten() {
        let c = conf(&v["info"]["config"]);
        // Asking for the plugin's password keys is only needed when there is a trace to clean.
        let failed = v["status"].to_string().contains("\"trace\"");
        let secrets = if failed {
            literals(&c, &w.defs(&c).await)
        } else {
            vec![]
        };
        let mut s = status(&v["status"], &secrets);
        let tasks = s["tasks"].take();
        let tasks = tasks.as_array().map_or(&[][..], Vec::as_slice);
        let count = |st: &str| tasks.iter().filter(|t| t["state"] == st).count();
        let error = std::iter::once(&s["trace"])
            .chain(tasks.iter().map(|t| &t["trace"]))
            .find_map(Value::as_str)
            .and_then(|t| t.lines().next())
            .map(str::to_string);
        out.push(json!({
            "name": name, "kind": v["info"]["type"], "class": c.get("connector.class"),
            "state": s["state"], "worker": s["worker"], "tasks": tasks.len(),
            "running": count("RUNNING"), "failed": count("FAILED"), "error": error,
            // ponytail: one call per source connector, in turn; a worker answers from memory.
            "topics": topics(w, name, &c).await, "topics_regex": c.get("topics.regex"),
        }));
    }
    Ok(out)
}

/// Every Connect cluster of this Kafka cluster. One that fails has `error` and hides nobody else.
async fn list(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut set = tokio::task::JoinSet::new();
    for i in 0..cx.t.connect.len() {
        let t = cx.t.clone();
        set.spawn(async move {
            let w = &t.connect[i];
            let mut v = json!({"id": w.cfg.id, "name": w.cfg.name, "url": w.cfg.url, "writes": w.cfg.writes, "connectors": []});
            match connectors(w).await {
                Ok(l) => v["connectors"] = json!(l),
                Err(e) => v["error"] = json!(e.1),
            }
            (i, v)
        });
    }
    let mut out = set.join_all().await;
    out.sort_by_key(|(i, _)| *i);
    Ok(Json(
        json!({"connect": out.into_iter().map(|(_, v)| v).collect::<Vec<_>>()}),
    ))
}

async fn plugins(State(app): St, headers: HeaderMap, Path((c, k)): Path<(String, String)>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let v = w.get("/connector-plugins").await?;
    let list: Vec<&Value> = v
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| matches!(p["type"].as_str(), Some("source" | "sink")))
        .collect();
    Ok(Json(
        json!({"name": w.cfg.name, "writes": w.cfg.writes, "plugins": list}),
    ))
}

/// The stored config, with what is needed to hide its secrets.
async fn stored(w: &Worker, name: &str) -> Result<(Conf, Defs), ApiError> {
    check_name(name)?;
    let c = conf(&w.get(&path(name, "/config")).await?);
    let d = w.defs(&c).await;
    Ok((c, d))
}

async fn connector(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let (c, d) = stored(w, &n).await?;
    let p = path(&n, "/status");
    let (st, topics) = tokio::join!(w.get(&p), topics(w, &n, &c));
    let mut v = status(&st?, &literals(&c, &d));
    let shown = show_all(&c, &d);
    v["hidden"] = json!(hidden(&c, &shown));
    v["config"] = json!(shown);
    v["class"] = json!(c.get("connector.class"));
    v["plugin_known"] = json!(matches!(d, Defs::Passwords(_)));
    v["topics"] = json!(topics);
    v["topics_regex"] = json!(c.get("topics.regex"));
    v["name"] = json!(n);
    v["connect"] = json!(w.cfg.name);
    v["writes"] = json!(w.cfg.writes);
    Ok(Json(v))
}

fn hidden<'a>(c: &'a Conf, shown: &Conf) -> Vec<&'a String> {
    c.iter()
        .filter(|(k, v)| shown.get(*k) != Some(v))
        .map(|(k, _)| k)
        .collect()
}

// ---------------------------------------------------------------------------
// Checking and saving a config

/// `{"config": {...}}` from the browser. Connect takes strings; JSON mode may send numbers.
fn sent(v: &Value) -> Result<Conf, ApiError> {
    let o = v["config"]
        .as_object()
        .ok_or_else(|| bad("send {\"config\": {\"key\": \"value\"}}"))?;
    let mut out = Conf::new();
    for (k, v) in o {
        if k.trim() != k || k.is_empty() {
            return Err(bad(format!("{k:?} is not a setting name")));
        }
        let v = match v {
            Value::String(s) => s.clone(),
            Value::Number(_) | Value::Bool(_) => v.to_string(),
            Value::Null => continue,
            _ => {
                return Err(bad(format!(
                    "{k} must be text, a number, true or false. Put lists in one text, separated by commas"
                )));
            }
        };
        out.insert(k.clone(), v);
    }
    Ok(out)
}

/// What a save would change, as shown to the browser. A typed secret always counts as changed:
/// saying "same as before" would let someone guess the stored one.
fn changes(sent: &Conf, stored: &Conf, before: &Defs, after: &Defs) -> Vec<Value> {
    let mut keys: Vec<&String> = stored.keys().chain(sent.keys()).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .filter_map(|k| {
            let old = stored.get(k).map(|v| show(k, v, before));
            let new = sent.get(k);
            if old.as_ref() == new {
                return None;
            }
            // Hidden by either set of plugins stays hidden.
            let new = new.map(|v| match show(k, v, after) {
                s if s == *v => show(k, v, before),
                s => s,
            });
            Some(json!({"key": k, "old": old, "new": new}))
        })
        .collect()
}

/// The worker's validation as form fields: definitions and errors, never the values.
fn fields(v: &Value, c: &Conf, secrets: &[String]) -> Vec<Value> {
    v["configs"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|x| {
            let (d, x) = (&x["definition"], &x["value"]);
            let name = d["name"].as_str().or(x["name"].as_str()).unwrap_or("");
            let password = d["type"] == "PASSWORD";
            let errors: Vec<String> = x["errors"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|e| match c.get(name) {
                    // The worker resolves the reference first, so its error can quote the secret.
                    Some(v) if has_reference(v) => "The worker does not accept the value behind this reference".into(),
                    _ => scrub(e, secrets),
                })
                .collect();
            let mut recommended: Vec<&str> = x["recommended_values"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            recommended.dedup();
            json!({"name": name, "type": d["type"], "required": d["required"], "importance": d["importance"],
                   "group": d["group"], "order": d["order_in_group"], "label": d["display_name"],
                   "doc": d["documentation"], "default": if password { &Value::Null } else { &d["default_value"] },
                   "recommended": recommended, "errors": errors, "visible": x["visible"] != false})
        })
        .collect()
}

/// `{"config", "name"?}`: the worker's check of a config, and with the name of an existing
/// connector what saving would change. Changes nothing, but the worker connects to whatever the
/// config names, so it needs the same permission as creating.
async fn validate(
    State(app): St,
    headers: HeaderMap,
    Path((c, k)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    open(&cx, w)?;
    if !cx.t.cfg.writes {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "this console is read-only, so connectors cannot be checked or changed".into(),
        ));
    }
    let sent = sent(&v)?;
    let edit = v["name"].as_str();
    cx.may(if edit.is_some() {
        "connect.update"
    } else {
        "connect.create"
    })?;
    let after = w.defs(&sent).await;
    let (old, before) = match edit {
        Some(n) => stored(w, n).await?,
        None => (Conf::new(), after.clone()),
    };
    let full = resolve(&sent, &old, &before, &after).map_err(bad)?;
    let secrets = literals(&full, &after);
    let r = w.validate(&full, &secrets).await?;
    // The full config can bring in plugins the short question did not name.
    let after = match (after, passwords(&r)) {
        (Defs::Passwords(mut a), Defs::Passwords(b)) => {
            a.extend(b);
            Defs::Passwords(a)
        }
        (Defs::Unknown, b) => b,
        (a, _) => a,
    };
    Ok(Json(json!({
        "errors": r["error_count"], "groups": r["groups"], "fields": fields(&r, &full, &secrets),
        "changes": edit.map(|_| changes(&sent, &old, &before, &after)),
    })))
}

/// The worker checks again when it saves; its message lists the settings it refuses.
async fn save(
    w: &Worker,
    m: Method,
    p: &str,
    body: &Value,
    c: &Conf,
    d: &Defs,
) -> Result<(), ApiError> {
    match w.call(m, p, Some(body), &literals(c, d)).await {
        Ok(_) => Ok(()),
        // As in `fields`: the message may quote what a reference points to.
        Err(e) if e.0 == StatusCode::BAD_REQUEST && c.values().any(|v| has_reference(v)) => Err(
            bad("the worker refused this config. Check it to see which setting is wrong"),
        ),
        Err(e) => Err(e),
    }
}

async fn create(
    State(app): St,
    headers: HeaderMap,
    Path((c, k)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let sent = sent(&v)?;
    let name = sent.get("name").cloned().unwrap_or_default();
    change(&cx, w, "connect.create", &name)?;
    let d = w.defs(&sent).await;
    let full = resolve(&sent, &Conf::new(), &d, &d).map_err(bad)?;
    let body = json!({"name": name, "config": full});
    save(w, Method::POST, "/connectors", &body, &full, &d).await?;
    // The workers learn of it from a topic; until then its page would say "not found".
    for _ in 0..20 {
        if w.call(Method::GET, &path(&name, "/status"), None, &[])
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(Json(json!({"name": name})))
}

/// `{"config", "from"}`: `from` is the config the browser started with, as it was shown.
async fn update(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let mut sent = sent(&v)?;
    if sent.entry("name".into()).or_insert(n.clone()) != &n {
        return Err(bad(
            "a connector cannot be renamed: create a new one instead",
        ));
    }
    change(&cx, w, "connect.update", &n)?;
    // Saving creates a connector that is not there; `stored` answers 404 first.
    let (old, before) = stored(w, &n).await?;
    if conf(&v["from"]) != show_all(&old, &before) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "someone changed this connector after you opened it. Reload the page and make your change again".into(),
        ));
    }
    let after = w.defs(&sent).await;
    let full = resolve(&sent, &old, &before, &after).map_err(bad)?;
    save(
        w,
        Method::PUT,
        &path(&n, "/config"),
        &json!(full),
        &full,
        &after,
    )
    .await?;
    Ok(Json(json!({"name": n})))
}

// ---------------------------------------------------------------------------
// Running

/// `{"do": "pause" | "resume" | "stop" | "restart"}`; restart with `"what": "connector" |
/// "failed" | "all"`, or `"task": 0`.
fn step(n: &str, v: &Value) -> Option<(&'static str, Method, String)> {
    Some(match v["do"].as_str()? {
        "pause" => ("connect.pause", Method::PUT, path(n, "/pause")),
        "resume" => ("connect.resume", Method::PUT, path(n, "/resume")),
        "stop" => ("connect.stop", Method::PUT, path(n, "/stop")),
        "restart" => {
            let rest = match (v["what"].as_str(), v["task"].as_u64()) {
                (Some("connector"), None) => "/restart?includeTasks=false&onlyFailed=false".into(),
                (Some("failed"), None) => "/restart?includeTasks=true&onlyFailed=true".into(),
                (Some("all"), None) => "/restart?includeTasks=true&onlyFailed=false".into(),
                (None, Some(t)) => format!("/tasks/{t}/restart"),
                _ => return None,
            };
            ("connect.restart", Method::POST, path(n, &rest))
        }
        _ => return None,
    })
}

async fn set_state(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let (action, m, p) = step(&n, &v).ok_or_else(|| {
        bad("send {\"do\": \"pause\", \"resume\", \"stop\" or \"restart\"}; a restart needs \"what\": \"connector\", \"failed\" or \"all\", or \"task\": number")
    })?;
    let what = v["task"]
        .as_u64()
        .map(|t| format!(" task {t}"))
        .unwrap_or_default();
    check_name(&n)?;
    change(&cx, w, action, &format!("{n}{what}"))?;
    w.call(m, &p, None, &[]).await?;
    Ok(Json(json!({"ok": true})))
}

async fn delete(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    change(&cx, w, "connect.delete", &n)?;
    w.call(Method::DELETE, &path(&n, ""), None, &[]).await?;
    Ok(Json(json!({"ok": true})))
}

// ---------------------------------------------------------------------------
// Offsets

/// Secrets hidden in every text, at any depth (a source partition may be a connection URL).
fn clean(v: &Value, secrets: &[String]) -> Value {
    match v {
        Value::String(s) => json!(scrub(s, secrets)),
        Value::Array(a) => a.iter().map(|v| clean(v, secrets)).collect(),
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| {
                    let v = match v.as_str() {
                        Some(s) => json!(scrub(
                            &show(k, s, &Defs::Passwords(Default::default())),
                            secrets
                        )),
                        None => clean(v, secrets),
                    };
                    (scrub(k, secrets), v)
                })
                .collect::<Map<_, _>>(),
        ),
        v => v.clone(),
    }
}

async fn offsets(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let (c, d) = stored(w, &n).await?;
    let v = w.get(&path(&n, "/offsets")).await?;
    Ok(Json(
        json!({"offsets": clean(&v["offsets"], &literals(&c, &d))}),
    ))
}

/// `{"offsets": [{"partition": {...}, "offset": {...} or null}]}`: null forgets that partition.
fn new_offsets(v: &Value) -> Result<Value, ApiError> {
    let l = v["offsets"].as_array().filter(|l| !l.is_empty());
    let ok = |l: &Vec<Value>| {
        l.iter().all(|o| {
            o["partition"].is_object()
                && o.get("offset")
                    .is_some_and(|o| o.is_object() || o.is_null())
        })
    };
    let Some(l) = l.filter(|l| ok(l)) else {
        return Err(bad(
            "send {\"offsets\": [{\"partition\": {...}, \"offset\": {...}}]}; a null offset starts that partition again",
        ));
    };
    let l: Vec<Value> = l
        .iter()
        .map(|o| json!({"partition": o["partition"], "offset": o["offset"]}))
        .collect();
    let out = json!({"offsets": l});
    if out.to_string().contains(MASK) {
        return Err(bad(format!(
            "this offset has hidden text ({MASK}) in it, so it cannot be changed here"
        )));
    }
    Ok(out)
}

/// The worker refuses unless the connector is stopped; asked first for a clearer answer.
async fn needs_stopped(w: &Worker, n: &str) -> Result<(), ApiError> {
    let s = w.get(&path(n, "/status")).await?;
    if s["connector"]["state"] == "STOPPED" {
        return Ok(());
    }
    Err(ApiError(
        StatusCode::CONFLICT,
        "stop the connector first: offsets can only be changed while it is stopped".into(),
    ))
}

async fn alter_offsets(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    let body = new_offsets(&v)?;
    change(&cx, w, "connect.offsets", &n)?;
    needs_stopped(w, &n).await?;
    let r = w
        .call(Method::PATCH, &path(&n, "/offsets"), Some(&body), &[])
        .await?;
    Ok(Json(json!({"message": r["message"]})))
}

async fn reset_offsets(
    State(app): St,
    headers: HeaderMap,
    Path((c, k, n)): Path<(String, String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let w = worker(&cx, &k)?;
    change(&cx, w, "connect.offsets", &n)?;
    needs_stopped(w, &n).await?;
    let r = w
        .call(Method::DELETE, &path(&n, "/offsets"), None, &[])
        .await?;
    Ok(Json(json!({"message": r["message"]})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn known(p: &[&str]) -> Defs {
        Defs::Passwords(p.iter().map(|s| s.to_string()).collect::<HashSet<_>>())
    }

    #[test]
    fn steps_are_a_fixed_list() {
        let s = |v: Value| step("a b", &v).map(|(a, m, p)| format!("{a} {m} {p}"));
        assert_eq!(
            s(json!({"do": "stop"})).unwrap(),
            "connect.stop PUT /connectors/a%20b/stop"
        );
        assert_eq!(
            s(json!({"do": "restart", "what": "failed"})).unwrap(),
            "connect.restart POST /connectors/a%20b/restart?includeTasks=true&onlyFailed=true"
        );
        assert_eq!(
            s(json!({"do": "restart", "task": 1})).unwrap(),
            "connect.restart POST /connectors/a%20b/tasks/1/restart"
        );
        for v in [
            json!({}),
            json!({"do": "delete"}),
            json!({"do": "restart"}),
            json!({"do": "restart", "task": "0/../../x"}),
            json!({"do": "restart", "task": -1}),
            json!({"do": "restart", "what": "all", "task": 1}),
        ] {
            assert!(s(v.clone()).is_none(), "{v}");
        }
    }

    #[test]
    fn config_from_the_browser() {
        let c = sent(&json!({"config": {"a": "x", "n": 3, "b": true, "z": null}})).unwrap();
        assert_eq!(json!(c), json!({"a": "x", "n": "3", "b": "true"}));
        for v in [
            json!({}),
            json!({"config": []}),
            json!({"config": {"a": {}}}),
            json!({"config": {" a": "x"}}),
        ] {
            assert!(sent(&v).is_err(), "{v}");
        }
    }

    #[test]
    fn the_diff_has_no_secret_and_is_no_oracle() {
        let c = |v: Value| conf(&v);
        let d = known(&["license"]);
        let old = c(
            json!({"license": "L-old", "database.password": "hunter2", "host": "a", "gone": "1"}),
        );
        let mut new = show_all(&old, &d);
        assert!(changes(&new, &old, &d, &d).is_empty());
        new.insert("database.password".into(), "hunter2".into()); // a right guess
        new.insert("host".into(), "b".into());
        new.insert("license".into(), "L-new".into());
        new.insert("x.token".into(), "tok1".into());
        new.remove("gone");
        // The new plugin does not call license a password.
        let ch = json!(changes(&new, &old, &d, &known(&[])));
        assert_eq!(
            ch,
            json!([
                {"key": "database.password", "old": MASK, "new": MASK},
                {"key": "gone", "old": "1", "new": null},
                {"key": "host", "old": "a", "new": "b"},
                {"key": "license", "old": MASK, "new": MASK},
                {"key": "x.token", "old": null, "new": MASK},
            ])
        );
    }

    #[test]
    fn fields_never_carry_values() {
        let v = json!({"configs": [
            {"definition": {"name": "db.password", "type": "PASSWORD", "default_value": "dflt"},
             "value": {"name": "db.password", "value": "hunter2", "errors": ["hunter2 is too short"], "recommended_values": []}},
            {"definition": {"name": "tasks.max", "type": "INT"},
             "value": {"name": "tasks.max", "value": "resolved", "errors": ["Invalid value resolved for tasks.max"], "recommended_values": ["1", "1"]}},
            {"definition": null, "value": {"name": "odd", "errors": ["unknown"]}}]});
        let c = conf(&json!({"db.password": "hunter2", "tasks.max": "${file:/a:b}"}));
        let f = json!(fields(&v, &c, &literals(&c, &passwords(&v))));
        for gone in ["hunter2", "resolved", "dflt"] {
            assert!(!f.to_string().contains(gone), "{gone}");
        }
        assert_eq!(f[0]["errors"][0], format!("{MASK} is too short"));
        assert_eq!(f[1]["recommended"], json!(["1"]));
        assert_eq!(f[2]["name"], "odd");
    }

    #[test]
    fn status_traces_are_clean_and_short() {
        let s = json!({"type": "sink", "connector": {"state": "RUNNING", "worker_id": "w"},
            "tasks": [{"id": 0, "state": "FAILED", "worker_id": "w", "trace": format!("bad hunter2{}", "é".repeat(MAX_TRACE))}]});
        let v = status(&s, &["hunter2".into()]);
        let t = v["tasks"][0]["trace"].as_str().unwrap();
        assert!(t.starts_with(&format!("bad {MASK}")) && t.len() < MAX_TRACE + 100);
        assert_eq!(v["trace"], Value::Null);
    }

    #[test]
    fn offsets_are_checked() {
        let good = json!({"offsets": [{"partition": {"t": 1}, "offset": null, "extra": 1}]});
        assert_eq!(
            new_offsets(&good).unwrap(),
            json!({"offsets": [{"partition": {"t": 1}, "offset": null}]})
        );
        for v in [
            json!({}),
            json!({"offsets": []}),
            json!({"offsets": [{"partition": {"t": 1}}]}),
            json!({"offsets": [{"partition": "x", "offset": {}}]}),
            json!({"offsets": [{"partition": {"url": MASK}, "offset": {}}]}),
        ] {
            assert!(new_offsets(&v).is_err(), "{v}");
        }
        let c = clean(
            &json!([{"partition": {"url": "x://u:hunter2@h", "password": "p1", "n": 1}, "offset": {"k": ["abc99"]}}]),
            &["abc99".into()],
        );
        assert_eq!(
            c,
            json!([{"partition": {"url": "x://u:••••@h", "password": MASK, "n": 1}, "offset": {"k": [MASK]}}])
        );
    }
}
