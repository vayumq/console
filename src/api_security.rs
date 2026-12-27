// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Security: ACLs, SCRAM users, client quotas. The broker's own ACLs decide whether
//! the session's user may list or change them.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use crate::kafka::access::{MAX_RULES, QuotaChange, Rule};
use crate::kafka::ops;
use crate::web::{ApiError, App, bad};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;

/// Every access rule. `me` is the principal this session acts as on the cluster (null: no login).
pub async fn acls(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut v = cx.kafka.acls().await?;
    v["me"] = json!(cx.creds.as_ref().map(|(u, _)| format!("User:{u}")));
    Ok(Json(v))
}

/// One rule, or `{"rules": [...]}`.
fn rules(v: &Value) -> Result<Vec<Rule>, ApiError> {
    let list = match v["rules"].as_array() {
        Some(l) => l.as_slice(),
        None => std::slice::from_ref(v),
    };
    if list.is_empty() || list.len() > MAX_RULES {
        return Err(bad(format!("send 1 to {MAX_RULES} rules")));
    }
    list.iter()
        .map(|r| Rule::parse(r).map_err(|e| bad(e.to_string())))
        .collect()
}

/// `{resource_type, name, pattern, principal, host, operation, permission}`, or many of them as
/// `{"rules": [...]}`. All are checked first; the answer has one result per rule.
pub async fn create_acls(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let rules = rules(&v)?;
    for (i, r) in rules.iter().enumerate() {
        r.check_new()
            .map_err(|e| bad(format!("rule {}: {e}. Nothing was created.", i + 1)))?;
    }
    for r in &rules {
        cx.write("acl.create", &r.describe())?;
    }
    Ok(Json(cx.kafka.create_acls(&rules).await?))
}

/// Deletes exactly the rules sent (no wildcards), in the same two shapes.
pub async fn delete_acls(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let rules = rules(&v)?;
    for r in &rules {
        cx.write("acl.delete", &r.describe())?;
    }
    Ok(Json(cx.kafka.delete_acls(&rules).await?))
}

pub async fn users(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    Ok(Json(cx.kafka.users().await?))
}

/// `{name, mechanism, password}`: create the user or change their password.
pub async fn upsert_user(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ops::scram_upsert_request(&v).map_err(|e| bad(e.to_string()))?;
    cx.write("user.upsert", v["name"].as_str().unwrap_or(""))?;
    Ok(Json(cx.kafka.upsert_user(&v).await?))
}

/// `?mechanism=SCRAM-SHA-256` deletes one credential; without it, all of the user's.
pub async fn delete_user(
    State(app): St,
    headers: HeaderMap,
    Path((c, u)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("user.delete", &u)?;
    match cx
        .kafka
        .delete_user(&u, q.get("mechanism").map(String::as_str))
        .await
    {
        Err(e) if e.to_string().starts_with("no SCRAM user") => {
            Err(ApiError(StatusCode::NOT_FOUND, e.to_string()))
        }
        r => Ok(Json(r?)),
    }
}

pub async fn quotas(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    Ok(Json(cx.kafka.quotas().await?))
}

/// `{entity, set, remove}` (see `QuotaChange`). The broker checks it first, so a change it would
/// refuse changes nothing.
pub async fn alter_quota(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let q = QuotaChange::parse(&v).map_err(|e| bad(e.to_string()))?;
    cx.write(q.action(), &q.describe())?;
    if let Err(e) = cx.kafka.check_quota(&q).await? {
        let status = if e.contains("AUTHORIZATION_FAILED") {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::BAD_REQUEST
        };
        return Err(ApiError(
            status,
            format!("the broker refused this quota, nothing changed: {e}"),
        ));
    }
    Ok(Json(cx.kafka.alter_quota(&q).await?))
}

/// The kinds of quota this broker accepts, for the form.
pub async fn quota_options(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.may("quota.set")?;
    Ok(Json(cx.kafka.quota_options().await?))
}
