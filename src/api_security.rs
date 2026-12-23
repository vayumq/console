// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Security: ACLs, SCRAM users, client quotas (read-only). The broker's own ACLs decide whether
//! the session's user may list or change them.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use crate::kafka::ops;
use crate::web::{ApiError, App, bad};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;

pub async fn acls(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let mut v = cx.kafka.security().await?;
    v.as_object_mut().map(|o| o.remove("users"));
    Ok(Json(v))
}

/// One binding: `{resource_type, name, pattern, principal, host, operation, permission}`.
pub async fn create_acl(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let a = ops::acl_spec(&v).map_err(|e| bad(e.to_string()))?;
    cx.write("acl.create", &a.principal)?;
    Ok(Json(cx.kafka.create_acl(&v).await?))
}

/// Deletes exactly the binding sent (no wildcards).
pub async fn delete_acl(
    State(app): St,
    headers: HeaderMap,
    Path(c): Path<String>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let a = ops::acl_spec(&v).map_err(|e| bad(e.to_string()))?;
    cx.write("acl.delete", &a.principal)?;
    Ok(Json(cx.kafka.delete_acl(&v).await?))
}

pub async fn users(State(app): St, headers: HeaderMap, Path(c): Path<String>) -> Res {
    let cx = app.ctx(&headers, &c)?;
    let v = cx.kafka.security().await?;
    Ok(Json(json!({"users": v["users"]})))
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
