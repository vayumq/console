// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Consumer groups: detail, offset reset (dry run first), delete offsets, delete group.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use serde_json::Value;

use crate::kafka::ops::ResetTo;
use crate::web::{ApiError, App, bad};

type Res = Result<Json<Value>, ApiError>;
type St = State<Arc<App>>;

pub async fn group(
    State(app): St,
    headers: HeaderMap,
    Path((c, g)): Path<(String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    match cx.kafka.group(&g).await? {
        Some(v) => Ok(Json(v)),
        None => Err(ApiError(StatusCode::NOT_FOUND, format!("no group {g}"))),
    }
}

pub async fn delete_group(
    State(app): St,
    headers: HeaderMap,
    Path((c, g)): Path<(String, String)>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    cx.write("group.delete", &g)?;
    Ok(Json(cx.kafka.delete_group(&g).await?))
}

/// `{to, offset?, by?, at?, topic?, partitions?, dry_run}`. A dry run only reads, so it works on
/// a read-only console too.
pub async fn reset(
    State(app): St,
    headers: HeaderMap,
    Path((c, g)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    ResetTo::parse(&v).map_err(|e| bad(e.to_string()))?;
    let execute = v["dry_run"] == Value::Bool(false);
    if execute {
        cx.write("group.reset", &g)?;
    }
    Ok(Json(cx.kafka.reset(&g, &v, execute).await?))
}

/// `{topic}`: delete the group's committed offsets on that topic.
pub async fn delete_offsets(
    State(app): St,
    headers: HeaderMap,
    Path((c, g)): Path<(String, String)>,
    Json(v): Json<Value>,
) -> Res {
    let cx = app.ctx(&headers, &c)?;
    if !v["topic"].is_string() {
        return Err(bad("send {\"topic\": ...}"));
    }
    cx.write("group.offsets_delete", &g)?;
    Ok(Json(cx.kafka.delete_offsets(&g, &v).await?))
}
