// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The cluster's Schema Registry (Confluent REST API: VayuMQ, Confluent, Karapace, Redpanda,
//! Apicurio's ccompat), passed through for an allow-list of paths and methods, as the session's
//! user (HTTP Basic). Registry errors come back as `{"error"}` with the registry's status.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::web::{ApiError, App, Ctx, basic};

/// Query parameters the registry API takes that the Schemas screen uses.
const QUERY: &[&str] = &[
    "deleted",
    "permanent",
    "verbose",
    "defaultToGlobal",
    "normalize",
    "subjectPrefix",
];

/// Subjects shown in the list, and how many registry requests run at once to build it.
const MAX_SUBJECTS: usize = 1000;
const AT_ONCE: usize = 16;

/// None = not allowed. Some(None) = a read; Some(Some(action)) = a change, with its audit name.
fn allowed(m: &Method, p: &[&str]) -> Option<Option<&'static str>> {
    let read = Some(None);
    match (m.as_str(), p) {
        (
            "GET",
            ["subjects"] | ["schemas", "types"] | ["config" | "mode"] | ["config" | "mode", _],
        ) => read,
        (
            "GET",
            ["subjects", _, "versions"]
            | ["subjects", _, "versions", _]
            | ["subjects", _, "versions", _, "referencedby"],
        ) => read,
        ("GET", ["schemas", "ids", _] | ["schemas", "ids", _, "versions" | "subjects"]) => read,
        // Is this schema already registered under the subject? / Would it be compatible?
        (
            "POST",
            ["subjects", _]
            | ["compatibility", "subjects", _, "versions"]
            | ["compatibility", "subjects", _, "versions", _],
        ) => read,
        ("POST", ["subjects", _, "versions"]) => Some(Some("schema.register")),
        ("PUT", ["config"] | ["config", _]) => Some(Some("schema.config")),
        ("DELETE", ["config", _]) => Some(Some("schema.config")),
        // Read-only and import mode stop or bypass every check: for admins, not editors.
        ("PUT", ["mode"] | ["mode", _]) => Some(Some("registry.mode")),
        ("DELETE", ["mode", _]) => Some(Some("registry.mode")),
        ("DELETE", ["subjects", _] | ["subjects", _, "versions", _]) => Some(Some("schema.delete")),
        _ => None,
    }
}

pub(crate) fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = |c: u8| (c as char).to_digit(16);
        if b[i] == b'%'
            && let (Some(h), Some(l)) = (
                b.get(i + 1).and_then(|c| hex(*c)),
                b.get(i + 2).and_then(|c| hex(*c)),
            )
        {
            out.push((h * 16 + l) as u8);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Any method under `/registry/`. The path is taken raw (still percent-encoded), so a subject
/// with a `/` in it stays one segment.
pub async fn registry(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    method: Method,
    uri: Uri,
    Path((c, _)): Path<(String, String)>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let cx = app.ctx(&headers, &c)?;
    let Some(base) = cx.t.cfg.registry.clone() else {
        return Err(no_registry());
    };
    let raw = uri.path().split_once("/registry/").map_or("", |x| x.1);
    let segs: Vec<&str> = raw.split('/').collect();
    let words: Vec<String> = segs.iter().map(|s| decode(s)).collect();
    if words.iter().any(|w| w.is_empty() || w == "." || w == "..") {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "bad registry path".into(),
        ));
    }
    let names: Vec<&str> = words.iter().map(String::as_str).collect();
    let Some(change) = allowed(&method, &names) else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("{method} /{raw} is not passed to the registry"),
        ));
    };
    if let Some(action) = change {
        let target = names.get(1).copied().unwrap_or("(global)");
        cx.write(action, target)?;
    }
    let query: Vec<String> = uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|kv| QUERY.contains(&kv.split('=').next().unwrap_or("")))
        .map(str::to_string)
        .collect();
    let url = format!(
        "{}/{raw}{}{}",
        base.trim_end_matches('/'),
        if query.is_empty() { "" } else { "?" },
        query.join("&")
    );
    Ok((StatusCode::OK, Json(send(&cx, method, &url, body).await?)))
}

/// One request to the registry as the session's user. Its errors keep their status and message.
async fn send(cx: &Ctx, method: Method, url: &str, body: Bytes) -> Result<Value, ApiError> {
    let base = cx.t.cfg.registry.as_deref().unwrap_or("");
    let mut rq = cx.t.http.request(method.clone(), url).header(
        header::ACCEPT,
        "application/vnd.schemaregistry.v1+json, application/json",
    );
    if let Some((u, p)) = &cx.creds {
        rq = rq.header(header::AUTHORIZATION, basic(u, p));
    }
    if matches!(method, Method::POST | Method::PUT) {
        rq = rq
            .header(
                header::CONTENT_TYPE,
                "application/vnd.schemaregistry.v1+json",
            )
            .body(body);
    }
    let r = rq
        .send()
        .await
        .map_err(|e| ApiError(StatusCode::BAD_GATEWAY, format!("registry {base}: {e}")))?;
    let status = r.status();
    let text = r
        .text()
        .await
        .map_err(|e| ApiError(StatusCode::BAD_GATEWAY, format!("registry {base}: {e}")))?;
    let v: Value = serde_json::from_str(&text).unwrap_or(Value::String(text));
    // Not this session's 401: passing it on would send the user back to the login form.
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            if cx.creds.is_some() {
                "the Schema Registry does not accept this user's name and password".into()
            } else {
                "the Schema Registry wants a login, and this cluster is set up here without one: set sasl for it, so people sign in with their own user".into()
            },
        ));
    }
    if !status.is_success() {
        let msg = v["message"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| match &v {
                Value::String(s) if !s.is_empty() => s.clone(),
                _ => format!("registry answered {status}"),
            });
        return Err(ApiError(
            StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            msg,
        ));
    }
    Ok(v)
}

fn no_registry() -> ApiError {
    ApiError(
        StatusCode::NOT_FOUND,
        "no Schema Registry for this cluster: start the console with --registry URL (or registry = \"...\" in its config)".into(),
    )
}

/// Every subject with its latest version and its own compatibility and mode (null: it follows
/// the registry-wide setting). The registry has no bulk call, so this asks per subject.
pub async fn subjects(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(c): Path<String>,
    Query(q): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let cx = Arc::new(app.ctx(&headers, &c)?);
    let base = cx.t.cfg.registry.clone().ok_or_else(no_registry)?;
    let base = base.trim_end_matches('/').to_string();
    let deleted = if q.get("deleted").is_some_and(|v| v == "true") {
        "?deleted=true"
    } else {
        ""
    };
    let get = |url: String| {
        let cx = cx.clone();
        async move { send(&cx, Method::GET, &url, Bytes::new()).await }
    };
    let (names, level, mode) = tokio::join!(
        get(format!("{base}/subjects{deleted}")),
        get(format!("{base}/config")),
        get(format!("{base}/mode")),
    );
    let names: Vec<String> = names?
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(str::to_string))
        // URLs treat these as path steps even when percent-encoded.
        .filter(|s| s != "." && s != "..")
        .collect();
    let total = names.len();
    let gate = Arc::new(Semaphore::new(AT_ONCE));
    let mut set = JoinSet::new();
    for name in names.into_iter().take(MAX_SUBJECTS) {
        let (s, gate) = (encode(&name), gate.clone());
        let latest = get(format!("{base}/subjects/{s}/versions/latest{deleted}"));
        let own_level = get(format!("{base}/config/{s}"));
        let own_mode = get(format!("{base}/mode/{s}"));
        set.spawn(async move {
            let _slot = gate.acquire().await;
            let v = latest.await.unwrap_or(Value::Null);
            let level = own_level.await.unwrap_or(Value::Null);
            let mode = own_mode.await.unwrap_or(Value::Null);
            json!({"subject": name, "version": v["version"], "id": v["id"],
                   "type": v["schemaType"].as_str().unwrap_or(if v.is_null() { "" } else { "AVRO" }),
                   "references": v["references"].as_array().map_or(0, Vec::len),
                   "size": v["schema"].as_str().map_or(0, str::len),
                   "compatibility": level["compatibilityLevel"], "mode": mode["mode"]})
        });
    }
    let mut rows = set.join_all().await;
    rows.sort_by(|a, b| a["subject"].as_str().cmp(&b["subject"].as_str()));
    // Not every registry has modes, and some users may not read the settings.
    Ok(Json(
        json!({"total": total, "subjects": rows, "compatibility": level.unwrap_or(Value::Null)["compatibilityLevel"],
               "mode": mode.unwrap_or(Value::Null)["mode"]}),
    ))
}

/// A subject as one path segment.
fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'~' | b'.' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_allow_list() {
        let a = |m: Method, p: &str| allowed(&m, &p.split('/').collect::<Vec<_>>());
        assert_eq!(a(Method::GET, "subjects"), Some(None));
        assert_eq!(
            a(Method::GET, "subjects/s/versions/latest/referencedby"),
            Some(None)
        );
        assert_eq!(
            a(Method::POST, "compatibility/subjects/s/versions/latest"),
            Some(None)
        );
        assert_eq!(
            a(Method::POST, "subjects/s/versions"),
            Some(Some("schema.register"))
        );
        assert_eq!(
            a(Method::DELETE, "subjects/s/versions/2"),
            Some(Some("schema.delete"))
        );
        assert_eq!(a(Method::PUT, "config/s"), Some(Some("schema.config")));
        assert_eq!(a(Method::PUT, "mode"), Some(Some("registry.mode")));
        assert_eq!(a(Method::DELETE, "mode/s"), Some(Some("registry.mode")));
        assert_eq!(a(Method::DELETE, "mode"), None);
        assert_eq!(a(Method::DELETE, "config"), None);
        assert_eq!(a(Method::GET, "subjects/s/versions/1/schema/x"), None);
        assert_eq!(decode("a%2Fb%20c"), "a/b c");
        assert_eq!(decode("100%"), "100%");
        for s in ["a/b c", ":.ctx:orders-value", "\u{928}"] {
            assert_eq!(decode(&encode(s)), s);
        }
        assert_eq!(encode("../x"), "..%2Fx");
    }
}
