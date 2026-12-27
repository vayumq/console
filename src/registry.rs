// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Decoding and encoding message keys and values with the cluster's Schema Registry, as the
//! logged-in user.

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::header;
use base64::Engine;
use bytes::Bytes;
use serde_json::{Value, json};

use crate::decode::{Parsed, Source, header as wire_header, message};
use crate::web::{App, Ctx, basic};

/// One registry GET as the session's user.
async fn get(cx: &Ctx, base: &str, path: &str) -> Result<Value, String> {
    let url = format!("{}{path}", base.trim_end_matches('/'));
    let mut rq = cx.t.http.get(&url);
    if let Some((u, p)) = &cx.creds {
        rq = rq.header(header::AUTHORIZATION, basic(u, p));
    }
    let r = rq
        .send()
        .await
        .map_err(|e| format!("schema registry: {e}"))?;
    let status = r.status();
    let v: Value = r
        .json()
        .await
        .map_err(|e| format!("schema registry: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "schema registry: {}",
            v["message"].as_str().unwrap_or(status.as_str())
        ));
    }
    Ok(v)
}

/// Schema `id` and everything it references, parsed.
async fn fetch(cx: &Ctx, base: &str, id: i32) -> Result<Parsed, String> {
    let root = get(cx, base, &format!("/schemas/ids/{id}")).await?;
    let mut references = std::collections::BTreeMap::new();
    let mut pending: Vec<Value> = root["references"].as_array().cloned().unwrap_or_default();
    while let Some(r) = pending.pop() {
        let name = r["name"].as_str().unwrap_or_default().to_string();
        if references.contains_key(&name) {
            continue;
        }
        if references.len() >= 100 {
            return Err("schema has more than 100 references".into());
        }
        let subject = r["subject"].as_str().unwrap_or_default();
        let path = format!("/subjects/{}/versions/{}", urlencode(subject), r["version"]);
        let v = get(cx, base, &path).await?;
        pending.extend(v["references"].as_array().cloned().unwrap_or_default());
        references.insert(name, v["schema"].as_str().unwrap_or_default().to_string());
    }
    Parsed::parse(&Source {
        kind: root["schemaType"].as_str().unwrap_or("AVRO").to_string(),
        schema: root["schema"].as_str().unwrap_or_default().to_string(),
        references,
    })
}

pub(crate) fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Decode every key and value that carries `wire` (src/scan.rs), then drop `wire`: it holds the
/// unmasked bytes and never leaves the server. Masking rules apply to the decoded text, and when
/// they hide anything the raw bytes are hidden too.
pub async fn decode_records(app: &App, cx: &Ctx, topic: &str, recs: &mut [Value]) {
    let mut failed: HashMap<i32, String> = HashMap::new();
    let masker = app.masker(cx);
    for r in recs.iter_mut() {
        for k in ["key", "value"] {
            let Some(wire) = r[k].as_object_mut().and_then(|o| o.remove("wire")) else {
                continue;
            };
            let Some(base) = cx.t.cfg.registry.as_deref() else {
                continue;
            };
            let Some(raw) = wire
                .as_str()
                .and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok())
            else {
                continue;
            };
            let Some((id, payload)) = wire_header(&raw) else {
                continue;
            };
            let parsed = match schema(app, cx, base, id, &mut failed).await {
                Ok(p) => p,
                Err(e) => {
                    r[k]["decode_error"] = json!(e);
                    continue;
                }
            };
            match parsed.decode(payload) {
                Ok(v) => {
                    // JSON as it was sent: parsing would round very large numbers.
                    let plain = match &*parsed {
                        Parsed::Json(_) => Bytes::copy_from_slice(payload),
                        _ => Bytes::from(v.to_string()),
                    };
                    let shown = masker.apply_value(topic, plain.clone());
                    r[k]["masked"] = json!(shown != plain);
                    if shown != plain {
                        let o = r[k].as_object_mut().expect("checked above");
                        o.remove("b64");
                        o.insert("text".into(), json!("(raw bytes hidden by masking rules)"));
                    }
                    let (kind, name) = match &*parsed {
                        Parsed::Avro(_) => ("avro", None),
                        Parsed::Json(_) => ("json", None),
                        Parsed::Protobuf(file) => {
                            let m = message(file, &mut &payload[..]).ok();
                            ("protobuf", m.map(|m| m.full_name().to_string()))
                        }
                    };
                    r[k]["decoded"] = json!({"text": String::from_utf8_lossy(&shown), "schema_id": id, "kind": kind, "message": name});
                }
                Err(e) => r[k]["decode_error"] = json!(format!("schema {id}: {e}")),
            }
        }
    }
}

/// Schema `id`, for a request about that schema only.
async fn one(app: &App, cx: &Ctx, id: i64) -> Result<Arc<Parsed>, String> {
    let base = cx.t.cfg.registry.as_deref().ok_or(
        "no Schema Registry for this cluster: start the console with --registry URL, or send plain text",
    )?;
    let id = i32::try_from(id).map_err(|_| format!("{id} is not a schema id"))?;
    schema(app, cx, base, id, &mut HashMap::new()).await
}

/// Protobuf message names of schema `id` (empty for Avro and JSON Schema).
pub async fn message_names(app: &App, cx: &Ctx, id: i64) -> Result<Vec<String>, String> {
    Ok(one(app, cx, id).await?.message_names())
}

/// `text` (JSON) as a record's key or value in the registry wire format, with the schema
/// `{"id": 7, "message": "shop.Order"}`.
pub async fn encode(app: &App, cx: &Ctx, how: &Value, text: &str) -> Result<Bytes, String> {
    let id = how["id"].as_i64().ok_or("the schema needs an id")?;
    let parsed = one(app, cx, id).await?;
    let payload = parsed.encode(text, how["message"].as_str())?;
    let mut out = vec![0];
    out.extend((id as i32).to_be_bytes());
    out.extend(payload);
    Ok(out.into())
}

async fn schema(
    app: &App,
    cx: &Ctx,
    base: &str,
    id: i32,
    failed: &mut HashMap<i32, String>,
) -> Result<Arc<Parsed>, String> {
    let key = (cx.t.cfg.id.clone(), cx.who.clone(), id);
    if let Some(p) = app.schemas.lock().unwrap().get(&key) {
        return Ok(p.clone());
    }
    if let Some(e) = failed.get(&id) {
        return Err(e.clone());
    }
    match fetch(cx, base, id).await {
        Ok(p) => {
            let p = Arc::new(p);
            let mut cache = app.schemas.lock().unwrap();
            // ponytail: drop everything at 10k entries; an LRU if that ever churns.
            if cache.len() > 10_000 {
                cache.clear();
            }
            cache.insert(key, p.clone());
            Ok(p)
        }
        Err(e) => {
            failed.insert(id, e.clone());
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn urlencode_subject() {
        assert_eq!(super::urlencode("orders-value"), "orders-value");
        assert_eq!(super::urlencode("a/b c"), "a%2Fb%20c");
    }
}
