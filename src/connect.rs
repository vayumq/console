// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Client for one Kafka Connect cluster's REST API (Apache Kafka Connect, Confluent, Debezium,
//! Strimzi, ...). It always runs with the console's own login for that worker, so who may do what
//! is decided before a call, in api_connect.rs.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::http::{Method, StatusCode, header};
use serde_json::{Value, json};

use crate::config::ConnectCfg;
use crate::connect_secrets::{Conf, Defs, scrub};
use crate::registry::urlencode;
use crate::web::{ApiError, basic};

/// Largest answer read from a worker.
const MAX_BODY: usize = 8 << 20;
/// Checking or creating a connector makes the worker connect to the other system.
const SLOW: Duration = Duration::from_secs(60);
const DEFS_TTL: Duration = Duration::from_secs(600);

pub struct Worker {
    pub cfg: ConnectCfg,
    http: reqwest::Client,
    /// What the plugins say about their keys, by the part of the config that names the plugins.
    defs: Mutex<HashMap<String, (Instant, Defs)>>,
}

/// `/connectors/{name}{rest}`. The name stays one path segment whatever is in it.
pub fn path(name: &str, rest: &str) -> String {
    format!("/connectors/{}{rest}", urlencode(name))
}

/// `.` and `..` would still change the path when percent-encoded; the rest Connect refuses too.
pub fn check_name(name: &str) -> Result<(), ApiError> {
    if name.trim() != name || name.is_empty() || name.len() > 255 {
        return Err(crate::web::bad(
            "the connector needs a name of up to 255 characters, with no space at the ends",
        ));
    }
    if matches!(name, "." | "..") || name.chars().any(|c| c.is_control() || "/\\%".contains(c)) {
        return Err(crate::web::bad(
            "a connector name cannot be . or .. and cannot have / \\ or % in it",
        ));
    }
    Ok(())
}

impl Worker {
    pub fn new(cfg: ConnectCfg, http: reqwest::Client) -> Worker {
        Worker {
            cfg,
            http,
            defs: Mutex::default(),
        }
    }

    fn fail(&self, status: StatusCode, msg: impl std::fmt::Display) -> ApiError {
        ApiError(status, format!("Kafka Connect {}: {msg}", self.cfg.name))
    }

    /// A read. Workers answer 409 while they rebalance, which mostly takes a few seconds.
    pub async fn get(&self, path: &str) -> Result<Value, ApiError> {
        self.read(Method::GET, path, None, &[]).await
    }

    async fn read(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        secrets: &[String],
    ) -> Result<Value, ApiError> {
        let mut wait = 300;
        loop {
            match self.call(method.clone(), path, body, secrets).await {
                Err(ApiError(StatusCode::CONFLICT, _)) if wait < 3000 => {
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    wait *= 2;
                }
                r => return r,
            }
        }
    }

    /// One request, never repeated. `secrets` are taken out of the worker's error text.
    pub async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        secrets: &[String],
    ) -> Result<Value, ApiError> {
        let change = method != Method::GET && !path.ends_with("/validate");
        let mut rq = self
            .http
            .request(method, format!("{}{path}", self.cfg.url))
            .header(header::ACCEPT, "application/json");
        if let Some(u) = &self.cfg.username {
            let p = self.cfg.password().ok_or_else(|| {
                self.fail(
                    StatusCode::BAD_GATEWAY,
                    "its password_env or password_file can no longer be read",
                )
            })?;
            rq = rq.header(header::AUTHORIZATION, basic(u, &p));
        }
        if let Some(b) = body {
            rq = rq.timeout(SLOW).json(b);
        }
        let unreachable = |e: reqwest::Error| {
            let what = if e.is_timeout() {
                "no answer in time".to_string()
            } else if e.is_connect() {
                format!("cannot connect to {}", self.cfg.url)
            } else {
                e.without_url().to_string()
            };
            let after = if change {
                ". The change may still have been made: look before you try again"
            } else {
                ""
            };
            self.fail(StatusCode::BAD_GATEWAY, format!("{what}{after}"))
        };
        let mut r = rq.send().await.map_err(unreachable)?;
        let status = StatusCode::from_u16(r.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let mut buf = vec![];
        while let Some(c) = r.chunk().await.map_err(unreachable)? {
            if buf.len() + c.len() > MAX_BODY {
                return Err(self.fail(StatusCode::BAD_GATEWAY, "the answer is over 8 MiB"));
            }
            buf.extend_from_slice(&c);
        }
        let json = serde_json::from_slice::<Value>(&buf);
        if status.is_success() {
            // Pause, stop and delete answer with nothing.
            if buf.iter().all(u8::is_ascii_whitespace) {
                return Ok(Value::Null);
            }
            return json.map_err(|_| {
                self.fail(
                    StatusCode::BAD_GATEWAY,
                    format!(
                        "{} did not answer with JSON. Is it a Connect worker?",
                        self.cfg.url
                    ),
                )
            });
        }
        let msg = json
            .ok()
            .and_then(|v| v["message"].as_str().map(str::to_string));
        Err(self.refused(status, msg, change, secrets))
    }

    fn refused(
        &self,
        status: StatusCode,
        msg: Option<String>,
        change: bool,
        secrets: &[String],
    ) -> ApiError {
        let said = msg.as_deref().unwrap_or("");
        match status {
            // Not the browser user's login: a 401 passed on would log them out.
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => self.fail(
                StatusCode::BAD_GATEWAY,
                "the worker refused the console's login. Check username and password in this [[cluster.connect]] entry",
            ),
            s if s.is_redirection() => self.fail(
                StatusCode::BAD_GATEWAY,
                "the worker answered with a redirect, which is not followed. Set url to the final address",
            ),
            StatusCode::CONFLICT if said.contains("already exists") => {
                self.fail(status, "a connector with this name exists already")
            }
            StatusCode::CONFLICT if change => self.fail(
                status,
                "the workers are sharing out tasks again (a rebalance), so nothing was changed. Try again in a few seconds",
            ),
            StatusCode::CONFLICT => self.fail(
                status,
                "the workers are sharing out tasks again (a rebalance). Try again in a few seconds",
            ),
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
                if said.is_empty() || said.starts_with("HTTP 40") =>
            {
                self.fail(
                    StatusCode::NOT_FOUND,
                    "this worker does not offer that. Stop and offsets need Kafka Connect 3.5 or newer (3.6 to change offsets)",
                )
            }
            _ => {
                let text = if said.is_empty() {
                    format!("the worker answered {status}")
                } else {
                    scrub(said, secrets)
                };
                let status = if status.is_client_error() {
                    status
                } else {
                    StatusCode::BAD_GATEWAY
                };
                self.fail(status, text)
            }
        }
    }

    /// The worker's own check of a config: every key with its definition, and the errors.
    pub async fn validate(&self, conf: &Conf, secrets: &[String]) -> Result<Value, ApiError> {
        let class = conf.get("connector.class").map_or("", String::as_str);
        if class.is_empty() || matches!(class, "." | "..") {
            return Err(crate::web::bad(
                "connector.class is missing: pick a connector",
            ));
        }
        let p = format!("/connector-plugins/{}/config/validate", urlencode(class));
        self.read(Method::PUT, &p, Some(&json!(conf)), secrets)
            .await
    }

    /// Which keys of `conf` its plugins declare as passwords. Asks with only the class names, so
    /// the worker has nothing to connect to.
    pub async fn defs(&self, conf: &Conf) -> Defs {
        let ask: Conf = conf
            .iter()
            .filter(|(k, _)| names_plugin(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = json!(ask).to_string();
        if let Some((at, d)) = self.defs.lock().unwrap().get(&key)
            && at.elapsed() < DEFS_TTL
        {
            return d.clone();
        }
        let Ok(v) = self.validate(&ask, &[]).await else {
            return Defs::Unknown;
        };
        let d = passwords(&v);
        let mut m = self.defs.lock().unwrap();
        // ponytail: drop everything at 500 plugin combinations; an LRU if that ever churns.
        if m.len() > 500 {
            m.clear();
        }
        m.insert(key, (Instant::now(), d.clone()));
        d
    }
}

fn names_plugin(k: &str) -> bool {
    matches!(
        k,
        "connector.class"
            | "connector.plugin.version"
            | "transforms"
            | "predicates"
            | "key.converter"
            | "value.converter"
            | "header.converter"
    ) || ((k.starts_with("transforms.") || k.starts_with("predicates.")) && k.ends_with(".type"))
}

pub fn passwords(validated: &Value) -> Defs {
    let Some(all) = validated["configs"].as_array().filter(|a| !a.is_empty()) else {
        return Defs::Unknown;
    };
    Defs::Passwords(
        all.iter()
            .map(|c| &c["definition"])
            .filter(|d| d["type"] == "PASSWORD")
            .filter_map(|d| d["name"].as_str().map(str::to_string))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_stay_in_their_segment() {
        assert_eq!(
            path("a b?x#y", "/status"),
            "/connectors/a%20b%3Fx%23y/status"
        );
        for n in ["", ".", "..", "a/b", "a\\b", "%2e%2e", "a\nb", " a"] {
            assert!(check_name(n).is_err(), "{n:?}");
        }
        for n in ["orders", "a.b", "...", "naïve", "a b", "a;b"] {
            check_name(n).unwrap();
            let u = reqwest::Url::parse(&format!("http://h{}", path(n, "/status"))).unwrap();
            assert_eq!(u.path_segments().unwrap().count(), 3, "{n}");
            assert!(u.query().is_none());
        }
    }

    #[test]
    fn answers_in_plain_words() {
        let w = worker("http://h".into());
        let f = |s: u16, m: &str, change| {
            let m = (!m.is_empty()).then(|| m.to_string());
            let e = w.refused(
                StatusCode::from_u16(s).unwrap(),
                m,
                change,
                &["hunter2".into()],
            );
            (e.0.as_u16(), e.1)
        };
        assert_eq!(f(401, "x", false).0, 502, "must not log the browser out");
        assert_eq!(f(302, "", false).0, 502);
        assert!(f(409, "Cannot complete request because of a conflicting operation (e.g. worker rebalance)", true).1.contains("nothing was changed"));
        assert!(
            f(409, "Connector a already exists", true)
                .1
                .contains("exists already")
        );
        assert!(f(404, "", true).1.contains("3.5"));
        assert_eq!(
            f(404, "Unknown connector a", true).1,
            "Kafka Connect lab: Unknown connector a"
        );
        assert!(
            !f(400, "Invalid value hunter2 for x", true)
                .1
                .contains("hunter2")
        );
        assert_eq!(f(500, "boom", false).0, 502);
    }

    fn worker(url: String) -> Worker {
        // `password_file` is read on every call.
        let f = std::env::temp_dir().join(format!("vayu-connect-pw-{}", std::process::id()));
        std::fs::write(&f, "pw\n").unwrap();
        let cfg = ConnectCfg {
            name: "lab".into(),
            url,
            username: Some("svc".into()),
            password_file: Some(f.to_string_lossy().into()),
            ..Default::default()
        };
        Worker::new(cfg, crate::web::http_client(None).unwrap())
    }

    /// A worker that is busy for the first two calls, redirects, and answers without end.
    #[tokio::test]
    async fn over_http() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        use axum::routing::{any, get};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        static FOLLOWED: AtomicUsize = AtomicUsize::new(0);
        let busy = |h: HeaderMap| async move {
            assert_eq!(h["authorization"], "Basic c3ZjOnB3");
            if CALLS.fetch_add(1, SeqCst) % 3 < 2 {
                let m = json!({"message": "conflicting operation (e.g. worker rebalance)"});
                return (StatusCode::CONFLICT, axum::Json(m));
            }
            (StatusCode::OK, axum::Json(json!({"ok": true})))
        };
        let app = axum::Router::new()
            .route("/busy", any(busy))
            .route(
                "/moved",
                get(|| async { (StatusCode::FOUND, [("location", "/gold")]).into_response() }),
            )
            .route(
                "/gold",
                get(|| async {
                    FOLLOWED.fetch_add(1, SeqCst);
                    "{}"
                }),
            )
            .route("/big", get(|| async { vec![b' '; MAX_BODY + 1] }))
            .route("/html", get(|| async { "<html>" }));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let w = worker(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { axum::serve(l, app).await });

        assert_eq!(w.get("/busy").await.unwrap(), json!({"ok": true}));
        assert_eq!(CALLS.load(SeqCst), 3, "a read waits for the rebalance");
        let e = w.call(Method::POST, "/busy", None, &[]).await.unwrap_err();
        assert!(e.0 == StatusCode::CONFLICT && e.1.contains("nothing was changed"));
        assert_eq!(CALLS.load(SeqCst), 4, "a change is never repeated");
        assert!(w.get("/moved").await.unwrap_err().1.contains("redirect"));
        assert_eq!(FOLLOWED.load(SeqCst), 0);
        assert!(w.get("/big").await.unwrap_err().1.contains("8 MiB"));
        assert!(w.get("/html").await.unwrap_err().1.contains("JSON"));
        assert!(matches!(w.defs(&Conf::new()).await, Defs::Unknown));
    }

    #[test]
    fn password_keys_from_a_validation() {
        let v = json!({"configs": [
            {"definition": {"name": "a", "type": "PASSWORD"}, "value": {}},
            {"definition": {"name": "b", "type": "STRING"}, "value": {}},
            {"definition": null, "value": {"name": "c"}}]});
        assert!(matches!(passwords(&v), Defs::Passwords(p) if p.len() == 1 && p.contains("a")));
        assert!(matches!(passwords(&json!({})), Defs::Unknown));
    }
}
