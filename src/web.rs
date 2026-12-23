// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The HTTP side: listener (HTTP or HTTPS), sessions and login, Host/Origin checks, security
//! headers, and the embedded single-page app.
//!
//! Login is the cluster's own SASL user: the password is tried against the brokers, and every
//! Kafka request of that session runs on connections authenticated as that user, so the
//! cluster's ACLs decide what the user sees and changes. Sessions live in memory (a restart logs
//! everyone out); the password stays in memory only, to open connections to other brokers.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use include_dir::{Dir, include_dir};
use serde_json::json;

use crate::config::{ClusterCfg, Config};
use crate::kafka;
use crate::mask::{MaskRule, Masker};

const COOKIE: &str = "vayu_console";
const SESSION_TTL: Duration = Duration::from_secs(12 * 3600);
const SESSION_IDLE: Duration = Duration::from_secs(3600);
/// Failed logins allowed per client address per minute.
const LOGIN_FAILURES: u32 = 10;

static UI: Dir = include_dir!("$CARGO_MANIFEST_DIR/ui/dist");

/// One configured cluster.
pub struct Target {
    pub cfg: ClusterCfg,
    /// The connection pool when nobody logs in (no SASL, or a service account).
    pub shared: Option<Arc<kafka::Cluster>>,
    /// For the Schema Registry and admin ports.
    pub http: reqwest::Client,
}

pub struct Login {
    pub user: String,
    pub password: String,
    pub kafka: Arc<kafka::Cluster>,
}

struct Session {
    expires: Instant,
    seen: Instant,
    logins: HashMap<String, Arc<Login>>,
}

pub struct App {
    pub targets: Vec<Arc<Target>>,
    pub masker: Masker,
    pub mask_rules: Vec<MaskRule>,
    /// Reachable from other machines.
    public: bool,
    https: bool,
    sessions: Mutex<HashMap<String, Session>>,
    failures: Mutex<HashMap<IpAddr, (u32, Instant)>>,
    /// Parsed registry schemas by (cluster, user, schema id): each user only gets schemas the
    /// registry gave them.
    pub schemas: Mutex<HashMap<(String, String, i32), Arc<crate::decode::Parsed>>>,
}

/// A JSON error: `{"error": "..."}`, plus `"login": true` on 401.
#[derive(Debug)]
pub struct ApiError(pub StatusCode, pub String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut v = json!({"error": self.1});
        if self.0 == StatusCode::UNAUTHORIZED {
            v["login"] = json!(true);
        }
        (self.0, axum::Json(v)).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    /// A failed Kafka call is the cluster's answer to a valid request: 502, or 403 when an ACL
    /// refused it.
    fn from(e: anyhow::Error) -> Self {
        let msg = format!("{e:#}");
        let status = if msg.contains("AUTHORIZATION_FAILED") {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::BAD_GATEWAY
        };
        ApiError(status, msg)
    }
}

pub fn bad(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

/// What a request for one cluster runs as.
#[derive(Clone)]
pub struct Ctx {
    pub t: Arc<Target>,
    pub kafka: Arc<kafka::Cluster>,
    /// (user, password) for HTTP Basic to the registry and admin ports.
    pub creds: Option<(String, String)>,
    /// The user shown in the audit log.
    pub who: String,
}

impl Ctx {
    /// Changes need writes allowed for this cluster.
    pub fn write(&self, action: &str, target: &str) -> Result<(), ApiError> {
        if !self.t.cfg.writes {
            return Err(ApiError(
                StatusCode::FORBIDDEN,
                "this console is read-only: start it with --allow-writes (or writes = true for this cluster)".into(),
            ));
        }
        tracing::info!(
            "console audit: {} {action} {}/{target}",
            self.who,
            self.t.cfg.id
        );
        Ok(())
    }
}

impl App {
    pub fn new(cfg: &Config) -> Result<Arc<App>> {
        let mut targets = vec![];
        for c in &cfg.clusters {
            let mut b = reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .connect_timeout(Duration::from_secs(5));
            b = match c.tls_config()? {
                Some(tls) => b.use_preconfigured_tls((*tls).clone()),
                None => b.use_preconfigured_tls(
                    (*vayumq_client::tls::client_config(None, None, None)?).clone(),
                ),
            };
            let shared = (!c.login())
                .then(|| c.security(None))
                .transpose()?
                .map(|s| kafka::Cluster::new(&c.name, &c.bootstrap, s));
            targets.push(Arc::new(Target {
                cfg: c.clone(),
                shared,
                http: b.build()?,
            }));
        }
        Ok(Arc::new(App {
            targets,
            masker: Masker::new(&cfg.masks)?,
            mask_rules: cfg.masks.clone(),
            public: !cfg.listen.ip().is_loopback(),
            https: cfg.tls.is_some(),
            sessions: Mutex::default(),
            failures: Mutex::default(),
            schemas: Mutex::default(),
        }))
    }

    pub fn target(&self, id: &str) -> Result<Arc<Target>, ApiError> {
        self.targets
            .iter()
            .find(|t| t.cfg.id == id)
            .cloned()
            .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, format!("no cluster {id}")))
    }

    fn token(headers: &HeaderMap) -> Option<String> {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
            .find_map(|kv| {
                let (k, v) = kv.trim().split_once('=')?;
                (k == COOKIE).then(|| v.to_string())
            })
    }

    /// The session's login for cluster `id`, if any (and not expired).
    pub fn login_of(&self, headers: &HeaderMap, id: &str) -> Option<Arc<Login>> {
        let t = Self::token(headers)?;
        let mut m = self.sessions.lock().unwrap();
        let now = Instant::now();
        let s = m.get_mut(&t)?;
        if s.expires < now || now.duration_since(s.seen) > SESSION_IDLE {
            m.remove(&t);
            return None;
        }
        s.seen = now;
        s.logins.get(id).cloned()
    }

    pub fn ctx(&self, headers: &HeaderMap, id: &str) -> Result<Ctx, ApiError> {
        let t = self.target(id)?;
        if let Some(k) = &t.shared {
            let creds = t.cfg.username.clone().zip(t.cfg.password());
            return Ok(Ctx {
                kafka: k.clone(),
                who: t.cfg.username.clone().unwrap_or("console".into()),
                creds,
                t,
            });
        }
        let l = self
            .login_of(headers, id)
            .ok_or_else(|| ApiError(StatusCode::UNAUTHORIZED, "log in to this cluster".into()))?;
        Ok(Ctx {
            kafka: l.kafka.clone(),
            creds: Some((l.user.clone(), l.password.clone())),
            who: format!("User:{}", l.user),
            t,
        })
    }

    /// Try the user's SASL login against the cluster; on success remember it in the session.
    /// Returns the Set-Cookie value when a new session was started.
    pub async fn login(
        &self,
        headers: &HeaderMap,
        ip: IpAddr,
        id: &str,
        user: &str,
        password: &str,
    ) -> Result<Option<String>, ApiError> {
        let t = self.target(id)?;
        if !t.cfg.login() {
            return Err(bad("this cluster has no login"));
        }
        {
            let mut f = self.failures.lock().unwrap();
            if let Some((n, since)) = f.get(&ip)
                && since.elapsed() < Duration::from_secs(60)
                && *n >= LOGIN_FAILURES
            {
                return Err(ApiError(
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many failed logins; wait a minute".into(),
                ));
            }
            f.retain(|_, (_, since)| since.elapsed() < Duration::from_secs(60));
        }
        let sec = t.cfg.security(Some((user, password)))?;
        let k = kafka::Cluster::new(&t.cfg.name, &t.cfg.bootstrap, sec);
        if let Err(e) = tokio::time::timeout(Duration::from_secs(12), k.probe())
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within 12 s")))
        {
            let msg = format!("{e:#}");
            let mut f = self.failures.lock().unwrap();
            let e = f.entry(ip).or_insert((0, Instant::now()));
            e.0 += 1;
            tracing::info!(
                "console: failed login as {user} to {} from {ip}",
                t.cfg.name
            );
            return Err(
                if msg.contains("SASL") || msg.contains("auth") || msg.contains("credentials") {
                    ApiError(
                        StatusCode::UNAUTHORIZED,
                        "wrong user name or password".into(),
                    )
                } else {
                    ApiError(StatusCode::BAD_GATEWAY, msg)
                },
            );
        }
        tracing::info!("console: User:{user} logged in to {} from {ip}", t.cfg.name);
        let login = Arc::new(Login {
            user: user.into(),
            password: password.into(),
            kafka: k,
        });
        let now = Instant::now();
        let mut m = self.sessions.lock().unwrap();
        if let Some(s) = Self::token(headers)
            .and_then(|tok| m.get_mut(&tok))
            .filter(|s| s.expires > now)
        {
            s.logins.insert(id.into(), login);
            s.seen = now;
            return Ok(None);
        }
        if m.len() > 10_000 {
            m.retain(|_, s| s.expires > now);
        }
        let tok: String = kafka::random_hex(32);
        m.insert(
            tok.clone(),
            Session {
                expires: now + SESSION_TTL,
                seen: now,
                logins: HashMap::from([(id.to_string(), login)]),
            },
        );
        let secure = if self.https { "; Secure" } else { "" };
        Ok(Some(format!(
            "{COOKIE}={tok}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}",
            SESSION_TTL.as_secs()
        )))
    }

    pub fn logout(&self, headers: &HeaderMap, id: &str) {
        if let Some(t) = Self::token(headers)
            && let Some(s) = self.sessions.lock().unwrap().get_mut(&t)
        {
            s.logins.remove(id);
        }
    }
}

/// Host header names a loopback console answers to (DNS rebinding defense).
fn host_ok(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => host.rsplit_once(':').map_or(host, |(h, _)| h),
    };
    matches!(name, "localhost" | "127.0.0.1" | "::1")
}

/// Origin allowed: absent (non-browser clients) or a loopback page; on a public bind also the
/// page this server was reached as.
fn origin_ok(origin: Option<&str>, host: &str, public: bool) -> bool {
    let Some(o) = origin else { return true };
    let Some(rest) = o
        .strip_prefix("http://")
        .or_else(|| o.strip_prefix("https://"))
    else {
        return false;
    };
    host_ok(rest) || (public && rest == host)
}

/// Host/Origin checks, JSON-only changes, and the security headers on every response.
async fn guard(State(app): State<Arc<App>>, req: Request, next: Next) -> Response {
    let h = req.headers();
    let host = h
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let origin = h
        .get(header::ORIGIN)
        .map(|v| v.to_str().unwrap_or("invalid"));
    let deny = |msg: &str| ApiError(StatusCode::FORBIDDEN, msg.into()).into_response();
    let mut resp = if !app.public && !host_ok(&host) {
        deny("Host not allowed (this console only answers to localhost)")
    } else if !origin_ok(origin, &host, app.public) {
        deny("Origin not allowed")
    } else if !matches!(*req.method(), Method::GET | Method::HEAD | Method::DELETE)
        && !h
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/json"))
    {
        // A JSON content type can't be sent cross-site without a CORS preflight, which we never answer.
        ApiError(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "send Content-Type: application/json".into(),
        )
        .into_response()
    } else {
        next.run(req).await
    };
    let h = resp.headers_mut();
    for (k, v) in [
        (
            "content-security-policy",
            "default-src 'self'; img-src 'self' data:; style-src 'self'; font-src 'self'; connect-src 'self'; \
             frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        ),
        ("x-content-type-options", "nosniff"),
        ("referrer-policy", "no-referrer"),
    ] {
        h.entry(k).or_insert(HeaderValue::from_static(v));
    }
    h.entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    resp
}

/// The single-page app: files from ui/dist, and index.html for every client-side route.
async fn asset(req: Request) -> Response {
    let path = req.uri().path().trim_start_matches('/');
    let (file, path) = match UI.get_file(path) {
        Some(f) if !path.is_empty() => (f, path),
        _ if path.starts_with("api/") || path.starts_with("assets/") => {
            return ApiError(StatusCode::NOT_FOUND, "not found".into()).into_response();
        }
        _ => match UI.get_file("index.html") {
            Some(f) => (f, "index.html"),
            None => return (StatusCode::NOT_FOUND, "UI not built").into_response(),
        },
    };
    let ctype = match path.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("woff2") => "font/woff2",
        Some("png") => "image/png",
        _ => "application/octet-stream",
    };
    // Vite names built files by content hash; index.html must be checked on every load.
    let cache = if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    (
        [
            (header::CONTENT_TYPE, ctype),
            (header::CACHE_CONTROL, cache),
        ],
        Body::from(file.contents()),
    )
        .into_response()
}

pub async fn serve(cfg: Config) -> Result<()> {
    let app = App::new(&cfg)?;
    let router = Router::new()
        .nest("/api", crate::api::routes())
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .fallback(asset)
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .layer(tower_http::compression::CompressionLayer::new())
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    let scheme = if cfg.tls.is_some() { "https" } else { "http" };
    tracing::info!(
        "vayu-console {} on {scheme}://{}",
        env!("CARGO_PKG_VERSION"),
        listener.local_addr()?
    );
    for t in &app.targets {
        let c = &t.cfg;
        tracing::info!(
            "cluster {} ({}): {}, {}, writes {}",
            c.name,
            c.bootstrap,
            if c.login() {
                "users log in with SASL"
            } else if c.username.is_some() {
                "service account"
            } else {
                "no login"
            },
            if c.tls { "TLS" } else { "plaintext" },
            if c.writes { "allowed" } else { "off" }
        );
    }
    if cfg.insecure_no_auth && app.public {
        tracing::warn!(
            "--insecure-no-auth: anyone who can reach {} can use this console",
            cfg.listen
        );
    }
    let svc = router.into_make_service_with_connect_info::<SocketAddr>();
    match cfg.tls {
        None => {
            axum::serve(listener, svc)
                .with_graceful_shutdown(shutdown())
                .await?
        }
        Some(tls) => serve_tls(listener, tls, svc).await?,
    }
    Ok(())
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

async fn serve_tls(
    listener: tokio::net::TcpListener,
    tls: Arc<rustls::ServerConfig>,
    mut svc: axum::extract::connect_info::IntoMakeServiceWithConnectInfo<Router, SocketAddr>,
) -> Result<()> {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tower::Service;
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    loop {
        let (sock, peer) = tokio::select! {
            r = listener.accept() => r?,
            _ = shutdown() => return Ok(()),
        };
        let tower_svc = svc
            .call(peer)
            .await
            .unwrap_or_else(|e: Infallible| match e {});
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            let Ok(Ok(tls)) =
                tokio::time::timeout(Duration::from_secs(10), acceptor.accept(sock)).await
            else {
                return;
            };
            let hyper_svc =
                hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    tower_svc.clone().call(req)
                });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(tls), hyper_svc)
                .await;
        });
    }
}

/// HTTP Basic header value.
pub fn basic(user: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_and_origin_checks() {
        for h in ["localhost:8080", "127.0.0.1:8592", "[::1]:80", "localhost"] {
            assert!(host_ok(h), "{h}");
        }
        for h in [
            "evil.com",
            "localhost.evil.com:80",
            "127.0.0.1.nip.io:8080",
            "",
            "[::2]:80",
        ] {
            assert!(!host_ok(h), "{h}");
        }
        assert!(origin_ok(None, "localhost:1", false));
        assert!(origin_ok(
            Some("http://127.0.0.1:8592"),
            "127.0.0.1:8592",
            false
        ));
        assert!(!origin_ok(Some("http://evil.com"), "localhost:1", false));
        assert!(!origin_ok(Some("null"), "localhost:1", false));
        assert!(origin_ok(
            Some("https://10.0.0.5:8080"),
            "10.0.0.5:8080",
            true
        ));
        assert!(!origin_ok(Some("https://evil.com"), "10.0.0.5:8080", true));
        assert!(!origin_ok(
            Some("http://10.0.0.5:8080"),
            "10.0.0.5:8080",
            false
        ));
    }
}
