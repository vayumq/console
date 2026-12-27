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
use crate::mask::Masker;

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
    pub connect: Vec<crate::connect::Worker>,
}

pub struct Login {
    pub user: String,
    pub password: String,
    pub kafka: Arc<kafka::Cluster>,
    /// Set when `user` is an account shared by people another build signed in its own way. None:
    /// the cluster's own user, and only the cluster's ACLs decide.
    pub person: Option<Arc<dyn Person>>,
}

/// Someone who uses a shared cluster account through this console, and what they may do with it.
pub trait Person: Send + Sync {
    /// The name on screen.
    fn name(&self) -> &str;
    /// The name in the audit log, without the role. It must identify one person.
    fn audit(&self) -> &str;
    fn role(&self) -> &str;
    /// Asked on every request. False: they must log in again.
    fn active(&self) -> bool;
    /// `action` as in the audit log, such as `topic.create`. Err says why not.
    fn may(&self, action: &str) -> Result<(), String>;
    /// The same for one thing by its name. Some may change only what starts with a name of theirs.
    fn may_on(&self, action: &str, _target: &str) -> Result<(), String> {
        self.may(action)
    }
    /// How the names start that they may change, when it is not all of them.
    fn only(&self) -> Vec<String> {
        vec![]
    }
    /// Whether an entry of an access list, such as `group:payments`, means them.
    fn is(&self, _who: &str) -> bool {
        false
    }
}

/// Rules another build adds to what a role allows.
pub trait Policy: Send + Sync {
    /// Asked before every change that the role allows. Err says why it does not happen now.
    fn allow(&self, cx: &Ctx, action: &str, target: &str, asked: &Asked) -> Result<(), String>;
    /// What to hide in messages from this user, in place of the rules of the settings file.
    fn masker(&self, cx: &Ctx) -> Option<Masker>;
}

/// The request a change came with, as it was sent.
pub struct Asked {
    pub method: Method,
    /// With the query.
    pub path: String,
    pub body: axum::body::Bytes,
    /// For the `Policy`: one request can make many changes, and it said yes to the request.
    pub passed: std::sync::atomic::AtomicBool,
}

/// The largest change that is accepted when a `Policy` has to see it. The JSON handlers stop at
/// 2 MB themselves.
const MOST_BODY: usize = 4 << 20;

/// Told about sign-ins and changes, for a build that keeps a record of them. Nothing here may block
/// for long, and nothing it does can stop a change.
pub trait Audit: Send + Sync {
    /// Something is about to happen. If `end` never comes, nobody knows how it went.
    fn begin(&self, e: &Event);
    /// It is done, or `error` says why it is not.
    fn end(&self, id: &str, error: Option<&str>);
    /// Someone's role did not allow it.
    fn refused(&self, e: &Event, why: &str);
}

pub struct Event<'a> {
    pub id: &'a str,
    /// `Person::audit`, or `User:name` for a user of the cluster.
    pub who: &'a str,
    pub role: Option<&'a str>,
    pub cluster: &'a str,
    /// As in the log, such as `topic.create`, or `sign.in` and `sign.out`.
    pub action: &'a str,
    pub target: &'a str,
}

/// The changes one request makes. They end when its answer is known.
struct Trail {
    audit: Arc<dyn Audit>,
    /// (id, target)
    open: Mutex<Vec<(String, String)>>,
}

tokio::task_local! {
    static TRAIL: Trail;
    static ASKED: Asked;
    /// Set by `App::call`: this login on this cluster asks, and no browser session counts.
    static AS: (String, Arc<Login>);
}

/// Ends what `resp` answers. Some answers say 200 and list what went wrong for single items.
async fn settle(resp: Response) -> Response {
    let open = TRAIL.with(|t| std::mem::take(&mut *t.open.lock().unwrap()));
    if open.is_empty() {
        return resp;
    }
    let (parts, body) = resp.into_parts();
    // Answers to changes are small JSON that is already in memory.
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let rows = v["results"].as_array().map_or(&[][..], Vec::as_slice);
    TRAIL.with(|t| {
        for (i, (id, target)) in open.iter().enumerate() {
            let error = if !parts.status.is_success() {
                Some(v["error"].as_str().unwrap_or(parts.status.as_str()))
            } else if rows.iter().any(|r| r["topic"].is_string()) {
                rows.iter()
                    .filter(|r| r["topic"] == target.as_str())
                    .find_map(|r| r["error"].as_str())
            } else {
                rows.get(i).and_then(|r| r["error"].as_str())
            };
            t.audit.end(id, error);
        }
    });
    Response::from_parts(parts, Body::from(body))
}

impl Login {
    pub fn name(&self) -> &str {
        self.person.as_ref().map_or(&self.user, |p| p.name())
    }
}

struct Session {
    expires: Instant,
    seen: Instant,
    logins: HashMap<String, Arc<Login>>,
}

/// What another build adds to the console: API routes under `/api`, and the menu entries that go
/// with them. The Community console adds nothing.
#[derive(Default)]
pub struct Extension {
    pub enterprise: bool,
    pub routes: Router<Arc<App>>,
    pub audit: Option<Arc<dyn Audit>>,
    pub policy: Option<Arc<dyn Policy>>,
    /// Its own build of the UI, in place of the one in here.
    pub ui: Option<&'static Dir<'static>>,
}

pub struct App {
    pub enterprise: bool,
    audit: Option<Arc<dyn Audit>>,
    policy: Option<Arc<dyn Policy>>,
    ui: &'static Dir<'static>,
    pub targets: Vec<Arc<Target>>,
    masker: Masker,
    /// Every route, for `call`.
    router: std::sync::OnceLock<Router>,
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
    pub role: Option<String>,
    pub person: Option<Arc<dyn Person>>,
    policy: Option<Arc<dyn Policy>>,
}

impl Ctx {
    /// Whether this person's role covers `action`. Without a person, the cluster's ACLs decide.
    pub fn may(&self, action: &str) -> Result<(), ApiError> {
        self.role_allows(action, self.person.as_ref().map(|p| p.may(action)))
    }

    fn role_allows(&self, action: &str, r: Option<Result<(), String>>) -> Result<(), ApiError> {
        let Some(Err(why)) = r else {
            return Ok(());
        };
        tracing::warn!(
            "console audit: {} refused {action} on {}",
            self.name(),
            self.t.cfg.id
        );
        let _ = TRAIL.try_with(|t| {
            let id = kafka::random_hex(16);
            t.audit.refused(&self.event(&id, action, ""), &why);
        });
        Err(ApiError(StatusCode::FORBIDDEN, why))
    }

    /// The user with their role, for the log.
    fn name(&self) -> String {
        match &self.role {
            Some(r) => format!("{} as {r}", self.who),
            None => self.who.clone(),
        }
    }

    fn event<'a>(&'a self, id: &'a str, action: &'a str, target: &'a str) -> Event<'a> {
        Event {
            id,
            who: &self.who,
            role: self.role.as_deref(),
            cluster: &self.t.cfg.id,
            action,
            target,
        }
    }

    /// Changes need writes allowed for this cluster.
    pub fn write(&self, action: &str, target: &str) -> Result<(), ApiError> {
        if !self.t.cfg.writes {
            return Err(ApiError(
                StatusCode::FORBIDDEN,
                "this console is read-only: start it with --allow-writes (or writes = true for this cluster)".into(),
            ));
        }
        self.change(action, target)
    }

    /// The same for a change to the console itself.
    pub fn change(&self, action: &str, target: &str) -> Result<(), ApiError> {
        let may = self.person.as_ref().map(|p| p.may_on(action, target));
        self.role_allows(action, may)?;
        if let Some(p) = &self.policy {
            let r = ASKED.try_with(|a| p.allow(self, action, target, a));
            // Every change comes with a request, or it does not happen.
            let r = r.unwrap_or_else(|_| Err("This change did not come from a request.".into()));
            r.map_err(|why| ApiError(StatusCode::FORBIDDEN, why))?;
        }
        tracing::info!(
            "console audit: {} {action} {}/{target}",
            self.name(),
            self.t.cfg.id
        );
        let _ = TRAIL.try_with(|t| {
            let id = kafka::random_hex(16);
            t.audit.begin(&self.event(&id, action, target));
            t.open.lock().unwrap().push((id, target.into()));
        });
        Ok(())
    }
}

/// An HTTP client with this console's timeouts and TLS (None: the public web CAs).
fn http(tls: Option<Arc<rustls::ClientConfig>>) -> Result<reqwest::ClientBuilder> {
    let tls = match tls {
        Some(t) => t,
        None => vayumq_client::tls::client_config(None, None, None)?,
    };
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .connect_timeout(Duration::from_secs(5))
        .use_preconfigured_tls((*tls).clone()))
}

/// The same for another build. `ca` (PEM) replaces the public web CAs. Never follows redirects.
pub fn http_client(ca: Option<&str>) -> Result<reqwest::Client> {
    let tls = vayumq_client::tls::client_config(ca, None, None)?;
    Ok(http(Some(tls))?
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

impl App {
    pub fn new(cfg: &Config, ext: &Extension) -> Result<Arc<App>> {
        let mut targets = vec![];
        for c in &cfg.clusters {
            let shared = (!c.login())
                .then(|| c.security(None))
                .transpose()?
                .map(|s| kafka::Cluster::new(&c.name, &c.bootstrap, s));
            targets.push(Arc::new(Target {
                cfg: c.clone(),
                shared,
                http: http(c.tls_config()?)?.build()?,
                connect: if c.connect.is_empty() {
                    vec![]
                } else {
                    // A redirect could carry the console's login to another host.
                    let h = http(c.tls_config()?)?
                        .redirect(reqwest::redirect::Policy::none())
                        .build()?;
                    c.connect
                        .iter()
                        .map(|k| crate::connect::Worker::new(k.clone(), h.clone()))
                        .collect()
                },
            }));
        }
        Ok(Arc::new(App {
            enterprise: ext.enterprise,
            audit: ext.audit.clone(),
            policy: ext.policy.clone(),
            ui: ext.ui.unwrap_or(&UI),
            targets,
            masker: Masker::new(&cfg.masks)?,
            router: Default::default(),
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
        let active = |l: &Arc<Login>| l.person.as_ref().is_none_or(|p| p.active());
        if let Ok(own) = AS.try_with(|(c, l)| (c == id).then(|| l.clone())) {
            return own.filter(active);
        }
        let t = Self::token(headers)?;
        let mut m = self.sessions.lock().unwrap();
        let now = Instant::now();
        let s = m.get_mut(&t)?;
        if s.expires < now || now.duration_since(s.seen) > SESSION_IDLE {
            m.remove(&t);
            return None;
        }
        s.seen = now;
        let login = s.logins.get(id).cloned();
        drop(m);
        login.filter(active)
    }

    /// Asks this console something as `login`, who is not in a browser. Every rule for people counts
    /// for them too: the role, the `Policy`, what is hidden, and the record. `path` starts with
    /// `/api/`. Only for a cluster where people log in.
    pub async fn call(
        &self,
        cluster: &str,
        login: Arc<Login>,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value, ApiError> {
        use tower::Service;
        let broken = |_| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the console could not answer".into(),
            )
        };
        if self.target(cluster)?.shared.is_some() {
            return Err(bad("this cluster has no login"));
        }
        let mut router = self.router.get().expect("invariant: set by serve").clone();
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .map_err(|_| bad("this can’t be asked"))?;
        let resp = AS
            .scope((cluster.into(), login), router.call(req))
            .await
            .unwrap_or_else(|e: Infallible| match e {});
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 64 << 20)
            .await
            .map_err(broken)?;
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
        if status.is_success() {
            return Ok(v);
        }
        let why = v["error"].as_str().unwrap_or(status.as_str());
        Err(ApiError(status, why.into()))
    }

    pub fn ctx(&self, headers: &HeaderMap, id: &str) -> Result<Ctx, ApiError> {
        let t = self.target(id)?;
        if let Some(k) = &t.shared {
            let creds = t.cfg.username.clone().zip(t.cfg.password());
            return Ok(Ctx {
                kafka: k.clone(),
                who: t.cfg.username.clone().unwrap_or("console".into()),
                creds,
                role: None,
                person: None,
                policy: self.policy.clone(),
                t,
            });
        }
        let l = self
            .login_of(headers, id)
            .ok_or_else(|| ApiError(StatusCode::UNAUTHORIZED, "log in to this cluster".into()))?;
        Ok(Ctx {
            kafka: l.kafka.clone(),
            creds: Some((l.user.clone(), l.password.clone())),
            who: match &l.person {
                Some(p) => p.audit().into(),
                None => format!("User:{}", l.user),
            },
            role: l.person.as_ref().map(|p| p.role().into()),
            person: l.person.clone(),
            policy: self.policy.clone(),
            t,
        })
    }

    /// What to hide from this user in messages.
    pub fn masker(&self, cx: &Ctx) -> Masker {
        let own = self.policy.as_ref().and_then(|p| p.masker(cx));
        own.unwrap_or_else(|| self.masker.clone())
    }

    /// Tells the audit about a sign-in or sign-out.
    pub fn tell(
        &self,
        who: &str,
        role: Option<&str>,
        cluster: &str,
        action: &str,
        error: Option<&str>,
    ) {
        let Some(a) = &self.audit else { return };
        let id = kafka::random_hex(16);
        a.begin(&Event {
            id: &id,
            who,
            role,
            cluster,
            action,
            target: "",
        });
        a.end(&id, error);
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
            drop(f);
            let wrong = msg.contains("SASL") || msg.contains("auth") || msg.contains("credentials");
            if wrong {
                let why = Some("wrong user name or password");
                self.tell(&format!("User:{user}"), None, id, "sign.in", why);
            }
            return Err(if wrong {
                ApiError(
                    StatusCode::UNAUTHORIZED,
                    "wrong user name or password".into(),
                )
            } else {
                ApiError(StatusCode::BAD_GATEWAY, msg)
            });
        }
        tracing::info!("console: User:{user} logged in to {} from {ip}", t.cfg.name);
        self.tell(&format!("User:{user}"), None, id, "sign.in", None);
        let login = Login {
            user: user.into(),
            password: password.into(),
            kafka: k,
            person: None,
        };
        Ok(self.remember(headers, vec![(id.into(), login)]))
    }

    /// Adds logins, by cluster id, to the browser's session. Returns the Set-Cookie value when
    /// that started a new session.
    pub fn remember(&self, headers: &HeaderMap, logins: Vec<(String, Login)>) -> Option<String> {
        let logins = logins.into_iter().map(|(id, l)| (id, Arc::new(l)));
        let now = Instant::now();
        let mut m = self.sessions.lock().unwrap();
        if let Some(s) = Self::token(headers)
            .and_then(|tok| m.get_mut(&tok))
            .filter(|s| s.expires > now)
        {
            s.logins.extend(logins);
            s.seen = now;
            return None;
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
                logins: logins.collect(),
            },
        );
        let secure = if self.https { "; Secure" } else { "" };
        Some(format!(
            "{COOKIE}={tok}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}",
            SESSION_TTL.as_secs()
        ))
    }

    pub fn logout(&self, headers: &HeaderMap, id: &str) {
        if let Some(t) = Self::token(headers)
            && let Some(s) = self.sessions.lock().unwrap().get_mut(&t)
            && let Some(l) = s.logins.remove(id)
        {
            let Some(p) = &l.person else {
                return self.tell(&format!("User:{}", l.user), None, id, "sign.out", None);
            };
            // One sign-in opened several clusters, so logging out closes all of them.
            let mut left = vec![id.to_string()];
            s.logins.retain(|c, l| {
                l.person.is_none() || {
                    left.push(c.clone());
                    false
                }
            });
            for c in left {
                self.tell(p.audit(), None, &c, "sign.out", None);
            }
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
        let run = watched(&app, req, next);
        match &app.audit {
            Some(audit) => {
                let trail = Trail {
                    audit: audit.clone(),
                    open: Mutex::default(),
                };
                TRAIL.scope(trail, async { settle(run.await).await }).await
            }
            None => run.await,
        }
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

/// Runs a request, and lets a `Policy` see all of it when it can change something.
async fn watched(app: &App, req: Request, next: Next) -> Response {
    if app.policy.is_none() || matches!(*req.method(), Method::GET | Method::HEAD) {
        return next.run(req).await;
    }
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, MOST_BODY).await else {
        return ApiError(
            StatusCode::PAYLOAD_TOO_LARGE,
            "this request is too large".into(),
        )
        .into_response();
    };
    let asked = Asked {
        method: parts.method.clone(),
        path: parts.uri.to_string(),
        body: body.clone(),
        passed: Default::default(),
    };
    let req = Request::from_parts(parts, Body::from(body));
    ASKED.scope(asked, next.run(req)).await
}

/// The content type of a file of the UI.
fn kind(path: &str) -> &'static str {
    match path.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("woff2") => "font/woff2",
        Some("png") => "image/png",
        Some("webp") => "image/webp",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The single-page app: files from ui/dist, and index.html for every client-side route.
async fn asset(State(app): State<Arc<App>>, req: Request) -> Response {
    let path = req.uri().path().trim_start_matches('/');
    let (file, path) = match app.ui.get_file(path) {
        Some(f) if !path.is_empty() => (f, path),
        _ if path.starts_with("api/") || path.starts_with("assets/") => {
            return ApiError(StatusCode::NOT_FOUND, "not found".into()).into_response();
        }
        _ => match app.ui.get_file("index.html") {
            Some(f) => (f, "index.html"),
            None => return (StatusCode::NOT_FOUND, "UI not built").into_response(),
        },
    };
    let ctype = kind(path);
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

pub async fn serve(cfg: Config, ext: Extension) -> Result<()> {
    let app = App::new(&cfg, &ext)?;
    let router = Router::new()
        .nest("/api", crate::api::routes().merge(ext.routes))
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .fallback(asset)
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app.clone());
    let _ = app.router.set(router.clone());
    let router = router.layer(tower_http::compression::CompressionLayer::new());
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
    fn every_file_of_the_ui_has_a_content_type() {
        fn files(d: &include_dir::Dir) -> Vec<String> {
            let mut all: Vec<_> = d.files().map(|f| f.path().display().to_string()).collect();
            all.extend(d.dirs().flat_map(files));
            all
        }
        for f in files(&UI) {
            assert_ne!(kind(&f), "application/octet-stream", "{f}");
        }
    }

    #[derive(Default)]
    struct Kept(Mutex<Vec<String>>);
    impl Audit for Kept {
        fn begin(&self, _: &Event) {}
        fn end(&self, id: &str, error: Option<&str>) {
            let line = format!("{id} {}", error.unwrap_or("ok"));
            self.0.lock().unwrap().push(line);
        }
        fn refused(&self, _: &Event, _: &str) {}
    }

    #[tokio::test]
    async fn each_change_ends_with_its_own_result() {
        async fn ends(status: StatusCode, answer: serde_json::Value) -> Vec<String> {
            let kept = Arc::new(Kept::default());
            let trail = Trail {
                audit: kept.clone(),
                open: Mutex::new(vec![("1".into(), "a".into()), ("2".into(), "b".into())]),
            };
            let resp = (status, axum::Json(answer.clone())).into_response();
            let after = TRAIL.scope(trail, settle(resp)).await;
            let body = axum::body::to_bytes(after.into_body(), 9999).await.unwrap();
            assert_eq!(body, answer.to_string(), "the answer stays as it was");
            std::mem::take(&mut *kept.0.lock().unwrap())
        }
        let ok = StatusCode::OK;
        assert_eq!(ends(ok, json!({"ok": true})).await, ["1 ok", "2 ok"]);
        let down = ApiError(StatusCode::BAD_GATEWAY, "down".into());
        assert_eq!(
            ends(down.0, json!({"error": down.1})).await,
            ["1 down", "2 down"]
        );
        // Access rules answer in order.
        let rules = json!({"results": [{"ok": true}, {"error": "no"}]});
        assert_eq!(ends(ok, rules).await, ["1 ok", "2 no"]);
        // Moves answer by partition of a topic.
        let row = |t, e| json!({"topic": t, "partition": 0, "error": e});
        let none = None::<&str>;
        let moves = json!({"results": [row("a", none), row("a", Some("no")), row("b", none)]});
        assert_eq!(ends(ok, moves).await, ["1 no", "2 ok"]);
    }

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
