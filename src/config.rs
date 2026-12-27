// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Command line and config file. One cluster can be given with flags alone; several clusters
//! and masking rules come from a TOML file (`--config`). Passwords are only referenced
//! (`password_env`, `password_file`), never written in the file.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::Parser;
use serde::Deserialize;

use crate::kafka::{Mechanism, Security};
use crate::mask::MaskRule;

#[derive(Parser, Debug)]
#[command(
    name = "vayu-console",
    version,
    about = "Web console for VayuMQ and other Kafka-compatible clusters"
)]
pub struct Args {
    /// Serve the console at ADDR. A non-loopback address needs --tls-cert/--tls-key and a login
    /// (SASL) on every cluster, or --insecure-no-auth
    #[arg(long, env = "VAYU_CONSOLE_LISTEN", default_value = "127.0.0.1:9080")]
    pub listen: String,
    /// Config file with clusters and masking rules (TOML)
    #[arg(long, env = "VAYU_CONSOLE_CONFIG", value_name = "FILE")]
    pub config: Option<String>,
    /// HTTPS certificate (PEM) for the console itself
    #[arg(
        long,
        env = "VAYU_CONSOLE_TLS_CERT",
        value_name = "PEM",
        requires = "tls_key"
    )]
    pub tls_cert: Option<String>,
    /// HTTPS private key (PEM) for the console itself
    #[arg(
        long,
        env = "VAYU_CONSOLE_TLS_KEY",
        value_name = "PEM",
        requires = "tls_cert"
    )]
    pub tls_key: Option<String>,
    /// Allow changes (create/delete topics, produce, edit configs, reset offsets, ACLs, users)
    #[arg(long, env = "VAYU_CONSOLE_ALLOW_WRITES")]
    pub allow_writes: bool,
    /// Serve without TLS or login on any address (trusted networks only)
    #[arg(long, env = "VAYU_CONSOLE_INSECURE_NO_AUTH")]
    pub insecure_no_auth: bool,

    /// One cluster from flags: its bootstrap servers, host:port[,host:port...]
    #[arg(long, env = "VAYU_CONSOLE_BOOTSTRAP", help_heading = "Cluster")]
    pub bootstrap: Option<String>,
    /// Name shown for that cluster
    #[arg(
        long,
        env = "VAYU_CONSOLE_NAME",
        default_value = "default",
        help_heading = "Cluster"
    )]
    pub name: String,
    /// Connect to the brokers with TLS
    #[arg(long, env = "VAYU_CONSOLE_KAFKA_TLS", help_heading = "Cluster")]
    pub tls: bool,
    /// CA (PEM) that signed the brokers', registry's and admin ports' certificates; implies --tls
    #[arg(
        long,
        env = "VAYU_CONSOLE_CA",
        value_name = "PEM",
        help_heading = "Cluster"
    )]
    pub ca: Option<String>,
    /// SASL mechanism: users log in with their own SASL user (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    #[arg(long, env = "VAYU_CONSOLE_SASL", help_heading = "Cluster")]
    pub sasl: Option<String>,
    /// Service account instead of per-user login (with --password-env)
    #[arg(long, env = "VAYU_CONSOLE_USERNAME", help_heading = "Cluster")]
    pub username: Option<String>,
    /// Environment variable holding the service account's password
    #[arg(long, env = "VAYU_CONSOLE_PASSWORD_ENV", help_heading = "Cluster")]
    pub password_env: Option<String>,
    /// Schema Registry URL
    #[arg(long, env = "VAYU_CONSOLE_REGISTRY", help_heading = "Cluster")]
    pub registry: Option<String>,
    /// Kafka Connect REST URL, shown read-only. Logins, several workers and changes: [[cluster.connect]] in --config
    #[arg(
        long,
        env = "VAYU_CONSOLE_CONNECT",
        value_name = "URL",
        help_heading = "Cluster"
    )]
    pub connect: Option<String>,
    /// VayuMQ admin ports (vayu start --admin), comma-separated URLs
    #[arg(
        long,
        env = "VAYU_CONSOLE_ADMIN",
        value_delimiter = ',',
        help_heading = "Cluster"
    )]
    pub admin: Vec<String>,
}

#[derive(Deserialize, Default, Debug)]
#[serde(deny_unknown_fields)]
struct File {
    listen: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    #[serde(default)]
    cluster: Vec<ClusterCfg>,
    #[serde(default)]
    mask: Vec<MaskRule>,
}

#[derive(Deserialize, Default, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ClusterCfg {
    #[serde(skip)]
    pub id: String,
    pub name: String,
    pub bootstrap: String,
    #[serde(default)]
    pub tls: bool,
    pub ca: Option<String>,
    /// Client certificate and key (mTLS to the brokers).
    pub cert: Option<String>,
    pub key: Option<String>,
    pub sasl: Option<String>,
    pub username: Option<String>,
    pub password_env: Option<String>,
    pub password_file: Option<String>,
    pub registry: Option<String>,
    #[serde(default)]
    pub connect: Vec<ConnectCfg>,
    #[serde(default)]
    pub admin: Vec<String>,
    #[serde(default)]
    pub writes: bool,
}

/// One Kafka Connect cluster: the REST URL of a worker (or of a load balancer in front of them).
#[derive(Deserialize, Default, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ConnectCfg {
    #[serde(skip)]
    pub id: String,
    pub name: String,
    pub url: String,
    /// HTTP Basic login of the console itself: Connect does not know the console's users.
    pub username: Option<String>,
    pub password_env: Option<String>,
    pub password_file: Option<String>,
    /// Allow changes here. The cluster's `writes` is needed too.
    #[serde(default)]
    pub writes: bool,
}

impl ConnectCfg {
    fn check(&mut self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("a [[cluster.connect]] entry needs a name");
        }
        let u = reqwest::Url::parse(&self.url)
            .ok()
            .filter(|u| matches!(u.scheme(), "http" | "https") && u.has_host());
        let Some(u) = u else {
            bail!(
                "connect {}: url must be http://HOST:PORT or https://HOST:PORT",
                self.name
            );
        };
        // The URL is shown in error messages, so it must not carry a password.
        if !u.username().is_empty() || u.password().is_some() {
            bail!(
                "connect {}: take the login out of the url and set username with password_env or password_file",
                self.name
            );
        }
        if u.query().is_some() || u.fragment().is_some() {
            bail!("connect {}: the url must not have a ? or # part", self.name);
        }
        self.url = self.url.trim_end_matches('/').to_string();
        if self.username.is_some() && self.password().is_none() {
            bail!(
                "connect {}: the username needs password_env or password_file",
                self.name
            );
        }
        if self.username.is_none() && (self.password_env.is_some() || self.password_file.is_some())
        {
            bail!("connect {}: a password needs a username", self.name);
        }
        Ok(())
    }

    pub fn password(&self) -> Option<String> {
        secret(&self.password_env, &self.password_file)
    }
}

/// A password from an environment variable or a file.
fn secret(env: &Option<String>, file: &Option<String>) -> Option<String> {
    if let Some(v) = env {
        return std::env::var(v).ok();
    }
    std::fs::read_to_string(file.as_ref()?)
        .ok()
        .map(|s| s.trim_end_matches(['\n', '\r']).to_string())
}

impl ClusterCfg {
    /// Each browser user logs in with their own SASL user (no service account configured).
    pub fn login(&self) -> bool {
        self.sasl.is_some() && self.username.is_none()
    }

    fn check(&mut self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("a cluster needs a name");
        }
        for hp in self.bootstrap.split(',').map(str::trim) {
            match hp.rsplit_once(':') {
                Some((h, p)) if !h.is_empty() && p.parse::<u16>().is_ok() => {}
                _ => bail!("cluster {}: {hp:?} is not host:port", self.name),
            }
        }
        if let Some(m) = &mut self.sasl {
            *m = m.to_ascii_uppercase();
            if m != "PLAIN" && Mechanism::from_name(m).is_none() {
                bail!(
                    "cluster {}: sasl must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512",
                    self.name
                );
            }
        }
        if self.username.is_some() && self.sasl.is_none() {
            bail!("cluster {}: a username needs sasl", self.name);
        }
        if self.username.is_some() && self.password().is_none() {
            bail!(
                "cluster {}: the service account needs password_env or password_file",
                self.name
            );
        }
        if self.ca.is_some() || self.cert.is_some() {
            self.tls = true;
        }
        let mut taken = vec![];
        for k in &mut self.connect {
            k.check()
                .with_context(|| format!("cluster {}", self.name))?;
            k.id = slug(&k.name, &taken);
            taken.push(k.id.clone());
        }
        Ok(())
    }

    /// The service account's password.
    pub fn password(&self) -> Option<String> {
        secret(&self.password_env, &self.password_file)
    }

    /// TLS client settings for brokers, registry and admin ports.
    pub fn tls_config(&self) -> Result<Option<Arc<rustls::ClientConfig>>> {
        if !self.tls {
            return Ok(None);
        }
        let c = vayumq_client::tls::client_config(
            self.ca.as_deref(),
            self.cert.as_deref(),
            self.key.as_deref(),
        )
        .with_context(|| format!("cluster {}", self.name))?;
        Ok(Some(c))
    }

    /// Connection security as `user` (None: the service account, or no SASL).
    pub fn security(&self, user: Option<(&str, &str)>) -> Result<Security> {
        let sasl = match (&self.sasl, user) {
            (Some(m), Some((u, p))) => Some((m.clone(), u.to_string(), p.to_string())),
            (Some(m), None) => self
                .username
                .clone()
                .zip(self.password())
                .map(|(u, p)| (m.clone(), u, p)),
            (None, _) => None,
        };
        Ok(Security {
            tls: self.tls_config()?,
            sasl,
        })
    }
}

pub struct Config {
    pub listen: SocketAddr,
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub clusters: Vec<ClusterCfg>,
    pub masks: Vec<MaskRule>,
    pub insecure_no_auth: bool,
}

impl Config {
    pub fn load(a: Args) -> Result<Config> {
        let mut f = match &a.config {
            Some(p) => toml::from_str::<File>(
                &std::fs::read_to_string(p).with_context(|| format!("read {p}"))?,
            )
            .with_context(|| format!("parse {p}"))?,
            None => File::default(),
        };
        if let Some(b) = &a.bootstrap {
            f.cluster.push(ClusterCfg {
                name: a.name.clone(),
                bootstrap: b.clone(),
                tls: a.tls,
                ca: a.ca.clone(),
                sasl: a.sasl.clone(),
                username: a.username.clone(),
                password_env: a.password_env.clone(),
                registry: a.registry.clone(),
                connect: a
                    .connect
                    .iter()
                    .map(|url| ConnectCfg {
                        name: "connect".into(),
                        url: url.clone(),
                        ..Default::default()
                    })
                    .collect(),
                admin: a.admin.clone(),
                ..Default::default()
            });
        }
        if f.cluster.is_empty() {
            bail!(
                "no cluster: pass --bootstrap HOST:PORT or --config FILE with [[cluster]] entries"
            );
        }
        let mut taken = vec![];
        for c in &mut f.cluster {
            c.check()?;
            c.writes |= a.allow_writes;
            c.id = slug(&c.name, &taken);
            taken.push(c.id.clone());
        }
        let listen = if a.listen != "127.0.0.1:9080" {
            a.listen.clone()
        } else {
            f.listen.unwrap_or(a.listen)
        };
        let listen: SocketAddr = listen
            .parse()
            .with_context(|| format!("--listen {listen} is not IP:PORT"))?;
        let (cert, key) = (a.tls_cert.or(f.tls_cert), a.tls_key.or(f.tls_key));
        let tls = match (cert, key) {
            (Some(c), Some(k)) => Some(crate::tls::server_config(&c, &k)?),
            (None, None) => None,
            _ => bail!("tls_cert and tls_key go together"),
        };
        let cfg = Config {
            listen,
            tls,
            clusters: f.cluster,
            masks: f.mask,
            insecure_no_auth: a.insecure_no_auth,
        };
        cfg.check_bind()?;
        Ok(cfg)
    }

    /// A console reachable from other machines needs HTTPS and a login on every cluster.
    fn check_bind(&self) -> Result<()> {
        if self.listen.ip().is_loopback() || self.insecure_no_auth {
            return Ok(());
        }
        if self.tls.is_none() {
            bail!(
                "a non-loopback console ({}) needs HTTPS: pass --tls-cert and --tls-key (or terminate TLS at the console \
                 and re-encrypt from your ingress), bind 127.0.0.1, or pass --insecure-no-auth",
                self.listen
            );
        }
        if let Some(c) = self.clusters.iter().find(|c| !c.login()) {
            bail!(
                "a non-loopback console needs a login on every cluster, but {} has {}: set sasl and remove the \
                 service account so users log in as themselves, or pass --insecure-no-auth",
                c.name,
                if c.sasl.is_none() {
                    "no SASL"
                } else {
                    "a service account"
                }
            );
        }
        Ok(())
    }
}

/// URL-safe id from a name, unique among `taken`.
fn slug(name: &str, taken: &[String]) -> String {
    let mut s: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    s = s.trim_matches('-').to_string();
    if s.is_empty() {
        s = "cluster".into();
    }
    let mut id = s.clone();
    let mut n = 2;
    while taken.contains(&id) {
        id = format!("{s}-{n}");
        n += 1;
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(extra: &[&str]) -> Args {
        Args::parse_from([&["vayu-console", "--bootstrap", "localhost:9092"], extra].concat())
    }

    #[test]
    fn bind_rules() {
        assert!(Config::load(args(&[])).is_ok());
        let e = Config::load(args(&["--listen", "0.0.0.0:9080"]))
            .err()
            .unwrap();
        assert!(e.to_string().contains("needs HTTPS"), "{e}");
        assert!(Config::load(args(&["--listen", "0.0.0.0:9080", "--insecure-no-auth"])).is_ok());
        assert!(Config::load(args(&["--sasl", "md5"])).is_err());
        assert!(
            Config::load(args(&["--sasl", "scram-sha-512", "--username", "svc"])).is_err(),
            "no password"
        );
        let c = Config::load(args(&["--sasl", "scram-sha-512"])).unwrap();
        assert!(c.clusters[0].login());
        assert_eq!(
            slug("Prod Mumbai!", &["prod-mumbai".into()]),
            "prod-mumbai-2"
        );
    }

    #[test]
    fn connect_entries() {
        let c = Config::load(args(&["--connect", "http://c:8083/"])).unwrap();
        let k = &c.clusters[0].connect[0];
        assert_eq!(
            (k.id.as_str(), k.url.as_str()),
            ("connect", "http://c:8083")
        );
        assert!(!k.writes, "a flag never opens connectors for changes");
        for bad in [
            "c:8083",
            "ftp://c",
            "http://",
            "http://u:pw@c:8083",
            "http://c?x=1",
        ] {
            let e = Config::load(args(&["--connect", bad])).err().unwrap();
            assert!(!format!("{e:#}").contains("pw@"), "{e:#}");
        }
        let file = |extra: &str| -> Result<()> {
            let mut c: File = toml::from_str(&format!(
                "[[cluster]]\nname='a'\nbootstrap='h:1'\n[[cluster.connect]]\nname='x'\nurl='http://c:1'\n{extra}"
            ))?;
            c.cluster[0].check()
        };
        assert!(file("writes = true").is_ok());
        assert!(file("username = 'svc'").is_err(), "no password");
        assert!(file("password_env = 'X'").is_err(), "no user");
        assert!(file("password = 'plain'").is_err(), "never in the file");
    }
}
