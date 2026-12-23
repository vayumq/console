// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! TLS with rustls (ring provider) from PEM files: the console's own HTTPS listener, and client
//! configs for brokers, the Schema Registry and admin ports (a CA file, or the public web roots,
//! which vayumq_client::tls::client_config does not offer).

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use rustls::RootCertStore;
use vayumq_client::tls::{certs, key, provider};

/// Trust `ca` (PEM file), or the public web CAs when there is none.
pub fn roots(ca: Option<&str>) -> Result<RootCertStore> {
    let Some(path) = ca else {
        return Ok(RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        });
    };
    let mut r = RootCertStore::empty();
    for c in certs(path)? {
        r.add(c)
            .with_context(|| format!("bad CA certificate in {path}"))?;
    }
    Ok(r)
}

/// The console's HTTPS listener.
pub fn server_config(cert: &str, key_path: &str) -> Result<Arc<rustls::ServerConfig>> {
    let mut c = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs(cert)?, key(key_path)?)
        .context("TLS certificate and key do not match")?;
    c.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(c))
}

/// Client config: trust `ca` (or the web roots), optional client certificate (mTLS).
pub fn client_config(
    ca: Option<&str>,
    cert: Option<&str>,
    key_path: Option<&str>,
) -> Result<rustls::ClientConfig> {
    let b = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots(ca)?);
    Ok(match (cert, key_path) {
        (Some(c), Some(k)) => b.with_client_auth_cert(certs(c)?, key(k)?)?,
        (None, None) => b.with_no_client_auth(),
        _ => bail!("a client certificate needs both cert and key"),
    })
}
