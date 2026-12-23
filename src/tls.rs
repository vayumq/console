// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The console's own HTTPS listener. Client configs come from vayumq_client::tls::client_config.

use std::sync::Arc;

use anyhow::{Context, Result};
use vayumq_client::tls::{certs, key, provider};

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
