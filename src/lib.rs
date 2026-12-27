// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! vayu-console: a web console for VayuMQ and any Kafka-compatible cluster. See docs/DESIGN.md.
//! A library, so that another build can add its own routes (`web::Extension`).

mod api;
mod api_connect;
mod api_groups;
mod api_moves;
mod api_schedule;
mod api_schemas;
mod api_security;
pub mod config;
pub mod connect;
pub mod connect_secrets;
mod decode;
mod encode;
pub mod kafka;
pub mod mask;
mod registry;
mod scan;
mod tls;
pub mod web;

/// Runs until interrupted. Prints what went wrong and exits with 1 if it cannot start.
pub async fn run(
    args: config::Args,
    extend: impl FnOnce(&config::Config) -> anyhow::Result<web::Extension>,
) {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let r = async {
        let cfg = config::Config::load(args)?;
        let ext = extend(&cfg)?;
        web::serve(cfg, ext).await
    };
    if let Err(e) = r.await {
        eprintln!("vayu-console: {e:#}");
        std::process::exit(1);
    }
}
