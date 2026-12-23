// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! vayu-console: a web console for VayuMQ and any Kafka-compatible cluster. See docs/DESIGN.md.

mod api;
mod api_groups;
mod api_schedule;
mod api_schemas;
mod api_security;
mod config;
mod decode;
mod kafka;
mod mask;
mod registry;
mod scan;
mod tls;
mod web;

use clap::Parser;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let r = match config::Config::load(config::Args::parse()) {
        Ok(cfg) => web::serve(cfg).await,
        Err(e) => Err(e),
    };
    if let Err(e) = r {
        eprintln!("vayu-console: {e:#}");
        std::process::exit(1);
    }
}
