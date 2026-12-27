// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

use clap::Parser;

#[tokio::main]
async fn main() {
    vayu_console::run(vayu_console::config::Args::parse(), |_| {
        Ok(Default::default())
    })
    .await;
}
