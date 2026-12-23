// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The binary embeds ui/dist (built with `npm --prefix ui run build`). Without it, embed a page
//! that says so, so `cargo build` and `cargo test` work before the UI is built.

fn main() {
    let dist = std::path::Path::new("ui/dist");
    println!("cargo::rerun-if-changed=ui/dist");
    if !dist.join("index.html").exists() {
        std::fs::create_dir_all(dist).expect("create ui/dist");
        std::fs::write(
            dist.join("index.html"),
            "<!doctype html><title>vayu-console</title><p>The UI is not built: run <code>npm --prefix ui ci &amp;&amp; npm --prefix ui run build</code>, then rebuild.",
        )
        .expect("write ui/dist/index.html");
    }
}
