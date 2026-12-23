# Contributing

Build (Rust 2024, Node 24):

```sh
(cd ui && npm ci && npm run build)
cargo build --release
```

`vayumq-client` and `vayumq-protocol` are not on crates.io yet. Point Cargo at a VayuMQ checkout in
a local, gitignored `.cargo/config.toml`:

```toml
[patch.crates-io]
vayumq-client = { path = "/path/to/vayumq/crates/vayumq-client" }
vayumq-protocol = { path = "/path/to/vayumq/crates/vayumq-protocol" }
```

Develop with `cargo run -- --bootstrap localhost:9092 --allow-writes` and `cd ui && npm run dev`
(port 49173, proxies `/api` to the console on 49080: add `--listen 127.0.0.1:49080`).

Before sending a change: `cargo fmt --check && cargo clippy --all-targets && cargo test` and
`cd ui && npm run check`. Every file starts with the SPDX and copyright header. Contributions
need the VayuMQ CLA.
