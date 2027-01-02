# VayuMQ console

Web console for VayuMQ and other Kafka-compatible clusters.

Download it from [Releases](https://github.com/vayumq/console/releases/latest) (Linux x86_64 and aarch64,
macOS on Apple silicon) and run:

```sh
vayu-console --bootstrap localhost:9092
```

Or with Docker on Linux:

```sh
docker run --rm --network host ghcr.io/vayumq/console --listen 127.0.0.1:9080 --bootstrap localhost:9092
```

Then open http://127.0.0.1:9080. Options: `vayu-console --help`. Design and security model:
[docs/DESIGN.md](docs/DESIGN.md). Building: [CONTRIBUTING.md](CONTRIBUTING.md).

Licensed under AGPL-3.0-only. Copyright (c) 2026-2027 The VayuMQ Authors.
