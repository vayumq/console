# VayuMQ console: `docker build -t vayu-console .` (see CONTRIBUTING.md for the client crates)
FROM node:24-slim AS ui
WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui ./
RUN npm run build

FROM rust:1-slim-trixie AS build
ARG CARGO_BUILD_JOBS
WORKDIR /src
# Until vayumq-client is on crates.io: its crates, copied into .vayumq/crates before the build.
COPY .vayumq/crates /vayumq/crates
RUN mkdir .cargo && printf '[patch.crates-io]\nvayumq-client = { path = "/vayumq/crates/vayumq-client" }\nvayumq-protocol = { path = "/vayumq/crates/vayumq-protocol" }\n' > .cargo/config.toml
COPY Cargo.toml Cargo.lock build.rs ./
COPY src src
COPY --from=ui /ui/dist ui/dist
RUN cargo build --release --locked

# glibc + libgcc only, runs as uid 65532, no shell.
FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.vendor="Cubiconix Technologies Private Limited" \
      org.opencontainers.image.description="VayuMQ console" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /src/target/release/vayu-console /usr/local/bin/vayu-console
# Off loopback the console needs HTTPS and logins (or --insecure-no-auth): give it
# VAYU_CONSOLE_TLS_CERT / VAYU_CONSOLE_TLS_KEY and a cluster with SASL.
ENV VAYU_CONSOLE_LISTEN=0.0.0.0:9080
EXPOSE 9080
ENTRYPOINT ["/usr/local/bin/vayu-console"]
