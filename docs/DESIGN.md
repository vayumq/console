<!-- SPDX-License-Identifier: AGPL-3.0-only -->
<!-- Copyright (c) 2026 Cubiconix Technologies Private Limited -->

# VayuMQ Console: design

Status: v1 in progress. Built: shell, overview, brokers, topics, messages.

`vayu-console` is one small program that manages a VayuMQ cluster, or any cluster that speaks the
Kafka protocol (Apache Kafka, Redpanda, ...). It replaces the console inside the broker
(`src/console.rs`, `src/console/*.rs`, `ui/app.js`, about 9k lines in `vayumq/community`).

* Backend: Rust, axum + tokio. Kafka protocol through the `vayumq-client` crate.
* Frontend: React + TypeScript + Vite, built to static files and embedded in the binary.
* Talks to: the brokers (Kafka protocol), the Schema Registry (HTTP), and on VayuMQ the broker's
  read-only admin port (`vayu start --admin`: `/metrics`, `/v1/overview`, `/v1/schedule`, `/v1/live`).

## 1. Features

Sources read: the old console end to end; Redpanda Console (`reference/console`, BSL: features
inventoried only, nothing copied); AKHQ and kafka-ui (Apache-2.0) for ideas.

Columns: **Old** = old VayuMQ console. **RP free** / **RP paid** = Redpanda Console without / with
an enterprise licence. **AKHQ**. **v1** = ships in the first release of this console
(`later` = planned, `no` = not planned). "RP only" means it needs Redpanda's own admin API, so it
does not apply to other clusters.

### Cluster

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| Overview: brokers, topics, partitions, under-replicated, offline, stored bytes | yes | yes | | yes | yes |
| Live throughput chart (msg/s and bytes/s in and out) | yes (SSE) | RP only | | no | yes |
| Produce latency p50/p99, connections | built-in only | no | | no | yes, VayuMQ via admin port |
| Health checks / "needs attention" list | partial (status line) | no | | no | yes |
| Topic → consumer-group flow diagram | yes | no | | no | later (see 1.2) |
| Get-started checklist on an empty cluster | yes | no | | no | yes |
| Brokers: id, host, rack, leaders, replicas, size, controller, fenced | yes | yes | | yes | yes |
| Broker configs (read) | yes | yes | | yes | yes |
| Broker configs (edit dynamic ones) | no | no | | yes | later |
| API versions per broker | no | yes | | no | yes (in broker detail) |
| Cluster kind detection (VayuMQ / Kafka / Redpanda) | yes | yes | | no | yes |
| Several clusters in one console | yes (Settings UI) | no (one per process) | | yes (config) | yes (config file) |
| Diagnostics bundle (JSON: metadata, configs, offsets, no data) | yes | RP only (debug bundle) | | no | yes |
| Partition reassignment: per partition, list moves in progress | yes | yes (wizard, throttle) | | no | yes (per partition) |
| Reassignment wizard across brokers with throttle | no | yes | | no | later |
| Client quotas (DescribeClientQuotas) | no | yes | | no | yes (read-only) |

### Topics

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| List: messages, size, partitions, RF, retention, cleanup, URP, internal filter, search | yes | yes | | yes | yes |
| Per-topic live in-rate in the list | yes | no | | no | yes |
| Partitions: start/end offsets, leader, replicas, ISR, offline, size | yes | yes | | yes | yes |
| Segment internals (segments, segment bases, cleaned-to, per-partition rates) | built-in only | no | | no | no (see 1.2) |
| Configs with source, docs, grouped, human values | yes | yes | | yes | yes |
| Edit configs, reset to default | yes | yes | | yes | yes |
| Create / delete topic (typed confirm) | yes | yes | | yes | yes |
| Add partitions | yes | yes | | yes | yes |
| Delete records up to an offset (truncate) | yes | yes | | yes | yes |
| Consumers of a topic with lag | yes | yes | | yes | yes |
| ACLs that apply to a topic | no | no | | yes | yes |
| Topic documentation from git | no | yes | | no | no |
| Copy messages to another topic | no | no | | yes | later |

### Messages

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| Browse from newest / oldest / offset / time, one or all partitions | yes | yes | | yes | yes |
| Server-side filter: text in key/value/headers, JSON path = value, until time | yes | JS function | | yes (text) | yes (no JS: nothing user-supplied runs on the server) |
| Scan caps (records, bytes, 8 s) and "scanned N in T" | yes | yes | | no | yes |
| Live tail (SSE) | yes | yes | | yes | yes |
| Text / JSON / base64 views | yes | yes | | yes | yes, plus hex |
| CBOR, XML, MessagePack, Smile, uint decoders | no | yes | | no | later |
| Schema Registry decode: Avro, JSON Schema, Protobuf | built-in only | yes | | yes | yes |
| Protobuf from .proto files (no registry) | no | yes | | yes | later |
| Message detail, copy value, copy link to one message | yes | yes | | yes | yes |
| Export JSON / CSV | yes | yes | | yes | yes |
| Produce: key, value, headers, partition, tombstone | yes | yes | | yes | yes |
| Send a shown message again (prefilled produce) | yes | no | | yes | yes |
| Scheduled delivery when producing (VayuMQ) | yes | n/a | | n/a | yes (VayuMQ) |
| Data masking rules (regex / JSON field / topic regex), server-side | yes (Settings UI) | no | | yes | yes (config file, preview in UI) |

### Consumer groups

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| List: state, members, lag, protocol | yes | yes | | yes | yes |
| Detail: offsets per partition, lag, members and assignments | yes | yes | | yes | yes |
| Lag trend (catching up / falling behind) | yes | no | | no | yes |
| Reset offsets (earliest, latest, offset, time, shift) with preview | yes | yes | | yes | yes |
| Delete committed offsets of a topic | yes | yes | | yes | yes |
| Delete group | yes | yes | | yes | yes |
| Share groups (KIP-932) | no | no | | no | later |

### Schema Registry

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| Subjects, versions, schema text, diff between versions | built-in only | yes | | yes | yes, any registry URL |
| Compatibility: global and per subject, view and edit | built-in only | yes | | yes | yes |
| Register a version, check compatibility first | built-in only | yes | | yes | yes |
| Soft and hard delete | built-in only | yes | | yes | yes |
| References and referenced-by | built-in only | yes | | no | yes |
| Mode (READONLY / IMPORT), contexts | no | yes | | no | later |

### Security and access

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| Log in with the cluster's SASL user; broker ACLs apply | built-in only | yes | | no (own users) | yes |
| SCRAM users: list | yes | yes | | no | yes |
| SCRAM users: create, change password, delete | no | yes | | no | yes |
| ACLs: list, create, delete | yes | yes | | yes | yes |
| Broker-side roles (Redpanda RBAC) | n/a | RP only | | n/a | no |
| SSO / OIDC login to the console | enterprise seam | no | yes | yes | no (enterprise) |
| Console roles (RBAC) | enterprise seam | no | yes | yes | no (enterprise) |
| Audit log of changes | log line + seam | no | yes | yes | log line |
| Read-only unless started with writes allowed | yes | no | (RBAC) | (RBAC) | yes |

### Integrations and VayuMQ

| Feature | Old | RP free | RP paid | AKHQ | v1 |
|---|---|---|---|---|---|
| "Connect" page: settings snippets for apps, CLI, MCP | yes | no | | no | yes |
| Scheduled messages screen (VayuMQ) | yes | n/a | | n/a | yes, via admin port |
| Prometheus `/metrics` served by the console | built-in only | yes (own metrics) | | yes | no: the broker's admin port serves it |
| Kafka Connect: connectors, configs, pause, restart tasks | no | yes | | yes | later |
| ksqlDB | no | no | | yes | no |
| Redpanda transforms, Redpanda Connect, shadow links, SQL | n/a | RP only | | n/a | no |

### UI

| Feature | Old | RP free | AKHQ | v1 |
|---|---|---|---|---|
| Shareable URL for every view, including message filters | yes | yes | partial | yes |
| Command palette (Ctrl K) | yes | no | no | yes |
| Keyboard navigation | partial | no | no | yes |
| Dark theme | yes | yes | yes | later (brand is pure white; see questions) |
| Display preferences: number format, UTC / local time | yes | partial | no | yes |

### 1.1 v1 in one list

Overview (live chart, health, lag, brokers), Brokers (+ configs, API versions), Topics (list,
detail, partitions, configs edit, create, delete, add partitions, delete records, reassign one
partition, consumers, ACLs), Messages (browse, filters, tail, decode incl. registry, detail,
export, produce, send again, scheduled delivery on VayuMQ, masking), Consumer groups (list,
detail, lag trend, reset with preview, delete offsets, delete), Schemas (subjects, versions,
diff, compatibility, register, delete, references), Security (login as SASL user, SCRAM users
CRUD, ACLs CRUD, quotas read), Scheduled (VayuMQ), Connect snippets, Diagnostics bundle,
several clusters from a config file, command palette.

### 1.2 What the old console had that v1 drops or changes

1. **Console inside the broker** (`vayu start --console`). Users now run a second process (or a
   sidecar container). Also gone: the broker-internal path where the built-in console on a cluster
   node reached other nodes over the internal port (`cluster::forward_conn`).
2. **Segment internals** on the topic page (segment count, segment bases, compaction cleaned-to
   offset, per-partition byte rates) and the per-broker disk size of followers. The Kafka protocol
   does not carry them. They come back only if the admin port grows `GET /v1/topics/{t}`.
3. **Editing clusters in the browser** (Settings → Clusters, with SASL passwords saved to a 0600
   TOML file) and **editing masking rules in the browser**. v1 reads both from the config file;
   the UI shows them, tests a connection, and previews masking rules. Reason: a web form that
   writes credentials to disk is the riskiest part of the old console, and with per-user login the
   console no longer needs stored passwords for most setups.
4. **Console-local login users** (`vayu user add --data-dir ~/.config/vayu` for `vayu console`).
   Login is always the cluster's own SASL user. A cluster without SASL therefore has no login and
   may only be served on loopback (or with `--insecure-no-auth`).
5. **Enterprise seam** (`Extension`: features, `/ext/*` routes, RBAC `allow`, `audit`). Not built
   in v1 (no scaffolding for later); the audit log line stays. To be designed when the enterprise
   console is built against this repo.
6. **Flow diagram** (topics → groups) and the animated canvas chart. v1 shows the same facts as
   tables ("busiest topics", "consumer lag") and a plain SVG chart; the diagram can come back.
7. **Dark theme**: not in v1 unless the chosen direction asks for it.
8. **Console `/metrics`**: VayuMQ serves `/metrics` on its admin port now.
9. Schemas were shown only for the built-in cluster; v1 shows them for any registry (a gain).

## 2. HTTP API (SPA ↔ backend)

JSON over HTTPS, same origin. Errors are `{"error": "plain words"}` with a fitting status (400 bad
input, 401 login needed, 403 read-only or ACL denied, 404, 502 the cluster failed, 504 timeout).
Changes need `Content-Type: application/json` (cannot be sent cross-site without a preflight that
is never granted). Responses are `Cache-Control: no-store`.

Console-wide:

| Method | Path | What |
|---|---|---|
| GET | `/api/session` | `{version, clusters: [{id, name, kind, login: "sasl"/"none", user}], writes}` |
| POST | `/api/clusters/{c}/login` | `{username, password}` → sets the session cookie; tries a SASL handshake against the cluster |
| POST | `/api/clusters/{c}/logout` | drops that cluster's credentials from the session |
| GET | `/api/settings` | masking rules, config file path, per-cluster registry/admin URLs (no secrets) |
| POST | `/api/settings/masks/preview` | `{masks, topic, sample}` → `{masked}` |
| POST | `/api/clusters/test` | `{cluster}` → `{ok, kind, brokers, topics, ms}` or `{ok: false, error, hint}` |
| GET | `/healthz` | liveness for Docker / Kubernetes (no cluster call) |

Per cluster, prefix `/api/clusters/{c}`:

| Method | Path | What |
|---|---|---|
| GET | `/overview` | kind, version, cluster id, controller, counts, URP, offline, stored bytes, admin-port facts |
| GET | `/live` | SSE: `event: history` (last 5 min), then one sample every 1–3 s `{t, in:[msg,bytes], out, p50, p99, conns, topics:{name:[...]}}` |
| GET | `/brokers` · `/brokers/{id}` | brokers; one broker with configs and API versions |
| GET | `/topics` · POST `/topics` | list · create `{name, partitions, replication, configs}` |
| GET · DELETE | `/topics/{t}` | detail with partitions · delete |
| GET · PATCH | `/topics/{t}/configs` | all configs · `{set: {k: v}, delete: [k]}` |
| POST | `/topics/{t}/partitions` | `{count}` |
| POST | `/topics/{t}/delete-records` | `{partition?, offset?}` |
| POST | `/topics/{t}/reassign` | `{partition, replicas}` (null = cancel) |
| GET | `/topics/{t}/consumers` | groups with committed offsets on the topic and their lag |
| GET | `/topics/{t}/messages` | query: `from=latest/earliest/offset/time`, `at`, `partition`, `q`, `in=any/key/value/headers`, `path`, `eq`, `until`, `limit`, `value_bytes`, `scan` → `{records, next, scanned, stopped, truncated}` (old shape kept) |
| GET | `/topics/{t}/tail` | SSE, same filters; `data: {records, skipped}`; ends after 30 min |
| POST | `/topics/{t}/produce` | `{key, value, headers, partition?, tombstone?, deliver_at?, deliver_after_ms?}` |
| GET | `/groups` · `/groups/{g}` | list · detail with offsets, lag, members |
| DELETE | `/groups/{g}` | delete group |
| POST | `/groups/{g}/reset` | `{to, topic?, partitions?, dry_run}` → plan rows (dry run is a read) |
| POST | `/groups/{g}/offsets/delete` | `{topic, partitions?}` |
| GET | `/reassignments` | moves in progress |
| GET · POST | `/acls` | list · create one binding |
| POST | `/acls/delete` | delete exactly one binding |
| GET · POST | `/users` | SCRAM users · `{name, mechanism, password}` (create or change) |
| DELETE | `/users/{u}` | delete SCRAM credentials |
| GET | `/quotas` | client quotas |
| GET | `/schedule` | VayuMQ: scheduled messages from every node's admin port |
| GET | `/bundle` | diagnostics JSON (no message data, no secrets) |
| any | `/registry/*` | Schema Registry REST API, passed through for an allow-list of paths and methods, as the session's user |

Read-only mode rejects every non-GET route except `/login`, `/logout`, `/clusters/test`,
`/settings/masks/preview` and `/groups/{g}/reset` with `dry_run: true` (and registry
`compatibility` checks). Every change writes one audit log line
`console audit: User:meera topic.delete prod/orders.dlq: ok`.

Shapes follow the old console's JSON (`src/console/remote.rs`, `ops.rs`) so the logic and its
tests port over; only the routing changes (cluster in the path, not `?cluster=`).

## 3. Security model

Goal: the console never lets a browser user do more than their own Kafka credentials allow, and it
is safe by default when someone exposes it.

* **Login = the cluster's SASL user.** The login form posts username and password; the backend
  opens a Kafka connection with that SASL mechanism (PLAIN, SCRAM-SHA-256/512) and the login
  succeeds only if the broker accepts it. Every Kafka request of that browser session then runs on
  connections authenticated as that user, so the broker's ACLs decide what the user sees and may
  change. Registry and admin-port calls carry the same user as HTTP Basic (VayuMQ's registry and
  admin port check SASL users the same way).
* **Sessions**: 32 random bytes, cookie `HttpOnly; SameSite=Strict; Path=/` (+ `Secure` on HTTPS),
  12 h absolute, 1 h idle. The password stays in memory only (needed to open connections to other
  brokers and to reconnect), is never logged or written, and is dropped on logout or expiry along
  with the session's connections. A restart logs everyone out. Several clusters = one login each,
  kept in the same session.
* **No-login mode** only when nothing else is possible: a cluster without SASL, or a cluster config
  with a service account (`username` + `password_env`). Allowed on a loopback bind; anywhere else
  only with `--insecure-no-auth` (warned at start, shown as a banner).
* **Bind rule** (as the old console): a non-loopback `--listen` needs `--tls-cert/--tls-key` and
  login on every configured cluster, else the program refuses to start and says what to add.
* **Read-only by default.** `--allow-writes` (or `writes = true` per cluster in the config) enables
  changes; ACLs still apply on top.
* **Browser defences**: Host check on loopback binds (DNS rebinding), Origin check on every request,
  JSON-only changes (CSRF), strict CSP (`default-src 'self'`, no inline script), `frame-ancestors
  'none'`, `nosniff`, `no-referrer`. Login attempts are rate-limited per client IP (the broker
  also throttles).
* **TLS to the cluster**: rustls, system roots or a CA file, optional client certificate (mTLS),
  SNI from the bootstrap host. Registry and admin port over HTTPS with the same CA settings.
* **Data safety**: masking rules run on the server before records (raw or schema-decoded) leave
  the backend; raw bytes of a masked decoded record are withheld. Every read is capped (500
  records, 1 MiB per response, 64 KiB per value, 200k records scanned, 8 s); live tails end after
  30 minutes, at most 4 per session.
* **Secrets in config**: passwords only by reference (`password_env`, `password_file`); the API
  never returns them, only `has_password`.

## 4. Configuration and packaging

One cluster needs only flags (env vars `VAYU_CONSOLE_*` mirror them):

    vayu-console --bootstrap kafka-1:9092,kafka-2:9092 --tls --ca ca.pem --sasl SCRAM-SHA-512 \
                 --registry https://registry:8081 --admin https://vayu-1:9644,https://vayu-2:9644 \
                 --listen 127.0.0.1:9080 [--allow-writes]

Several clusters and masking rules: `--config console.toml`:

    listen = "0.0.0.0:9080"
    tls_cert = "/etc/vayu-console/tls.crt"
    tls_key = "/etc/vayu-console/tls.key"

    [[cluster]]
    name = "prod-mumbai"
    bootstrap = "vayu-1:9092,vayu-2:9092,vayu-3:9092"
    tls = true
    ca = "/etc/vayu-console/ca.pem"
    sasl = "SCRAM-SHA-512"          # users log in with their own SASL user
    registry = "https://vayu-1:8081"
    admin = ["https://vayu-1:9644", "https://vayu-2:9644", "https://vayu-3:9644"]
    writes = false

    [[mask]]
    field = "email"
    topic = "^customers\\."

**Build**: `npm --prefix ui ci && npm --prefix ui run build` writes `ui/dist`; `cargo build
--release` embeds it (`include_dir`, served with gzip). No Node at runtime. In development Vite's
dev server proxies `/api` to the backend.

**Binary**: `vayu-console` for Linux (amd64, arm64; static musl, rustls, no OpenSSL) and macOS.
Target under 15 MB. Frontend budget 250 KiB gzipped (React + TanStack Router + Query is ~80 KiB of
that).

**Docker**: multi-stage (node, rust, `gcr.io/distroless/cc-debian13:nonroot`, like the broker),
one binary, non-root, port 9080. Until vayumq-client is on crates.io, copy its crates to
`.vayumq/crates` before `docker build`. Health: `/healthz` (Kubernetes probes; distroless has no
shell for a `HEALTHCHECK`).

**Helm** (`deploy/helm/vayu-console`), values:

    image: { repository: vayumq/console, tag: "" }   # tag defaults to the chart's appVersion
    config: |                                        # console.toml, rendered into a ConfigMap
      [[cluster]] ...
    existingSecret: ""        # Secret with SASL service passwords / TLS, mounted at /etc/vayu-console
    allowWrites: false
    tls: { secretName: "" }   # serve HTTPS from this cert; required unless ingress terminates TLS
    service: { type: ClusterIP, port: 9080 }
    ingress: { enabled: false, className: "", hosts: [], tls: [] }
    resources: { requests: { cpu: 50m, memory: 64Mi }, limits: { memory: 256Mi } }
    # The pod runs as uid 65532 with a read-only root filesystem; tls.secretName is required.

TLS ends at the console: either the console serves HTTPS itself, or the ingress re-encrypts to
it. There is no "trust the proxy" flag: anything inside the cluster could forge
`X-Forwarded-Proto`.

## 5. Code layout

    src/main.rs, config.rs   flags, console.toml, the bind rule
    src/web.rs               sessions, login, Host/Origin checks, headers, static files, TLS listener
    src/api.rs               routes and handlers
    src/kafka/               admin layer (metadata cache, leaders, offsets, groups, configs, ACLs);
                             moves into vayumq-client phase 2. Connections come from vayumq-client.
    src/scan.rs, mask.rs     message scan, filters, tail, produce, masking; no console-only deps
    src/decode.rs            (next) registry wire format; no console-only deps, later crates/vayumq-schema
    ui/                      Vite + React + TS, TanStack Router + Query, CSS modules

## 6. Visual directions

`docs/mockups/` holds three directions, each showing overview, topic list and topic messages:

* **A, Ledger** (`a-ledger.png`): top navigation, hairline rules and no boxes, figures in DM Mono
  like a printed statement, message list with a detail column on the right. Calmest and most
  conventional.
* **B, Pane** (`b-pane.png`): sidebar with keyboard hints, a path line like a shell prompt, dense
  rows, health "checks" list, messages as a mono log with a pager below. Densest, most
  keyboard-first.
* **C, Instrument** (`c-instrument.png`): large figures with a trace under each, a plain-language
  headline ("prod-mumbai is healthy"), messages shown as JSON fields rather than raw rows. Most
  visual, least dense.

All use white, ink, saffron (#FF9933 / #E8590C) only for the live line, the selection and
warnings, DM Mono for numbers and code; no icons, gradients or cards with shadows.

Picked: **B**, with C's one-line health headline above the metric row of the overview. Text is
IBM Plex Sans (OFL), numbers and code DM Mono, both embedded. Dark theme comes after v1.

## 7. Follow-ups

* Admin port: per-node fenced/maintenance in `/v1/overview`, and `/v1/topics/{t}` segment details.
* vayumq-client: `DescribeClientQuotas` is not in its API list yet (needed for the quotas view).
* Dark theme.
