// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Calls to the console's JSON API (docs/DESIGN.md §2).

export class ApiError extends Error {
  constructor(message: string, public status: number, public login = false) {
    super(message);
  }
}

export async function api<T = any>(path: string, method = "GET", body?: unknown): Promise<T> {
  const r = await fetch(`/api${path}`, {
    method,
    headers: body === undefined ? {} : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const v = await r.json().catch(() => ({ error: `${r.status} ${r.statusText}` }));
  if (!r.ok) throw new ApiError(v.error || r.statusText, r.status, !!v.login);
  return v as T;
}

export const enc = encodeURIComponent;

export type ClusterInfo = {
  id: string;
  name: string;
  bootstrap: string;
  login: boolean;
  user: string | null;
  /** Set when they came in with a company account. */
  role: string | null;
  sasl: string | null;
  tls: boolean;
  writes: boolean;
  /** Not empty: only names that start with one of these. */
  only: string[];
  /** May change users and ACLs. */
  manages: boolean;
  registry: boolean;
  /** Has Kafka Connect clusters. */
  connect: boolean;
  admin: boolean;
};
export type Session = { version: string; enterprise: boolean; clusters: ClusterInfo[] };

export type Overview = {
  kind: string;
  kind_label: string;
  cluster_id: string | null;
  name: string;
  bootstrap: string;
  brokers: number;
  controller: number;
  topics: number;
  partitions: number;
  under_replicated: number;
  offline: number;
  data_bytes: number | null;
  version?: string;
  fsync_before_ack?: boolean;
  ack_before_fsync_topics?: { topic: string; flush_messages: number }[];
  nodes?: { node_id?: number; uptime_s?: number; auto_repair_after_secs?: number | null; error?: string }[];
};

export type Broker = {
  id: number;
  host: string;
  port: number;
  rack: string | null;
  controller: boolean;
  leaders: number;
  replicas: number;
  bytes: number | null;
  disk_total: number | null;
  disk_usable: number | null;
  maintenance: boolean | null;
  /** It holds data but has no vote on which broker controls the cluster. */
  stores_only: boolean;
  fenced: boolean | null;
};
export type Brokers = { brokers: Broker[]; controller: number; partitions: number; under_replicated: number; offline: number; apis?: string[] };

export type TopicRow = {
  name: string;
  partitions: number;
  /** null: a partition does not answer. Not the same as 0. */
  messages: number | null;
  bytes: number | null;
  retention_ms: string | null;
  retention_bytes: string | null;
  cleanup_policy: string | null;
  internal: boolean;
  replication: number;
  under_replicated: number;
};

export type Partition = {
  partition: number;
  /** null: it does not answer. */
  start: number | null;
  end: number | null;
  /** Where the brokers' own copy starts. Older messages are in object storage. Only for topics that use it. */
  local?: number | null;
  bytes: number | null;
  leader: number;
  replicas: number[];
  isr: number[];
  offline: number[];
};
/** default_value: what a reset goes back to; null when the cluster does not say. */
export type Config = { name: string; value: string | null; default_value?: string | null; boolean?: boolean; source: string; read_only: boolean; sensitive: boolean; doc?: string | null };
export type Topic = TopicRow & { id: string; partition_list: Partition[]; configs: Config[] };

export type Group = { group: string; state: string; protocol_type: string; protocol: string; coordinator: number | null; members: number; topics: string[]; /** null: not known */ lag: number | null; committed: number };

/** Decoded with the Schema Registry (decoded), or why not (decode_error). */
export type Decoded = { text: string; schema_id: number; kind: "avro" | "json" | "protobuf"; message?: string | null };
export type Bytesish = { text?: string; b64?: string; size: number; cut?: boolean; masked?: boolean; decoded?: Decoded; decode_error?: string } | null;
export type Rec = { partition: number; offset: number; timestamp: number; key: Bytesish; value: Bytesish; headers: [string, Bytesish][] };
/** older, newer: where the pages around this one start (`before` and `after`), null at the ends. */
export type Page = { records: Rec[]; scanned: number; stopped: string | null; truncated: boolean; filtered: boolean; count: number; older: string | null; newer: string | null; /** Partitions that do not answer. */ away?: number[] };

export type Sample = { t: number; in: [number, number | null]; out: [number, number | null]; p50: number | null; p99: number | null; conns: number | null; topics?: Record<string, number[]> };

export type Moving = { topic: string; partition: number; from: number[]; to: number[]; adding: number[]; total: number | null; copied: number | null; };
export type Limit = { broker: boolean; name: string; key: string; value: string };
export type PlannedMove = { topic: string; partition: number; from: number[]; /** null: the cluster picks */ to: number[] | null; copy: number | null };
export type Plan = {
  moves: PlannedMove[];
  copies: number | null;
  copying: number;
  copy: number | null;
  under_replicated: string[];
  brokers: { id: number; rack: string | null; replicas: [number, number]; leaders: [number, number] | null; incoming: number }[];
};
export type MoveResults = { started: number; failed: number; results: { topic: string; partition: number; error: string | null }[] };
