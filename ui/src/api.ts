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
  sasl: string | null;
  tls: boolean;
  writes: boolean;
  registry: boolean;
  admin: boolean;
};
export type Session = { version: string; clusters: ClusterInfo[] };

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
  nodes?: { node_id?: number; uptime_s?: number; error?: string }[];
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
  fenced: boolean | null;
};
export type Brokers = { brokers: Broker[]; controller: number; partitions: number; under_replicated: number; offline: number; apis?: string[] };

export type TopicRow = {
  name: string;
  partitions: number;
  messages: number;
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
  start: number;
  end: number;
  bytes: number | null;
  leader: number;
  replicas: number[];
  isr: number[];
  offline: number[];
};
export type Config = { name: string; value: string | null; source: string; read_only: boolean; sensitive: boolean; doc?: string | null };
export type Topic = TopicRow & { id: string; partition_list: Partition[]; configs: Config[] };

export type Group = { group: string; state: string; protocol_type: string; members: number; topics: string[]; lag: number; committed: number };

/** Decoded with the Schema Registry (decoded), or why not (decode_error). */
export type Decoded = { text: string; schema_id: number; kind: "avro" | "json" | "protobuf" };
export type Bytesish = { text?: string; b64?: string; size: number; cut?: boolean; decoded?: Decoded; decode_error?: string } | null;
export type Rec = { partition: number; offset: number; timestamp: number; key: Bytesish; value: Bytesish; headers: [string, Bytesish][] };
export type Page = { records: Rec[]; scanned: number; stopped: string | null; truncated: boolean; filtered: boolean; count: number };

export type Sample = { t: number; in: [number, number | null]; out: [number, number | null]; p50: number | null; p99: number | null; conns: number | null; topics?: Record<string, number[]> };
