// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Numbers, sizes and times as the console shows them.

const nf = new Intl.NumberFormat("en-US");
export const int = (n: number | null | undefined) => (n == null ? "–" : nf.format(Math.round(n)));

/** 18,432 -> 18.4k */
export function short(n: number | null | undefined): string {
  if (n == null) return "–";
  const a = Math.abs(n);
  if (a < 1000) return a < 10 && a % 1 ? n.toFixed(1) : String(Math.round(n));
  for (const [d, u] of [[1e9, "G"], [1e6, "M"], [1e3, "k"]] as const) {
    if (a >= d) return `${(n / d).toFixed(a / d < 100 ? 1 : 0)}${u}`;
  }
  return String(n);
}

export function bytes(n: number | null | undefined): string {
  if (n == null) return "–";
  const u = ["B", "KB", "MB", "GB", "TB", "PB"];
  let i = 0;
  let v = n;
  while (v >= 1000 && i < u.length - 1) {
    v /= 1000;
    i++;
  }
  return `${i === 0 ? v : v.toFixed(v < 100 ? 1 : 0)} ${u[i]}`;
}

/** retention.ms -> "7 days", "forever" */
export function duration(ms: string | number | null | undefined): string {
  if (ms == null || ms === "") return "–";
  const n = Number(ms);
  if (n < 0 || n >= 9.2e18) return "forever";
  const units: [number, string][] = [[86400e3, "day"], [3600e3, "hour"], [60e3, "minute"], [1e3, "second"]];
  for (const [d, u] of units) if (n >= d && n % d === 0) return `${n / d} ${u}${n / d === 1 ? "" : "s"}`;
  for (const [d, u] of units) if (n >= d) return `${(n / d).toFixed(1)} ${u}s`;
  return `${n} ms`;
}

/** cleanup.policy in plain words. */
export const cleanup = (p: string | null) => (p == null ? "–" : p.includes("compact") ? (p.includes("delete") ? "newest per key, then by age" : "keeps newest per key") : "deletes old data");

export const uptime = (s: number | undefined) => (s == null ? "–" : s >= 86400 ? `${Math.floor(s / 86400)}d ${Math.floor((s % 86400) / 3600)}h` : s >= 3600 ? `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m` : `${Math.floor(s / 60)}m`);

const pad = (n: number, w = 2) => String(n).padStart(w, "0");
/** 14:06:31.112 (local) */
export const clock = (t: number) => {
  const d = new Date(t);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
};
/** 2026-12-24 14:06:31.112 */
export const stamp = (t: number) => {
  const d = new Date(t);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${clock(t)}`;
};

/** The time alone today, with its date otherwise. */
export const when = (t: number) => (new Date(t).toDateString() === new Date().toDateString() ? clock(t) : stamp(t));

export const plural = (n: number, one: string, many = `${one}s`) => `${int(n)} ${n === 1 ? one : many}`;

/** Kafka's group states in plain words. */
const STATE: Record<string, string> = {
  stable: "running",
  empty: "stopped",
  preparingrebalance: "rebalancing",
  completingrebalance: "rebalancing",
  assigning: "rebalancing",
  reconciling: "rebalancing",
  notready: "not ready",
  dead: "gone",
};
export const groupState = (s: string) => STATE[s.toLowerCase()] ?? s.toLowerCase();

/** How long ago, roughly. */
export function ago(at: number): string {
  const m = Math.floor((Date.now() - at) / 60_000);
  return m < 1 ? "now" : m < 60 ? `${m} min ago` : m < 1440 ? `${Math.floor(m / 60)} h ago` : `${Math.floor(m / 1440)} d ago`;
}
