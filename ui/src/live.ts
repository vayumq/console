// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Live traffic samples of one cluster (GET /live, Server-Sent Events), shared by every screen.

import { useSyncExternalStore } from "react";
import type { Sample } from "./api";

const MAX = 300;
type Feed = { samples: Sample[]; connected: boolean; es: EventSource | null; subs: Set<() => void>; snap: { samples: Sample[]; connected: boolean } };
const feeds = new Map<string, Feed>();

function feed(cluster: string): Feed {
  let f = feeds.get(cluster);
  if (f) return f;
  const nf: Feed = { samples: [], connected: false, es: null, subs: new Set(), snap: { samples: [], connected: false } };
  const publish = () => {
    nf.snap = { samples: nf.samples, connected: nf.connected };
    nf.subs.forEach((s) => s());
  };
  const es = new EventSource(`/api/clusters/${encodeURIComponent(cluster)}/live`);
  es.addEventListener("history", (e) => {
    nf.samples = (JSON.parse((e as MessageEvent).data) as Sample[]).slice(-MAX);
    nf.connected = true;
    publish();
  });
  es.onmessage = (e) => {
    nf.samples = [...nf.samples, JSON.parse(e.data) as Sample].slice(-MAX);
    nf.connected = true;
    publish();
  };
  es.onerror = () => {
    nf.connected = false;
    publish();
  };
  nf.es = es;
  feeds.set(cluster, nf);
  return nf;
}

/** Drop the feed (after a logout, so it reconnects as the next user). */
export function closeLive(cluster: string) {
  feeds.get(cluster)?.es?.close();
  feeds.delete(cluster);
}

export function useLive(cluster: string) {
  const f = feed(cluster);
  return useSyncExternalStore(
    (cb) => {
      f.subs.add(cb);
      return () => f.subs.delete(cb);
    },
    () => f.snap,
  );
}

/** Messages per second into each topic, from the newest sample that has per-topic rates. */
export function topicRates(samples: Sample[]): Record<string, number> {
  for (let i = samples.length - 1; i >= 0; i--) {
    const t = samples[i].topics;
    if (t) return Object.fromEntries(Object.entries(t).map(([k, v]) => [k, v[0] ?? 0]));
  }
  return {};
}
