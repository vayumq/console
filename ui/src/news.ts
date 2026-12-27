// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// What the cutout tells: problems that came, problems that went, and what this person did. Also which problems
// they cleared. Kept for this browser tab only, for each cluster and login, and forgotten at log-out.

import { useSyncExternalStore } from "react";

/** One thing that needs care. `id` says what kind it is, `n` and `who` how much of it there is, so that a cleared
 *  problem can come back when it grows. `soft`: measured by this tab, so it comes and goes with it. */
export type Issue = { id: string; n: number; who: string[]; text: string; to: string; label: string; bad?: boolean; soft?: boolean };
type Size = { n: number; who: string[] };
export type Note = { text: string; ok: boolean; at: number; own?: boolean; to?: string };
export type News = { cleared: Record<string, Size>; known: Record<string, Size & { text: string }> | null; notes: Note[]; seen: number };

const KEEP = 30;
export const NONE: News = { cleared: {}, known: null, notes: [], seen: 0 };

const grown = (i: Size, was?: Size) => !was || i.n > was.n || i.who.some((w) => !was.who.includes(w));
export const fresh = (s: News, issues: Issue[]) => issues.filter((i) => grown(i, s.cleared[i.id]));
const add = (s: News, notes: Note[]): News => ({ ...s, notes: [...notes, ...s.notes].slice(0, KEEP) });

/** The next state after a look at the cluster. The first look only learns what is there. */
export function look(s: News, issues: Issue[], at: number): News {
  const now = new Map(issues.map((i) => [i.id, i]));
  // What was cleared stays cleared only as far as it is still there: broken again later is news again.
  const cleared: News["cleared"] = {};
  for (const [id, c] of Object.entries(s.cleared)) {
    const i = now.get(id);
    if (i) cleared[id] = { n: Math.min(c.n, i.n), who: c.who.filter((w) => i.who.includes(w)) };
    else if (id === "behind") cleared[id] = c;
  }
  const hard = issues.filter((i) => !i.soft);
  const known = Object.fromEntries(hard.map((i) => [i.id, { n: i.n, who: i.who, text: i.text }]));
  const notes: Note[] = [];
  if (s.known) {
    for (const i of hard) if (grown(i, s.known[i.id])) notes.push({ text: i.text, ok: false, at, to: i.to });
    for (const [id, k] of Object.entries(s.known)) if (!now.has(id)) notes.push({ text: `Solved: ${k.text.split(/[.:](?: |$)/)[0]}`, ok: true, at });
  }
  return add({ ...s, cleared, known }, notes);
}
export const clear = (s: News, issues: Issue[], at: number): News => ({ ...s, cleared: Object.fromEntries(issues.map((i) => [i.id, { n: i.n, who: i.who }])), notes: [], seen: at });
export const own = (s: News, text: string, ok: boolean, at: number) => add(s, [{ text, ok, at, own: true }]);
export const unseen = (s: News) => s.notes.filter((x) => !x.own && x.at > s.seen).length;

let key = "";
let state = NONE;
const subs = new Set<() => void>();
const name = (cluster: string, user?: string | null) => `vayu-news ${cluster} ${user ?? ""}`;
export function change(f: (s: News) => News) {
  const next = f(state);
  if (JSON.stringify(next) === JSON.stringify(state)) return;
  state = next;
  // Storage can be switched off in the browser; it then lasts until the page is closed.
  try {
    sessionStorage.setItem(key, JSON.stringify(state));
  } catch {}
  subs.forEach((x) => x());
}
/** Turn to the news of this cluster and login. */
export function tune(cluster: string, user?: string | null) {
  if (key === name(cluster, user)) return;
  key = name(cluster, user);
  state = NONE;
  try {
    state = { ...NONE, ...JSON.parse(sessionStorage.getItem(key) ?? "{}") };
  } catch {}
}
export function forget(cluster: string, user?: string | null) {
  try {
    sessionStorage.removeItem(name(cluster, user));
  } catch {}
  key = "";
  state = NONE;
}
export const useNews = () => useSyncExternalStore((s) => (subs.add(s), () => subs.delete(s)), () => state);
