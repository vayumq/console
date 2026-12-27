// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Light or dark: the computer's own choice unless this browser was told otherwise.

import { useSyncExternalStore } from "react";

export type Theme = "auto" | "light" | "dark";
const KEY = "vayu-theme";
const dark = matchMedia("(prefers-color-scheme: dark)");
const subs = new Set<() => void>();
// Storage can be switched off in the browser; the choice then lasts until the page is closed.
let chosen: Theme = "auto";
try {
  const t = localStorage.getItem(KEY);
  if (t === "light" || t === "dark") chosen = t;
} catch {}

function apply() {
  document.documentElement.dataset.theme = chosen === "auto" ? (dark.matches ? "dark" : "light") : chosen;
}
apply();
dark.addEventListener("change", () => (apply(), subs.forEach((s) => s())));

export function setTheme(t: Theme) {
  chosen = t;
  try {
    localStorage.setItem(KEY, t);
  } catch {}
  apply();
  subs.forEach((s) => s());
}
const sub = (s: () => void) => (subs.add(s), () => subs.delete(s));
export const useTheme = () => useSyncExternalStore(sub, () => chosen);
/** Whether the page is dark just now, whoever decided it. */
export const useDark = () => useSyncExternalStore(sub, () => document.documentElement.dataset.theme === "dark");
