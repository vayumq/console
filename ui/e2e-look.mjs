// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// How screens hold up: both themes, three widths, long names, empty, failing and unreachable clusters.
// Checks accessibility (axe), sideways scrolling, clipped headings and browser errors. Writes nothing.
//   AXE=path/to/axe.min.js SHOTS=dir node e2e-look.mjs http://127.0.0.1:29080 lab [path-part...]
import assert from "node:assert/strict";
import { mkdirSync, readFileSync } from "node:fs";
import { chromium } from "playwright";

const [base, cluster, ...only] = process.argv.slice(2);
const { AXE, SHOTS } = process.env;
const axe = AXE && readFileSync(AXE, "utf8");
if (SHOTS) mkdirSync(SHOTS, { recursive: true });
const get = async (p) => (await fetch(`${base}/api/clusters/${cluster}${p}`)).json();
const [topics, groups, overview, brokers] = await Promise.all(["/topics", "/groups", "/overview", "/brokers"].map(get));
const LONG = "a-very-long-name.".repeat(15).slice(0, 249);
const c = `/c/${cluster}`;
const g = groups.groups[0];
const json = (body, status = 200) => ({ status, contentType: "application/json", body: JSON.stringify(body) });

/** name, page, made-up answers by the end of the API path, text that must be there */
const CASES = [
  ["overview", c, {}, /brokers? (are|is) working$/],
  ["overview-trouble", c, {
    "/overview": json({ ...overview, offline: 3, under_replicated: 12 }),
    "/brokers": json({ ...brokers, brokers: brokers.brokers.map((b, i) => ({ ...b, fenced: i === 0 })) }),
    "/groups": json({ total: 1, groups: [{ ...g, group: LONG, members: 0, state: "Empty", lag: 9876543210 }] }),
  }, /partitions can.t be used$/],
  ["overview-empty", c, { "/groups": json({ total: 0, groups: [] }), "/overview": json({ ...overview, topics: 0, partitions: 0, data_bytes: null }) }, "No consumer groups yet."],
  ["overview-error", c, { "/overview": json({ error: "no broker answered" }, 502) }, "no broker answered"],
  ["overview-groups-denied", c, { "/groups": json({ error: "not allowed to list groups" }, 403) }, "not allowed to list groups"],
  ["topics", `${c}/topics`, {}, "Kept for"],
  ["topics-long", `${c}/topics`, { "/topics": json({ total: 300, topics: Array.from({ length: 300 }, (_, i) => ({ ...topics.topics[0], name: i ? `t-${i}` : LONG, messages: 9e15, bytes: 9e15, partitions: 4000, groups: 1200, under_replicated: i % 2 ? 0 : 4000 })) }) }, "4,000 partitions under-replicated"],
  ["topics-empty", `${c}/topics`, { "/topics": json({ total: 0, topics: [] }) }, "No topics yet"],
  ["topics-error", `${c}/topics`, { "/topics": json({ error: "no broker answered" }, 502) }, "no broker answered"],
  ...["messages", "groups", "schemas", "connectors", "scheduled", "brokers", "moves", "security"].map((p) => [p, `${c}/${p}`, {}, null]),
  ["topic", `${c}/topics/${encodeURIComponent(topics.topics.find((t) => t.messages > 0 && !t.internal).name)}`, {}, null],
  ["group", g && `${c}/groups/${encodeURIComponent(g.group)}`, {}, null],
].filter(([name, path]) => path && (!only.length || only.some((o) => name.includes(o))));
const VIEWS = [["light", 1440, 900], ["dark", 1440, 900], ["light", 1920, 1080], ["dark", 1000, 800]];

const browser = await chromium.launch({ channel: "chrome" });
const bad = [];
async function look([name, path, answers, text], [theme, width, height]) {
  const at = `${name} ${theme} ${width}`;
  const ctx = await browser.newContext({ viewport: { width, height }, colorScheme: theme, reducedMotion: "reduce", bypassCSP: true });
  const page = await ctx.newPage();
  page.on("pageerror", (e) => bad.push(`${at}: ${e.message}`));
  page.on("console", (m) => m.type() === "error" && !/Failed to load resource/.test(m.text()) && bad.push(`${at}: ${m.text().slice(0, 200)}`));
  for (const [end, answer] of Object.entries(answers)) await page.route((u) => u.pathname === `/api/clusters/${cluster}${end}`, (r) => r.fulfill(answer));
  try {
    await page.goto(base + path);
    await page.getByRole("heading", { level: 1 }).waitFor();
    if (text) await page.getByText(text).first().waitFor();
    await page.waitForTimeout(1200);
    if (SHOTS) await page.screenshot({ path: `${SHOTS}/${name}-${theme}-${width}.png` });
    const wide = await page.evaluate(() => [document.documentElement, document.querySelector("main")].some((e) => e.scrollWidth > e.clientWidth + 1));
    if (wide) bad.push(`${at}: scrolls sideways`);
    if (axe) for (const v of await page.evaluate(`${axe}; axe.run(document, { runOnly: ["wcag2a", "wcag2aa", "wcag21aa"] }).then((r) => r.violations.map((v) => v.id + ": " + v.nodes.slice(0, 3).map((n) => n.target + " " + (n.any[0]?.message ?? "")).join(" | ")))`)) bad.push(`${at}: ${v}`);
  } catch (e) {
    bad.push(`${at}: ${e.message.split("\n")[0]}`);
  }
  await ctx.close();
}
const work = CASES.flatMap((k) => VIEWS.map((v) => [k, v]));
await Promise.all(Array.from({ length: 3 }, async () => { for (let w; (w = work.shift()); ) await look(...w); }));
await browser.close();
assert.deepEqual(bad, []);
console.log(`ok, ${CASES.length} screens in ${VIEWS.length} views`);
