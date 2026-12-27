// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// What only VayuMQ (or a new Kafka) has: share and Streams groups, object storage, restarting a broker safely.
// Usage: node e2e-vayu.mjs [base URL] [cluster id]   against three brokers with the groups mail-workers (share)
// and click-counter (streams) and the topic archive in object storage. RESTART="command {id}" also restarts the broker.
import assert from "node:assert/strict";
import { execSync } from "node:child_process";
import { chromium } from "playwright";

const base = process.argv[2] ?? "http://127.0.0.1:21080";
const cluster = process.argv[3] ?? "practice";
const c = `${base}/c/${cluster}`;
const get = async (path) => (await fetch(`${base}/api/clusters/${cluster}${path}`)).json();
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, reducedMotion: "reduce" });
page.setDefaultTimeout(15000);
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
const shot = (name) => process.env.SHOTS && page.screenshot({ path: `${process.env.SHOTS}/vayu-${name}.png` });
const step = (s) => console.log(`- ${s}`);

step("a share group is running, not dead, and cannot be reset from here");
await page.goto(`${c}/groups`);
const row = page.getByRole("row", { name: /mail-workers/ });
await row.getByText("shared queue").waitFor();
await row.getByText("running", { exact: true }).waitFor();
await page.getByRole("row", { name: /click-counter/ }).getByText("Streams app").waitFor();
await shot("groups");
await row.getByRole("link").click();
await page.getByText("A share group: any member can take the next message").waitFor();
assert.equal(await page.getByRole("button", { name: /^Reset/ }).count(), 0);
await page.getByRole("columnheader", { name: "done up to" }).waitFor();
await shot("share");
const refused = await fetch(`${base}/api/clusters/${cluster}/groups/mail-workers/reset`, { method: "POST", headers: { "content-type": "application/json", origin: base }, body: JSON.stringify({ to: "earliest", dry_run: false }) });
assert(!refused.ok && /Kafka's own tool/.test(await refused.text()));

step("a Streams app shows what each of its threads reads");
await page.goto(`${c}/groups/click-counter`);
await page.getByText("A Kafka Streams app.").waitFor();
await page.getByText("clicks", { exact: true }).first().waitFor();
await shot("streams");

step("a topic in object storage says how much is only there");
await page.goto(`${c}/topics/archive`);
await page.getByText("only in object storage").waitFor();
await shot("storage");
await page.goto(`${c}/topics/orders`);
await page.getByText("messages per second").first().waitFor();
assert.equal(await page.getByText("only in object storage").count(), 0);

step("a broker hands over its work, is restarted, and gets its work back");
const id = (await get("/brokers")).brokers.find((b) => !b.controller).id;
await page.goto(`${c}/brokers`);
await page.getByRole("button", { name: `Broker ${id}` }).click();
await page.getByRole("button", { name: "Restart safely" }).click();
await shot("ask");
await page.getByRole("button", { name: "Move its work away" }).click();
await page.getByText(`Broker ${id} can be restarted now`).waitFor({ timeout: 40000 });
assert.equal((await get("/brokers")).brokers.find((b) => b.id === id).leaders, 0);
await shot("ready");
await page.getByRole("button", { name: `Broker ${id === 1 ? 2 : 1}` }).click();
assert(await page.getByRole("button", { name: "Restart safely" }).isDisabled(), "one at a time");
if (process.env.RESTART) {
  execSync(process.env.RESTART.replace("{id}", id) + " stop", { stdio: "inherit" });
  await page.getByText(`Broker ${id} is off`).waitFor({ timeout: 40000 });
  assert.equal((await get("/overview")).offline, 0, "every partition still works");
  await shot("off");
  execSync(process.env.RESTART.replace("{id}", id) + " start", { stdio: "inherit" });
  await page.getByText(`Broker ${id} can be restarted now`).waitFor({ timeout: 60000 });
}
await page.getByRole("button", { name: "Give it work again" }).click();
await page.getByText(`Broker ${id} can be restarted now`).waitFor({ state: "detached" });
assert.equal((await get("/brokers")).brokers.find((b) => b.id === id).maintenance, false);

assert.deepEqual(errors, []);
await browser.close();
console.log("ok");
