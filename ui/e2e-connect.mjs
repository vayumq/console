// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// End-to-end check of the Kafka Connect screens against a real worker, in system Chrome.
// Usage: node e2e-connect.mjs [base URL] [cluster id]     SHOTS=dir also saves screenshots.
// Worker and Postgres: work/console-compare/connect-worker.sh (table shop.public.orders with rows).
// Console config, all on one Kafka cluster (WORKER is the worker's URL):
//   [[cluster]] lab, writes = true, with [[cluster.connect]] debezium (WORKER, writes = true),
//     "old worker" (an address nobody answers on) and viewer (WORKER, no writes)
//   [[cluster]] readonly, no writes, with debezium (WORKER, writes = true)
//   [[cluster]] plain, without Connect
//   [[cluster]] secure, sasl = "SCRAM-SHA-512", with debezium (WORKER, writes = true): nobody logs in

import { chromium } from "playwright";
import assert from "node:assert/strict";

const base = process.argv[2] ?? "http://127.0.0.1:29084";
const cluster = process.argv[3] ?? "lab";
const worker = process.env.WORKER ?? "http://127.0.0.1:28083";
const PG = process.env.PG_PASSWORD ?? "lab-pg-secret";
const SINK = "t-connect-e2e-sink", SRC = "t-connect-e2e-source", FILEPW = "filepw777";
const api = `${base}/api/clusters/${cluster}/connect`;
const step = (s) => console.log(`- ${s}`);
const json = { "content-type": "application/json" };
const raw = async (p, init) => {
  const r = await fetch(`${worker}${p}`, init);
  return r.status === 204 ? null : r.json().catch(() => null);
};
const call = async (path, method, body, root = api) => {
  const r = await fetch(`${root}${path}`, { method, headers: json, body: body && JSON.stringify(body) });
  return [r.status, await r.json()];
};
const until = async (what, f) => {
  for (let i = 0; i < 60; i++) {
    if (await f().catch(() => false)) return;
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error(`timed out: ${what}`);
};
const tasks = async (n, s) => {
  const v = await raw(`/connectors/${n}/status`);
  return v.tasks?.length > 0 && v.tasks.every((t) => t.state === s);
};
const cleanup = async () => {
  for (const n of [SINK, SRC]) {
    // Offsets outlive a connector: a later run would carry on from them.
    if ((await raw(`/connectors/${n}`))?.name) {
      await raw(`/connectors/${n}/stop`, { method: "PUT" });
      await until("stopped", async () => (await raw(`/connectors/${n}/status`)).connector.state === "STOPPED");
      await raw(`/connectors/${n}/offsets`, { method: "DELETE" });
      await raw(`/connectors/${n}`, { method: "DELETE" });
    }
  }
  await call("/topics/t-connect-e2e.public.orders", "DELETE", undefined, `${base}/api/clusters/${cluster}`);
};

await cleanup();
const browser = await chromium.launch({ channel: "chrome" });
const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 }, permissions: ["clipboard-read", "clipboard-write"] });
const page = await ctx.newPage();
const errors = [];
const bodies = [];
page.on("pageerror", (e) => errors.push(e.message));
page.on("console", (m) => m.type() === "error" && errors.push(m.text()));
page.on("response", async (r) => {
  if (r.status() >= 400) errors.push(`${r.status()} ${r.request().method()} ${r.url()}`);
  if (r.url().includes("/connect")) bodies.push(await r.text().catch(() => ""));
});
const shot = async (name) => {
  if (!process.env.SHOTS) return;
  for (const [w, h] of [[1440, 900], [1024, 768]]) {
    await page.setViewportSize({ width: w, height: h });
    await page.waitForTimeout(150);
    await page.screenshot({ path: `${process.env.SHOTS}/connect-${name}-${w}.png` });
  }
  await page.setViewportSize({ width: 1440, height: 900 });
};
const field = (n) => page.locator(`[id="f-${n}"]`);
const button = (name) => page.getByRole("button", { name, exact: true });
const dialog = page.getByRole("dialog");

try {
  step("new connector: pick a plugin, wrong input shows beside its field, then create");
  await page.goto(`${base}/c/${cluster}`);
  await page.getByRole("heading", { level: 1 }).waitFor();
  await page.keyboard.press("g");
  await page.keyboard.press("n");
  await page.waitForURL(/\/connectors$/);
  await page.getByRole("cell", { name: "Postgres (Debezium) source" }).first().waitFor();
  await button("New connector").click();
  await page.getByLabel("Filter connector types").fill("file");
  await shot("plugins");
  await page.getByRole("heading", { name: "Send data out of Kafka" }).waitFor();
  assert.equal(await page.getByRole("link", { name: /^File stream/ }).count(), 2);
  await button("out of Kafka").click();
  assert.equal(await page.getByRole("link", { name: /^File stream/ }).count(), 1);
  await page.getByRole("link", { name: /File stream.*FileStreamSinkConnector/s }).click();
  await field("name").fill(SINK);
  await field("topics").fill("t-connect-shop.public.orders");
  await field("file").fill(`/nonexistent/password=${FILEPW}/out.txt`);
  await field("tasks.max").fill("many");
  await button("Create connector").click();
  await page.getByText("1 setting needs attention").waitFor();
  assert.match(await page.locator('[id="f-tasks.max-d"]').innerText(), /many/);
  assert.equal(await page.evaluate(() => document.activeElement?.id), "f-tasks.max");
  await field("name").focus();
  await button("tasks.max").click(); // the list beside the form leads to the field
  assert.equal(await page.evaluate(() => document.activeElement?.id), "f-tasks.max");
  assert.equal((await raw(`/connectors/${SINK}`)).error_code, 404, "nothing created yet");
  await shot("create-error");
  await field("tasks.max").fill("1");
  await button("Create connector").click();
  await page.waitForURL(new RegExp(`/connectors/debezium/${SINK}`));

  step("its task fails: trace shown, copied, password hidden");
  await until("task failed", () => tasks(SINK, "FAILED"));
  await page.getByRole("heading", { name: "Task 0 failed" }).waitFor();
  await page.getByText(/^Couldn't find or create file/).waitFor(); // the reason, without the Java class
  await page.getByText("Tasks failed").waitFor();
  await button("Show full error").click();
  const trace = await page.locator("pre").innerText();
  assert.ok(trace.includes("password=••••") && trace.includes("FileStreamSinkTask") && !trace.includes(FILEPW), trace.slice(0, 200));
  await button("Copy").click();
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), trace);
  await shot("task-failed");
  await button("Restart").click();
  await shot("restart");
  await dialog.getByRole("button", { name: /^Failed tasks only/ }).click();
  await dialog.waitFor({ state: "detached" });
  await page.getByRole("button", { name: "Restart task 0" }).click();

  step("list: failures first, an unreachable cluster hides nobody, several clusters named");
  await page.goto(`${base}/c/${cluster}/connectors`);
  await page.getByText("Kafka Connect old worker: cannot connect to").waitFor();
  const states = await page.locator("tbody td:nth-child(2)").allInnerTexts();
  const firstGood = states.indexOf("Running");
  assert.ok(firstGood > 0 && states.slice(firstGood).every((s) => !/failed/i.test(s)), states.join());
  await page.getByText("Couldn't find or create file '/nonexistent/password=••••").first().waitFor();
  await shot("list");
  await button("sources").click();
  await page.waitForURL(/show=sources/);
  assert.equal(await page.getByText("Tasks failed").count(), 0);
  await button("sources").click();
  await page.getByRole("link", { name: `Full error of ${SINK}` }).first().click();
  await page.locator("pre").getByText("FileStreamSinkTask").waitFor(); // one click from the list
  await page.goBack();
  await page.getByLabel("Filter connectors").fill("nothing-like-this");
  await page.getByText("No connector matches.").waitFor();
  assert.match(page.url(), /q=nothing-like-this/);

  step("edit: review, save, the task recovers");
  await page.goto(`${base}/c/${cluster}/connectors/debezium/${SINK}?tab=config`);
  await button("Edit settings").click();
  await field("file").fill("/tmp/t-connect-e2e.txt");
  await button("Review changes").click();
  await dialog.getByText("/tmp/t-connect-e2e.txt").waitFor();
  assert.equal(await dialog.locator("tbody tr").count(), 1);
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await until("task running", () => tasks(SINK, "RUNNING"));

  step("stop, change an offset, reset offsets, resume");
  await page.getByRole("tab", { name: "Offsets" }).click();
  assert.ok(await button("Reset all").isDisabled());
  await new Promise((r) => setTimeout(r, 3000));
  await button("Stop").click();
  await dialog.getByRole("button", { name: "Stop connector" }).click();
  await until("stopped", async () => (await raw(`/connectors/${SINK}/status`)).connector.state === "STOPPED");
  await page.reload();
  await button("Change").click();
  await dialog.getByRole("textbox").fill("{oops");
  await dialog.getByRole("button", { name: "Change offset" }).click();
  await dialog.getByText("This is not valid JSON").waitFor();
  await dialog.getByRole("textbox").fill('{"kafka_offset": 3}');
  await dialog.getByRole("button", { name: "Change offset" }).click();
  await dialog.waitFor({ state: "detached" });
  assert.equal((await raw(`/connectors/${SINK}/offsets`)).offsets[0].offset.kafka_offset, 3);
  await page.getByRole("row", { name: /t-connect-shop\.public\.orders, partition 0 3 / }).waitFor();
  await shot("offsets");
  await button("Reset all").click();
  assert.ok(await dialog.getByRole("button", { name: "Reset offsets" }).isDisabled());
  await dialog.getByRole("textbox").fill(SINK);
  await dialog.getByRole("button", { name: "Reset offsets" }).click();
  await page.getByText("No offsets saved yet.").waitFor();
  await button("Resume").click();
  await until("running again", () => tasks(SINK, "RUNNING"));
  await button("Pause").click();
  await page.getByText("Paused", { exact: true }).waitFor();

  step("a Debezium source made as JSON; editing keeps the password it never showed");
  const src = {
    name: SRC, "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "tasks.max": 1, "database.hostname": process.env.PG_HOST ?? "console-compare-pg", "database.port": Number(process.env.PG_PORT ?? 5432),
    "database.user": "postgres", "database.password": PG, "database.dbname": "shop", "topic.prefix": "t-connect-e2e", "plugin.name": "pgoutput", "table.include.list": "public.orders",
    "slot.name": "t_connect_e2e", "publication.name": "t_connect_e2e",
    "topic.creation.default.replication.factor": 1, "topic.creation.default.partitions": 1,
  };
  await page.goto(`${base}/c/${cluster}/connectors/debezium?class=${src["connector.class"]}`);
  await field("database.hostname").waitFor();
  await shot("create-form");
  await button("JSON").click();
  await page.getByLabel("Connector config as JSON").fill("[1]");
  await button("Create connector").click();
  await page.getByText("The config must be one JSON object").waitFor();
  await page.getByLabel("Connector config as JSON").fill(JSON.stringify(src));
  await button("Create connector").click();
  await page.waitForURL(new RegExp(`/connectors/debezium/${SRC}`));
  await until("source running", () => tasks(SRC, "RUNNING"));
  await page.getByRole("tab", { name: "Settings" }).click();
  await page.getByRole("row", { name: /database\.password ••••/ }).waitFor();
  await shot("config");
  await button("Edit settings").click();
  await field("database.password").waitFor();
  assert.equal(await field("database.password").inputValue(), "");
  await field("poll.interval.ms").first().evaluate((e) => (e.closest("details") ? (e.closest("details").open = true) : 0));
  await field("poll.interval.ms").fill("700");
  await shot("edit");
  await button("Review changes").click();
  await dialog.getByText("poll.interval.ms").waitFor();
  assert.ok(!(await dialog.innerText()).includes("database.password"));
  await shot("diff");
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await dialog.waitFor({ state: "detached" });
  const saved = await raw(`/connectors/${SRC}/config`);
  assert.equal(saved["poll.interval.ms"], "700");
  assert.equal(saved["database.password"], PG, "the stored password went back in");
  await until("source running with it", () => tasks(SRC, "RUNNING"));

  step("a typed password shows in the diff as changed, never as text");
  await button("Edit settings").click();
  await field("database.password").fill("wrong-pw-88");
  await button("Review changes").click();
  await page.getByText(/settings? needs? attention/).waitFor(); // Debezium tries the login
  assert.ok(!(await page.locator("main").innerText()).includes("wrong-pw-88"));

  step("the server refuses hidden text as a value, and stale edits");
  const shown = (await call(`/debezium/connectors/${SRC}`, "GET"))[1].config;
  const put = (config, from = shown) => call(`/debezium/connectors/${SRC}/config`, "PUT", { config, from });
  for (const c of [{ ...shown, "database.hostname": "••••" }, { ...shown, "database.password": "••••x" }, { ...shown, "new.secret": "••••" }]) {
    const [s, v] = await put(c);
    assert.equal(s, 400);
    assert.match(v.error, /still has hidden text/);
  }
  assert.equal((await put(shown, { ...shown, "database.port": "1" }))[0], 409);
  assert.equal((await put({ ...shown, name: "other" }))[0], 400);
  assert.deepEqual(await raw(`/connectors/${SRC}/config`), saved, "nothing changed");

  step("an edit made while someone else saved is refused on the screen, and the text stays");
  await page.goto(`${base}/c/${cluster}/connectors/debezium/${SINK}?tab=config&edit=true`);
  await field("file").fill("/tmp/t-connect-e2e-mine.txt");
  const before = await raw(`/connectors/${SINK}/config`);
  await raw(`/connectors/${SINK}/config`, { method: "PUT", headers: json, body: JSON.stringify({ ...before, file: "/tmp/t-connect-e2e-theirs.txt" }) });
  await button("Review changes").click();
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await dialog.locator(".note.bad").waitFor();
  assert.equal((await raw(`/connectors/${SINK}/config`)).file, "/tmp/t-connect-e2e-theirs.txt");
  await page.keyboard.press("Escape");
  assert.equal(await field("file").inputValue(), "/tmp/t-connect-e2e-mine.txt");
  assert.equal(errors.filter((e) => /409/.test(e)).length, 2, errors.join());
  errors.splice(0, errors.length, ...errors.filter((e) => !/409/.test(e)));

  step("rows really flow: the topic has the table's rows");
  const topic = `/topics/t-connect-e2e.public.orders`;
  await until("rows in the topic", async () => (await call(topic, "GET", undefined, `${base}/api/clusters/${cluster}`))[1].messages > 0);
  await page.goto(`${base}/c/${cluster}${topic}?tab=messages`);
  await page.getByText(/"table": "orders"/).first().waitFor();

  step("delete with typed name");
  await page.goto(`${base}/c/${cluster}/connectors/debezium/${SINK}`);
  await button("Delete").click();
  await shot("delete");
  await dialog.getByRole("textbox").fill("wrong");
  assert.ok(await dialog.getByRole("button", { name: "Delete connector" }).isDisabled());
  await dialog.getByRole("textbox").fill(SINK);
  await dialog.getByRole("button", { name: "Delete connector" }).click();
  await page.waitForURL(/\/connectors$/);
  assert.equal((await raw(`/connectors/${SINK}`)).error_code, 404);

  step("read-only: a cluster without writes, and a Connect entry without writes");
  for (const [c, k, why] of [["readonly", "debezium", /read-only/], [cluster, "viewer", /writes = true/]]) {
    await page.goto(`${base}/c/${c}/connectors/${k}/${SRC}`);
    for (const b of ["Pause", "Stop", "Restart", "Delete"]) {
      assert.ok(await button(b).isDisabled(), b);
      assert.match(await button(b).getAttribute("title"), why);
    }
    const root = `${base}/api/clusters/${c}/connect/${k}`;
    for (const [p, m, b] of [
      [`/connectors/${SRC}/state`, "POST", { do: "pause" }],
      [`/connectors/${SRC}`, "DELETE"],
      [`/connectors/${SRC}/config`, "PUT", { config: shown, from: shown }],
      [`/connectors/${SRC}/offsets`, "DELETE"],
      [`/connectors`, "POST", { config: { name: "t-connect-x" } }],
      [`/validate`, "POST", { config: shown, name: SRC }],
    ]) {
      const [s, v] = await call(p, m, b, root);
      assert.equal(s, 403, `${m} ${p}`);
      assert.match(v.error, why);
    }
  }
  await shot("readonly");

  step("a cluster with a login: nothing without a session");
  for (const [p, m] of [["", "GET"], ["/debezium/plugins", "GET"], [`/debezium/connectors/${SRC}`, "GET"], [`/debezium/connectors/${SRC}/offsets`, "GET"], [`/debezium/connectors/${SRC}`, "DELETE"], ["/debezium/validate", "POST"]])
    assert.equal((await call(p, m, m === "POST" ? {} : undefined, `${base}/api/clusters/secure/connect`))[0], 401, p);

  step("empty states: no Connect configured, and a worker without connectors");
  await page.goto(`${base}/c/plain/connectors`);
  await page.getByText("This cluster has no Kafka Connect set").waitFor();
  assert.equal(await page.getByRole("link", { name: "Connectors" }).count(), 0);
  await page.route("**/clusters/*/connect", (r) => r.fulfill({ json: { connect: [{ id: "a", name: "a", url: "http://a", writes: true, connectors: [] }] } }));
  await page.goto(`${base}/c/${cluster}/connectors`);
  await page.getByText("No connectors yet").waitFor();
  await shot("empty");
  await page.unroute("**/clusters/*/connect");

  step("100 tasks, a 249-letter name, a trace of 200 lines, many topics, an error from the API");
  const LONG = "a-very-long-name.".repeat(15).slice(0, 249);
  const lines = ["org.apache.kafka.connect.errors.ConnectException: Tolerance exceeded in error handler", ...Array.from({ length: 198 }, (_, i) => `\tat com.example.Frame.call${i}(Frame.java:${i})`), "Caused by: java.net.ConnectException: Connection refused"].join("\n");
  const made = {
    name: LONG, connect: "debezium", writes: true, kind: "sink", class: "com.example.VeryLongConnectorNameSinkConnector", plugin_known: false, state: "RUNNING", worker: "w:1", trace: null,
    tasks: Array.from({ length: 100 }, (_, i) => ({ id: i, state: i % 2 ? "FAILED" : "RUNNING", worker: "w:1", trace: i % 2 ? (i < 85 ? lines : `java.lang.Error: other ${i}`) : null })),
    topics: Array.from({ length: 40 }, (_, i) => (i ? `t-${i}` : LONG)), topics_regex: null, config: { name: LONG, "a.setting": "x".repeat(3000) }, hidden: [],
  };
  const wide = () => page.evaluate(() => { const m = document.querySelector("main"); return m.scrollWidth - m.clientWidth; });
  await page.route("**/connectors/a-very*", (r) => r.fulfill({ json: made }));
  await page.route("**/clusters/*/connect", (r) => r.fulfill({ json: { connect: [{ id: "debezium", name: "debezium", url: "u", writes: true, connectors: Array.from({ length: 200 }, (_, i) => ({ ...made, name: i ? `c-${i}` : LONG, tasks: 100, running: 50, failed: i ? 0 : 50, error: i ? null : lines.split("\n")[0] })) }] } }));
  for (const width of [1440, 1000]) {
    await page.setViewportSize({ width, height: 800 });
    await page.goto(`${base}/c/${cluster}/connectors`);
    await page.getByText("Partly failed").waitFor();
    assert.equal(await page.locator("tbody a").first().innerText(), LONG);
    assert.equal(await wide(), 0, `the list at ${width}`);
    await page.locator("tbody a").first().click();
    await page.getByRole("heading", { name: "42 tasks failed with the same error" }).waitFor();
    await page.getByText("Cause: Connection refused").waitFor();
    assert.equal(await page.getByRole("button", { name: /^Restart task/ }).count(), 100);
    assert.match(await page.locator("tbody tr").first().innerText(), /Task 1\s+failed/i);
    await button("Show 4 more errors").click();
    await button("and 38 more").click();
    await button("Show full error").first().click();
    assert.equal((await page.locator("pre").innerText()).split("\n").length, 200);
    assert.equal(await wide(), 0, `the connector at ${width}`);
    await shot("many");
    await page.setViewportSize({ width, height: 800 });
    await page.getByRole("tab", { name: "Settings" }).click();
    await page.getByText("could not describe this plugin").waitFor();
    assert.equal(await wide(), 0, `the settings at ${width}`);
    await button("Delete").click();
    assert.ok(await dialog.evaluate((e) => e.scrollWidth <= e.clientWidth), "the dialog fits");
    await page.keyboard.press("Escape");
  }
  await page.route("**/clusters/*/connect", (r) => r.fulfill({ status: 502, json: { error: "the worker went away" } }));
  await page.goto(`${base}/c/${cluster}/connectors`);
  await page.getByText("the worker went away").waitFor();
  await page.waitForTimeout(300);
  assert.ok(errors.length > 0 && errors.every((e) => /502/.test(e)), errors.join());
  errors.length = 0;

  for (const s of [PG, FILEPW, "wrong-pw-88", "hunter2secret"]) assert.ok(!bodies.some((b) => b.includes(s)), `an answer to the browser had ${s}`);
  assert.ok(bodies.length > 20);
  assert.deepEqual(errors, []);
  console.log(`ok, ${bodies.length} Connect answers without a secret`);
} catch (e) {
  await page.screenshot({ path: `${process.env.SHOTS ?? "/tmp"}/connect-failure.png` });
  console.log(errors);
  throw e;
} finally {
  await browser.close();
  await cleanup();
}
