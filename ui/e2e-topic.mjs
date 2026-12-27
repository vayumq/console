// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// End-to-end check of the topic page: facts, settings, produce with a schema, paging, columns.
// Usage: node e2e-topic.mjs [base URL] [cluster id] [base URL of a read-only console on the same
// cluster] (the first needs --allow-writes and --registry). Makes its own topics and schemas,
// prefixed "t-topic.", and removes them. SHOTS=dir saves screenshots.

import { chromium } from "playwright";
import assert from "node:assert/strict";

const base = process.argv[2] ?? "http://127.0.0.1:29081";
const cluster = process.argv[3] ?? "lab";
const readOnly = process.argv[4];
const run = `t-topic.${Date.now().toString(36)}`;
const c = `${base}/c/${cluster}`;
const step = (s) => console.log(`- ${s}`);
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, timezoneId: "Asia/Kolkata" });
const errors = [];
const listen = (p) => {
  p.on("pageerror", (e) => errors.push(e.message));
  p.on("console", (m) => m.type() === "error" && errors.push(m.text()));
  p.on("response", (r) => r.status() >= 400 && errors.push(`${r.status()} ${r.request().method()} ${r.url()}`));
};
listen(page);
/** The refusals a step provokes are expected; anything else stays an error. */
const refused = async (n, f) => {
  const at = errors.length;
  await f();
  await page.waitForTimeout(100);
  const got = errors.splice(at);
  assert.equal(got.filter((e) => /^400 (POST|PATCH) /.test(e)).length, n, `expected ${n} refusals: ${got}`);
  errors.push(...got.filter((e) => !/^400 (POST|PATCH) |status of 400/.test(e)));
};
const shot = async (name) => {
  if (!process.env.SHOTS) return;
  for (const [w, h] of [[1440, 900], [1024, 768]]) {
    await page.setViewportSize({ width: w, height: h });
    await page.waitForTimeout(150);
    await page.screenshot({ path: `${process.env.SHOTS}/topic-${name}-${w}.png` });
  }
  await page.setViewportSize({ width: 1440, height: 900 });
};
const call = async (method, path, data) => {
  const r = await page.request.fetch(`${base}/api/clusters/${cluster}${path}`, { method, data, headers: { "content-type": "application/json" } });
  const v = await r.json();
  assert.ok(r.ok(), `${method} ${path}: ${JSON.stringify(v)}`);
  return v;
};
const made = { topics: [], subjects: [] };
const topic = async (name, partitions, configs = {}) => {
  await call("POST", "/topics", { name: `${run}.${name}`, partitions, replication_factor: 1, configs });
  made.topics.push(`${run}.${name}`);
  // Leaders may take a moment.
  for (let i = 0; ; i++) {
    const t = await call("GET", `/topics/${run}.${name}`).catch(() => null);
    if (t?.partition_list.length === partitions && t.partition_list.every((p) => p.leader >= 0)) return `${run}.${name}`;
    assert.ok(i < 40, `${name} has no leaders`);
    await page.waitForTimeout(250);
  }
};
const subject = async (name, schemaType, schema, references = []) => {
  const s = `${run}.${name}`;
  const { id } = await call("POST", `/registry/subjects/${s}/versions`, { schemaType, schema, references });
  made.subjects.unshift(s); // the ones that refer to others go first when deleting
  return id;
};
const send = (t, body) => call("POST", `/topics/${t}/produce`, body);
const rows = page.locator("[class*=log] [role=option]");
/** One column of the message list, by its heading. */
const cells = async (head) => {
  const n = (await page.locator("[class*=log] [role=presentation] > span").allInnerTexts()).indexOf(head) + 1;
  assert.ok(n, `no column ${head}`);
  return page.locator(`[class*=log] [role=option] > span:nth-child(${n})`).allInnerTexts();
};
const detail = page.getByRole("region", { name: "Selected message" });
const facts = async () => (await page.locator("header [title^='cleanup.policy=']").innerText()) + " | " + (await page.locator("dl.facts").innerText()).replace(/\s+/g, " ");
const dialog = page.getByRole("dialog");
const field = (l) => ["combobox", "textbox", "checkbox"].map((r) => dialog.getByRole(r, { name: l, exact: true })).reduce((a, b) => a.or(b));
const press = (n) => dialog.getByRole("button", { name: n, exact: true }).click();
const loaded = () => page.getByText(/^[\d,]+ messages?, [\d,]+ scanned/).waitFor();

try {
  const plain = await topic("plain", 3, { "retention.ms": "7200000" });
  const total = 130;
  for (let i = 0; i < total; i++) await send(plain, { key: `k${i % 20}`, value: JSON.stringify({ n: i, big: 0 }).replace('"big":0', '"big":9007199254740993'), headers: [["source", "e2e"]] });

  step("facts: messages, size, limits, clean-up, partitions, on every tab");
  await page.goto(`${c}/topics/${plain}`);
  await loaded();
  for (const tab of ["Messages", "Partitions", "Consumers", "Settings", "Access"]) {
    await page.getByRole("tab", { name: tab }).click();
    assert.match(await facts(), /^Deletes messages after 2 hours \| messages 130 stored [\d.]+ [KM]?B partitions 3 copy of each 1 messages per second [\d.k]+$/i);
  }

  step("facts: an upper bound on compacted and on partly deleted topics");
  const compact = await topic("compact", 1, { "cleanup.policy": "compact" });
  for (let i = 0; i < 5; i++) await send(compact, { key: "a", value: `${i}` });
  await page.goto(`${c}/topics/${compact}`);
  await loaded();
  assert.match(await facts(), /^Keeps the newest message of each key \| messages \(older ones of a key are removed\) up to 5 /i);
  const trimmed = await topic("trimmed", 1);
  for (let i = 0; i < 5; i++) await send(trimmed, { value: `${i}` });
  await call("POST", `/topics/${trimmed}/delete-records`, { partition: 0, offset: 2 });
  await page.goto(`${c}/topics/${trimmed}`);
  await loaded();
  assert.match(await facts(), /\| messages \(some were already deleted\) up to 3 /i);

  step("messages: page size, older and newer, each record once");
  await page.goto(`${c}/topics/${plain}?cols=time,key,value,partition,offset`);
  await loaded();
  assert.equal(await rows.count(), 50);
  assert.ok(await page.getByRole("button", { name: "Newer" }).isDisabled());
  await page.getByLabel("Messages per page").selectOption("25");
  await page.waitForURL(/limit=25/);
  await page.waitForFunction(() => document.querySelectorAll("[class*=log] [role=option]").length === 25);
  const seen = [];
  const where = async () => (await Promise.all([cells("Partition"), cells("Offset")])).reduce((p, o) => p.map((x, i) => `${x}@${o[i]}`));
  for (let i = 0; ; i++) {
    seen.push(await where());
    if (await page.getByRole("button", { name: "Older" }).isDisabled()) break;
    assert.ok(i < 20);
    await Promise.all([page.waitForResponse((r) => r.url().includes("before=")), i % 2 ? page.keyboard.press("]") : page.getByRole("button", { name: "Older" }).click()]);
    await loaded();
    await page.waitForFunction((x) => document.querySelector("[class*=log] [role=option]")?.innerText.replace(/\s+/g, " ") !== x, null);
    await page.waitForTimeout(80);
  }
  assert.deepEqual(seen.map((s) => s.length), [25, 25, 25, 25, 25, 5]);
  assert.equal(new Set(seen.flat()).size, total);
  assert.match(page.url(), /before=/);
  await page.keyboard.press("[");
  await page.waitForURL(/after=/);
  await loaded();
  await page.waitForTimeout(100);
  assert.deepEqual((await where()).sort(), seen[4].sort());

  step("messages: from the oldest on, and paging with a filter");
  await page.goto(`${c}/topics/${plain}?from=earliest&limit=100`);
  await loaded();
  assert.equal(await rows.count(), 100);
  await page.getByRole("button", { name: "Newer" }).click();
  await page.waitForURL(/after=/);
  await page.waitForFunction(() => document.querySelectorAll("[class*=log] [role=option]").length === 30);
  assert.ok(await page.getByRole("button", { name: "Newer" }).isDisabled());
  await page.goto(`${c}/topics/${plain}?where=n+%3D+3`);
  await loaded();
  assert.equal(await rows.count(), 1);
  await page.getByLabel("Filter messages").fill("nothing like this");
  await page.getByRole("button", { name: "Search" }).click();
  await page.getByText("Nothing matches.").waitFor();

  step("messages: columns, keyboard, exact big numbers, dates when not today");
  await page.goto(`${c}/topics/${plain}`);
  await loaded();
  assert.match((await cells("Time"))[0], /^\d\d:\d\d:\d\d\.\d{3}$/);
  assert.match(await detail.locator(".pre").last().innerText(), /"big": 9007199254740993/);
  await page.keyboard.press("j");
  await page.keyboard.press("j");
  assert.equal(await page.locator("[role=option][aria-selected=true]").evaluate((e) => [...e.parentNode.querySelectorAll("[role=option]")].indexOf(e)), 2);
  await page.getByText("Columns").click();
  await page.getByRole("checkbox", { name: "Headers" }).check();
  await page.getByRole("checkbox", { name: "Partition" }).uncheck();
  await page.waitForURL(/cols=time%2Ckey%2Cvalue%2Cheaders(&|$)/);
  assert.equal((await cells("Headers"))[0], "source: e2e");
  await shot("columns");
  await page.keyboard.press("Escape");
  assert.ok(!(await page.getByRole("checkbox", { name: "Headers" }).isVisible()));
  await page.clock.setFixedTime(Date.now() + 36 * 3600e3);
  await page.goto(`${c}/topics/${plain}`);
  await loaded();
  assert.match((await cells("Time"))[0], /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}$/);
  await page.clock.setFixedTime(new Date());
  await page.goto(`${c}/topics/${plain}`);
  await loaded();
  await shot("messages");

  step("messages: odd ones: null, binary, undecodable, very long, a delete marker, 500 rows");
  const odd = await topic("odd", 1);
  const bytesId = await subject("odd-other", "AVRO", '{"type":"record","name":"B","fields":[{"name":"d","type":"double"}]}');
  await send(odd, { value: '{"d": -1.5}', value_schema: { id: bytesId } });
  await send(odd, { key: "k".repeat(3000), value: JSON.stringify({ text: "long ".repeat(12000) }) });
  await send(odd, { value: "\u0000\u0000\u00009\u0001nothing" });
  await send(odd, { key: "gone", tombstone: true, headers: Array.from({ length: 9 }, (_, i) => [`h${i}`, "x".repeat(300)]) });
  await page.goto(`${c}/topics/${odd}`);
  await loaded();
  assert.equal((await cells("Message"))[0], "null");
  await detail.getByText("Null, a delete marker (tombstone)").waitFor();
  assert.ok(!(await detail.getByText("h0", { exact: true }).isVisible()), "many headers start closed");
  await detail.getByText("9 headers").click();
  await detail.getByText("h8", { exact: true }).waitFor();
  await rows.nth(1).click();
  await detail.getByText(/^Not decoded: /).waitFor();
  assert.ok(await detail.getByRole("button", { name: "Send again" }).isDisabled());
  await rows.nth(2).click();
  await detail.getByText(/^Only the first part of this message is shown and copied\. The whole message is 60\.0 KB\.$/).waitFor();
  assert.ok(await detail.getByRole("button", { name: "Send again" }).isDisabled());
  await shot("odd");
  for (const width of [1440, 1000]) {
    await page.setViewportSize({ width, height: 800 });
    assert.ok(await page.evaluate(() => { const m = document.querySelector("main"); return m.scrollWidth <= m.clientWidth; }), `sideways scrolling at ${width}`);
    const [l, d] = await Promise.all([page.locator("[class*=log]").boundingBox(), detail.boundingBox()]);
    assert.ok(width > 1100 ? d.x > l.x + l.width - 1 && d.y + d.height <= 800 : d.y > l.y + l.height, `the message is ${width > 1100 ? "beside" : "below"} the list`);
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  // The same cluster without a Schema Registry: the Avro message is only bytes there.
  const other = (await (await page.request.get(`${base}/api/session`)).json()).clusters.find((x) => x.id === "plain");
  if (other) {
    await page.goto(`${base}/c/plain/topics/${odd}?from=earliest`);
    await loaded();
    await rows.filter({ hasText: /binary / }).first().click();
    await detail.getByText(/^Binary, shown as base64, 13 B$/).waitFor();
    assert.ok(await detail.getByRole("button", { name: "Send again" }).isDisabled());
  }
  const many = { records: Array.from({ length: 500 }, (_, i) => ({ partition: 0, offset: 500 - i, timestamp: Date.now(), key: { text: `k${i}`, size: 4 }, value: { text: `{"i":${i}}`, size: 9, masked: i === 499 }, headers: [] })), scanned: 90000, count: 500, stopped: "time", truncated: false, filtered: true, older: "1", newer: null };
  const answer = (body, status = 200, wait = 0) => async (r) => (await new Promise((f) => setTimeout(f, wait)), r.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) }));
  await page.route(/\/messages\?/, answer(many));
  await page.goto(`${c}/topics/${odd}?limit=500`);
  await page.getByText("500 messages, 90,000 scanned").waitFor();
  await page.getByText("Stopped after 8 seconds. Pick a partition or narrow the search.").waitFor();
  assert.equal(await rows.count(), 500);
  await page.locator("[class*=log]").focus();
  await page.keyboard.press("ArrowDown");
  await detail.getByRole("heading", { name: "k1", exact: true }).waitFor();
  await rows.last().click();
  await detail.getByText("A masking rule hides part of this message.").waitFor();
  assert.ok(await detail.getByRole("button", { name: "Send again" }).isDisabled());
  assert.ok(await page.getByRole("button", { name: "Older" }).isVisible());

  step("messages: loading, an error from the cluster, nothing here but older ones");
  await page.unroute(/\/messages\?/);
  await page.route(/\/messages\?/, answer({ ...many, records: [], count: 0, stopped: "budget" }, 200, 700));
  await page.goto(`${c}/topics/${odd}`);
  await page.getByRole("status", { name: /^Asking/ }).first().waitFor();
  await page.getByText("Nothing matches in this part of the topic. Go on with Older or Newer.").waitFor();
  await page.getByText("Stopped at the scan limit.").waitFor();
  assert.equal(await detail.count(), 0);
  await page.unroute(/\/messages\?/);
  await page.route(/\/messages\?/, answer({ error: "this user may not read the topic" }, 403));
  const before = errors.length;
  await page.goto(`${c}/topics/${odd}`);
  await page.getByText("this user may not read the topic").waitFor();
  await page.waitForTimeout(100);
  errors.splice(before, Infinity, ...errors.slice(before).filter((e) => !/403/.test(e)));
  await page.unroute(/\/messages\?/);

  step("watch live: a picked message stays picked as others arrive");
  await page.goto(`${c}/topics/${plain}`);
  await loaded();
  await page.getByRole("button", { name: "Watch live" }).click();
  await page.getByText("Waiting for new messages.").waitFor();
  await page.waitForTimeout(1000);
  await send(plain, { key: "live-1", value: "1" });
  await detail.getByRole("heading", { name: "live-1" }).waitFor();
  await send(plain, { key: "live-2", value: "2" });
  await detail.getByRole("heading", { name: "live-2" }).waitFor();
  await rows.first().click();
  await send(plain, { key: "live-3", value: "3" });
  await rows.nth(2).waitFor();
  assert.equal(await detail.getByRole("heading").innerText(), "live-2");
  await page.getByRole("button", { name: "Stop watching" }).click();
  await loaded();

  step("messages page: topic picker, a topic that is not there");
  await page.goto(`${c}/messages?topic=${odd}`);
  await loaded();
  await page.getByLabel("Topic", { exact: true }).selectOption(plain);
  await page.waitForURL(new RegExp(`topic=${plain.replace(".", "\\.")}`));
  await page.getByText("133 messages in 3 partitions").waitFor();
  await detail.waitFor();

  step("a 249-character topic name, and one that does not exist");
  const longest = await topic("n".repeat(248 - run.length), 1);
  assert.equal(longest.length, 249);
  for (const tab of ["messages", "partitions", "consumers", "config", "acls"]) {
    await page.setViewportSize({ width: 1000, height: 800 });
    await page.goto(`${c}/topics/${longest}?tab=${tab}`);
    await page.locator("dl.facts").waitFor();
    await page.waitForTimeout(300);
    assert.ok(await page.evaluate(() => { const m = document.querySelector("main"); return m.scrollWidth <= m.clientWidth; }), `${tab} scrolls sideways`);
  }
  await shot("long-name");
  const at = errors.length;
  await page.goto(`${c}/topics/${run}.nowhere`);
  await page.getByText(`There is no topic called “${run}.nowhere”`).waitFor();
  assert.equal(await page.getByRole("button", { name: "Send a message" }).count(), 0);
  await page.getByRole("link", { name: "Show all topics" }).waitFor();
  await page.waitForTimeout(100);
  errors.splice(at, Infinity, ...errors.slice(at).filter((e) => !/40[34]/.test(e)));

  step("empty topic");
  await page.goto(`${c}/topics/${await topic("empty", 1)}`);
  await page.getByText("This topic has no messages yet").waitFor();
  assert.match(await facts(), /\| messages 0 /i);

  step("config: groups, plain values, changed ones with their default, filter in the URL");
  await page.goto(`${c}/topics/${plain}?tab=config`);
  const row = (n) => page.getByRole("row").filter({ has: page.getByText(n, { exact: true }) });
  await page.getByRole("heading", { name: "Keeping messages" }).waitFor();
  await page.getByRole("heading", { name: "Compaction" }).waitFor();
  assert.match(await row("retention.ms").innerText(), /2 hours 7200000\s+Changed\. Default: 7 days/);
  assert.match(await row("retention.bytes").innerText(), /no limit/);
  assert.match(await row("min.cleanable.dirty.ratio").innerText(), /50% 0\.5/);
  assert.match(await row("max.compaction.lag.ms").innerText(), /no limit/);
  await page.getByText("1 setting changed on this topic").waitFor();
  await shot("config");
  await page.getByRole("button", { name: "Changed only" }).click();
  await page.waitForURL(/changed=true/);
  assert.equal(await page.getByRole("row").count(), 1);
  await page.getByRole("button", { name: "Changed only" }).click();
  await page.getByLabel("Filter settings by name").fill("segment");
  await page.waitForURL(/cfg=segment/);
  await page.reload();
  await row("segment.bytes").waitFor();
  assert.equal(await row("retention.ms").count(), 0);
  await page.getByLabel("Filter settings by name").fill("zzz");
  await page.getByText("No setting matches.").waitFor();
  await page.getByLabel("Filter settings by name").fill("");

  step("config: a longer time saves at once, a shorter one warns first");
  const edit = async (n) => {
    await page.getByRole("button", { name: `Edit ${n}`, exact: true }).click();
    await dialog.waitFor();
  };
  const shows = (n, re) => page.waitForFunction(([n, s]) => [...document.querySelectorAll("tr")].some((r) => r.innerText.includes(n) && new RegExp(s).test(r.innerText)), [n, re.source]);
  await edit("retention.ms");
  assert.equal(await field("Time").inputValue(), "2");
  await field("Unit").selectOption({ label: "days" });
  await dialog.getByText("Saved as 172800000.").waitFor();
  await press("Save");
  await shows("retention.ms", /2 days/);
  await edit("retention.ms");
  await field("Time").fill("abc");
  assert.ok(await dialog.getByRole("button", { name: "Save", exact: true }).isDisabled());
  await field("Time").fill("1.5");
  await field("Unit").selectOption({ label: "hours" });
  await press("Save");
  await dialog.getByText("Messages older than 90 minutes are deleted and cannot be brought back. Now they are kept for 2 days.").waitFor();
  await shot("config-warning");
  assert.equal((await call("GET", `/topics/${plain}`)).retention_ms, "172800000");
  await press("Back");
  await field("No limit").check();
  await dialog.getByText("Saved as -1.").waitFor();
  await press("Save");
  await shows("retention.ms", /no limit/);
  await edit("retention.ms");
  await press("Reset to default");
  await dialog.getByText("Now they are kept without a time limit").waitFor();
  await press("Save and delete messages");
  await page.getByText("Every setting is at its default").waitFor();

  step("config: size, choice, percent, and the broker's own refusal");
  await edit("retention.bytes");
  await field("No limit").uncheck();
  assert.ok(await dialog.getByRole("button", { name: "Save", exact: true }).isDisabled());
  await field("Size").fill("10");
  await press("Save");
  await dialog.getByText("Each partition keeps only its newest 10 MiB; older messages are deleted and cannot be brought back. Now there is no size limit.").waitFor();
  await press("Save and delete messages");
  await shows("retention.bytes", /10 MiB 10485760/);
  await edit("cleanup.policy");
  await field("Value").selectOption("compact");
  await press("Save");
  await dialog.getByText("For each key only the newest message is kept").waitFor();
  await press("Back");
  await press("Cancel");
  await edit("min.cleanable.dirty.ratio");
  await dialog.getByLabel("Percent, 0 to 100").fill("20");
  await press("Save");
  await shows("min.cleanable.dirty.ratio", /20% 0\.2/);
  await refused(1, async () => {
    const r = await page.evaluate(([p]) => fetch(p, { method: "PATCH", headers: { "content-type": "application/json" }, body: '{"set":{"retention.ms":"soon"}}' }).then((r) => r.json()), [`/api/clusters/${cluster}/topics/${plain}/configs`]);
    assert.equal(r.error, "retention.ms must be a whole number");
  });

  step("produce: Avro key and value with a reference, chosen by the topic's name");
  const avro = await topic("avro", 1);
  await subject("money", "AVRO", '{"type":"record","name":"Money","namespace":"shop","fields":[{"name":"value","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},{"name":"currency","type":"string","default":"INR"}]}');
  await subject("avro-key", "AVRO", '"string"');
  const old = await subject("avro-value", "AVRO", '{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"}]}');
  await subject("avro-value", "AVRO", '{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"},{"name":"amount","type":["null","shop.Money"],"default":null},{"name":"note","type":["null","string"],"default":null}]}', [{ name: "shop.Money", subject: `${run}.money`, version: 1 }]);
  made.subjects.splice(made.subjects.indexOf(`${run}.avro-value`), 1);
  const say = async (re) => dialog.getByText(re).waitFor();
  await page.goto(`${c}/topics/${avro}`);
  await page.getByText("This topic has no messages yet").waitFor();
  await page.getByRole("button", { name: "Send a message" }).click();
  await page.waitForFunction(() => [...document.querySelectorAll("[role=dialog] select")].some((s) => s.value === "2"));
  assert.equal(await field("Value schema").inputValue(), `${run}.avro-value`);
  assert.equal(await field("Key schema").inputValue(), `${run}.avro-key`);
  await field("Key").fill('"k1"');
  await field("Value").fill('{"id": "ord_1", "amount": {"value": 12.5}}');
  await refused(1, async () => {
    await press("Send");
    await say(/^Not sent, the value could not be encoded\. amount\.value: expected a number in quotes/);
  });
  await shot("produce");
  await field("Value").fill('{"id": "ord_1", "amount": {"value": "12.5"}, "note": "gift ₹"}');
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 0\.$/);
  await page.keyboard.press("Escape");
  await detail.getByText(/^Avro, schema \d+$/).waitFor(); // the key
  await detail.getByText(/^Avro, schema \d+, \d+ B$/).waitFor();
  assert.deepEqual(JSON.parse(await detail.locator(".pre").last().innerText()), { id: "ord_1", amount: { value: "12.50", currency: "INR" }, note: "gift ₹" });
  await shot("avro");

  step("send again: the same schema and text, encoded again to the same record");
  await page.getByRole("button", { name: "Send again" }).click();
  await page.waitForFunction(() => [...document.querySelectorAll("[role=dialog] select")].some((s) => s.value === "2"));
  assert.equal(await field("Value schema").inputValue(), `${run}.avro-value`);
  assert.equal(await field("Key").inputValue(), '"k1"');
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 1\.$/);
  step("produce: an older version, plain text, and a delete marker");
  await field("Value version").selectOption("1");
  await field("Value").fill('{"id": "x", "note": "y"}');
  await refused(1, async () => {
    await press("Send");
    await say(/note: shop\.Order has no such field; it has id$/);
  });
  await field("Value").fill('{"id": "x"}');
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 2\.$/);
  await field("Value format").selectOption("text");
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 3\.$/);
  await field("Value format").selectOption("none");
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 4\.$/);
  await page.keyboard.press("Escape");
  const got = (await call("GET", `/topics/${avro}/messages?from=earliest`)).records;
  assert.deepEqual(got[0].value.decoded, got[1].value.decoded);
  assert.equal(got[2].value.decoded.schema_id, old);
  assert.deepEqual([got[3].value.text, got[3].value.decoded, got[4].value], ['{"id": "x"}', undefined, null]);
  assert.ok(got.every((r) => r.key.decoded.text === '"k1"'));

  step("produce: Protobuf, a second message and a nested one; JSON Schema");
  const proto = await topic("proto", 1);
  await subject("proto-value", "PROTOBUF", 'syntax = "proto3"; package shop; message Ping { string x = 1; } message Order { string id = 1; message Line { string sku = 1; int32 qty = 2; } repeated Line lines = 2; }');
  await page.goto(`${c}/topics/${proto}`);
  await page.getByRole("button", { name: "Send a message" }).click();
  await field("Value message type").selectOption("shop.Order");
  await field("Value").fill('{"id": "o", "lines": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": "many"}]}');
  await refused(1, async () => {
    await press("Send");
    await say(/lines\[1\]\.qty: /);
  });
  await field("Value").fill('{"id": "o", "lines": [{"sku": "a", "qty": 1}]}');
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 0\.$/);
  await field("Value message type").selectOption("shop.Order.Line");
  await field("Value").fill('{"sku": "b"}');
  await press("Send");
  await say(/^Sent\. It is in partition 0 at offset 1\.$/);
  await page.keyboard.press("Escape");
  await page.getByText(/^Protobuf, schema \d+, shop\.Order\.Line/).waitFor();
  await page.getByRole("button", { name: "Send again" }).click();
  await page.waitForFunction(() => [...document.querySelectorAll("[role=dialog] select")].some((s) => s.value === "shop.Order.Line" && s.options.length === 3));
  await page.keyboard.press("Escape");
  const js = await topic("json", 1);
  const jid = await subject("json-value", "JSON", '{"type":"object","required":["id"],"properties":{"qty":{"type":"integer","minimum":1}}}');
  await refused(1, async () => {
    const r = await page.evaluate(([p, b]) => fetch(p, { method: "POST", headers: { "content-type": "application/json" }, body: b }).then((r) => r.json()), [`/api/clusters/${cluster}/topics/${js}/produce`, JSON.stringify({ value: '{"id": 1, "qty": 0}', value_schema: { id: jid } })]);
    assert.match(r.error, /qty: 0 is less than the minimum of 1/);
  });
  await send(js, { value: '{"id": 1, "qty": 2}', value_schema: { id: jid } });

  step("brokers: the same settings view, without editing");
  await page.goto(`${c}/brokers`);
  await page.getByRole("heading", { name: "Keeping messages" }).waitFor();
  assert.equal(await page.getByRole("button", { name: /^Edit / }).count(), 0);
  await shot("broker-configs");

  if (readOnly) {
    step("read-only console: buttons off with the reason, and the server refuses");
    const ro = await (await page.request.get(`${readOnly}/api/session`)).json();
    const id = ro.clusters[0].id;
    await page.goto(`${readOnly}/c/${id}/topics/${avro}`);
    await page.getByRole("button", { name: "Send again" }).waitFor();
    for (const n of ["Send a message", "Send again", "Delete"]) assert.ok(await page.getByRole("button", { name: n, exact: true }).isDisabled(), n);
    assert.ok(await page.getByRole("button", { name: "Send again" }).getAttribute("title"));
    await page.getByRole("tab", { name: "Settings" }).click();
    assert.ok(await page.getByRole("button", { name: "Edit retention.ms", exact: true }).isDisabled());
    const h = { "content-type": "application/json" };
    for (const [m, p, data] of [["PATCH", "configs", { set: { "retention.ms": "1" } }], ["POST", "produce", { value: "x" }]]) {
      const r = await page.request.fetch(`${readOnly}/api/clusters/${id}/topics/${avro}/${p}`, { method: m, data, headers: h });
      assert.equal(r.status(), 403, await r.text());
    }
  }
  assert.deepEqual(errors, [], "browser errors");
} catch (e) {
  await page.screenshot({ path: process.env.FAIL ?? "/dev/null", type: "png" }).catch(() => {});
  console.error(errors);
  throw e;
} finally {
  for (const t of made.topics) await call("DELETE", `/topics/${t}`).catch((e) => console.error(e.message));
  for (const s of made.subjects) for (const q of ["", "?permanent=true"]) await call("DELETE", `/registry/subjects/${s}${q}`).catch((e) => console.error(e.message));
  await browser.close();
}
console.log("ok");
