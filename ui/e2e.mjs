// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// End-to-end check of the console against a running cluster with traffic, in system Chrome.
// Usage: node e2e.mjs [base URL] [cluster id]   (the console must run with --allow-writes)
// Writes screenshots to ../docs/screens/ when SHOTS=1. LOGIN="base cluster user password" also
// checks the login form against a console whose cluster needs a SASL login. MASKED=base checks
// masking and the cluster switcher on a console started with a config like this:
//   [[cluster]] local-dev (registry on) + [[cluster]] secure (SASL, user alice)
//   [[mask]] field = "customer", topic = "^orders\\."   [[mask]] field = "card"
//   [[mask]] pattern = "4111-1111-1111-[0-9]{4}"

import { chromium } from "playwright";
import assert from "node:assert/strict";

const base = process.argv[2] ?? "http://127.0.0.1:49080";
const cluster = process.argv[3] ?? "local-dev";
const shots = process.env.SHOTS === "1";
const c = `${base}/c/${cluster}`;
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
page.setDefaultTimeout(12000);
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
page.on("console", (m) => m.type() === "error" && errors.push(m.text()));
page.on("response", (r) => r.status() >= 400 && errors.push(`${r.status()} ${r.request().method()} ${r.url()}`));
page.on("response", (r) => r.status() >= 500 && r.text().then((t) => console.log("  server said:", r.url(), t.slice(0, 200)), () => {}));
const shot = (name) => shots && page.screenshot({ path: `../docs/screens/${name}.png` });
const step = (s) => console.log(`- ${s}`);

step("overview: headline, metrics, live charts, groups, brokers");
await page.goto(c);
const health = () => page.getByRole("heading", { level: 2 }).first();
await health().waitFor();
assert.match(await health().innerText(), /^(The broker is|All \d+ brokers are) working/);
for (const l of ["Messages coming in", "Messages going out", "Busiest topics", "Consumer groups"]) await page.getByRole("main").getByText(l, { exact: true }).first().waitFor();
await page.getByRole("img", { name: "Messages coming in, the last minute and a half" }).waitFor();
await shot("overview");

step("overview: connect snippets and diagnostics bundle");
await page.getByRole("button", { name: "Connect an app" }).click();
await page.getByText("bootstrap.servers=").waitFor();
await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
await page.getByRole("button", { name: "Copy", exact: true }).click();
await page.getByText("Copied", { exact: true }).waitFor();
assert.match(await page.evaluate(() => navigator.clipboard.readText()), /^bootstrap\.servers=/);
// Over plain http there is no clipboard API: the button still copies.
await page.evaluate(() => Object.defineProperty(navigator, "clipboard", { value: undefined, configurable: true }));
await page.getByRole("button", { name: "kcat", exact: true }).click();
await page.getByRole("button", { name: "Copy", exact: true }).click();
await page.getByText("Copied", { exact: true }).waitFor();
await page.evaluate(() => delete navigator.clipboard);
assert.match(await page.evaluate(() => navigator.clipboard.readText()), /^kcat -b /);
await page.getByRole("button", { name: "Go (franz-go)" }).click();
await page.getByText("kgo.SeedBrokers(").waitFor();
await page.keyboard.press("Escape");
const [dl] = await Promise.all([page.waitForEvent("download"), page.getByRole("button", { name: "Diagnostics bundle" }).click()]);
const bundle = JSON.parse(await (await import("node:fs/promises")).readFile(await dl.path(), "utf8"));
assert.ok(bundle.overview.brokers >= 1 && bundle.topics.topics.length > 0 && Array.isArray(bundle.groups.groups) && bundle.live.length > 0);

const topicLink = (n) => page.getByRole("main").getByRole("link", { name: n, exact: true });
step("topics: list, filter, chips, keyboard");
await page.keyboard.press("g");
await page.keyboard.press("t");
await page.waitForURL(/\/topics$/);
await topicLink("orders.v2").waitFor();
await page.keyboard.press("/");
await page.keyboard.type("orders");
assert.deepEqual((await page.locator("tbody tr td:first-child a").allInnerTexts()).sort(), ["orders.dlq", "orders.v2"]);
await page.getByPlaceholder("Find a topic").fill("");
assert.ok(!(await page.locator("tbody tr td:first-child a").allInnerTexts()).includes("__vayu_cdc_state"));
await page.getByRole("button", { name: "Internal" }).click();
await topicLink("__vayu_cdc_state").waitFor();
await page.waitForURL(/show=internal/);
await page.reload();
await topicLink("__vayu_cdc_state").waitFor();
await page.goto(`${c}/topics`);
await topicLink("orders.v2").waitFor();

step("frame: go to, settings, light and dark, focus stays in a dialog and comes back");
await page.keyboard.press("Control+k");
await page.getByRole("dialog", { name: "Go to" }).getByRole("combobox").fill("orders.d");
await page.keyboard.press("Enter");
await page.waitForURL(/\/topics\/orders\.dlq/);
await page.goto(`${c}/topics`);
await topicLink("orders.v2").waitFor();
await page.getByRole("button", { name: "Profile" }).click();
await page.locator("#profile").getByRole("button", { name: "Settings" }).click();
await page.getByRole("dialog").getByRole("button", { name: "Dark", exact: true }).click();
const paper = () => page.evaluate(() => getComputedStyle(document.body).backgroundColor);
assert.equal(await paper(), "rgb(13, 13, 14)");
for (let i = 0; i < 12; i++) await page.keyboard.press("Tab");
assert.ok(await page.evaluate(() => document.activeElement === document.body || !!document.activeElement.closest("dialog")), "focus left the dialog");
await page.keyboard.press("Escape");
await page.getByRole("dialog").waitFor({ state: "detached" });
assert.equal(await page.evaluate(() => document.activeElement.getAttribute("aria-label")), "Profile");
await page.reload();
assert.equal(await paper(), "rgb(13, 13, 14)", "the choice survives a reload");
await topicLink("orders.v2").waitFor();
await page.keyboard.press("?");
await page.getByRole("dialog").getByRole("button", { name: "Auto", exact: true }).click();
assert.equal(await paper(), "rgb(244, 244, 246)");
await page.getByRole("button", { name: "Dismiss" }).click();
await page.setViewportSize({ width: 1000, height: 800 });
await page.getByRole("navigation", { name: "Pages" }).getByRole("link", { name: "Brokers" }).waitFor();
assert.ok(await page.evaluate(() => { const m = document.querySelector("main"); return m.scrollWidth <= m.clientWidth; }), "the page scrolls sideways at 1000 px");
await page.setViewportSize({ width: 1440, height: 900 });

step("topics: create one through the dialog");
const name = `e2e.check-${Date.now()}`;
await page.getByRole("button", { name: "New topic" }).click();
await page.getByLabel("Name", { exact: true }).fill(name);
await page.getByLabel("Partitions").fill("3");
await page.getByRole("button", { name: "Create topic" }).click();
await page.waitForURL(new RegExp(`/topics/${name.replace(".", "\\.")}`));
const hasPartitions = (n) => page.locator("dl.facts", { hasText: new RegExp(`partitions\\s*${n}(?!\\d)`) }).waitFor();
await hasPartitions(3);

step("partitions: add one, move one, delete records");
await page.getByRole("tab", { name: "Partitions" }).click();
await page.getByRole("button", { name: "Add partitions" }).click();
await page.getByLabel("New total").fill("4");
await page.getByRole("button", { name: "Add", exact: true }).click();
await page.getByText(`${name} now has 4 partitions.`).waitFor();
await page.keyboard.press("Escape");
await hasPartitions(4);
if (await page.getByRole("button", { name: "Move", exact: true }).count()) {
  await page.getByRole("button", { name: "Move", exact: true }).first().click();
  await page.getByRole("dialog").getByRole("button", { name: "Move", exact: true }).click();
  await page.getByText("The move has started").waitFor();
  await page.keyboard.press("Escape");
}
await page.getByRole("row").nth(1).getByRole("button", { name: "Delete messages", exact: true }).click();
await page.locator("[role=dialog]").getByRole("button", { name: "Delete messages" }).click();
await page.getByText("Deleted. Messages now start at offset 0 in partition 0.").waitFor();
await page.keyboard.press("Escape");
await page.goto(`${c}/topics`);
await topicLink("orders.v2").waitFor();
await shot("topics");

step("messages: newest page spans partitions");
await page.goto(`${c}/topics/orders.v2`);
const rows = page.locator("[class*=log] [role=option]");
/** One column of the message list, by its heading. */
const cells = async (head) => {
  const n = (await page.locator("[class*=log] [role=presentation] > span").allInnerTexts()).indexOf(head) + 1;
  assert.ok(n, `no column ${head}`);
  return page.locator(`[class*=log] [role=option] > span:nth-child(${n})`).allInnerTexts();
};
const detail = page.getByRole("region", { name: "Selected message" });
const loaded = () => page.getByText(/^[\d,]+ messages?, [\d,]+ scanned/).waitFor();
await rows.first().waitFor();
const parts = new Set(await cells("Partition"));
assert.ok(parts.size > 1, `newest page came from one partition only: ${[...parts]}`);

step("messages: JSON field filter");
await page.getByLabel("Filter messages").fill("status = PAID");
await page.getByRole("button", { name: "Search" }).click();
await page.waitForURL(/where=/);
await loaded();
const values = await cells("Message");
assert.ok(values.length > 0 && values.every((v) => /status PAID\b/.test(v)), "filter let through a non-PAID record");

step("messages: produce, then find it");
await page.getByLabel("Filter messages").fill("");
await page.getByRole("button", { name: "Search" }).click();
await page.getByRole("button", { name: "Send a message" }).click();
await page.getByRole("dialog").getByLabel("Key", { exact: true }).fill(name);
await page.getByRole("dialog").getByLabel("Message", { exact: true }).fill(JSON.stringify({ order_id: name, status: "PAID", amount: { value: 100, currency: "INR" } }));
await page.getByLabel("Headers, one name: value per line").fill("source: e2e");
await page.getByRole("button", { name: "Send", exact: true }).click();
await page.getByText(/^Sent\. It is in partition \d+ at offset [\d,]+\.$/).waitFor();
await page.keyboard.press("Escape");
await page.getByLabel("Filter messages").fill(name);
await page.getByRole("button", { name: "Search" }).click();
await rows.filter({ hasText: name }).first().waitFor();
assert.ok((await cells("Key")).includes(name));
await detail.getByText("source", { exact: true }).waitFor();

step("messages: live tail shows new records");
await page.getByLabel("Filter messages").fill("");
await page.getByRole("button", { name: "Search" }).click();
await page.getByRole("button", { name: "Watch live" }).click();
await page.waitForFunction(() => /Watching live, [1-9][\d,]* messages? so far/.test(document.body.innerText), null, { timeout: 15000 });
await page.getByRole("button", { name: "Stop watching" }).click();
await loaded();
await rows.nth(3).click();
await shot("messages");

step("messages: registry decoding (Avro with a reference, Protobuf, JSON), no raw bytes leak");
const bodies = [];
const grab = (r) => r.url().includes("/messages?") && r.text().then((t) => bodies.push(t));
page.on("response", grab);
await page.goto(`${c}/topics/payments.avro`);
await page.getByText(/^Avro, schema \d+/).waitFor();
assert.match(await detail.locator(".pre").last().innerText(), /"currency": "INR"/);
await page.goto(`${c}/messages?topic=events.proto&limit=50`);
await loaded();
const shown = await cells("Message");
assert.ok(shown.some((v) => /kind click\b/.test(v)) && shown.some((v) => /note note/.test(v)) && shown.some((v) => /ok true/.test(v)), "protobuf/json not decoded");
page.off("response", grab);
assert.ok(bodies.length >= 2 && bodies.every((b) => !b.includes('"wire"')), "raw wire bytes reached the browser");
await shot("decoded");
await page.goto(`${c}/topics/orders.v2`);
await loaded();

step("topic tabs: partitions, consumers, config, acls");
await page.getByRole("tab", { name: "Partitions" }).click();
await page.getByRole("cell", { name: "11", exact: true }).waitFor();
await page.getByRole("tab", { name: "Consumers" }).click();
await page.getByRole("cell", { name: "fulfilment" }).waitFor();
await page.getByRole("row", { name: /fulfilment/ }).getByRole("button", { name: "Show partitions" }).click();
const committed = page.locator("td table tbody tr td:nth-child(2)");
await committed.first().waitFor();
assert.ok((await committed.allInnerTexts()).every((x) => /^[\d,]+$/.test(x)), "committed offsets are shown");
await page.getByRole("tab", { name: "Settings" }).click();
await page.getByText("retention.ms", { exact: true }).waitFor();
await page.getByRole("tab", { name: "Access" }).click();
// Works with and without an authorizer on the cluster.
const authz = (await (await page.request.get(`${base}/api/clusters/${cluster}/acls`)).json()).authorizer;
await (authz ? page.getByRole("tabpanel").or(page.locator("table, .empty")).first() : page.getByText("This cluster runs without an authorizer")).waitFor();

step("delete the topic made above");
await page.goto(`${c}/topics/${name}`);
await page.getByRole("button", { name: "Delete", exact: true }).click();
await page.getByLabel("Topic name").fill(name);
await page.getByRole("button", { name: "Delete topic" }).click();
await page.waitForURL(/\/topics$/);
await topicLink("orders.v2").waitFor();
assert.equal(await page.getByRole("cell", { name, exact: true }).count(), 0);

step("brokers: list and configs");
await page.keyboard.press("g");
await page.keyboard.press("b");
await page.getByRole("heading", { name: /^Settings of broker \d+$/ }).waitFor();
await page.getByText("log.retention.hours", { exact: true }).waitFor();
await shot("brokers");

if (process.env.LOGIN) {
  const [lb, lc, user, pass] = process.env.LOGIN.split(" ");
  step(`login: wrong password, then ${user}`);
  await page.goto(`${lb}/c/${lc}`);
  await page.getByLabel("User").fill(user);
  await page.getByLabel("Password", { exact: true }).fill("wrong");
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByText("wrong user name or password").waitFor();
  await shot("login");
  await page.getByLabel("Password", { exact: true }).fill(pass);
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByRole("button", { name: "Profile" }).click();
  await page.getByText(`Signed in as ${user}`).waitFor();
  step("logout");
  await page.getByRole("button", { name: "log out" }).click();
  await page.getByRole("button", { name: "Log in" }).waitFor();
  // The wrong-password attempt is an expected 401.
  errors.splice(0, errors.length, ...errors.filter((e) => !/401|status of 401/.test(e)));
}

if (process.env.MASKED) {
  const m = process.env.MASKED;
  const seen = [];
  const keep = (r) => r.url().includes("/api/") && r.text().then((t) => seen.push(t), () => {});
  page.on("response", keep);
  step("masking: a masked JSON field never reaches the browser, and search can't find it");
  await page.goto(`${m}/c/local-dev/topics/orders.v2`);
  await loaded();
  const vals = await cells("Message");
  assert.ok(vals.some((v) => v.includes("customer ••••")) && !vals.some((v) => /cus_\d/.test(v)));
  await page.getByLabel("Filter messages").fill("cus_0");
  await page.getByRole("button", { name: "Search" }).click();
  await page.getByText(/^0 messages, [1-9][\d,]* scanned/).waitFor();
  await page.getByLabel("Filter messages").fill("customer = cus_01234");
  await page.getByRole("button", { name: "Search" }).click();
  await page.getByText(/^0 messages, [1-9][\d,]* scanned/).waitFor();
  step("masking: decoded Avro field masked, raw bytes hidden");
  await page.goto(`${m}/c/local-dev/topics/payments.avro`);
  await page.getByText(/^Avro, schema \d+/).waitFor();
  assert.match(await detail.locator(".pre").last().innerText(), /"card": "••••"/);
  await page.getByLabel("Filter messages").fill("4111");
  await page.getByRole("button", { name: "Search" }).click();
  await page.getByText(/^0 messages, [1-9][\d,]* scanned/).waitFor();
  await shot("masked");
  page.off("response", keep);
  assert.ok(seen.length > 4 && seen.every((t) => !/cus_\d|4111-1111|"wire"/.test(t)), "masked data reached the browser");

  step("clusters: switch to the SASL cluster, log in, switch back");
  await page.goto(`${m}/c/local-dev`);
  await page.getByRole("heading", { level: 1 }).waitFor();
  await page.getByTitle("Switch cluster").click();
  await page.getByRole("dialog").getByRole("link", { name: /^secure/ }).click();
  await page.getByLabel("User").fill("alice");
  await page.getByLabel("Password", { exact: true }).fill("alice-pw");
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByRole("button", { name: "Profile" }).click();
  await page.getByText("Signed in as alice").waitFor();
  await page.keyboard.press("Escape");
  await health().waitFor();
  assert.match(await health().innerText(), /working/);
  await page.keyboard.press("g");
  await page.keyboard.press("t");
  await topicLink("secure.orders").waitFor();
  assert.equal(await topicLink("secret.payroll").count(), 0);
  step("topic acls tab: literal and prefixed ACLs that apply");
  await page.goto(`${m}/c/secure/topics/secure.orders?tab=acls`);
  await page.getByText("this user may not do that on the cluster").waitFor(); // alice can't describe ACLs
  await page.getByRole("button", { name: "Profile" }).click();
  await page.getByRole("button", { name: "log out" }).click();
  await page.getByLabel("User").fill("admin");
  await page.getByLabel("Password", { exact: true }).fill("admin-pw");
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByRole("cell", { name: "User:alice" }).first().waitFor();
  await page.getByRole("cell", { name: "prefixed" }).waitFor();
  await shot("acls");
  errors.splice(0, errors.length, ...errors.filter((e) => !/403/.test(e)));
  await page.goto(`${m}/c/secure`);
  await page.getByRole("heading", { level: 1 }).waitFor();
  await page.getByTitle("Switch cluster").click();
  await page.getByRole("dialog").getByRole("link", { name: /^local-dev/ }).click();
  await page.getByText("No login").waitFor();
  await page.getByRole("heading", { level: 1 }).waitFor();
  await health().waitFor();
  assert.match(await health().innerText(), /working/);
}
step("groups: list, filter, lag trend");
const named = (n) => page.getByRole("row").filter({ has: page.getByRole("link", { name: n, exact: true }) });
const names = () => page.locator("tbody tr td:first-child a").allInnerTexts();
await page.goto(`${c}/groups`);
await named("fulfilment").waitFor();
await page.keyboard.press("/");
await page.keyboard.type("analytics");
assert.deepEqual(await names(), ["analytics-sink"]);
await page.getByPlaceholder("Find a group or topic").fill("");
await page.getByRole("cell", { name: /^(growing|steady|catching up)$/ }).first().waitFor({ timeout: 20000 });
await shot("groups");

await page.getByRole("button", { name: "stopped" }).click();
await page.waitForURL(/state=stopped/);
await named("fulfilment").waitFor({ state: "detached" });
await page.getByRole("button", { name: "stopped" }).click();

step("groups: a running group can't be reset");
await named("fulfilment").click();
await page.getByRole("heading", { name: "Who is reading" }).waitFor();
await page.getByRole("heading", { level: 2, name: /^Running/ }).waitFor();
const share = (await (await page.request.get(`${base}/api/clusters/${cluster}/groups/fulfilment`)).json()).members[0];
await page.locator("li").filter({ hasText: share.client_id }).first().waitFor();
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/stop its consumers first/).waitFor();
assert.ok(await page.getByRole("button", { name: "Apply" }).isDisabled());
await page.keyboard.press("Escape");

step("groups: reset a stopped group, preview then apply");
await page.goto(`${c}/groups/analytics-sink`);
await page.getByText("No members right now.").waitFor();
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.getByLabel("Move to").selectOption("earliest");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/waiting goes from/).waitFor();
await page.getByLabel("Move to").selectOption("latest");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/waiting goes from [\d,]+ to 0\./).waitFor();
await page.getByRole("button", { name: "Apply" }).click();
await page.getByText(/^Done: \d+ partitions? moved\.$/).waitFor();
await page.getByLabel("Move to").selectOption("shift");
await page.getByLabel("Shift by (negative moves back)").fill("-500");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/waiting goes from/).waitFor();
assert.ok((await page.locator(".modal tbody tr").count()) > 0);
await shot("group-reset");
await page.getByRole("button", { name: "Apply" }).click();
await page.getByText(/^Done: \d+ partitions? moved\.$/).waitFor();
await page.keyboard.press("Escape");
await page.getByRole("heading", { level: 2, name: /^Stopped, [\d,]+ messages waiting$/ }).waitFor();
await page.locator("tbody tr").nth(1).waitFor();
await shot("group");

step("groups: delete offsets, then the group");
const scratch = `e2e-scratch-${Date.now()}`;
const made = await page.request.post(`${base}/api/clusters/${cluster}/groups/${scratch}/reset`, { data: { to: "latest", topic: "orders.v2", dry_run: false } });
assert.equal(made.status(), 200, await made.text());
await page.goto(`${c}/groups/${scratch}`);
await page.getByRole("button", { name: "Delete offsets", exact: true }).click();
await page.getByRole("dialog").getByRole("button", { name: "Delete offsets", exact: true }).click();
await page.getByText("No committed offsets.").waitFor();
await page.getByRole("button", { name: "Delete group" }).click();
const sure = page.getByRole("dialog").getByRole("button", { name: "Delete group" });
await page.getByLabel("Group name").fill(`${scratch}x`);
assert.ok(await sure.isDisabled(), "a wrong name must not delete");
await page.getByLabel("Group name").fill(scratch);
await sure.click();
await page.waitForURL(/\/groups$/);
await named("fulfilment").waitFor();
assert.equal(await named(scratch).count(), 0);

// Made-up answers for states a test cluster does not hold still for.
const fake = (path, body, status = 200) => page.route((u) => u.pathname === `/api/clusters/${cluster}${path}`, (r) => r.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) }));
const LONG = "a-very-long-name.".repeat(15).slice(0, 249);
const noSideways = async () => assert.ok(await page.evaluate(() => [document.documentElement, document.querySelector("main")].every((e) => e.scrollWidth <= e.clientWidth + 1)), "the page scrolls sideways");
const saysH2 = (name, wait) => page.getByRole("heading", { level: 2, name }).waitFor(wait);

step("groups: none, and an error from the cluster");
await fake("/groups", { groups: [], total: 0, unread: [] });
await page.goto(`${c}/groups`);
await page.getByText(/^No consumer groups yet/).waitFor();
await page.unrouteAll();
await fake("/groups", { error: "not allowed to list groups" }, 403);
await page.reload();
await page.getByText("not allowed to list groups").waitFor();
await page.unrouteAll();
errors.splice(0, Infinity, ...errors.filter((e) => !/403/.test(e)));

step("groups: every state in words: no offsets, spare member, nobody reads it, end not known, stuck, long names");
const member = (i, ps) => ({ member_id: `app-${i}${"0".repeat(35)}`, instance_id: null, client_id: "app", host: "/10.0.0.1", assigned: ps ? [{ topic: LONG, partitions: ps }] : [] });
const off = (partition, lag, m = null) => ({ topic: LONG, partition, committed: 100, end: 100 + lag, lag, member: m?.member_id ?? null });
const answer = (o) => ({ group: LONG, state: "Stable", protocol_type: "consumer", protocol: "range", coordinator: 0, members: [], offsets: [], lag: (o.offsets ?? []).reduce((s, x) => s + x.lag, 0), ...o });
const openFake = async (o) => {
  await page.unrouteAll();
  await fake(`/groups/${LONG}`, answer(o));
  await page.goto(`${c}/groups/${LONG}`);
};
const [m1, m2] = [member(1, [0, 1, 2, 5]), member(2)];
await openFake({ members: [m1] });
await saysH2("Running, nothing committed yet");
await openFake({ state: "Empty" });
await saysH2("Stopped, and nothing committed");
await openFake({ state: "PreparingRebalance", members: [m1] });
await saysH2("Sharing out its partitions");
await openFake({ members: [m1, m2], offsets: [off(0, 0, m1), off(1, 0, m1), off(2, 0, m1), off(5, 0, m1)] });
await saysH2("Running and up to date");
await page.getByText("0 to 2, 5", { exact: true }).waitFor();
await page.getByText("No partition assigned").waitFor();
await page.getByText("1 of them with nothing to read").waitFor();
await noSideways();
await page.getByLabel("Only partitions with messages waiting").check();
await page.getByText("Every partition is caught up.").waitFor();
await openFake({ members: [m1], offsets: [off(0, 0, m1), off(7, 40), { ...off(8, 0), end: null }] });
await saysH2("Running, but nobody reads 1 partition");
await page.getByText("no reader", { exact: true }).waitFor();
await page.getByText(/^The end of 1 partition is not known/).waitFor();
await page.getByText("not known", { exact: true }).waitFor();
await openFake({ members: [m1], offsets: Array.from({ length: 200 }, (_, i) => off(i, i === 5 ? 9000 : 0, m1)) });
await page.getByText("Partition 5", { exact: true }).waitFor();
await saysH2("Running, but 1 partition is stuck", { timeout: 45000 });
await page.getByRole("row").filter({ hasText: "stuck" }).getByText("9,000").waitFor();
await page.unrouteAll();

step("groups: a preview that comes back after an edit is dropped; a wrong partition is refused");
await page.goto(`${c}/groups/analytics-sink`);
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.route(/\/reset$/, async (r) => (await new Promise((f) => setTimeout(f, 1500)), r.continue()));
await page.getByRole("button", { name: "Preview" }).click();
await page.getByLabel("Move to").selectOption("latest");
await page.waitForResponse(/\/reset$/);
await page.waitForFunction(() => ![...document.querySelectorAll("dialog button")].find((b) => b.textContent === "Preview").disabled);
assert.ok(await page.getByRole("button", { name: "Apply" }).isDisabled(), "an old preview can be applied");
await page.unrouteAll();
await page.getByRole("dialog").getByLabel("Topic").selectOption("orders.v2");
const ends = errors.length;
await page.getByRole("dialog").getByLabel("Partitions").fill("9999");
await page.getByRole("button", { name: "Preview" }).click();
await page.locator("dialog .note.bad").waitFor();
assert.ok(await page.getByRole("button", { name: "Apply" }).isDisabled());
await page.keyboard.press("Escape");
errors.splice(ends, Infinity, ...errors.slice(ends).filter((e) => !/\/reset$|status of (4|5)\d\d/.test(e)));

step("schemas: register, new version, diff, compatibility, references, delete");
// The registry answers 404 for "no own compatibility setting", "new subject" and "only soft-deleted versions".
const errorsBefore = errors.length;
const version = (o) => page.getByRole("listbox", { name: "Versions" }).getByRole("option", o);
const subj = `e2e.orders-${Date.now()}-value`;
const v1 = { type: "record", name: "Order", fields: [{ name: "id", type: "string" }, { name: "amount", type: "long" }] };
const v2 = { ...v1, fields: [...v1.fields, { name: "currency", type: "string", default: "INR" }] };
await page.goto(`${c}/schemas`);
await page.getByRole("button", { name: "Register schema" }).click();
await page.getByLabel("Subject", { exact: true }).fill(subj);
await page.getByLabel("Schema", { exact: true }).fill(JSON.stringify(v1));
await page.getByRole("button", { name: "Check compatibility" }).click();
await page.getByText("New subject: nothing to check against.").waitFor();
await page.getByRole("button", { name: "Register", exact: true }).click();
await page.waitForURL(new RegExp(`/schemas/${subj.replace(/\./g, "\\.")}$`));
await page.getByText('"amount"').first().waitFor();
await page.getByRole("button", { name: "New version" }).click();
await page.getByLabel("Schema", { exact: true }).fill(JSON.stringify({ ...v1, fields: [v1.fields[0], { name: "amount", type: "string" }] }));
await page.getByRole("button", { name: "Check compatibility" }).click();
await page.getByText(/^Not compatible/).waitFor();
await page.getByLabel("Schema", { exact: true }).fill(JSON.stringify(v2));
await page.getByRole("button", { name: "Check compatibility" }).click();
await page.getByText("Compatible with the latest version.").waitFor();
await page.getByRole("button", { name: "Register", exact: true }).click();
await version({ name: "v2" }).waitFor();
await page.getByRole("tab", { name: "diff" }).click();
await page.getByText(/^\d+ lines? removed, [1-9]\d* lines? added$/).waitFor();
assert.ok((await page.locator("ins[class*=add]").count()) > 0);
assert.ok((await page.locator("ins[class*=add]").allInnerTexts()).every((t) => t.startsWith("+")), "an added line has no sign");
await version({ name: "v1" }).click(); // the oldest version is compared with the next one
await page.getByRole("heading", { name: "From v2 to v1" }).waitFor();
await page.getByText(/^[1-9]\d* lines? removed, \d+ lines? added$/).waitFor();
await version({ name: "v2" }).click();
await shot("schema-diff");
await page.getByRole("button", { name: "Compatibility" }).click();
await page.getByLabel("Compatibility level").selectOption("FULL");
await page.getByRole("button", { name: "Save", exact: true }).click();
const fact = (l) => page.locator("dl.facts > div").filter({ hasText: l }).locator("dd");
await fact("Compatibility").getByText("Full", { exact: true }).waitFor();
await fact("Set by").getByText("This subject").waitFor();

step("schemas: a schema that references another");
const ref = `${subj}-ref`;
const made2 = await page.request.post(`${base}/api/clusters/${cluster}/registry/subjects/${ref}/versions`, {
  data: { schema: JSON.stringify({ type: "record", name: "Wrap", fields: [{ name: "o", type: "Order" }] }), references: [{ name: "Order", subject: subj, version: 2 }] },
});
assert.equal(made2.status(), 200, await made2.text());
await page.getByRole("tab", { name: "references" }).click();
await page.getByRole("cell", { name: ref, exact: true }).waitFor();
await version({ name: "v2" }).click(); // picked here, must not be asked of the next subject
await page.getByRole("cell", { name: ref, exact: true }).click();
await page.waitForURL(new RegExp(`/schemas/${ref.replace(/\./g, "\\.")}$`));
await page.getByRole("tab", { name: "references" }).click();
await page.getByRole("link", { name: subj }).waitFor();

step("schemas: list shows own compatibility, filters by id and type; read-only mode refuses a new version");
await page.goto(`${c}/schemas?find=${encodeURIComponent(subj)}`);
await named(subj).getByText("Full", { exact: true }).waitFor();
await page.getByRole("button", { name: "protobuf" }).click();
await page.getByText("No subject matches.").waitFor();
await page.getByRole("button", { name: "protobuf" }).click();
await page.getByRole("button", { name: "Mode" }).click();
await page.getByRole("radio", { name: /^read only/ }).check();
await page.getByRole("button", { name: "Save", exact: true }).click();
await page.getByText(/^The registry is in/).waitFor();
const refused = await page.request.post(`${base}/api/clusters/${cluster}/registry/subjects/${subj}-ro/versions`, { data: { schema: '"string"' } });
assert.ok(refused.status() >= 400, "read-only registry took a schema");
await page.getByRole("button", { name: "Mode" }).click();
await page.getByRole("radio", { name: /^read and write/ }).check();
await page.getByRole("button", { name: "Save", exact: true }).click();
await page.getByText(/^The registry is in/).waitFor({ state: "detached" });

step("schemas: soft then hard delete");
await page.goto(`${c}/schemas/${ref}`);
await page.getByRole("button", { name: "Delete subject" }).click();
await page.getByRole("button", { name: "Delete", exact: true }).click();
await page.getByRole("button", { name: "Delete for good" }).first().click();
await page.locator(".modal").getByRole("button", { name: "Delete for good" }).click();
await page.waitForURL(/\/schemas$/);
await page.goto(`${c}/schemas/${subj}`);
await page.getByRole("button", { name: "Delete version" }).click();
await page.getByRole("button", { name: "Delete", exact: true }).click();
await version({ name: "v2 deleted" }).waitFor();
for (const q of ["", "?permanent=true"]) assert.equal((await page.request.delete(`${base}/api/clusters/${cluster}/registry/subjects/${subj}${q}`)).status(), 200);
await page.goto(`${c}/schemas`);
await page.locator("tbody tr").first().waitFor();
assert.equal(await named(subj).count(), 0);
await shot("schemas");

step("schemas: 300 lines with one change, exact big numbers, one version, 60 versions, long name");
const big = (n) => JSON.stringify({ type: "record", name: "Big", fields: Array.from({ length: 60 }, (_, i) => ({ name: `field_${i}`, type: "long", default: i === 30 ? n : 0 })) }).replaceAll('"N"', "9007199254740993");
const bigs = `e2e.${"long-name-".repeat(20)}${Date.now()}-value`;
const put = async (schema) => assert.equal((await page.request.post(`${base}/api/clusters/${cluster}/registry/subjects/${bigs}/versions`, { data: { schema } })).status(), 200);
await put(big(1));
await page.goto(`${c}/schemas/${bigs}?tab=diff`);
await page.getByText("Only one version: nothing to compare.").waitFor();
await put(big("N"));
await page.reload();
await page.getByText("1 line removed, 1 line added", { exact: true }).waitFor();
await page.locator("ins", { hasText: "9007199254740993" }).waitFor(); // JSON.parse would make it ...992
await page.getByText(/^\d+ unchanged lines$/).first().click();
await page.getByText('"field_0"').waitFor();
await noSideways();
await page.getByRole("button", { name: "New version" }).click();
assert.match(await page.getByLabel("Schema", { exact: true }).inputValue(), /9007199254740993/);
await page.keyboard.press("Escape");
await fake(`/registry/subjects/${bigs}/versions`, Array.from({ length: 60 }, (_, i) => i + 1));
await page.reload();
await version({ name: "v60 latest" }).waitFor();
assert.equal(await version().count(), 60);
await page.unrouteAll();
for (const q of ["", "?permanent=true"]) assert.equal((await page.request.delete(`${base}/api/clusters/${cluster}/registry/subjects/${bigs}${q}`)).status(), 200);

step("schemas: registry that is off, empty or not answering");
await fake("/schemas", { error: "the Schema Registry does not answer" }, 502);
await page.goto(`${c}/schemas`);
await page.getByText("the Schema Registry does not answer").waitFor();
await page.unrouteAll();
await fake("/schemas", { total: 0, compatibility: null, mode: null, subjects: [] });
await page.reload();
await page.getByText("No schemas registered yet").waitFor();
await page.unrouteAll();
const session = await (await page.request.get(`${base}/api/session`)).json();
await page.route(/\/api\/session$/, (r) => r.fulfill({ json: { ...session, clusters: session.clusters.map((x) => ({ ...x, registry: false, writes: false })) } }));
for (const p of ["schemas", "schemas/any"]) {
  await page.goto(`${c}/${p}`);
  await page.getByText(/^This cluster has no Schema Registry set/).waitFor();
}

step("groups: read-only console: preview works, changes are off");
await page.goto(`${c}/groups/analytics-sink`);
await page.getByText("No members right now.").waitFor();
assert.ok(await page.getByRole("button", { name: "Delete group" }).isDisabled());
assert.equal(await page.getByRole("button", { name: "Delete offsets" }).count(), 0);
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/waiting goes from/).waitFor();
assert.ok(await page.getByRole("button", { name: "Apply" }).isDisabled());
await page.keyboard.press("Escape");
await page.unrouteAll();
errors.splice(errorsBefore, Infinity, ...errors.slice(errorsBefore).filter((e) => !/^404 \w+ .*\/registry\/|status of (404|502)|^502 GET .*\/schemas$/.test(e)));

step("security: SCRAM users, create, change password, delete");
await page.goto(`${c}/security`);
await page.getByRole("cell", { name: /^meera/ }).waitFor();
const who = `e2e-user-${Date.now()}`;
await page.getByRole("button", { name: "New user" }).click();
await page.getByLabel("Name", { exact: true }).fill(who);
await page.getByLabel("Mechanism").selectOption("SCRAM-SHA-256");
await page.getByLabel("Password", { exact: true }).fill("e2e-secret-1");
await page.getByLabel("Repeat password").fill("e2e-secret-1");
await page.getByRole("button", { name: "Create user" }).click();
const urow = page.getByRole("row").filter({ has: page.getByRole("link", { name: who, exact: true }) });
await urow.getByText("SCRAM-SHA-256").waitFor();
await urow.getByRole("button", { name: "change password" }).click();
await page.getByLabel("Mechanism").selectOption("SCRAM-SHA-512");
await page.getByLabel("Password", { exact: true }).fill("e2e-secret-2");
await page.getByLabel("Repeat password").fill("e2e-secret-2");
await page.getByRole("button", { name: "Save", exact: true }).click();
await urow.getByText(/SCRAM-SHA-512/).waitFor(); // Kafka and VayuMQ keep both, Redpanda one
await shot("security");
await urow.getByRole("button", { name: "delete" }).click();
await page.getByRole("button", { name: "Delete user" }).click();
await urow.waitFor({ state: "detached" });

if (authz) {
  step("security: ACLs, create, filter, delete");
  await page.getByRole("tab", { name: "acls" }).click();
  await page.waitForURL(/tab=acls/);
  await page.getByRole("button", { name: "New ACL" }).click();
  await page.getByLabel("Principal").fill(`User:${who}`);
  await page.getByLabel("Operation").selectOption({ label: "write" });
  await page.getByLabel("Pattern").selectOption("4");
  await page.getByLabel("Name (* for all)").fill("orders.");
  await page.getByRole("button", { name: "Create ACL" }).click();
  const arow = page.getByRole("row").filter({ has: page.getByRole("cell", { name: `User:${who}`, exact: true }) });
  await arow.getByRole("cell", { name: "orders. prefixed: every topic starting with it", exact: true }).waitFor();
  await page.getByLabel("Filter ACLs").fill(who);
  assert.equal(await page.locator("tbody tr").count(), 1);
  await page.getByLabel("Filter ACLs").fill("");
  await page.getByRole("button", { name: "deny", exact: true }).click();
  assert.equal(await arow.count(), 0);
  await page.getByRole("button", { name: "deny", exact: true }).click();
  await shot("security-acls");
  await arow.getByRole("button", { name: "delete" }).click();
  await page.getByRole("button", { name: "Delete ACL" }).click();
  await arow.waitFor({ state: "detached" });
}

step("security: quotas (e2e-security.mjs checks access and quotas in full)");
await page.getByRole("tab", { name: "quotas" }).click();
await page.getByText(/client over its limit is slowed down|does not support client quotas/).waitFor();
await shot("security-quotas");

step("scheduled: schedule a message, see it pending");
await page.goto(`${c}/topics/orders.dlq`);
await page.getByRole("button", { name: "Send a message" }).click();
await page.getByRole("dialog").getByLabel("Message", { exact: true }).fill('{"e2e": "scheduled"}');
await page.getByLabel("Deliver").selectOption("after");
await page.getByLabel("Delay in seconds").fill("3600");
await page.getByRole("button", { name: "Send", exact: true }).click();
await page.getByText(/^Scheduled\. Until it is due it is held in vayu\.schedule/).waitFor();
await page.keyboard.press("Escape");
await page.keyboard.press("g");
await page.keyboard.press("d");
await page.waitForURL(/\/scheduled$/);
const drow = page.getByRole("row").filter({ has: page.getByRole("link", { name: "orders.dlq", exact: true }) });
await drow.waitFor();
assert.ok(Number((await drow.locator("td").nth(1).innerText()).replace(/,/g, "")) >= 1);
await page.getByText(/^partitions of vayu\.schedule, on \d+ nodes?$/).waitFor();
await shot("scheduled");

assert.deepEqual(errors, [], "browser errors");
await browser.close();
console.log("ok");
