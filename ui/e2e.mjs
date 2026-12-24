// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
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
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
page.on("console", (m) => m.type() === "error" && errors.push(m.text()));
page.on("response", (r) => r.status() >= 400 && errors.push(`${r.status()} ${r.request().method()} ${r.url()}`));
const shot = (name) => shots && page.screenshot({ path: `../docs/screens/${name}.png` });
const step = (s) => console.log(`- ${s}`);

step("overview: headline, metrics, live charts, groups, brokers");
await page.goto(c);
await page.getByRole("heading", { level: 1 }).waitFor();
assert.match(await page.getByRole("heading", { level: 1 }).innerText(), new RegExp(`^${cluster} (is healthy|needs attention|is partly down)`));
for (const l of ["brokers", "partitions", "topics", "stored", "checks", "consumer groups by lag"]) await page.getByText(l, { exact: true }).first().waitFor();
await page.waitForFunction(() => document.querySelectorAll("polyline").length === 4);
await page.waitForTimeout(12000); // lag trends need a few polls
await shot("overview");

step("overview: connect snippets and diagnostics bundle");
await page.getByRole("button", { name: "Connect" }).click();
await page.getByText("bootstrap.servers=").waitFor();
await page.getByRole("button", { name: "Go (franz-go)" }).click();
await page.getByText("kgo.SeedBrokers(").waitFor();
await page.keyboard.press("Escape");
const [dl] = await Promise.all([page.waitForEvent("download"), page.getByRole("button", { name: "Diagnostics bundle" }).click()]);
const bundle = JSON.parse(await (await import("node:fs/promises")).readFile(await dl.path(), "utf8"));
assert.ok(bundle.overview.brokers >= 1 && bundle.topics.topics.length > 0 && Array.isArray(bundle.groups.groups) && bundle.live.length > 0);

step("topics: list, filter, chips, keyboard");
await page.keyboard.press("g");
await page.keyboard.press("t");
await page.waitForURL(/\/topics$/);
await page.getByRole("cell", { name: "orders.v2", exact: true }).waitFor();
await page.keyboard.press("/");
await page.keyboard.type("orders");
assert.deepEqual(await page.locator("tbody tr td:first-child").allInnerTexts(), ["orders.dlq", "orders.v2"]);
await page.getByPlaceholder("filter by name").fill("");
await page.getByRole("button", { name: "internal" }).click();
assert.ok(!(await page.locator("tbody tr td:first-child").allInnerTexts()).includes("__vayu_cdc_state"));
await page.getByRole("button", { name: "internal" }).click();

step("topics: create one through the dialog");
const name = `e2e.check-${Date.now()}`;
await page.getByRole("button", { name: "New topic" }).click();
await page.getByLabel("Name", { exact: true }).fill(name);
await page.getByLabel("Partitions").fill("3");
await page.getByRole("button", { name: "Create topic" }).click();
await page.waitForURL(new RegExp(`/topics/${name.replace(".", "\\.")}`));
await page.getByText("3 partitions", { exact: false }).waitFor();

step("partitions: add one, move one, delete records");
await page.getByRole("tab", { name: "partitions" }).click();
await page.getByRole("button", { name: "Add partitions" }).click();
await page.getByLabel("New total").fill("4");
await page.getByRole("button", { name: "Add", exact: true }).click();
await page.getByText(`${name} now has 4 partitions.`).waitFor();
await page.keyboard.press("Escape");
await page.getByText("4 partitions", { exact: false }).waitFor();
if (await page.getByRole("button", { name: "move" }).count()) {
  await page.getByRole("button", { name: "move" }).first().click();
  await page.getByRole("button", { name: "Move", exact: true }).click();
  await page.getByText("Reassignment started").waitFor();
  await page.keyboard.press("Escape");
}
await page.getByRole("button", { name: "delete records", exact: true }).first().click();
await page.locator("[role=dialog]").getByRole("button", { name: "Delete records" }).click();
await page.getByText(/^Deleted\. New start: p0 @ 0$/).waitFor();
await page.keyboard.press("Escape");
await page.goto(`${c}/topics`);
await page.getByRole("cell", { name: "orders.v2", exact: true }).waitFor();
await shot("topics");

step("messages: newest page spans partitions");
await page.goto(`${c}/topics/orders.v2`);
const rows = page.locator("[class*=row]:not([class*=h]):not([class*=foot])");
await rows.first().waitFor();
const parts = new Set(await page.locator("[class*=log] [class*=row] > span:nth-child(2)").allInnerTexts());
parts.delete("p");
assert.ok(parts.size > 1, `newest page came from one partition only: ${[...parts]}`);

step("messages: JSON field filter");
await page.getByLabel("Filter messages").fill("status = PAID");
await page.getByRole("button", { name: "Run" }).click();
await page.waitForURL(/where=/);
await page.getByText(/records? · scanned/).waitFor();
const values = await page.locator("[class*=log] [class*=row] > span:nth-child(5)").allInnerTexts();
assert.ok(values.length > 2 && values.slice(1, -1).every((v) => v.includes('"PAID"')), "filter let through a non-PAID record");

step("messages: produce, then find it");
await page.getByLabel("Filter messages").fill("");
await page.getByRole("button", { name: "Run" }).click();
await page.getByRole("button", { name: "Produce" }).click();
await page.getByLabel("Key", { exact: true }).fill(name);
await page.getByLabel("Value", { exact: true }).fill(JSON.stringify({ order_id: name, status: "PAID", amount: { value: 100, currency: "INR" } }));
await page.getByLabel("Headers, one name: value per line").fill("source: e2e");
await page.getByRole("button", { name: "Send", exact: true }).click();
await page.getByText(/^Written to p\d+ @ \d+$/).waitFor();
await page.keyboard.press("Escape");
await page.getByLabel("Filter messages").fill(name);
await page.getByRole("button", { name: "Run" }).click();
await page.locator("[class*=log] [class*=row] > span:nth-child(4)", { hasText: name }).first().waitFor();
await page.getByText("source", { exact: true }).waitFor();

step("messages: live tail shows new records");
await page.getByLabel("Filter messages").fill("");
await page.getByRole("button", { name: "Run" }).click();
await page.getByRole("button", { name: "Live tail" }).click();
await page.waitForFunction(() => /tailing · [1-9][\d,]* records?/.test(document.body.innerText), null, { timeout: 15000 });
await page.getByRole("button", { name: "Stop tail" }).click();
await page.getByText(/records? · scanned/).waitFor();
await page.locator("[class*=log] [class*=row]").nth(3).click();
await shot("messages");

step("messages: registry decoding (Avro with a reference, Protobuf, JSON), no raw bytes leak");
const bodies = [];
const grab = (r) => r.url().includes("/messages?") && r.text().then((t) => bodies.push(t));
page.on("response", grab);
await page.goto(`${c}/topics/payments.avro`);
await page.getByText(/^avro · schema \d+/).waitFor();
assert.match(await page.locator("[class*=pre]").innerText(), /"currency": "INR"/);
await page.goto(`${c}/messages?topic=events.proto&limit=50`);
await page.getByText(/records? · scanned/).waitFor();
const shown = await page.locator("[class*=log] [class*=row] > span:nth-child(5)").allInnerTexts();
assert.ok(shown.some((v) => v.includes('"kind":"click"')) && shown.some((v) => v.includes('"note":"note')) && shown.some((v) => v.includes('"ok":true')), "protobuf/json not decoded");
page.off("response", grab);
assert.ok(bodies.length >= 2 && bodies.every((b) => !b.includes('"wire"')), "raw wire bytes reached the browser");
await shot("decoded");
await page.goto(`${c}/topics/orders.v2`);
await page.getByText(/records? · scanned/).waitFor();

step("topic tabs: partitions, consumers, config, acls");
await page.getByRole("tab", { name: "partitions" }).click();
await page.getByRole("cell", { name: "11", exact: true }).waitFor();
await page.getByRole("tab", { name: "consumers" }).click();
await page.getByRole("cell", { name: "fulfilment" }).waitFor();
await page.getByRole("tab", { name: "config" }).click();
await page.getByRole("cell", { name: "retention.ms", exact: true }).waitFor();
await page.getByRole("tab", { name: "acls" }).click();
// Works with and without an authorizer on the cluster.
const authz = (await (await page.request.get(`${base}/api/clusters/${cluster}/acls`)).json()).authorizer;
await (authz ? page.getByRole("tabpanel").or(page.locator("table, .empty")).first() : page.getByText("This cluster runs without an authorizer")).waitFor();

step("delete the topic made above");
await page.goto(`${c}/topics/${name}`);
await page.getByRole("button", { name: "Delete" }).click();
await page.getByLabel("Topic name").fill(name);
await page.getByRole("button", { name: "Delete topic" }).click();
await page.waitForURL(/\/topics$/);
await page.getByRole("cell", { name: "orders.v2", exact: true }).waitFor();
assert.equal(await page.getByRole("cell", { name, exact: true }).count(), 0);

step("brokers: list and configs");
await page.keyboard.press("g");
await page.keyboard.press("b");
await page.getByText(/^broker \d+ configs$/).waitFor();
await page.getByRole("cell", { name: "log.retention.hours", exact: true }).waitFor();
await shot("brokers");

if (process.env.LOGIN) {
  const [lb, lc, user, pass] = process.env.LOGIN.split(" ");
  step(`login: wrong password, then ${user}`);
  await page.goto(`${lb}/c/${lc}`);
  await page.getByLabel("User").fill(user);
  await page.getByLabel("Password").fill("wrong");
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByText("wrong user name or password").waitFor();
  await shot("login");
  await page.getByLabel("Password").fill(pass);
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByText(`Signed in as ${user}`).waitFor();
  await page.getByRole("heading", { level: 1 }).waitFor();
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
  await page.getByText(/records? · scanned/).waitFor();
  const vals = await page.locator("[class*=log] [class*=row] > span:nth-child(5)").allInnerTexts();
  assert.ok(vals.some((v) => v.includes('"customer":"••••"')) && !vals.some((v) => /cus_\d/.test(v)));
  await page.getByLabel("Filter messages").fill("cus_0");
  await page.getByRole("button", { name: "Run" }).click();
  await page.getByText(/^0 records · scanned [1-9]/).waitFor();
  await page.getByLabel("Filter messages").fill("customer = cus_01234");
  await page.getByRole("button", { name: "Run" }).click();
  await page.getByText(/^0 records · scanned [1-9]/).waitFor();
  step("masking: decoded Avro field masked, raw bytes hidden");
  await page.goto(`${m}/c/local-dev/topics/payments.avro`);
  await page.getByText(/^avro · schema \d+/).waitFor();
  assert.match(await page.locator("[class*=pre]").innerText(), /"card": "••••"/);
  await page.getByLabel("Filter messages").fill("4111");
  await page.getByRole("button", { name: "Run" }).click();
  await page.getByText(/^0 records · scanned [1-9]/).waitFor();
  await shot("masked");
  page.off("response", keep);
  assert.ok(seen.length > 4 && seen.every((t) => !/cus_\d|4111-1111|"wire"/.test(t)), "masked data reached the browser");

  step("clusters: switch to the SASL cluster, log in, switch back");
  await page.goto(`${m}/c/local-dev`);
  await page.getByRole("heading", { level: 1 }).waitFor();
  await page.getByTitle("Switch cluster").click();
  await page.getByRole("dialog").getByRole("link", { name: /^secure/ }).click();
  await page.getByLabel("User").fill("alice");
  await page.getByLabel("Password").fill("alice-pw");
  await page.getByRole("button", { name: "Log in" }).click();
  await page.getByText("Signed in as alice").waitFor();
  assert.match(await page.getByRole("heading", { level: 1 }).innerText(), /^secure /);
  await page.keyboard.press("g");
  await page.keyboard.press("t");
  await page.getByRole("cell", { name: "secure.orders", exact: true }).waitFor();
  assert.equal(await page.getByRole("cell", { name: "secret.payroll", exact: true }).count(), 0);
  step("topic acls tab: literal and prefixed ACLs that apply");
  await page.goto(`${m}/c/secure/topics/secure.orders?tab=acls`);
  await page.getByText("this user may not do that on the cluster").waitFor(); // alice can't describe ACLs
  await page.getByRole("button", { name: "log out" }).click();
  await page.getByLabel("User").fill("admin");
  await page.getByLabel("Password").fill("admin-pw");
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
  assert.match(await page.getByRole("heading", { level: 1 }).innerText(), /^local-dev /);
}
step("groups: list, filter, lag trend");
await page.goto(`${c}/groups`);
await page.getByRole("cell", { name: "fulfilment", exact: true }).waitFor();
await page.keyboard.press("/");
await page.keyboard.type("analytics");
assert.deepEqual(await page.locator("tbody tr td:first-child").allInnerTexts(), ["analytics-sink"]);
await page.getByPlaceholder("filter by group or topic").fill("");
await page.waitForFunction(() => /[+=−] (growing|steady|shrinking)/.test(document.body.innerText), null, { timeout: 20000 });
await shot("groups");

step("groups: a running group can't be reset");
await page.getByRole("cell", { name: "fulfilment", exact: true }).click();
await page.getByText("members", { exact: true }).first().waitFor();
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/stop its consumers first/).waitFor();
assert.ok(await page.getByRole("button", { name: "Apply" }).isDisabled());
await page.keyboard.press("Escape");

step("groups: reset a stopped group, preview then apply");
await page.goto(`${c}/groups/analytics-sink`);
await page.getByText("No members", { exact: false }).waitFor();
await page.getByRole("button", { name: "Reset offsets" }).click();
await page.getByLabel("Move to").selectOption("earliest");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/behind goes from/).waitFor();
await page.getByLabel("Move to").selectOption("latest");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/behind goes from [\d,]+ to 0\./).waitFor();
await page.getByRole("button", { name: "Apply" }).click();
await page.getByText(/^Done: \d+ partitions? moved\.$/).waitFor();
await page.getByLabel("Move to").selectOption("shift");
await page.getByLabel("Shift by (negative moves back)").fill("-500");
await page.getByRole("button", { name: "Preview" }).click();
await page.getByText(/behind goes from/).waitFor();
assert.ok((await page.locator(".modal tbody tr").count()) > 0);
await shot("group-reset");
await page.getByRole("button", { name: "Apply" }).click();
await page.getByText(/^Done: \d+ partitions? moved\.$/).waitFor();
await page.keyboard.press("Escape");
await page.locator("tbody tr").nth(1).waitFor();
await shot("group");

step("groups: delete offsets, then the group");
const scratch = `e2e-scratch-${Date.now()}`;
const made = await page.request.post(`${base}/api/clusters/${cluster}/groups/${scratch}/reset`, { data: { to: "latest", topic: "orders.v2", dry_run: false } });
assert.equal(made.status(), 200, await made.text());
await page.goto(`${c}/groups/${scratch}`);
await page.getByRole("button", { name: "delete offsets", exact: true }).click();
await page.getByRole("button", { name: "Delete offsets", exact: true }).click();
await page.getByText("No committed offsets.").waitFor();
await page.getByRole("button", { name: "Delete", exact: true }).click();
await page.getByLabel("Group name").fill(scratch);
await page.getByRole("button", { name: "Delete group" }).click();
await page.waitForURL(/\/groups$/);
await page.getByRole("cell", { name: "fulfilment", exact: true }).waitFor();
assert.equal(await page.getByRole("cell", { name: scratch, exact: true }).count(), 0);

step("schemas: register, new version, diff, compatibility, references, delete");
// The registry answers 404 for "no own compatibility setting", "new subject" and "only soft-deleted versions".
const errorsBefore = errors.length;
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
await page.getByRole("option", { name: "v2" }).waitFor();
await page.getByRole("tab", { name: "diff" }).click();
await page.getByText(/^\d+ lines? removed, [1-9]\d* lines? added$/).waitFor();
assert.ok((await page.locator("[class*=add]").count()) > 0);
await shot("schema-diff");
await page.getByRole("button", { name: "Compatibility" }).click();
await page.getByLabel("Compatibility level").selectOption("FULL");
await page.getByRole("button", { name: "Save" }).click();
await page.getByText("compatibility FULL", { exact: false }).waitFor();

step("schemas: a schema that references another");
const ref = `${subj}-ref`;
const made2 = await page.request.post(`${base}/api/clusters/${cluster}/registry/subjects/${ref}/versions`, {
  data: { schema: JSON.stringify({ type: "record", name: "Wrap", fields: [{ name: "o", type: "Order" }] }), references: [{ name: "Order", subject: subj, version: 2 }] },
});
assert.equal(made2.status(), 200, await made2.text());
await page.getByRole("tab", { name: "references" }).click();
await page.getByRole("cell", { name: ref, exact: true }).waitFor();
await page.getByRole("cell", { name: ref, exact: true }).click();
await page.waitForURL(new RegExp(`/schemas/${ref.replace(/\./g, "\\.")}$`));
await page.getByRole("tab", { name: "references" }).click();
await page.getByRole("link", { name: subj }).waitFor();

step("schemas: soft then hard delete");
await page.getByRole("button", { name: "Delete subject" }).click();
await page.getByRole("button", { name: "Delete", exact: true }).click();
await page.getByRole("button", { name: "Delete for good" }).first().waitFor();
await page.getByRole("button", { name: "Delete for good" }).first().click();
await page.locator(".modal").getByRole("button", { name: "Delete for good" }).click();
await page.waitForURL(/\/schemas$/);
await page.goto(`${c}/schemas/${subj}`);
await page.getByRole("button", { name: "delete version" }).click();
await page.getByRole("button", { name: "Delete", exact: true }).click();
await page.getByRole("option", { name: "v2 deleted" }).waitFor();
for (const q of ["", "?permanent=true"]) assert.equal((await page.request.delete(`${base}/api/clusters/${cluster}/registry/subjects/${subj}${q}`)).status(), 200);
await page.goto(`${c}/schemas`);
await page.locator("tbody tr").first().waitFor();
assert.equal(await page.getByRole("cell", { name: subj, exact: true }).count(), 0);
await shot("schemas");
errors.splice(errorsBefore, Infinity, ...errors.slice(errorsBefore).filter((e) => !/^404 \w+ .*\/registry\/|status of 404/.test(e)));

step("security: SCRAM users, create, change password, delete");
await page.goto(`${c}/security`);
await page.getByRole("cell", { name: "meera", exact: true }).waitFor();
const who = `e2e-user-${Date.now()}`;
await page.getByRole("button", { name: "New user" }).click();
await page.getByLabel("Name", { exact: true }).fill(who);
await page.getByLabel("Mechanism").selectOption("SCRAM-SHA-256");
await page.getByLabel("Password", { exact: true }).fill("e2e-secret-1");
await page.getByLabel("Again").fill("e2e-secret-1");
await page.getByRole("button", { name: "Create user" }).click();
const urow = page.getByRole("row").filter({ has: page.getByRole("cell", { name: who, exact: true }) });
await urow.getByText("SCRAM-SHA-256").waitFor();
await urow.getByRole("button", { name: "change password" }).click();
await page.getByLabel("Mechanism").selectOption("SCRAM-SHA-512");
await page.getByLabel("Password", { exact: true }).fill("e2e-secret-2");
await page.getByLabel("Again").fill("e2e-secret-2");
await page.getByRole("button", { name: "Save" }).click();
await urow.getByText("SCRAM-SHA-256, SCRAM-SHA-512").waitFor();
await shot("security");
await urow.getByRole("button", { name: "delete" }).click();
await page.getByRole("button", { name: "Delete user" }).click();
await page.getByRole("cell", { name: who, exact: true }).waitFor({ state: "detached" });

if (authz) {
  step("security: ACLs, create, filter, delete");
  await page.getByRole("tab", { name: "acls" }).click();
  await page.getByRole("button", { name: "New ACL" }).click();
  await page.getByLabel("Principal").fill(`User:${who}`);
  await page.getByLabel("Operation").selectOption({ label: "write" });
  await page.getByLabel("Pattern").selectOption("4");
  await page.getByLabel("Name (* for all)").fill("orders.");
  await page.getByRole("button", { name: "Create ACL" }).click();
  const arow = page.getByRole("row").filter({ has: page.getByRole("cell", { name: `User:${who}`, exact: true }) });
  await arow.getByRole("cell", { name: "prefixed" }).waitFor();
  await page.getByPlaceholder("filter by principal or resource").fill(who);
  assert.equal(await page.locator("tbody tr").count(), 1);
  await page.getByPlaceholder("filter by principal or resource").fill("");
  await page.getByRole("button", { name: "deny", exact: true }).click();
  assert.equal(await arow.count(), 0);
  await page.getByRole("button", { name: "deny", exact: true }).click();
  await shot("security-acls");
  await arow.getByRole("button", { name: "delete" }).click();
  await page.getByRole("button", { name: "Delete ACL" }).click();
  await arow.waitFor({ state: "detached" });
}

step("security: quotas (read-only)");
await page.getByRole("tab", { name: "quotas" }).click();
await page.getByText(/entit(y|ies) with quotas|DescribeClientQuotas/).waitFor();
await shot("security-quotas");

step("scheduled: schedule a message, see it pending");
await page.goto(`${c}/topics/orders.dlq`);
await page.getByRole("button", { name: "Produce" }).click();
await page.getByLabel("Value", { exact: true }).fill('{"e2e": "scheduled"}');
await page.getByLabel("Deliver").selectOption("after");
await page.getByLabel("Delay in seconds").fill("3600");
await page.getByRole("button", { name: "Send", exact: true }).click();
await page.getByText(/^Scheduled: held in vayu\.schedule/).waitFor();
await page.keyboard.press("Escape");
await page.keyboard.press("g");
await page.keyboard.press("d");
await page.waitForURL(/\/scheduled$/);
const drow = page.getByRole("row").filter({ has: page.getByRole("link", { name: "orders.dlq", exact: true }) });
await drow.waitFor();
assert.ok(Number((await drow.locator("td").nth(1).innerText()).replace(/,/g, "")) >= 1);
await page.getByText("vayu.schedule partitions").waitFor();
await shot("scheduled");

assert.deepEqual(errors, [], "browser errors");
await browser.close();
console.log("ok");
