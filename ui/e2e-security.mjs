// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Users, access rules and quotas in system Chrome. Makes and removes only names starting with t-security-.
// Usage: node e2e-security.mjs [base URL] [cluster id]   (a cluster with ACLs and writes allowed)
//   READONLY=id     the same cluster on a read-only entry of the console
//   OPEN=id         a cluster without an authorizer
//   SECURE="id user password bootstrap"   a cluster that enforces ACLs, SCRAM-SHA-256 login as a
//                   super user: proves with the Apache Kafka clients (Docker image CLIENT) that each
//                   ready-made choice allows what it says and nothing more
//   SHOTS=dir       save pictures

import { chromium } from "playwright";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";

const base = process.argv[2] ?? "http://127.0.0.1:49080";
const cluster = process.argv[3] ?? "local-dev";
const { READONLY, OPEN, SECURE, SHOTS } = process.env;
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
page.setDefaultTimeout(10_000);
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
page.on("console", (m) => m.type() === "error" && errors.push(m.text()));
page.on("response", (r) => r.status() >= 500 && errors.push(`${r.status()} ${r.url()}`));
/** Runs something the server must refuse; Chrome logs those answers as errors. */
const refused = async (f) => {
  const n = errors.length;
  await f();
  errors.splice(n, Infinity, ...errors.slice(n).filter((e) => !/status of 4\d\d/.test(e)));
};
const shot = async (name) => {
  if (!SHOTS) return;
  for (const [w, h] of [[1440, 900], [1024, 768]]) {
    await page.setViewportSize({ width: w, height: h });
    await page.waitForTimeout(150);
    await page.screenshot({ path: `${SHOTS}/security-${name}-${w}.png` });
  }
  await page.setViewportSize({ width: 1440, height: 900 });
};
const step = (s) => console.log(`- ${s}`);
const api = async (id, path, method = "GET", data) => {
  const r = await page.request.fetch(`${base}/api/clusters/${id}${path}`, { method, headers: data ? { "content-type": "application/json" } : {}, data: data && JSON.stringify(data) });
  return { status: r.status(), body: await r.json().catch(() => null) };
};
const rule = (principal, operation, name, x = {}) => ({ resource_type: "topic", name, pattern: name === "*" ? "literal" : "prefixed", principal, host: "*", operation, permission: "allow", ...x });
const mine = async (id) => (await api(id, "/acls")).body.acls.filter((a) => a.principal.includes("t-security-"));
/** Redpanda's brokers hear of a change one after the other. */
const settles = async (id, n) => {
  for (let i = 0; i < 25 && (await mine(id)).length !== n; i++) await page.waitForTimeout(200);
  assert.equal((await mine(id)).length, n);
};
const clean = async (id) => {
  const left = await mine(id);
  if (left.length) await api(id, "/acls/delete", "POST", { rules: left });
  for (const u of (await api(id, "/users")).body.users) if (u.name.startsWith("t-security-")) await api(id, `/users/${u.name}`, "DELETE");
  for (const q of (await api(id, "/quotas")).body.quotas) if (q.entity.some((e) => e.name?.startsWith("t-security-"))) await api(id, "/quotas", "POST", { entity: q.entity, remove: Object.keys(q.values) });
};
const c = `${base}/c/${cluster}`;
const row = (text) => page.getByRole("row").filter({ hasText: text });
const button = (name, exact = true) => page.getByRole("button", { name, exact });

await page.goto(c);
await clean(cluster);
try {
  step("the API checks every rule before it makes any");
  const u = "User:t-security-app";
  for (const rules of [[], [rule(u, "read", "t-security-x."), rule(u, "read", "")], [rule(u, "read", "t-security-x."), rule("alice", "read", "x")], [rule(u, "read", "t-security-x."), rule(u, "write", "g", { resource_type: "group" })], [rule(u, "read", "t-security-x.", { host: "app-1" })]])
    assert.equal((await api(cluster, "/acls", "POST", { rules })).status, 400);
  await settles(cluster, 0);
  const some = await api(cluster, "/acls", "POST", { rules: [rule(u, "read", "t-security-x."), rule(u, "write", "t-security-x.")] });
  assert.deepEqual(some.body, { results: [{ ok: true }, { ok: true }], done: 2 });
  await settles(cluster, 2);
  // One of the two is gone already: the answer says which.
  const gone = await api(cluster, "/acls/delete", "POST", { rules: [rule(u, "read", "t-security-x."), rule(u, "read", "t-security-never.")] });
  assert.equal(gone.body.done, 1);
  assert.match(gone.body.results[1].error, /already gone/);
  // One rule in the old shape.
  assert.equal((await api(cluster, "/acls/delete", "POST", rule(u, "write", "t-security-x."))).status, 200);
  await settles(cluster, 0);

  step("tabs and filters live in the URL, with back and forward");
  await page.goto(`${c}/security?tab=acls`);
  await button("New ACL").waitFor();
  assert.equal(await page.getByRole("tab", { name: "acls" }).getAttribute("aria-selected"), "true");
  await page.goto(`${c}/security?tab=quotas`);
  await button("New quota").waitFor();
  await page.getByRole("tab", { name: "users" }).click();
  await button("New user").waitFor();
  await page.goBack();
  await button("New quota").waitFor();
  await page.goForward();
  await button("New user").waitFor();
  await page.goto(`${c}/security?tab=acls&perm=deny&q=ravi`);
  assert.equal(await page.getByLabel("Filter ACLs").inputValue(), "ravi");
  await button("allow").click();
  await page.waitForURL(/perm=allow/);
  await page.getByLabel("Filter ACLs").fill("no-such-thing");
  await page.waitForURL(/q=no-such-thing/);
  await page.getByText(/^No ACLs? (matches|yet)/).waitFor();
  await page.goBack(); // typing does not fill the history: one step back is the deny view
  await page.waitForURL(/perm=deny/);

  step("give access: read and write, exact preview, all at once");
  await page.goto(`${c}/security`);
  await button("New user").click();
  await page.getByLabel("Name", { exact: true }).fill("t-security-app");
  await page.getByLabel("Mechanism").selectOption("SCRAM-SHA-256");
  await page.getByLabel("Password", { exact: true }).fill("t-security-secret");
  await page.getByLabel("Repeat password").fill("other");
  await button("Create user").click();
  await page.getByText("The two passwords differ.").waitFor();
  await page.getByLabel("Repeat password").fill("t-security-secret");
  await button("Create user").click();
  await page.getByRole("link", { name: "t-security-app" }).click();
  await page.waitForURL(/principals\/User(:|%3A)t-security-app$/);
  await page.getByText("No rule names t-security-app.").waitFor();
  await button("Give access").click();
  await page.waitForURL(/give-access\?user=/);
  assert.equal(await page.getByLabel("User", { exact: true }).inputValue(), "t-security-app");
  assert(await button("Create rules").isDisabled());
  await page.getByLabel("Read and write").check();
  await page.getByLabel("Which topics, line 1").selectOption("prefix");
  await page.getByLabel("topic name, line 1", { exact: true }).fill("t-security-orders.");
  await page.getByText("Without a consumer group, ordinary consumers cannot read.").waitFor();
  await page.getByLabel("group name, line 1").fill("t-security-workers");
  await page.getByText("Can read and write to topics starting with t-security-orders.").waitFor();
  await page.getByLabel("transactional id name, line 1").fill("t-security-tx");
  for (const r of ["read on topic t-security-orders. (prefix)", "write on topic t-security-orders. (prefix)", "read on group t-security-workers", "write on transactional id t-security-tx"]) await page.getByLabel("What will be created").getByText(`User:t-security-app allow ${r}`, { exact: true }).waitFor();
  await shot("give-access");
  await page.getByLabel("From address").fill("app-1.example.com");
  await refused(async () => {
    await button("Create 4 rules").click();
    await page.getByText(/host must be \* or an IP address.*Nothing was created/).waitFor();
  });
  await settles(cluster, 0);
  await page.getByLabel("From address").fill("*");
  await button("Create 4 rules").click();
  await page.waitForURL(/principals\//);
  await page.getByText("Can run transactions with transactional id t-security-tx").waitFor();
  assert.deepEqual((await mine(cluster)).map((a) => [a.resource_type, a.operation, a.pattern, a.name]).sort().map(String), ["2,3,4,t-security-orders.", "2,4,4,t-security-orders.", "3,3,3,t-security-workers", "5,4,3,t-security-tx"]);

  step("give access: when the broker refuses some, the page says which were made");
  await page.goto(`${c}/security/give-access?user=User:t-security-app`);
  await page.getByLabel("Which topics, line 1").selectOption("all");
  await page.getByLabel("group name, line 1").fill("t-security-other");
  // Only the answer is made up: no broker refuses a preset's rules one by one on request.
  await page.route("**/acls", (r) => (r.request().method() === "POST" ? r.fulfill({ json: { results: [{ ok: true }, { error: "made-up reason" }], done: 1 } }) : r.continue()));
  await button("Create 2 rules").click();
  await page.getByText("1 rule of 2 was created. Not created:").waitFor();
  await page.getByText("User:t-security-app allow read on group t-security-other: made-up reason").waitFor();
  await page.unroute("**/acls");
  await page.goto(`${c}/security/principals/User:t-security-app`);

  step("the principal page: a deny wins, single rule form, remove a rule");
  await button("Add a single rule").click();
  await page.getByLabel("Permission").selectOption("2");
  await page.getByLabel("Operation").selectOption({ label: "write" });
  await page.getByLabel("Name (* for all)").fill("t-security-orders.audit");
  await button("Create ACL").click();
  await page.getByText("but not write to topic t-security-orders.audit").waitFor();
  await page.getByText("Cannot write to topic t-security-orders.audit").waitFor();
  await api(cluster, "/acls", "POST", rule("User:t-security-app", "read", "t-security-workers", { resource_type: "group", permission: "deny", pattern: "literal" }));
  await settles(cluster, 6);
  await page.reload();
  await page.getByText("An allow rule to consume with consumer group t-security-workers has no effect: a deny rule wins.").waitFor();
  await page.getByText("may not use any consumer group").waitFor();
  await shot("principal");
  await row("deny").filter({ hasText: "t-security-workers" }).getByRole("button", { name: "delete" }).click();
  await page.getByText("access that was blocked can open again").waitFor();
  await button("Delete ACL").click();
  await page.getByText("Can consume with consumer group t-security-workers").waitFor();

  step("names without a SCRAM user show up, and rules for everyone count for each user");
  await api(cluster, "/acls", "POST", { rules: [rule("User:CN=t-security-cert,O=Acme/x", "read", "t-security-a."), rule("User:t-security-gone", "delete", "t-security-a.", { permission: "deny" })] });
  await settles(cluster, 7);
  await page.goto(`${c}/security?q=t-security-`);
  const cells = (name) => row(name).locator("td").allInnerTexts();
  await row("t-security-cert").waitFor();
  assert.deepEqual((await cells("t-security-app")).slice(1, 4), ["SCRAM-SHA-256", "4", "1"]);
  assert.deepEqual((await cells("t-security-cert")).slice(1, 4), ["no SCRAM user", "1", "0"]);
  assert.deepEqual((await cells("t-security-gone")).slice(1, 4), ["no SCRAM user", "0", "1"]);
  await shot("users");
  await page.getByRole("link", { name: "t-security-cert" }).click();
  await page.getByText("No SCRAM user has this name.").waitFor();
  await page.reload(); // the slash in the name survives
  await page.getByText("Can read topics starting with t-security-a.").waitFor();

  step("several rules at once, after a list of exactly what goes");
  await page.goto(`${c}/security?tab=acls&q=t-security-`);
  await page.getByLabel(/^Select User:CN=t-security-cert/).check();
  await page.getByLabel(/^Select User:t-security-gone/).check();
  await button("Delete 2 selected").click();
  assert.deepEqual(await page.getByRole("dialog").getByRole("listitem").allInnerTexts(), ["User:CN=t-security-cert,O=Acme/x allow read on topic t-security-a. (prefix)", "User:t-security-gone deny delete on topic t-security-a. (prefix)"]);
  await shot("delete-rules");
  await button("Delete 2 ACLs").click();
  await row("t-security-gone").waitFor({ state: "detached" });
  await settles(cluster, 5);
  await shot("acls");

  step("delete a user: keep the rules, then delete them with the user");
  const del = async () => {
    await page.goto(`${c}/security/principals/User:t-security-app`);
    await button("Delete user").click();
    return page.getByRole("dialog");
  };
  let d = await del();
  await d.getByLabel(/Also delete the 5 access rules/).uncheck();
  await d.getByText("apply again to anyone who later gets the name").waitFor();
  await shot("delete-user");
  await d.getByRole("button", { name: "Delete user" }).click();
  await page.waitForURL(/\/security$/);
  await settles(cluster, 5);
  await api(cluster, "/users", "POST", { name: "t-security-app", mechanism: "SCRAM-SHA-256", password: "t-security-secret" });
  await page.waitForTimeout(1000);
  d = await del();
  await d.getByRole("button", { name: "Delete user" }).click();
  await page.waitForURL(/\/security$/);
  await settles(cluster, 0);

  step("quotas: set, wrong input, change, remove");
  await page.goto(`${c}/security?tab=quotas`);
  await button("New quota").click();
  d = page.getByRole("dialog");
  await d.getByLabel("a user with a client id").check();
  await d.getByLabel("User", { exact: true }).fill("t-security-app");
  await d.getByLabel("Default for all client ids").check();
  await button("Set quota").click();
  await d.getByText("Set at least one limit.").waitFor();
  await d.getByLabel("Producing", { exact: true }).fill("0");
  await button("Set quota").click();
  await d.getByText("enter a number above 0").waitFor();
  await d.getByLabel("Producing", { exact: true }).fill("1.1");
  await d.getByLabel("Consuming", { exact: true }).fill("500");
  await d.getByLabel("Consuming unit").selectOption("KB/s");
  await shot("quota-form");
  await button("Set quota").click();
  const q = row("t-security-app");
  await q.getByText("1.1 MB/s").waitFor();
  await q.getByText("500 KB/s").waitFor();
  await q.getByText("any client id (default)").waitFor();
  await shot("quotas");
  await q.getByRole("button", { name: "change" }).click();
  assert.equal(await page.getByLabel("Producing", { exact: true }).inputValue(), "1100");
  await page.getByLabel("Producing", { exact: true }).fill("");
  await page.getByLabel("Consuming", { exact: true }).fill("750");
  await button("Save").click();
  await q.getByText("750 KB/s").waitFor();
  const now = (await api(cluster, "/quotas")).body.quotas.find((x) => x.entity.some((e) => e.name === "t-security-app"));
  assert.deepEqual(now.values, { consumer_byte_rate: 750000 });
  await q.getByRole("button", { name: "remove" }).click();
  await button("Remove quota").click();
  await q.waitFor({ state: "detached" });
  const wrong = await api(cluster, "/quotas", "POST", { entity: [{ type: "user", name: "t-security-app" }], set: { no_such_quota: 5 } });
  assert.equal(wrong.status, 400);
  assert.match(wrong.body.error, /nothing changed/);

  step("made-up answers: 620 rules, 249-character names, nothing at all, errors");
  const big = "t-security-" + "n".repeat(238);
  const made = (i, x = {}) => ({ resource_type: 2, name: `topic-${i}`, pattern: 3, principal: `User:made-${i}`, host: "*", operation: 3, permission: i % 10 ? 3 : 2, ...x });
  const pretend = (path, json, status = 200) => page.route((u) => u.pathname === `/api/clusters/${cluster}${path}`, (r) => r.fulfill({ json, status }));
  const real = () => page.unrouteAll();
  const fits = async (what) => {
    for (const [width, height] of [[1000, 800], [1440, 900]]) {
      await page.setViewportSize({ width, height });
      assert.equal(await page.evaluate(() => Math.max(...["main", "html"].map((s) => { const e = document.querySelector(s); return e.scrollWidth - e.clientWidth; }))), 0, `${what} scrolls sideways at ${width}`);
    }
  };
  const acls = [...Array.from({ length: 618 }, (_, i) => made(i)), made(1, { principal: `User:${big}`, name: big }), made(1, { principal: `User:${big}`, name: big, operation: 4, permission: 2 })];
  await pretend("/acls", { authorizer: true, acl_error: null, acl_total: 620, acls, me: null });
  await pretend("/users", { users: [{ name: big, mechanisms: [{ mechanism: "SCRAM-SHA-512", iterations: 4096 }] }], user_error: null });
  await page.goto(`${c}/security?tab=acls`);
  await page.getByText("1 to 50 of 620").waitFor();
  assert.equal(await page.locator("tbody tr").count(), 50);
  await page.getByLabel("Select all rules shown").check();
  await button("Delete 50 selected").click(); // only what is on screen
  await page.getByRole("dialog").getByText(/^\d+ of them are deny rules: without them, access that was blocked can open again/).waitFor();
  assert.equal(await page.getByRole("dialog").getByRole("listitem").count(), 50);
  assert(await button("Delete 50 ACLs").isVisible(), "the buttons stay in view");
  await page.keyboard.press("Escape");
  await page.getByLabel("Filter ACLs").fill(big);
  await page.getByText("2 of 620 rules").waitFor();
  await fits("the rules");
  await page.goto(`${c}/security`);
  await page.getByText("1 to 50 of 619").waitFor();
  await page.getByLabel("Filter users").fill(big);
  await page.getByRole("link", { name: big }).waitFor();
  await fits("the users");
  await page.getByRole("link", { name: big }).click();
  const says = page.getByRole("listitem");
  await says.filter({ hasText: `Can read topic ${big}` }).waitFor();
  await says.filter({ hasText: `Cannot write to topic ${big}` }).waitFor();
  const looks = (l) => l.evaluate((e) => [getComputedStyle(e).color, e.querySelector("svg path").getAttribute("d")]);
  const [yes, no] = [await looks(says.first()), await looks(says.nth(1))];
  assert(yes[0] !== no[0] && yes[1] !== no[1], "allowed and denied differ by colour and by sign");
  await fits("the user");
  await page.goto(`${c}/security/give-access?user=User:${big}`);
  await page.getByLabel("topic name, line 1", { exact: true }).fill("x".repeat(249));
  await button("Create 1 rule").waitFor();
  await page.getByLabel("From address").scrollIntoViewIfNeeded();
  for (const [width, height] of [[1000, 800], [1440, 900]]) {
    await page.setViewportSize({ width, height });
    await page.evaluate(() => document.querySelector("main").scrollTo(0, 1e6));
    const box = await button("Create 1 rule").boundingBox();
    assert(box.y > 0 && box.y + box.height < height, `the preview stays in view at ${width}`);
  }
  await fits("give access");
  await real();
  await pretend("/acls", { authorizer: true, acl_error: null, acl_total: 0, acls: [], me: null });
  await pretend("/users", { users: [], user_error: null });
  await page.goto(`${c}/security`);
  await page.getByText("No users and no access rules yet").waitFor();
  await page.getByRole("tab", { name: "acls" }).click();
  await page.getByText("No ACLs yet").waitFor();
  await real();
  await pretend("/acls", { authorizer: false, acl_error: null, acl_total: 0, acls: [], me: null });
  await page.goto(`${c}/security?tab=acls`);
  await page.getByText("This cluster has no authorizer, so ACLs are not enforced and everyone may do everything").waitFor();
  await page.goto(`${c}/security/principals/User:x`);
  await page.getByText("This cluster has no authorizer").waitFor();
  assert.equal(await page.getByText(/^What x can do/).count(), 0, "no promise where nothing is enforced");
  await real();
  await refused(async () => {
    await pretend("/acls", { error: "made-up refusal" }, 403);
    await pretend("/users", { error: "made-up refusal" }, 403);
    for (const p of ["", "?tab=acls", "/principals/User:x"]) {
      await page.goto(`${c}/security${p}`);
      await page.getByText("made-up refusal").first().waitFor();
    }
  });
  await real();
  // Some of several rules cannot be deleted: say which, and keep the dialog.
  await pretend("/acls", { authorizer: true, acl_error: null, acl_total: 2, acls: [made(1), made(2)], me: null });
  await pretend("/acls/delete", { results: [{ ok: true }, { error: "made-up reason" }], done: 1 });
  await page.goto(`${c}/security?tab=acls`);
  await page.getByLabel("Select all rules shown").check();
  await button("Delete 2 selected").click();
  await button("Delete 2 ACLs").click();
  await page.getByRole("dialog").getByText("1 deleted, 1 not. User:made-2 allow read on topic topic-2: made-up reason").waitFor();
  await real();

  step("warned before locking oneself out, and before the first rule");
  const own = (operation) => ({ ...made(1), principal: "User:me", resource_type: 4, name: "kafka-cluster", operation });
  await pretend("/acls", { authorizer: true, acl_error: null, acl_total: 2, acls: [own(7), own(8)], me: "User:me" });
  await page.goto(`${c}/security?tab=acls`);
  await row("alter").getByRole("button", { name: "delete" }).click();
  await page.getByText("You are signed in to the cluster as me, and this change is about you too.").waitFor();
  await page.getByText("You could not undo this from the console.").waitFor();
  await page.keyboard.press("Escape");
  await real();
  const about = (await api(cluster, "/overview")).body;
  await pretend("/overview", { ...about, kind: "kafka" }); // Redpanda has no such setting
  await pretend("/acls", { authorizer: true, acl_error: null, acl_total: 0, acls: [], me: null });
  await page.goto(`${c}/security/give-access?user=User:me`);
  await page.getByLabel("topic name, line 1", { exact: true }).fill("orders");
  await page.getByText("This is the first rule on this cluster.").waitFor();
  await page.getByText("everyone without a rule loses access there once this one exists").waitFor();
  await real();

  if (READONLY) {
    step("a read-only console shows everything and changes nothing");
    await page.goto(`${base}/c/${READONLY}/security?tab=acls`);
    await page.getByRole("checkbox").first().waitFor();
    for (const b of ["New ACL", "Give access"]) assert(await button(b).isDisabled(), b);
    assert(await page.getByRole("checkbox").first().isDisabled());
    await page.goto(`${base}/c/${READONLY}/security/give-access?user=User:t-security-app`);
    await page.getByText("nothing can be created here").waitFor();
    await page.getByLabel("topic name, line 1", { exact: true }).fill("x");
    assert(await button("Create 1 rule").isDisabled());
    for (const [path, body] of [["/acls", { rules: [rule(u, "read", "x.")] }], ["/acls/delete", rule(u, "read", "x.")], ["/quotas", { entity: [{ type: "user", name: "t-security-app" }], set: { producer_byte_rate: 1 } }]]) {
      const r = await api(READONLY, path, "POST", body);
      assert.equal(r.status, 403, path);
      assert.match(r.body.error, /read-only/);
    }
    await settles(cluster, 0);
  }

  if (OPEN) {
    step("a cluster without an authorizer says so");
    await clean(OPEN);
    await page.goto(`${base}/c/${OPEN}/security`);
    await page.getByText("ACLs are not enforced").waitFor();
    await page.getByText("No users and no access rules yet").waitFor();
    await page.getByRole("tab", { name: "quotas" }).click();
    await page.getByText("No client quotas:").waitFor();
    await shot("no-authorizer");
  }

  if (SECURE) await secure(...SECURE.split(" "));
} finally {
  await clean(cluster).catch((e) => console.log(`cleaning up failed: ${e.message}`));
}
assert.deepEqual(errors, [], "browser errors");
await browser.close();
console.log("ok");

async function secure(id, admin, password, bootstrap) {
  const s = `${base}/c/${id}/security`;
  const login = async (user, pass) => {
    await page.request.post(`${base}/api/clusters/${id}/logout`, { data: {} });
    assert.equal((await api(id, "/login", "POST", { username: user, password: pass })).status, 200);
  };
  await login(admin, password);
  await clean(id);
  const topics = ["t-security-in", "t-security-out", "other-t-security"];
  const image = process.env.CLIENT ?? "apache/kafka:4.3.1";
  const pass = "t-security-secret";
  /** A tool of the Kafka distribution, logged in as `user`. */
  const kafka = (user, tool, args, input = "") => {
    const conf = `security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-256\nsasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="${user}" password="${pass}";\ndefault.api.timeout.ms=8000\nrequest.timeout.ms=6000\n`;
    const r = spawnSync("docker", ["run", "--rm", "-i", "--network", "host", "-e", "CONF", "--entrypoint", "bash", image, "-c", `printf '%s' "$CONF" > /tmp/c; exec /opt/kafka/bin/${tool}.sh --bootstrap-server ${bootstrap} "$@"`, "x", ...args], { input, encoding: "utf8", timeout: 60_000, env: { ...process.env, CONF: conf } });
    return r.stdout + r.stderr;
  };
  /** True: it worked. False: the broker refused it by ACL. Anything else is a broken test. */
  const verdict = (out, worked) => {
    if (/AuthorizationException|not authorized|Authorization failed/i.test(out)) return false;
    assert(worked.test(out) && !/ERROR|Exception/.test(out), `neither done nor refused:\n${out}`);
    return true;
  };
  const conf = ["--command-config", "/tmp/c"];
  const produce = (user, topic) => verdict(kafka(user, "kafka-console-producer", ["--topic", topic, ...conf], "hello\n"), /^/);
  const consume = (user, topic, group) => verdict(kafka(user, "kafka-console-consumer", ["--topic", topic, "--group", group, "--from-beginning", "--max-messages", "1", "--timeout-ms", "9000", ...conf]), /^hello$/m);
  const admins = (user, args) => verdict(kafka(user, "kafka-topics", [...args, ...conf]), /^/);
  const transact = (user, tx) => verdict(kafka(user, "kafka-producer-perf-test", ["--topic", "t-security-out", "--num-records", "1", "--record-size", "5", "--throughput", "-1", "--transactional-id", tx, "--transaction-duration-ms", "10", ...conf]), /1 records sent/);
  try {
    for (const t of topics) await api(id, "/topics", "POST", { name: t, partitions: 1, replication: 1 });
    const users = ["none", "read", "write", "full"].map((x) => `t-security-${x}`);
    for (const name of users) assert.equal((await api(id, "/users", "POST", { name, mechanism: "SCRAM-SHA-256", password: pass })).status, 200);
    const give = async (user, choice, how, topic, group, tx) => {
      await page.goto(`${s}/give-access?user=User:${user}`);
      await page.getByRole("radio", { name: choice }).check();
      await page.getByLabel("Which topics, line 1").selectOption(how);
      await page.getByLabel("topic name, line 1", { exact: true }).fill(topic);
      if (group) await page.getByLabel("group name, line 1").fill(group);
      if (tx) await page.getByLabel("transactional id name, line 1").fill(tx);
      await button(/^Create \d+ rules?$/, false).click();
      await page.waitForURL(/principals\//);
    };

    step("secure: the first rule on a cluster warns about everyone else");
    if (!(await api(id, "/acls")).body.acls.length) {
      await page.goto(`${s}/give-access?user=User:t-security-read`);
      await page.getByLabel("topic name, line 1", { exact: true }).fill("t-security-in");
      await page.getByText("This is the first rule on this cluster.").waitFor();
      await shot("first-rule");
    }

    step("secure: without rules, nothing works");
    assert(!produce("t-security-none", "t-security-in"));

    step("secure: write means write (idempotent producer, no cluster rule) and nothing else");
    await give("t-security-write", "Write to topics", "prefix", "t-security-", null, "t-security-tx");
    assert(produce("t-security-write", "t-security-in"));
    assert(produce("t-security-write", "t-security-out"));
    assert(transact("t-security-write", "t-security-tx"));
    assert(!transact("t-security-write", "another-tx"));
    assert(!produce("t-security-write", "other-t-security"));
    assert(!consume("t-security-write", "t-security-in", "t-security-g"));
    assert(!admins("t-security-write", ["--delete", "--topic", "t-security-out"]));

    step("secure: read means this topic with this group");
    await give("t-security-read", "Read from topics", "named", "t-security-in", "t-security-g");
    assert(consume("t-security-read", "t-security-in", "t-security-g"));
    assert(!consume("t-security-read", "t-security-in", "another-group"));
    assert(!consume("t-security-read", "t-security-out", "t-security-g"));
    assert(!produce("t-security-read", "t-security-in"));

    step("secure: full control reaches these topics and stops there");
    await give("t-security-full", "Full control", "prefix", "t-security-", "t-security-g2");
    assert(produce("t-security-full", "t-security-in"));
    assert(consume("t-security-full", "t-security-in", "t-security-g2"));
    assert(admins("t-security-full", ["--create", "--topic", "t-security-new"]));
    assert(admins("t-security-full", ["--delete", "--topic", "t-security-new"]));
    assert(!admins("t-security-full", ["--create", "--topic", "elsewhere"]));
    assert(!produce("t-security-full", "other-t-security"));
    assert.notEqual((await api(id, "/topics/other-t-security")).status, 404);

    step("secure: a deny beats full control, as the page says");
    await api(id, "/acls", "POST", rule("User:*", "write", "t-security-in", { permission: "deny", pattern: "literal" }));
    await page.goto(`${s}/principals/User:t-security-full`);
    await page.getByText("but not write to topic t-security-in").waitFor();
    assert(!produce("t-security-full", "t-security-in"));
    assert(produce("t-security-full", "t-security-out"));
    await page.goto(`${s}?q=t-security-`);
    await page.getByText("1 rule for everyone (User:*) is counted for each user.").waitFor();
    assert.deepEqual((await row("t-security-none").locator("td").allInnerTexts()).slice(1, 5), ["SCRAM-SHA-256", "0", "1", "1"]);
    await shot("everyone");

    step("secure: warned before losing one's own access");
    const op = "t-security-op";
    await api(id, "/users", "POST", { name: op, mechanism: "SCRAM-SHA-256", password: pass });
    await api(id, "/acls", "POST", { rules: ["alter", "describe"].map((o) => rule(`User:${op}`, o, "", { resource_type: "cluster", pattern: "literal" })) });
    await login(op, pass);
    await page.goto(`${s}?tab=acls&q=${op}`);
    await row("alter").getByRole("button", { name: "delete" }).click();
    await page.getByText("You could not undo this from the console.").waitFor();
    await shot("lockout");
    await button("Cancel").click();
    await button("New ACL").click();
    await page.getByLabel("Principal").fill("User:*");
    await page.getByLabel("Permission").selectOption("2");
    await page.getByLabel("Resource type").selectOption("4");
    await page.getByLabel("Operation").selectOption({ label: "alter" });
    await page.getByText("You could not undo this from the console.").waitFor();
    await page.keyboard.press("Escape");

    step("secure: a user the broker refuses gets told, not a blank page");
    await login("t-security-read", pass);
    await refused(async () => {
      await page.goto(s);
      await page.getByText(/The SCRAM users cannot be listed.*CLUSTER_AUTHORIZATION_FAILED/).waitFor();
      await page.getByRole("tab", { name: "quotas" }).click();
      await page.getByText("CLUSTER_AUTHORIZATION_FAILED").first().waitFor();
      const r = await api(id, "/acls", "POST", { rules: [rule("User:x", "read", "x."), rule("User:x", "write", "x.")] });
      assert.equal(r.status, 403);
    });
  } finally {
    await login(admin, password);
    const every = (await api(id, "/acls")).body.acls.filter((a) => a.principal === "User:*" && a.name.startsWith("t-security-"));
    if (every.length) await api(id, "/acls/delete", "POST", { rules: every });
    await clean(id);
    for (const t of topics) await api(id, `/topics/${t}`, "DELETE");
  }
}
