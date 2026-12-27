// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// End-to-end check of "Move partitions" on a cluster of three or more brokers, in system Chrome.
// It really moves data, using topics it creates (t-moves.e2e-*) and deletes.
// Usage: node e2e-moves.mjs [base URL] [cluster id]   (the console must run with --allow-writes)
//   READONLY="base cluster"  a console of the same cluster without --allow-writes
//   SINGLE="base cluster"    a console of a cluster with one broker
//   MB=60                    how much data to move; SHOTS=dir writes screenshots there
//   Redpanda copies 60 MB before the page can show it: slow it down first, with
//   rpk cluster config set raft_learner_recovery_rate 10485760

import { chromium } from "playwright";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";

const base = process.argv[2] ?? "http://127.0.0.1:29083";
const cluster = process.argv[3] ?? "lab";
const MB = Number(process.env.MB ?? 60);
const shots = process.env.SHOTS;
const step = (s) => console.log(`- ${s}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function call(path, method = "GET", body, at = `${base}/api/clusters/${cluster}`) {
  const r = await fetch(at + path, { method, headers: body ? { "content-type": "application/json" } : {}, body: body && JSON.stringify(body) });
  return { status: r.status, v: await r.json() };
}
async function good(...a) {
  const r = await call(...a);
  assert.equal(r.status, 200, `${a[1] ?? "GET"} ${a[0]}: ${JSON.stringify(r.v)}`);
  return r.v;
}
const placed = async (t) => (await good(`/topics/${t}`)).partition_list.map((p) => [...p.replicas].sort((a, b) => a - b));
async function until(what, f, ms = 90000) {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(400)) if (await f()) return;
  assert.fail(`timed out: ${what}`);
}

const { kind, brokers: count } = await good("/overview");
const redpanda = kind === "redpanda";
assert.ok(count >= 3, "needs three brokers");
const ids = (await good("/brokers")).brokers.map((b) => b.id).sort((a, b) => a - b);
const DATA = "t-moves.e2e-data", SMALL = "t-moves.e2e-small";
for (const t of [DATA, SMALL]) await call(`/topics/${t}`, "DELETE", {});

const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
const errors = [];
const watch = (p) => {
  p.on("pageerror", (e) => errors.push(e.message));
  // Refused requests are part of the test; Chrome logs them.
  p.on("console", (m) => m.type() === "error" && !/status of (400|403|409)/.test(m.text()) && errors.push(m.text()));
};
watch(page);
const shot = async (name) => {
  if (!shots) return;
  for (const [w, h] of [[1440, 900], [1024, 768]]) {
    await page.setViewportSize({ width: w, height: h });
    await page.screenshot({ path: `${shots}/moves-${kind}-${name}-${w}.png` });
  }
  await page.setViewportSize({ width: 1440, height: 900 });
};
const btn = (name) => page.getByRole("button", { name, exact: true });
const url = `${base}/c/${cluster}/moves`;
const open = (q = "") => page.goto(url + q);
const review = async () => {
  await btn("Review plan").click();
  await page.getByRole("heading", { name: /^Review: / }).waitFor();
};

try {
  step(`${MB} MB in ${DATA}, and an empty ${SMALL}`);
  await good("/topics", "POST", { name: DATA, partitions: 1, replication_factor: 1, configs: {} });
  await good("/topics", "POST", { name: SMALL, partitions: 6, replication_factor: 1, configs: {} });
  const filler = randomBytes(450_000).toString("hex");
  for (let i = 0; i < MB; i++) await good(`/topics/${DATA}/produce`, "POST", { key: `k${i}`, value: `${i}:${filler}`, partition: 0 });
  await until("the data is counted", async () => (await good(`/topics/${DATA}`)).messages === MB);

  step("opens with g p, shows every broker, nothing moving, internal topics off");
  await page.goto(`${base}/c/${cluster}`);
  await page.getByRole("link", { name: /^Move partitions/ }).waitFor();
  await page.keyboard.press("g");
  await page.keyboard.press("p");
  await page.waitForURL(/\/moves$/);
  await page.getByText("Nothing is moving.", { exact: true }).waitFor();
  await page.getByRole("cell", { name: /^Broker / }).first().waitFor();
  assert.equal(await page.locator("section").first().locator("tbody tr").count(), ids.length);
  await page.getByRole("checkbox", { name: `Choose ${DATA}`, exact: true }).waitFor();
  assert.equal(await page.getByRole("checkbox", { name: /^Choose __/ }).count(), 0);
  assert.ok(await btn("Review plan").isDisabled());
  await page.getByText("Choose topics or partitions.").waitFor();

  step("filter, choose all shown, one partition, and the link keeps the choice");
  await page.keyboard.press("/");
  await page.keyboard.type("t-moves.e2e");
  await page.getByLabel("Choose all topics shown").check();
  await page.getByText("2 whole topics chosen.").waitFor();
  await page.getByLabel("Choose all topics shown").uncheck();
  await btn(`Partitions of ${SMALL}`).click();
  await page.getByLabel(`Choose ${SMALL} partition 4`).check();
  await page.getByText("1 single partition chosen.").waitFor();
  await page.reload();
  await page.getByText("1 single partition chosen.").waitFor();
  assert.equal(await page.getByLabel("Filter topics by name").inputValue(), "t-moves.e2e");
  await shot("plan");

  step("impossible requests are explained");
  await open(`?mode=copies&sel=${SMALL}`);
  await page.getByText("Say how many copies.").waitFor();
  await page.getByLabel("Copies of each partition").fill("99");
  await btn("Review plan").click();
  await page.getByText("99 copies need 99 brokers").waitFor();
  if (redpanda) {
    await page.getByLabel("Copies of each partition").fill("2");
    await btn("Review plan").click();
    await page.getByText("only accepts an odd number of copies").waitFor();
  }
  await open(`?mode=only&brokers=77&sel=${SMALL}`);
  await btn("Review plan").click();
  await page.getByText("There is no broker 77 in this cluster.").waitFor();
  await open(`?sel=no-such-topic`);
  await btn("Review plan").click();
  await page.getByText("There is no topic no-such-topic.").waitFor();

  const [[home]] = await placed(DATA);
  const away = ids.find((b) => b !== home);
  const slow = async () => redpanda || (await page.getByLabel("Speed limit per broker, MB/s").fill(String(Math.max(1, Math.round(MB / 12)))));

  step(`review a move from broker ${home} to ${away}, start it, cancel it half way`);
  await open(`?mode=only&sel=${DATA}`);
  await page.getByText("Tick at least one broker.").waitFor();
  await page.getByRole("group", { name: "Brokers to use" }).getByRole("checkbox").nth(ids.indexOf(away)).check();
  await review();
  await page.getByText(/^\d.* to copy$/).waitFor();
  assert.deepEqual(await page.getByLabel("Partitions in this plan").locator("tbody td").allInnerTexts().then((x) => x.slice(0, 3)), [`${DATA}\npartition 0`, String(home), String(away)]);
  assert.equal((await good("/moves")).moving.length, 0, "a review moves nothing");
  const go = await btn("Start moving").boundingBox();
  assert.ok(go.y > 0 && go.y + go.height < 900, "the start button is in view during the review");
  await slow();
  await shot("review");
  await btn("Start moving").click();
  await page.getByText("Started: 1 partition.").waitFor();
  await btn(`Cancel ${DATA}-0`).waitFor();
  if (!redpanda) {
    await page.getByText(/This console removes it when the moves finish/).waitFor();
    await page.getByText(/^\d+ s$/).waitFor({ timeout: 20000 });
  }
  await shot("moving");
  await btn(`Cancel ${DATA}-0`).click();
  await page.getByText("Nothing is moving any more.").waitFor();
  assert.deepEqual(await placed(DATA), [[home]], "cancelled: still where it was");

  step("cancel all asks first");
  await open(`?mode=only&brokers=${away}&sel=${DATA}`);
  await review();
  if (!redpanda) await until("the limit of the cancelled move is gone", async () => !(await good("/moves/limit")).set.length);
  if (!redpanda) await page.reload().then(review);
  await slow();
  await btn("Start moving").click();
  await btn("Cancel all").click();
  await page.getByRole("dialog").getByText("No messages are lost").waitFor();
  await page.getByRole("dialog").getByRole("button", { name: "Cancel 1 move" }).click();
  await page.getByText("Nothing is moving any more.").waitFor();
  assert.deepEqual(await placed(DATA), [[home]]);
  if (!redpanda) await until("the limit is gone again", async () => !(await good("/moves/limit")).set.length);

  step("the same move, to the end: replicas and messages are right");
  await open(`?mode=only&brokers=${away}&sel=${DATA}`);
  await review();
  await btn("Start moving").click();
  await until("the move ends", async () => !(await good("/moves")).moving.length);
  await until("the new broker holds it", async () => (await placed(DATA))[0].join() === String(away));
  const last = await good(`/topics/${DATA}/messages?from=offset&at=${MB - 1}&partition=0&limit=1&value_bytes=64`);
  assert.equal(last.records[0].key.text, `k${MB - 1}`);
  assert.equal((await good(`/topics/${DATA}`)).messages, MB);

  step("a plan that is out of date is refused, and can be made again");
  const p0 = (await placed(SMALL))[0][0];
  const [x, y] = ids.filter((b) => b !== p0);
  await open(`?mode=only&brokers=${x}&sel=${SMALL}:0`);
  await review();
  await good(`/topics/${SMALL}/reassign`, "POST", { partition: 0, replicas: [y] });
  await until("the other move ends", async () => (await placed(SMALL))[0][0] === y && !(await good("/moves")).moving.length);
  await btn("Start moving").click();
  await page.getByText(`${SMALL}-0 changed brokers since this plan was made. Nothing was moved`).waitFor();
  await btn("Plan again").click();
  await page.getByRole("cell", { name: String(y), exact: true }).last().waitFor();
  assert.equal((await placed(SMALL))[0][0], y);

  step("three copies of every partition, then there is nothing more to do");
  await open(`?mode=copies&copies=3&sel=${SMALL}`);
  await review();
  await btn("Start moving").click();
  await page.getByText("Started: 6 partitions.").waitFor();
  await until("three copies", async () => (await placed(SMALL)).every((r) => r.length === 3));
  await until("moves end", async () => !(await good("/moves")).moving.length);
  await open(`?mode=copies&copies=3&sel=${SMALL}`);
  await btn("Review plan").click();
  await page.getByText("Nothing to move: these partitions are already where this would put them.").waitFor();

  step("made-up answers: a plan and moves of 700 partitions, a full disk, a refusal, a lost broker");
  const long = "n".repeat(249);
  const pretend = (path, json) => page.route((u) => u.pathname === `/api/clusters/${cluster}/moves${path}`, (r) => r.fulfill({ json }));
  const fits = async () => {
    for (const [width, height] of [[1000, 800], [1440, 900]]) {
      await page.setViewportSize({ width, height });
      assert.equal(await page.evaluate(() => { const e = document.querySelector("main"); return e.scrollWidth - e.clientWidth; }), 0, `scrolls sideways at ${width}`);
    }
  };
  const many = Array.from({ length: 700 }, (_, partition) => ({ topic: long, partition, from: [ids[0]], to: [ids[1]], copy: 1e6 }));
  await pretend("/plan", { moves: many, copies: null, copying: 700, copy: 7e8, under_replicated: Array.from({ length: 7 }, (_, i) => `t-${i}`), brokers: ids.map((id, i) => ({ id, rack: null, replicas: [10, i === 1 ? 710 : 10], leaders: null, incoming: i === 1 ? 6e8 : 0 })) });
  // Redpanda reports no free disk and limits the speed itself.
  const real = await good("/brokers");
  await page.route((u) => u.pathname === `/api/clusters/${cluster}/brokers`, (r) => r.fulfill({ json: { ...real, brokers: real.brokers.map((b) => ({ ...b, disk_total: 1e12, disk_usable: 5e8 })) } }));
  await pretend("/limit", { supported: true, set: [], ours: false });
  await pretend("/apply", { started: 699, failed: 1, results: [{ topic: long, partition: 3, error: "made-up reason" }] });
  await open(`?sel=${SMALL}`);
  await review();
  await page.getByText("Review: 700 partitions of 1 topic will change").waitFor();
  await page.getByText("1 to 50 of 700").waitFor();
  await page.getByText("A copy is missing or behind. If you can, wait until it has caught up.").waitFor();
  await page.getByText("t-4 and 2 more").waitFor();
  await page.getByText("It would run full.").waitFor();
  await page.getByText("Keep it above what producers write, or the moves never finish.").waitFor();
  await fits();
  await shot("review-many");
  await btn("Start moving").click();
  await page.getByText("The cluster refused 1 partition:").waitFor();
  await page.getByText("made-up reason").waitFor();
  await page.unrouteAll();
  await pretend("", { moving: many.map((m) => ({ ...m, adding: [], total: 1e6, copied: 25e4 })), gone: [{ id: 99, replicas: 4 }] });
  await page.reload();
  await page.getByText("700 partitions moving now").waitFor();
  assert.equal(await page.locator("section").first().getByRole("heading").innerText(), "Moves in progress", "what moves comes first");
  assert.equal(await page.getByRole("progressbar", { name: "Copied" }).getAttribute("aria-valuenow"), "25");
  await page.getByText("175 MB of 700 MB copied").waitFor();
  await page.getByText("1 to 50 of 700").waitFor();
  await page.getByRole("row").filter({ hasText: "Broker 99" }).getByText("not in the cluster now").waitFor();
  await fits();
  await shot("moving-many");
  await page.unrouteAll();
  await pretend("/limit", { supported: true, set: [{ broker: true, name: "1", key: "x", value: "5000000" }], ours: false });
  await page.reload();
  await page.getByText("Speed limit: 5 MB/s per broker. Nothing is moving, so it is probably left over.").waitFor();
  assert.ok(await btn("Remove limit").isEnabled());
  await page.unrouteAll();

  if (process.env.READONLY) {
    step("a read-only console plans but does not move");
    const [b, id] = process.env.READONLY.split(" ");
    await page.goto(`${b}/c/${id}/moves?mode=copies&copies=1&sel=${SMALL}`);
    await review();
    assert.ok(await btn("Start moving").isDisabled());
    const at = `${b}/api/clusters/${id}`;
    const body = { moves: [{ topic: SMALL, partition: 0, from: ids.slice(0, 3), to: [ids[0]] }] };
    for (const p of ["/moves/apply", "/moves/cancel"]) assert.equal((await call(p, "POST", body, at)).status, 403, p);
    assert.equal((await call("/moves/limit/remove", "POST", { set: [] }, at)).status, 403);
  }
  if (process.env.SINGLE) {
    step("one broker: no menu entry, and an explanation");
    const [b, id] = process.env.SINGLE.split(" ");
    await page.goto(`${b}/c/${id}/moves`);
    await page.getByText("This cluster has one broker").waitFor();
    assert.equal(await page.getByRole("link", { name: /^Move partitions/ }).count(), 0);
  }
  assert.deepEqual(errors, []);
  console.log("ok");
} finally {
  if (shots && errors.length) console.log(errors);
  await browser.close();
  for (const t of [DATA, SMALL]) await call(`/topics/${t}`, "DELETE", {});
}
