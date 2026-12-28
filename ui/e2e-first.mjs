// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// A newcomer on an empty cluster: topic, first message, own app. Usage: node e2e-first.mjs [base URL] [cluster id]
// PY="docker run -i --rm --network host IMAGE python -" also runs the Python lines the page gives.
import { chromium } from "playwright";
import assert from "node:assert/strict";
import { execSync } from "node:child_process";

const c = `${process.argv[2] ?? "http://127.0.0.1:49080"}/c/${process.argv[3] ?? "my-cluster"}`, shots = process.env.SHOTS;
const browser = await chromium.launch({ channel: "chrome" });
const page = await (await browser.newContext({ viewport: { width: Number(process.env.WIDTH ?? 1440), height: 900 }, permissions: ["clipboard-read", "clipboard-write"] })).newPage();
page.setDefaultTimeout(15000);
page.on("pageerror", (e) => assert.fail(e.message));
let n = 0, clicks = 0;
const shot = async (name) => { await page.waitForTimeout(500); if (shots) await page.screenshot({ path: `${shots}/first-${page.viewportSize().width}-${++n}-${name}.png` }); };
const click = async (name) => { clicks++; await page.getByRole("button", { name, exact: true }).last().click(); };

await page.goto(c);
await page.getByRole("heading", { name: "Your first message, in 3 steps" }).waitFor();
await shot("empty");
await click("Make a topic");
await page.getByLabel("Name").fill("orders");
await shot("topic");
await click("Create topic");
await page.getByText("send it to orders").waitFor();
await shot("made");
await click("Send a message");
await page.getByRole("dialog").getByLabel("Message", { exact: true }).fill("my first message");
await shot("send");
await page.getByRole("dialog").getByRole("button", { name: /^Send/ }).last().click(); clicks++;
await shot("sent");
if (await page.getByRole("dialog").isVisible()) await page.getByRole("dialog").getByRole("button", { name: /Close|Done/ }).first().click(), clicks++;
await click("Show me how");
await shot("connect");
await page.getByRole("button", { name: /^Python/ }).click();
const code = await page.getByRole("dialog").locator("pre").innerText();
if (process.env.PY) assert.match(execSync(process.env.PY, { input: code, encoding: "utf8" }), /b'(my first message|hello)'/);
await page.keyboard.press("Escape");
if (process.env.PY) { await page.getByRole("heading", { name: "Your first message, in 3 steps" }).waitFor({ state: "detached" }); await page.getByRole("link", { name: "my-app" }).waitFor(); }
await shot("used");
await page.goto(`${c}/messages`);
await page.getByText("my first message").first().waitFor();
await shot("messages");
console.log("first run ok,", clicks, "clicks");
await browser.close();
