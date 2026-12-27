// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// What the cutout remembers: node test-news.mjs
import assert from "node:assert/strict";
import { NONE, clear, fresh, look, own, unseen } from "./src/news.ts";
const stop = (...who) => ({ id: "stopped", n: who.length, who, text: `${who} stopped`, to: "/g", label: "Open" });
const gone = (n) => ({ id: "offline", n, who: [], text: `${n} offline`, to: "/b", label: "Open", bad: true });
const slow = { id: "behind", n: 1, who: ["a"], text: "a behind", to: "/g", label: "Open", soft: true };

let s = look(NONE, [stop("a")], 1);
assert.equal(s.notes.length, 0, "what was there at the start is not news");
s = look(s, [stop("a"), gone(2)], 2);
assert.deepEqual(s.notes.map((x) => [x.text, x.ok]), [["2 offline", false]]);
assert.equal(unseen(s), 1);
s = look(s, [stop("a"), gone(2)], 3);
assert.equal(s.notes.length, 1, "told once");
s = clear(s, [stop("a"), gone(2)], 4);
assert.deepEqual([fresh(s, [stop("a"), gone(2)]).length, s.notes.length, unseen(s)], [0, 0, 0]);
assert.equal(fresh(s, [gone(3)]).length, 1, "more of it comes back");
assert.equal(fresh(s, [stop("a", "b")]).length, 1, "another one comes back");
assert.equal(fresh(s, [stop("b")]).length, 1, "a different one, as many as before");
assert.equal(fresh(s, [gone(1)]).length, 0, "less of it stays cleared");
s = look(s, [stop("a")], 5);
assert.deepEqual(s.notes.map((x) => x.text), ["Solved: 2 offline"]);
assert.equal(fresh(s, [stop("a"), gone(2)]).length, 1, "solved, then broken again");
assert.equal(look(look(NONE, [{ ...stop("a.b"), text: "a.b has stopped. 9 messages are waiting." }], 1), [], 2).notes[0].text, "Solved: a.b has stopped");
s = clear(look(NONE, [gone(5)], 1), [gone(5)], 2);
assert.equal(fresh(look(s, [gone(1)], 3), [gone(4)]).length, 1, "got better, then worse again");
s = clear(look(NONE, [slow], 1), [slow], 2);
assert.deepEqual([fresh(look(s, [], 3), [slow]).length, look(s, [], 3).notes.length], [0, 0], "a trend that comes and goes does not nag");
s = own(NONE, "Topic created", true, 9);
assert.deepEqual([s.notes.length, unseen(s)], [1, 0], "what you did yourself is not unseen");
for (let i = 0; i < 99; i++) s = own(s, "x", true, i);
assert.equal(s.notes.length, 30);
console.log("news ok");
