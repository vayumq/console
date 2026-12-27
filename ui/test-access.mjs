// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Checks src/access.ts against Kafka's documented ACL rules: node test-access.mjs
import assert from "node:assert/strict";
import { build, covers, explain, firstOn, losses, locksOut, readsWithoutGroup, toPrincipal } from "./src/access.ts";

const T = 2, G = 3, C = 4;
const ops = { all: 2, read: 3, write: 4, create: 5, delete: 6, alter: 7, describe: 8 };
/** "allow read T orders.*" for User:a */
const r = (perm, op, type, name, host = "*", principal = "User:a") => {
  const prefix = name.length > 1 && name.endsWith("*");
  return { principal, host, permission: perm === "deny" ? 2 : 3, operation: ops[op], resource_type: type, name: prefix ? name.slice(0, -1) : name, pattern: prefix ? 4 : 3 };
};
const say = (rules, who = "User:a") => explain(rules, who).flatMap((t) => t.lines.map((l) => l.text.flat().join("")));

const p = (name, pattern = 3) => ({ name, pattern });
assert(covers(p("*"), p("x")) && covers(p("*"), p("x", 4)) && covers(p("a", 4), p("ab")) && covers(p("a", 4), p("ab", 4)));
assert(!covers(p("ab", 4), p("a", 4)) && !covers(p("a", 4), p("*")) && !covers(p("a"), p("a", 4)) && !covers(p("a"), p("ab")));

assert.deepEqual(say([r("allow", "read", T, "orders.*"), r("allow", "describe", T, "orders.*")]), ["Can read topics starting with orders."]);
assert.deepEqual(say([r("allow", "create", T, "orders.v2"), r("allow", "write", T, "orders.v2"), r("deny", "delete", T, "*")]), ["Can write to and create topic orders.v2", "Cannot delete any topic"]);
// A deny that covers the allow kills it, whichever pattern each uses.
for (const deny of ["orders.v2", "ord*", "*"]) assert.match(say([r("allow", "read", T, "orders.v2"), r("deny", "read", T, deny)]).join("|"), /^Cannot read .*\|An allow rule to read topic orders\.v2 has no effect: a deny rule wins\.$/);
// A deny inside the allowed names, or from one address, is an exception.
assert.equal(say([r("allow", "read", T, "orders.*"), r("deny", "read", T, "orders.pay")])[0], "Can read topics starting with orders., but not topic orders.pay");
assert.equal(say([r("allow", "read", T, "o"), r("deny", "read", T, "o", "10.0.0.1")])[0], "Can read topic o, but not from 10.0.0.1");
assert.equal(say([r("allow", "read", T, "o"), r("allow", "write", T, "o"), r("deny", "write", T, "*", "10.0.0.1")])[0], "Can read and write to topic o, but not write to it from 10.0.0.1");
assert.equal(say([r("allow", "read", T, "o", "10.0.0.2"), r("deny", "read", T, "o", "10.0.0.1")])[0], "Can read topic o from 10.0.0.2");
// All, minus a deny.
assert.equal(say([r("allow", "all", T, "x"), r("deny", "delete", T, "*")])[0], "Can do everything with topic x, except delete it");
assert.equal(say([r("allow", "all", T, "x")])[0], "Can do everything with topic x");
assert.equal(say([r("deny", "all", T, "x")])[0], "Cannot do anything with topic x");
assert.equal(say([r("allow", "all", C, "kafka-cluster")])[0], "Can do everything on the cluster itself");
// A deny of read does not deny the describe that another allow gives; a deny of describe does not deny read.
assert.deepEqual(say([r("allow", "write", T, "x"), r("deny", "read", T, "x")]), ["Can write to topic x", "Cannot read topic x"]);
assert.match(say([r("allow", "read", T, "x"), r("deny", "describe", T, "x")]).join("|"), /^Can read topic x\|Cannot see topic x\|Describe is denied on topic x: /);
// Everyone's rules count for users, not for roles.
const every = r("deny", "read", T, "x", "*", "User:*");
assert.deepEqual(say([every]), ["Cannot read topic x"]);
assert.deepEqual(say([every], "RedpandaRole:ops"), []);
assert.deepEqual(say([r("allow", "read", T, "x", "*", "User:b")]), []);

assert(readsWithoutGroup([r("allow", "read", T, "x")], "User:a"));
assert(!readsWithoutGroup([r("allow", "read", T, "x"), r("allow", "read", G, "g")], "User:a"));
assert(readsWithoutGroup([r("allow", "read", T, "x"), r("allow", "read", G, "g"), r("deny", "all", G, "*")], "User:a"));

// Losing access: by a deny wider than what is allowed, by removing the allow, not when another allow is left.
const mine = [r("allow", "alter", C, "kafka-cluster"), r("allow", "read", T, "orders.*")];
assert(locksOut(losses(mine, mine.slice(1), "User:a")));
const l = losses(mine, [...mine, r("deny", "read", T, "*", "*", "User:*")], "User:a");
assert.deepEqual(l.map((x) => [x.place.name, x.ops]), [["orders.", [3]]]);
assert.deepEqual(losses([...mine, r("allow", "read", T, "*")], mine, "User:a").map((x) => x.place.name), ["*"]);
assert.deepEqual(losses([...mine, r("allow", "describe", T, "orders.*")], mine, "User:a"), []);
assert.deepEqual(losses([], [r("deny", "read", T, "x")], "User:a"), []);

assert.equal(firstOn([r("allow", "read", T, "orders.*")], [r("allow", "read", T, "orders.v2"), r("allow", "read", T, "pay"), r("allow", "write", T, "pay"), r("allow", "read", G, "orders.v2")]).length, 2);

// The presets.
const base = { principal: "User:a", topics: [p("o", 4)], groups: [p("g")], txns: [p("t")], host: "*", topicOps: [8], groupOps: [], oldBroker: false };
const made = (choice, x = {}) => build({ ...base, choice, ...x }).map((a) => [a.resource_type, a.operation]);
assert.deepEqual(made("read"), [[2, 3], [3, 3]]);
assert.deepEqual(made("write"), [[2, 4], [5, 4]]);
assert.deepEqual(made("both"), [[2, 3], [2, 4], [3, 3], [5, 4]]);
assert.deepEqual(made("full"), [[2, 2], [3, 2], [5, 4]]);
assert.deepEqual(made("custom"), [[2, 8]]);
assert.deepEqual(made("write", { oldBroker: true }), [[2, 4], [5, 4], [4, 12]]);
assert.deepEqual(made("read", { oldBroker: true, topics: [p("o"), p("o")] }), [[2, 3], [3, 3]]);

assert.equal(toPrincipal(" alice "), "User:alice");
assert.equal(toPrincipal("CN=a:b"), "User:CN=a:b");
assert.equal(toPrincipal("RedpandaRole:x"), "RedpandaRole:x");
console.log("ok");
