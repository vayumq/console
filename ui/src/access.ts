// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// What access rules (ACLs) mean, as Kafka's StandardAuthorizer reads them: a deny always wins; an
// allow of read, write, delete or alter also allows describe, and alter configs also allows
// describe configs, but a deny only denies the operation it names (or all). No imports, so
// `node test-access.mjs` can run it.

/** Kafka's enums (ResourceType, PatternType, AclOperation, AclPermissionType). */
export const RES: Record<number, string> = { 2: "topic", 3: "group", 4: "cluster", 5: "transactional id", 6: "delegation token", 7: "user" };
export const PAT: Record<number, string> = { 3: "literal", 4: "prefixed" };
export const OPS: Record<number, string> = { 2: "all", 3: "read", 4: "write", 5: "create", 6: "delete", 7: "alter", 8: "describe", 9: "cluster action", 10: "describe configs", 11: "alter configs", 12: "idempotent write", 13: "create tokens", 14: "describe tokens", 15: "two phase commit" };
export const PERM: Record<number, string> = { 2: "deny", 3: "allow" };
/** The operations each resource has, besides all. */
export const OPS_OF: Record<number, number[]> = { 2: [3, 4, 5, 6, 7, 8, 10, 11], 3: [3, 6, 8, 10, 11], 4: [5, 7, 8, 9, 10, 11, 12], 5: [4, 8, 15], 6: [8], 7: [13, 14] };

const TOPIC = 2, GROUP = 3, CLUSTER = 4, TXN = 5;
const ALL = 2, READ = 3, WRITE = 4, ALTER = 7, DESCRIBE = 8, IDEMPOTENT_WRITE = 12;
const DENY = 2, ALLOW = 3;
const LITERAL = 3, PREFIXED = 4;
export const EVERYONE = "User:*";

export type Acl = { resource_type: number; name: string; pattern: number; principal: string; host: string; operation: number; permission: number };
export type Place = { pattern: number; name: string };

export const aclKey = (a: Acl) => JSON.stringify([a.principal, a.resource_type, a.pattern, a.name, a.host, a.operation, a.permission]);

/** "alice" -> "User:alice"; names that already say what they are stay as they are. */
export const toPrincipal = (s: string) => (/^(User|Group|RedpandaRole):/.test(s.trim()) ? s.trim() : `User:${s.trim()}`);
export const shortName = (p: string) => (p === EVERYONE ? "Everyone" : p.replace(/^User:/, ""));

/** Rules for User:* count for every user, but not for a broker's own roles and groups. */
export const forEveryone = (a: Acl, principal: string) => a.principal === EVERYONE && principal !== EVERYONE && !/^(Group|RedpandaRole):/.test(principal);
export const applies = (a: Acl, principal: string) => a.principal === principal || forEveryone(a, principal);

/** Every name `b` stands for is also in `a`. */
export function covers(a: Place, b: Place): boolean {
  if (a.pattern === LITERAL) return a.name === "*" || (b.pattern === LITERAL && a.name === b.name);
  return !(b.pattern === LITERAL && b.name === "*") && b.name.startsWith(a.name);
}
const overlap = (a: Place, b: Place) => covers(a, b) || covers(b, a);
const hostCovers = (a: string, b: string) => a === "*" || a === b;
// Address ranges are not worked out: a range may overlap anything, and the sentence names it.
const hostOverlap = (a: string, b: string) => hostCovers(a, b) || hostCovers(b, a) || a.includes("/") || b.includes("/");

const implied = (op: number): number[] => ([READ, WRITE, 6, ALTER].includes(op) ? [DESCRIBE] : op === 11 ? [10] : []);
const denies = (a: Acl, op: number) => a.permission === DENY && (a.operation === op || a.operation === ALL);
const allows = (a: Acl, op: number) => a.permission === ALLOW && (a.operation === op || a.operation === ALL || implied(a.operation).includes(op));

// ---------------------------------------------------------------------------
// Sentences

/** Text; a string in brackets is a name (shown in the code font). */
export type Text = (string | [string])[];
export type Line = { kind: "can" | "cannot" | "warn"; text: Text };

const VERBS: Record<number, Record<number, string>> = {
  2: { 3: "read", 4: "write to", 5: "create", 6: "delete", 7: "add partitions to", 8: "see", 10: "see the settings of", 11: "change the settings of" },
  3: { 3: "consume with", 6: "delete", 8: "see", 10: "see the settings of", 11: "change the settings of" },
  4: { 5: "create topics with any name", 7: "change users and access rules", 8: "see brokers, users and access rules", 9: "act as a broker", 10: "see cluster settings and quotas", 11: "change cluster settings and quotas", 12: "write with an idempotent producer" },
  5: { 4: "run transactions with", 8: "see", 15: "use two-phase commit with" },
  6: { 8: "see" },
  7: { 13: "create delegation tokens for", 14: "see delegation tokens of" },
};
const NOUN: Record<number, [string, string]> = { 2: ["topic", "topics"], 3: ["consumer group", "consumer groups"], 5: ["transactional id", "transactional ids"], 6: ["delegation token", "delegation tokens"], 7: ["user", "users"] };

const list = (x: string[], word = "and") => (x.length < 2 ? x.join("") : `${x.slice(0, -1).join(", ")} ${word} ${x[x.length - 1]}`);
const verbs = (type: number, ops: number[], word?: string) => list([...ops].sort((a, b) => a - b).map((o) => VERBS[type]?.[o] ?? OPS[o] ?? `operation ${o}`), word);
export function noun(type: number, p: Place): Text {
  if (type === CLUSTER) return ["the cluster itself"];
  const [one, many] = NOUN[type] ?? ["resource", "resources"];
  if (p.pattern === LITERAL) return p.name === "*" ? [`any ${one}`] : [`${one} `, [p.name]];
  return [`${many} starting with `, [p.name]];
}
const from = (host: string): Text => (host === "*" ? [] : [" from ", [host]]);

/** What the rules of `principal` add up to, by resource type. */
export function explain(all: Acl[], principal: string): { type: number; lines: Line[] }[] {
  const mine = all.filter((a) => applies(a, principal));
  const out: { type: number; lines: Line[] }[] = [];
  for (const type of [...new Set(mine.map((a) => a.resource_type))].sort()) {
    const rules = mine.filter((a) => a.resource_type === type);
    const by = (perm: number) => {
      const m = new Map<string, Acl[]>();
      for (const a of rules.filter((x) => x.permission === perm)) {
        const k = JSON.stringify([a.pattern, a.name, a.host]);
        m.set(k, [...(m.get(k) ?? []), a]);
      }
      return [...m.values()].sort((a, b) => a[0].name.localeCompare(b[0].name));
    };
    const lines: Line[] = [];
    const noAccess: Line[] = [];
    const every = OPS_OF[type] ?? [];
    const it = type === CLUSTER ? "" : " it";
    const target = (p: Acl): Text => (type === CLUSTER ? from(p.host) : [" ", ...noun(type, p), ...from(p.host)]);

    for (const g of by(ALLOW)) {
      const at = g[0];
      const whole = g.some((a) => a.operation === ALL);
      const ops = whole ? every : [...new Set(g.map((a) => a.operation))];
      const blocked = (op: number) => rules.some((d) => denies(d, op) && covers(d, at) && hostCovers(d.host, at.host));
      const live = ops.filter((op) => !blocked(op));
      const lost = ops.filter(blocked);
      if (live.length) {
        // Describe goes without saying next to an operation that implies it.
        const said = live.filter((op) => !live.some((o) => implied(o).includes(op)));
        const text: Text = whole
          ? [`Can do everything ${type === CLUSTER ? "on the cluster itself" : "with"}`, ...target(at), ...(lost.length ? [`, except ${verbs(type, lost)}${it}`] : [])]
          : [`Can ${verbs(type, said)}`, ...target(at)];
        const except = new Map<string, { d: Acl; ops: Set<number> }>();
        for (const d of rules) {
          if (d.permission !== DENY || !overlap(d, at) || !hostOverlap(d.host, at.host)) continue;
          const hit = live.filter((op) => denies(d, op));
          if (!hit.length) continue;
          const k = JSON.stringify([d.pattern, d.name, d.host]);
          const e = except.get(k) ?? { d, ops: new Set() };
          hit.forEach((op) => e.ops.add(op));
          except.set(k, e);
        }
        for (const { d, ops: hit } of except.values()) {
          const same = covers(d, at);
          const what = hit.size === live.length ? (same ? "" : " ") : ` ${verbs(type, [...hit], "or")}${same ? it : " "}`;
          text.push(", but not", what, ...(same ? [] : noun(type, d)), ...from(d.host));
        }
        lines.push({ kind: "can", text });
      }
      if (lost.length && !whole) noAccess.push({ kind: "warn", text: [`An allow rule to ${verbs(type, lost)}`, ...target(at), " has no effect: a deny rule wins."] });
      if (live.some((op) => implied(op).includes(DESCRIBE)) && blocked(DESCRIBE) && !live.includes(DESCRIBE))
        noAccess.push({ kind: "warn", text: ["Describe is denied on", ...(type === CLUSTER ? [" the cluster"] : target(at)), ": most clients look a thing up before they use it, so they will fail."] });
    }
    for (const g of by(DENY)) {
      const text: Text = g.some((a) => a.operation === ALL)
        ? [type === CLUSTER ? "Cannot do anything on the cluster itself" : "Cannot do anything with", ...target(g[0])]
        : [`Cannot ${verbs(type, [...new Set(g.map((a) => a.operation))], "or")}`, ...target(g[0])];
      lines.push({ kind: "cannot", text });
    }
    out.push({ type, lines: [...lines, ...noAccess] });
  }
  return out;
}

/** Reads topics but may use no consumer group: ordinary consumers fail. */
export function readsWithoutGroup(all: Acl[], principal: string): boolean {
  const can = (type: number) => all.some((a) => a.resource_type === type && applies(a, principal) && allows(a, READ) && works(all, principal, type, a, READ));
  return can(TOPIC) && !can(GROUP);
}

/** May `principal` do `op` on everything `at` stands for, from at least one address? */
function works(all: Acl[], principal: string, type: number, at: Place, op: number): boolean {
  const r = all.filter((a) => a.resource_type === type && applies(a, principal) && covers(a, at));
  return r.some((a) => allows(a, op)) && !r.some((a) => denies(a, op));
}

/** What `principal` can do before a change and not after it. */
export function losses(before: Acl[], after: Acl[], principal: string): { type: number; place: Place; ops: number[] }[] {
  const out: { type: number; place: Place; ops: number[] }[] = [];
  const places = new Map<string, Acl>();
  for (const a of [...before, ...after]) if (applies(a, principal)) places.set(JSON.stringify([a.resource_type, a.pattern, a.name]), a);
  for (const a of places.values()) {
    const type = a.resource_type;
    const ops = (OPS_OF[type] ?? []).filter((op) => works(before, principal, type, a, op) && !works(after, principal, type, a, op));
    if (ops.length) out.push({ type, place: { pattern: a.pattern, name: a.name }, ops });
  }
  return out;
}

export const lossText = (l: { type: number; place: Place; ops: number[] }): Text => [verbs(l.type, l.ops), ...(l.type === CLUSTER ? [] : [" ", ...noun(l.type, l.place)])];
/** Losing cluster alter means losing this very screen. */
export const locksOut = (ls: { type: number; ops: number[] }[]) => ls.some((l) => l.type === CLUSTER && l.ops.includes(ALTER));

/** Resources in `rules` that no rule in `all` touches yet. */
export function firstOn(all: Acl[], rules: Acl[]): Acl[] {
  const seen = new Set<string>();
  return rules.filter((r) => {
    const k = JSON.stringify([r.resource_type, r.pattern, r.name]);
    if (seen.has(k) || all.some((a) => a.resource_type === r.resource_type && overlap(a, r))) return false;
    return !!seen.add(k);
  });
}

// ---------------------------------------------------------------------------
// Ready-made access

export const CHOICES = {
  read: ["Read from topics", "Consume with a consumer group."],
  write: ["Write to topics", "Produce, with transactions if you name a transactional id."],
  both: ["Read and write", "Produce and consume."],
  full: ["Full control", "Everything on these topics and groups, including delete and settings. Nothing on the cluster itself."],
  custom: ["Custom", "Pick the operations yourself."],
} as const;
export type Choice = keyof typeof CHOICES;
export type Grant = { principal: string; choice: Choice; topics: Place[]; groups: Place[]; txns: Place[]; host: string; topicOps: number[]; groupOps: number[]; oldBroker: boolean };

/** The rules a choice needs and no more: describe is implied by read and write. */
export function build(g: Grant): Acl[] {
  const reads = g.choice === "read" || g.choice === "both", writes = g.choice === "write" || g.choice === "both", full = g.choice === "full";
  const topicOps = full ? [ALL] : g.choice === "custom" ? g.topicOps : [...(reads ? [READ] : []), ...(writes ? [WRITE] : [])];
  const groupOps = full ? [ALL] : g.choice === "custom" ? g.groupOps : reads ? [READ] : [];
  const rule = (resource_type: number, p: Place, operation: number): Acl => ({ principal: g.principal, resource_type, name: p.name, pattern: p.pattern, host: g.host, operation, permission: ALLOW });
  const rules = [
    ...g.topics.flatMap((p) => topicOps.map((o) => rule(TOPIC, p, o))),
    ...g.groups.flatMap((p) => groupOps.map((o) => rule(GROUP, p, o))),
    ...(writes || full ? g.txns.map((p) => rule(TXN, p, WRITE)) : []),
  ];
  // Producers are idempotent by default. Since Kafka 2.8 (KIP-679) write on any topic is enough
  // for that; before, it took this rule on the cluster.
  if (g.oldBroker && rules.some((r) => r.resource_type === TOPIC && (r.operation === WRITE || r.operation === ALL)))
    rules.push(rule(CLUSTER, { pattern: LITERAL, name: "kafka-cluster" }, IDEMPOTENT_WRITE));
  return [...new Map(rules.map((r) => [aclKey(r), r])).values()];
}
export const place = (how: string, name: string): Place => (how === "all" ? { pattern: LITERAL, name: "*" } : { pattern: how === "prefix" ? PREFIXED : LITERAL, name: name.trim() });
