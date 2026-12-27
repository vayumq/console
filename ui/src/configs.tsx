// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Settings of a topic or a broker, grouped by purpose, explained, and editable on a topic.

import { announce } from "./notch";
import { useState } from "react";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { useQueryClient } from "@tanstack/react-query";
import { api, type Config } from "./api";
import type { MsgSearch } from "./main";
import { useCluster, whyNot } from "./shell";
import { Icon } from "./icons";
import { ErrorNote, Modal } from "./ui";
import { bytes, duration, int, plural } from "./format";
import st from "./configs.module.css";

const GROUPS = {
  keep: ["Keeping messages", "How long and how much each partition keeps before old messages are deleted."],
  compact: ["Compaction", "For topics that keep the newest message of each key and remove the older ones."],
  safe: ["Copies and safety", "When a message counts as written, and what happens when brokers fail."],
  message: ["Message size, time and compression", "What a message may look like, and how it is stored."],
  fresh: ["New topics", "What a topic starts with when its creator does not say."],
  tiered: ["Object storage", "Moving older data off the brokers to storage such as S3."],
  tables: ["Tables and schemas", "Reading the topic as a table, and where its schemas are looked up."],
  files: ["Files on disk", "How a partition is cut into files. The defaults suit almost every topic."],
  net: ["Addresses and folders", "Where the broker listens, what clients are told, and where data lives."],
  tx: ["Transactions and producers", "Limits for clients that write with transactions or without duplicates."],
  other: ["Other", "Settings this console has no explanation for. The cluster's own text is shown where it has one."],
} as const;

/** d: what it does and when to change it. o: the choices. none: what -1 means, where -1 is allowed. */
type Meta = { g: keyof typeof GROUPS; d: string; o?: string[]; none?: string; ratio?: boolean };
const NO = "no limit";
const META: Record<string, Meta> = {
  "cleanup.policy": { g: "keep", d: "Delete removes old messages by age and size. Compact keeps the newest message of each key. Choose compact for state, such as the current profile of each customer.", o: ["delete", "compact", "compact,delete"] },
  "retention.ms": { g: "keep", none: NO, d: "How long messages are kept. Raise it so slow or stopped consumers can catch up; lower it to save disk." },
  "retention.bytes": { g: "keep", none: NO, d: "The most each partition keeps, whatever the age. Set it to protect the disk from a burst. A topic can hold this much times its partitions." },
  "retention.hours": { g: "keep", none: NO, d: "How long messages are kept on topics that do not say, in hours." },
  "retention.minutes": { g: "keep", none: NO, d: "How long messages are kept on topics that do not say, in minutes. Wins over the setting in hours." },
  "retention.check.interval.ms": { g: "keep", d: "How often the broker looks for messages to delete." },

  "min.cleanable.dirty.ratio": { g: "compact", ratio: true, d: "How much of the log must be new since the last compaction before it runs again. Lower keeps fewer old values but costs more disk work." },
  "min.compaction.lag.ms": { g: "compact", d: "How long every message stays before compaction may remove it. Raise it when consumers must see each change, not only the newest." },
  "max.compaction.lag.ms": { g: "compact", d: "The longest an old value may wait for compaction. Set it when replaced data must be gone by a deadline." },
  "delete.retention.ms": { g: "compact", none: "never removed", d: "How long a delete marker (a key with no value) stays, so that consumers can see the key was deleted. Keep it longer than your slowest consumer's pauses." },

  "min.insync.replicas": { g: "safe", d: "With acks=all, how many copies must have a message before the producer hears it is safe. With 3 copies, 2 survives the loss of a broker." },
  "unclean.leader.election.enable": { g: "safe", d: "Lets a copy that fell behind take over when no complete copy is left. The partition comes back sooner but loses messages." },
  "flush.messages": { g: "safe", d: "Force messages to disk after this many. 1 means every write is on disk before it is confirmed; larger is faster but trusts the other copies." },
  "flush.ms": { g: "safe", d: "Force messages to disk at least this often." },
  "flush.bytes": { g: "safe", d: "Force messages to disk once this much is waiting. Matters when write caching is on." },
  "write.caching": { g: "safe", d: "Confirms a write once most brokers have it in memory, before it is on disk. Faster, but several brokers losing power together can lose messages.", o: ["true", "false", "disabled"] },
  "redpanda.leaders.preference": { g: "safe", d: "The racks that should lead this topic's partitions. Set it to keep leaders near the producers." },
  "leader.replication.throttled.replicas": { g: "safe", d: "Copies whose sending is slowed down while partitions move. Normally set and cleared by the tool that moves them." },
  "follower.replication.throttled.replicas": { g: "safe", d: "Copies whose receiving is slowed down while partitions move. Normally set and cleared by the tool that moves them." },

  "max.message.bytes": { g: "message", d: "The largest batch of messages accepted, after compression. Raise it when producers are refused as too large, and check that consumers can read that much." },
  "message.max.bytes": { g: "message", d: "The largest batch of messages accepted, after compression, on topics that do not say." },
  "compression.type": { g: "message", d: "Producer keeps whatever the producer used, which is cheapest. Any other choice makes the broker compress again.", o: ["producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"] },
  "compression.gzip.level": { g: "message", none: "gzip's own default", d: "How hard the broker compresses with gzip, 1 to 9. Only used when the type above is gzip." },
  "compression.zstd.level": { g: "message", d: "How hard the broker compresses with zstd. Only used when the type above is zstd." },
  "compression.lz4.level": { g: "message", d: "How hard the broker compresses with lz4. Only used when the type above is lz4." },
  "message.timestamp.type": { g: "message", d: "CreateTime keeps the time the producer gave. LogAppendTime replaces it with the broker's clock; choose it when producers' clocks cannot be trusted.", o: ["CreateTime", "LogAppendTime"] },
  "message.timestamp.before.max.ms": { g: "message", d: "Refuse messages whose time is further in the past than this." },
  "message.timestamp.after.max.ms": { g: "message", d: "Refuse messages whose time is further in the future than this. Protects retention from producers with a wrong clock." },
  "message.timestamp.difference.max.ms": { g: "message", d: "Refuse messages whose time is further from the broker's clock than this. Replaced by the before and after settings." },
  "message.downconversion.enable": { g: "message", d: "Rewrite messages for very old clients. Costs memory; turn it off when no such clients are left." },
  "message.format.version": { g: "message", d: "Storage format for very old clients. Newer clusters ignore it." },

  "num.partitions": { g: "fresh", d: "Partitions of a new topic. More partitions let more consumers of one group work side by side." },
  "default.replication.factor": { g: "fresh", d: "Copies of each partition of a new topic. Use 3 in production." },
  "auto.create.topics.enable": { g: "fresh", d: "Create a topic when a client first names it. Turn it off in production, or a typing mistake becomes a topic." },

  "remote.storage.enable": { g: "tiered", d: "Keep older data of this topic in object storage." },
  "local.retention.ms": { g: "tiered", none: NO, d: "How long data also stays on the brokers once it is in object storage." },
  "local.retention.bytes": { g: "tiered", none: NO, d: "How much each partition keeps on the brokers once it is in object storage." },
  "remote.log.copy.disable": { g: "tiered", d: "Stop copying new data to object storage, while what is there stays readable." },
  "remote.log.delete.on.disable": { g: "tiered", d: "Delete the data in object storage when object storage is turned off for this topic." },
  "remote.copy.lag.ms": { g: "tiered", none: NO, d: "How long a finished file may wait before it is copied to object storage." },
  "remote.copy.lag.bytes": { g: "tiered", none: NO, d: "How much finished data may wait before it is copied to object storage." },
  "redpanda.remote.write": { g: "tiered", d: "Copy this topic's data to object storage." },
  "redpanda.remote.read": { g: "tiered", d: "Let consumers read older data back from object storage." },
  "redpanda.remote.delete": { g: "tiered", d: "Deleting the topic also deletes its data in object storage. Turn it off to keep that data." },
  "redpanda.remote.recovery": { g: "tiered", d: "Rebuild the topic from object storage when it is created." },
  "redpanda.remote.allowgaps": { g: "tiered", d: "While uploads are stuck, let local data be deleted before it was copied. Keeps the disk free but can lose messages for good." },
  "redpanda.storage.mode": { g: "tiered", d: "Where the data lives: on the brokers, on both, or in object storage. Normally chosen when the topic is created." },
  "redpanda.storage.mode.impl": { g: "tiered", d: "Which generation of object storage support the topic uses. Set when the topic is created." },
  "retention.local.target.ms": { g: "tiered", none: "not set", d: "How long data also stays on the brokers once it is in object storage. Only used when writing to object storage is on." },
  "retention.local.target.bytes": { g: "tiered", none: "not set", d: "How much each partition keeps on the brokers once it is in object storage. Only used when writing to object storage is on." },
  "initial.retention.local.target.ms": { g: "tiered", none: "not set", d: "How much recent data, by age, a broker copies when it takes on a partition. Shorter makes adding brokers faster." },
  "initial.retention.local.target.bytes": { g: "tiered", none: "not set", d: "How much recent data, by size, a broker copies when it takes on a partition. Smaller makes adding brokers faster." },

  "redpanda.iceberg.mode": { g: "tables", d: "Also write the topic as an Apache Iceberg table that query engines can read." },
  "redpanda.iceberg.delete": { g: "tables", d: "Deleting the topic also deletes its Iceberg table." },
  "redpanda.iceberg.partition.spec": { g: "tables", d: "How the Iceberg table is divided, for example by hour." },
  "redpanda.iceberg.invalid.record.action": { g: "tables", d: "What to do with messages that do not fit the table: drop them, or keep them in a second table." },
  "redpanda.iceberg.target.lag.ms": { g: "tables", d: "How far the Iceberg table may be behind the topic." },
  "redpanda.schema.registry.context": { g: "tables", d: "Which part of the Schema Registry this topic's schemas are in. A dot is the default one." },
  "confluent.value.schema.validation": { g: "tables", d: "Refuse messages whose value does not carry a registered schema." },
  "confluent.key.schema.validation": { g: "tables", d: "Refuse messages whose key does not carry a registered schema." },
  "redpanda.value.schema.id.validation": { g: "tables", d: "Refuse messages whose value does not carry a registered schema." },
  "redpanda.key.schema.id.validation": { g: "tables", d: "Refuse messages whose key does not carry a registered schema." },

  "segment.bytes": { g: "files", d: "The size at which a new file is started. Data is deleted a whole file at a time, so small topics with a short time limit want smaller files." },
  "segment.ms": { g: "files", none: NO, d: "The age at which a new file is started even if it is small. Lower it when old messages stay longer than the time limit." },
  "segment.jitter.ms": { g: "files", d: "Spreads out the start of new files so that partitions do not all do it at once." },
  "segment.index.bytes": { g: "files", d: "Space for the index of each file." },
  "index.interval.bytes": { g: "files", d: "How often a message is added to the index. Smaller finds an offset faster and uses more disk." },
  "file.delete.delay.ms": { g: "files", d: "How long a deleted file waits before it is removed from disk." },
  "preallocate": { g: "files", d: "Reserve the whole file on disk when it is started." },
  "roll.ms": { g: "files", d: "The age at which a new file is started, on topics that do not say." },
  "roll.hours": { g: "files", d: "The age at which a new file is started, on topics that do not say, in hours." },

  "broker.id": { g: "net", d: "This broker's number in the cluster." },
  "node.id": { g: "net", d: "This broker's number in the cluster." },
  "listeners": { g: "net", d: "Addresses the broker listens on." },
  "advertised.listeners": { g: "net", d: "Addresses clients are told to connect to. If clients connect once and then time out, look here first." },
  "dirs": { g: "net", d: "Folders where the messages are stored." },
  "dir": { g: "net", d: "The folder where the messages are stored." },

  "producer.id.expiration.ms": { g: "tx", d: "How long the broker remembers a producer that stopped writing, to spot duplicates." },
  "producer.id.expiration.check.interval.ms": { g: "tx", d: "How often forgotten producers are looked for." },
  "transaction.max.timeout.ms": { g: "tx", d: "The longest transaction a client may ask for." },
  "transactional.id.expiration.ms": { g: "tx", d: "How long an unused transactional id is remembered." },
  "transaction.version": { g: "tx", d: "Which version of the transaction protocol is in use." },
};
/** Broker settings are the same settings under older names, as defaults for topics. */
const ALIAS: Record<string, string> = {
  "log.cleaner.min.cleanable.ratio": "min.cleanable.dirty.ratio",
  "log.flush.interval.messages": "flush.messages",
  "log.flush.interval.ms": "flush.ms",
  "log.index.size.max.bytes": "segment.index.bytes",
  "log.segment.delete.delay.ms": "file.delete.delay.ms",
};
export const metaOf = (name: string): Meta | undefined => META[name] ?? META[ALIAS[name] ?? name.replace(/^log\.(cleaner\.)?/, "")];

type Unit = [label: string, size: number];
const MS: Unit[] = [["milliseconds", 1], ["seconds", 1000], ["minutes", 60e3], ["hours", 3600e3], ["days", 86400e3]];
const BYTES: Unit[] = [["bytes", 1], ["KiB", 1024], ["MiB", 1024 ** 2], ["GiB", 1024 ** 3], ["TiB", 1024 ** 4]];
const unitsOf = (name: string) => (/\.ms$/.test(name) ? MS : /\.bytes$/.test(name) ? BYTES : null);

const whole = (v: string | null | undefined) => v != null && /^-?\d+$/.test(v);
/** -1, the largest 64-bit numbers, and the same in nanoseconds (Redpanda's 292 years). */
const endless = (name: string, v: string) => v === "-1" || BigInt(v) >= 9223372036854775807n || (/\.ms$/.test(name) && BigInt(v) >= 9223372036854n);

const ORDER = Object.keys(META);
/** Groups list the settings people change most first; unknown ones go last, by name. */
const place = (name: string) => {
  const i = ORDER.indexOf(name in META ? name : (ALIAS[name] ?? name.replace(/^log\.(cleaner\.)?/, "")));
  return i < 0 ? ORDER.length : i;
};

/** A value as people say it: "7 days", "1 MiB", "no limit", "50%". */
export function human(name: string, v: string | null | undefined): string {
  if (v == null) return "not known";
  if (v === "") return "empty";
  const m = metaOf(name);
  if (m?.ratio && Number.isFinite(Number(v))) return `${Number((Number(v) * 100).toFixed(4))}%`;
  if (!whole(v)) return v === "true" ? "yes" : v === "false" ? "no" : v.replace(/,(?=\S)/g, ", ");
  if (v === "-2" && /local\.retention/.test(name)) return "the same as without object storage";
  const n = Number(v);
  if (/\.(ms|bytes|messages|hours|minutes)$/.test(name) && endless(name, v)) return (v === "-1" && m?.none) || NO;
  if (v === "-1" && m?.none) return m.none;
  if (/\.ms$/.test(name)) return n === 0 ? "0" : duration(v);
  if (/\.hours$/.test(name)) return duration(n * 3600e3);
  if (/\.minutes$/.test(name)) return duration(n * 60e3);
  if (/\.bytes$/.test(name)) {
    const u = [...BYTES].reverse().find(([, s]) => s > 1 && n >= s && n % s === 0);
    return u ? `${int(n / u[1])} ${u[0]}` : bytes(n);
  }
  return Math.abs(n) >= 10000 && Number.isSafeInteger(n) ? int(n) : v;
}

const SOURCE: Record<string, string> = {
  "broker (dynamic)": "set on this broker while running",
  "cluster default (dynamic)": "set for the whole cluster while running",
  "broker config file": "set in the broker's config file",
};

/** `edit`: the path that changes a topic's settings (PATCH {set, delete}); null on a broker. */
export function Configs({ configs, edit, queryKey }: { configs: Config[]; edit: string | null; queryKey: unknown[] }) {
  const c = useCluster();
  const nav = useNavigate();
  const { cfg = "", changed = false } = useSearch({ strict: false }) as MsgSearch;
  const show = (x: Partial<MsgSearch>) => nav({ to: ".", search: (old: MsgSearch) => ({ ...old, ...x }), replace: true });
  const [editing, setEditing] = useState<Config | null>(null);
  const isSet = (x: Config) => (edit ? x.source === "topic" : x.source in SOURCE);
  const count = configs.filter(isSet).length;
  const text = String(cfg).trim().toLowerCase();
  const rows = configs
    .filter((x) => x.name.toLowerCase().includes(text) && (!changed || isSet(x)))
    .sort((a, b) => place(a.name) - place(b.name) || a.name.localeCompare(b.name));
  return (
    <>
      <div className="tools">
        <label className="field" style={{ width: 320 }}>
          <Icon name="search" />
          <input data-filter value={cfg} onChange={(e) => show({ cfg: e.target.value || undefined })} placeholder="Find a setting" aria-label="Filter settings by name" />
        </label>
        <button className={`chip ${changed ? "on" : ""}`} onClick={() => show({ changed: changed ? undefined : true })} aria-pressed={changed}>
          Changed only
        </button>
        <span className="dim end">{count ? `${plural(count, "setting")} ${edit ? "changed on this topic" : "set on this broker"}` : edit ? "Every setting is at its default" : ""}</span>
      </div>
      {!rows.length && <div className="box empty">{configs.length ? (changed && !count ? "Nothing is changed: every setting is at its default." : "No setting matches.") : "The cluster did not return any settings. This user may not be allowed to read them."}</div>}
      {(Object.keys(GROUPS) as (keyof typeof GROUPS)[]).map((g) => {
        const own = rows.filter((x) => (metaOf(x.name)?.g ?? "other") === g);
        if (!own.length) return null;
        return (
          <section key={g} className={`box ${st.group}`} aria-label={GROUPS[g][0]}>
            <header>
              <h2>{GROUPS[g][0]}</h2>
              <p>{GROUPS[g][1]}</p>
            </header>
            <table className="t">
              <tbody>
                {own.map((x) => (
                  <Row key={x.name} x={x} set={isSet(x)}>
                    {edit && (
                      <td className="r">
                        {!x.read_only && (
                          <button className="btn sm" disabled={!c.writes} title={c.writes ? "" : whyNot(c)} aria-label={`Edit ${x.name}`} onClick={() => setEditing(x)}>
                            Edit
                          </button>
                        )}
                      </td>
                    )}
                  </Row>
                ))}
              </tbody>
            </table>
          </section>
        );
      })}
      {editing && edit && <EditConfig c={editing} all={configs} path={edit} queryKey={queryKey} onClose={() => setEditing(null)} />}
    </>
  );
}

function Row({ x, set, children }: { x: Config; set: boolean; children?: React.ReactNode }) {
  const h = human(x.name, x.value);
  const def = x.default_value;
  return (
    <tr>
      <td className={st.what}>
        <span className="mono">{x.name}</span>
        <p>{metaOf(x.name)?.d ?? x.doc ?? "No explanation from the cluster."}</p>
      </td>
      <td className={st.value}>
        {x.sensitive ? (
          <span className="dim">hidden</span>
        ) : (
          <>
            <span className={set ? st.set : ""}>{h}</span>
            {x.value != null && x.value !== "" && h !== NO && h.replace(/, /g, ",") !== x.value && !/^(yes|no)$/.test(h) && <span className="mono dim"> {x.value}</span>}
          </>
        )}
        {x.source === "topic" ? (
          <p className="warn">{def === x.value ? "Set here, same as the default." : `Changed.${def != null ? ` Default: ${human(x.name, def)}` : ""}`}</p>
        ) : x.source in SOURCE ? (
          <p>
            {SOURCE[x.source]}
            {def != null && def !== x.value ? `; default: ${human(x.name, def)}` : ""}
          </p>
        ) : null}
      </td>
      {children}
    </tr>
  );
}

/** What saving `to` deletes that `from` keeps, in one sentence; null when nothing. */
export function dataLoss(name: string, from: string | null, to: string | null | undefined, all: Config[]): string | null {
  const now = (n: string) => all.find((x) => x.name === n)?.value ?? null;
  const policy = (name === "cleanup.policy" ? to : now("cleanup.policy")) ?? "delete";
  const limit = (n: string, v: string | null) => (whole(v) && !endless(n, v!) ? Number(v) : Infinity);
  if (name === "cleanup.policy") {
    if (to == null) return "The default is not known here. If it deletes or compacts, messages can be removed for good.";
    const out = [];
    if (to.includes("compact") && !from?.includes("compact")) out.push("For each key only the newest message is kept: older messages with the same key are deleted.");
    if (to.includes("delete") && !from?.includes("delete")) {
      const ms = limit("retention.ms", now("retention.ms"));
      const size = limit("retention.bytes", now("retention.bytes"));
      if (ms < Infinity) out.push(`Messages older than ${duration(ms)} are deleted.`);
      if (size < Infinity) out.push(`Each partition keeps only its newest ${human("retention.bytes", String(size))}; older messages are deleted.`);
    }
    return out.length ? `${out.join(" ")} They cannot be brought back.` : null;
  }
  if ((name !== "retention.ms" && name !== "retention.bytes") || !policy.includes("delete")) return null;
  if (to == null) return "The default is not known here. If it is lower than the value now, older messages are deleted for good.";
  if (limit(name, to) >= limit(name, from)) return null;
  const h = human(name, to);
  const was = human(name, from);
  return name === "retention.ms"
    ? `Messages older than ${h} are deleted and cannot be brought back. Now they are kept ${was === NO ? "without a time limit" : `for ${was}`}.`
    : `Each partition keeps only its newest ${h}; older messages are deleted and cannot be brought back. Now ${was === NO ? "there is no size limit" : `it keeps ${was}`}.`;
}

function EditConfig({ c, all, path, queryKey, onClose }: { c: Config; all: Config[]; path: string; queryKey: unknown[]; onClose: () => void }) {
  const qc = useQueryClient();
  const [v, setV] = useState<string | null>(c.sensitive ? null : (c.value ?? ""));
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  /** The change waiting for a second click, and what it deletes. */
  const [ask, setAsk] = useState<{ body: object; loss: string } | null>(null);
  const m = metaOf(c.name);
  const change = (x: string | null) => (setV(x), setAsk(null), setErr(null));
  const send = async (body: object, loss: string | null) => {
    if (loss && !ask) return setAsk({ body, loss });
    setBusy(true);
    try {
      await api(path, "PATCH", body);
      announce("Setting saved", c.name);
      await qc.invalidateQueries({ queryKey });
      onClose();
    } catch (x) {
      setErr(x);
    }
    setBusy(false);
  };
  const same = v === c.value && c.source === "topic";
  const h = v == null ? "" : human(c.name, v);
  return (
    <Modal title={c.name} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), v != null && send({ set: { [c.name]: v } }, dataLoss(c.name, c.value, v, all)))}>
        <p>{m?.d ?? c.doc ?? "No explanation from the cluster."}</p>
        <ValueInput c={c} m={m} onChange={change} />
        <p className="small dim">
          {v == null ? (c.sensitive ? "The value now is hidden. Write a new one to replace it." : "Not a value that can be saved yet.") : v !== h && v !== "" ? `Saved as ${v}.` : ""}
          {!c.sensitive && c.default_value != null && ` Default: ${human(c.name, c.default_value)}.`}
        </p>
        {ask && (
          <div className="note bad" role="alert">
            {ask.loss}
          </div>
        )}
        <ErrorNote error={err} />
        <div className="row">
          {c.source === "topic" && !ask && (
            <button type="button" className="btn" disabled={busy} onClick={() => send({ delete: [c.name] }, dataLoss(c.name, c.value, c.default_value, all))}>
              Reset to default
            </button>
          )}
          <button type="button" className="btn" onClick={() => (ask ? setAsk(null) : onClose())}>
            {ask ? "Back" : "Cancel"}
          </button>
          {ask ? (
            <button type="button" className="btn danger" disabled={busy} aria-busy={!!busy} autoFocus onClick={() => send(ask.body, ask.loss)}>
              Save and delete messages
            </button>
          ) : (
            <button className="btn go" disabled={v == null || same || busy} aria-busy={!!busy}>
              Save
            </button>
          )}
        </div>
      </form>
    </Modal>
  );
}

const CHOICE: Record<string, string> = { true: "yes", false: "no", "compact,delete": "compact and delete" };

/** The right control for the setting; calls back with the raw value, or null while it is not one. */
function ValueInput({ c, m, onChange }: { c: Config; m?: Meta; onChange: (raw: string | null) => void }) {
  const units = unitsOf(c.name);
  const start = c.sensitive ? "" : (c.value ?? "");
  const number = whole(start);
  const off = number && Number(start) < 0;
  // The largest unit that shows the value without a fraction.
  const best = units && number && !off ? ([...units].reverse().find(([, s]) => Number(start) >= s && Number(start) % s === 0) ?? units[0]) : units?.[units === MS ? 3 : 2];
  const huge = number && !Number.isSafeInteger(Number(start));
  const [unit, setUnit] = useState(huge ? 1 : (best?.[1] ?? 1));
  const [text, setText] = useState(off ? "" : huge || !number ? start : m?.ratio ? start : String(Number(start) / (huge ? 1 : (best?.[1] ?? 1))));
  const [free, setFree] = useState(off && !!m?.none);

  if (m?.o || c.boolean || start === "true" || start === "false") {
    const known = m?.o ?? ["true", "false"];
    const opts = known.includes(start) || !start ? known : [start, ...known];
    return (
      <label>
        Value
        <select defaultValue={start} onChange={(e) => onChange(e.target.value)} autoFocus>
          {opts.map((o) => (
            <option key={o} value={o}>
              {CHOICE[o] ?? o}
            </option>
          ))}
        </select>
      </label>
    );
  }
  if (m?.ratio) {
    const set = (t: string) => {
      const n = Number(t);
      onChange(t.trim() === "" || !(n >= 0 && n <= 100) ? null : String(Number((n / 100).toFixed(6))));
    };
    return (
      <label>
        Percent, 0 to 100
        <input type="number" min={0} max={100} step="any" defaultValue={Number((Number(start) * 100).toFixed(4))} onChange={(e) => set(e.target.value)} autoFocus />
      </label>
    );
  }
  if (!units && !number) {
    return (
      <label>
        Value
        <input type={c.sensitive ? "password" : "text"} autoComplete="off" defaultValue={start} onChange={(e) => onChange(e.target.value || (c.sensitive ? null : ""))} autoFocus />
      </label>
    );
  }
  const push = (t: string, u: number, none: boolean) => {
    if (none) return onChange("-1");
    if (/^\d+$/.test(t.trim()) && u === 1) return onChange(BigInt(t.trim()) <= 9223372036854775807n ? BigInt(t.trim()).toString() : null);
    const n = Math.round(Number(t) * u);
    onChange(t.trim() === "" || !(n >= 0) || !Number.isSafeInteger(n) ? null : String(n));
  };
  return (
    <>
      <div className="two">
        <label>
          {units === MS ? "Time" : units === BYTES ? "Size" : "Number"}
          <input value={text} inputMode="decimal" disabled={free} onChange={(e) => (setText(e.target.value), push(e.target.value, unit, false))} autoFocus={!free} />
        </label>
        {units && (
          <label>
            Unit
            <select value={unit} disabled={free} onChange={(e) => (setUnit(Number(e.target.value)), push(text, Number(e.target.value), false))}>
              {units.map(([l, s]) => (
                <option key={l} value={s}>
                  {l}
                </option>
              ))}
            </select>
          </label>
        )}
      </div>
      {m?.none && (
        <label className="check">
          <input type="checkbox" checked={free} onChange={(e) => (setFree(e.target.checked), push(text, unit, e.target.checked))} />
          {m.none[0].toUpperCase() + m.none.slice(1)}
        </label>
      )}
    </>
  );
}
