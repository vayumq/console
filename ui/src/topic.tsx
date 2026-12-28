// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// One topic: what it is, its messages (list and detail, filters, live, send), partitions, consumers,
// settings and access. The Messages page is the same message browser with a topic picker.

import { usePage } from "./pages";
import { announce } from "./notch";
import { Fragment, useEffect, useMemo, useRef, useState } from "react";
import { Link, useNavigate, useParams, useSearch } from "@tanstack/react-router";
import { keepPreviousData, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Bytesish, type ClusterInfo, type Page, type Rec, type Topic as T } from "./api";
import type { MsgSearch } from "./main";
import { own, whyNot, PathBar, useCluster, useOverview, useRowKeys, useTopics } from "./shell";
import { topicRates, useLive } from "./live";
import { Configs, human } from "./configs";
import { KIND, Produce, cannotResend } from "./produce";
import { Icon } from "./icons";
import { Copy, ErrorNote, isMissing, Missing, Facts, JsonText, Modal, Tile, download, useSort, Empty, Loading } from "./ui";
import { bytes, groupState, int, plural, short, stamp, when } from "./format";
import st from "./topic.module.css";

const TABS = [["messages", "Messages"], ["partitions", "Partitions"], ["consumers", "Consumers"], ["config", "Settings"], ["acls", "Access"]] as const;

const useTopic = (c: string, t: string) =>
  useQuery({ queryKey: [c, "topic", t], select: own<T>, queryFn: () => api<T>(`/clusters/${enc(c)}/topics/${enc(t)}`), refetchInterval: 10000, enabled: !!t });

export function Topic() {
  const c = useCluster();
  const { topic } = useParams({ strict: false }) as { topic: string };
  const search = useSearch({ strict: false }) as MsgSearch;
  const nav = useNavigate();
  const q = useTopic(c.id, topic);
  const tab = TABS.find(([k]) => k === search.tab)?.[0] ?? "messages";
  const [send, setSend] = useState<Partial<Rec> | null>(null);
  const [live, setLive] = useState(false);
  const [del, setDel] = useState(false);
  const t = q.data;
  if (isMissing(q.error))
    return (
      <>
        <PathBar parts={[["topics", `/c/${enc(c.id)}/topics`], topic]} />
        <div className="page">
          <Missing what="topic" name={topic}><Link className="btn go" to="/c/$cluster/topics" params={{ cluster: c.id }}>Show all topics</Link></Missing>
        </div>
      </>
    );
  return (
    <>
      <PathBar parts={[["topics", `/c/${enc(c.id)}/topics`], topic]} meta={t && <span title={`cleanup.policy=${t.cleanup_policy}`}>{kept(t)}</span>}>
        <button className="btn danger" disabled={!c.writes || !t || t.internal} title={!c.writes ? whyNot(c) : t?.internal ? "The cluster itself uses this topic" : ""} onClick={() => setDel(true)}>
          Delete
        </button>
        {tab === "messages" && <LiveButton live={live} set={setLive} off={!t} />}
        <SendButton c={c} off={!t} onClick={() => setSend({})} />
      </PathBar>
      {t && <TopicFacts t={t} />}
      <div className={`tabs ${st.tabs}`} role="tablist">
        {TABS.map(([k, label]) => (
          <button key={k} role="tab" aria-selected={k === tab} onClick={() => (setLive(false), nav({ to: ".", search: { tab: k === "messages" ? undefined : k } }))}>
            {label}
          </button>
        ))}
      </div>
      {t && !q.error && tab === "messages" ? (
        <Messages key={topic} topic={t} live={live} onResend={setSend} />
      ) : (
        <div className="page">
          {q.error ? (
            <ErrorNote error={q.error} retry={q.refetch} />
          ) : !t ? (
            <Loading />
          ) : tab === "partitions" ? (
            <Partitions t={t} />
          ) : tab === "consumers" ? (
            <Consumers topic={topic} />
          ) : tab === "acls" ? (
            <Acls topic={topic} />
          ) : (
            <Configs configs={t.configs} edit={`/clusters/${enc(c.id)}/topics/${enc(topic)}/configs`} queryKey={[c.id, "topic", topic]} />
          )}
        </div>
      )}
      {send && t && <Produce topic={topic} partitions={t.partitions} init={send} onClose={() => setSend(null)} />}
      {del && <DeleteTopic topic={topic} onClose={() => setDel(false)} />}
    </>
  );
}

const LiveButton = ({ live, set, off }: { live: boolean; set: (on: boolean) => void; off: boolean }) => (
  <button className="btn" disabled={off} onClick={() => set(!live)} title={live ? "" : "Show new messages as they arrive"}>
    <Icon name={live ? "pause" : "play"} />
    {live ? "Stop watching" : "Watch live"}
  </button>
);

const SendButton = ({ c, off, onClick }: { c: ClusterInfo; off: boolean; onClick: () => void }) => (
  <button className="btn go" disabled={!c.writes || off} title={c.writes ? "Produce a message to this topic" : whyNot(c)} onClick={onClick}>
    <Icon name="send" />
    Send a message
  </button>
);

const compacted = (t: T) => !!t.cleanup_policy?.includes("compact");

/** How long the topic keeps its messages, as a sentence. */
function kept(t: T): string {
  if (!t.cleanup_policy) return "How long messages are kept is not known";
  const time = human("retention.ms", t.retention_ms);
  const size = human("retention.bytes", t.retention_bytes);
  const limits = [time !== "no limit" && `after ${time}`, size !== "no limit" && `when a partition holds more than ${size}`].filter(Boolean).join(", or ");
  if (!compacted(t)) return limits ? `Deletes messages ${limits}` : "Keeps every message, with no time or size limit";
  return `Keeps the newest message of each key${t.cleanup_policy.includes("delete") && limits ? `, and deletes messages ${limits}` : ""}`;
}

function TopicFacts({ t }: { t: T }) {
  const rate = topicRates(useLive(useCluster().id).samples)[t.name];
  const trimmed = t.partition_list.some((p) => !!p.start);
  // End minus start counts offsets, and compaction or deletion can leave offsets without a message.
  const most = !!t.messages && (compacted(t) || trimmed);
  const away = t.partition_list.reduce((n, p) => n + Math.max(0, (p.local ?? p.start ?? 0) - (p.start ?? 0)), 0);
  const tiered = t.partition_list.some((p) => p.local != null);
  return (
    <div className={st.facts}>
      <Facts
        rows={[
          [`messages${!most ? "" : compacted(t) ? " (older ones of a key are removed)" : " (some were already deleted)"}`, `${most ? "up to " : ""}${int(t.messages)}`],
          ["stored", bytes(t.bytes), "One copy of every partition"],
          [t.partitions === 1 ? "partition" : "partitions", int(t.partitions)],
          [t.replication === 1 ? "copy of each" : "copies of each", int(t.replication), "Replication factor"],
          ["messages per second", short(rate ?? 0)],
          ...(tiered ? [["only in object storage", away ? `${int(away)} messages` : "none yet", "Older messages the brokers no longer keep themselves. Apps still read them as usual."] as [string, string, string]] : []),
        ]}
      />
    </div>
  );
}

/** "Messages" in the sidebar: the same view with a topic picker. */
export function MessagesPage() {
  const c = useCluster();
  const search = useSearch({ strict: false }) as MsgSearch & { topic?: string };
  const nav = useNavigate();
  const list = useTopics(c.id);
  const topics = list.data?.topics ?? [];
  const name = search.topic ?? [...topics].filter((t) => !t.internal).sort((a, b) => (b.messages ?? 0) - (a.messages ?? 0))[0]?.name;
  const q = useTopic(c.id, name ?? "");
  const t = q.data;
  const [send, setSend] = useState<Partial<Rec> | null>(null);
  const [live, setLive] = useState(false);
  const error = q.error ?? list.error;
  return (
    <>
      <PathBar parts={["messages"]} meta={t && `${t.messages == null ? "" : `${plural(t.messages, "message")} in `}${plural(t.partitions, "partition")}`}>
        <label className={`field ${st.topic}`}>
          Topic
          <select aria-label="Topic" value={name ?? ""} onChange={(e) => (setLive(false), nav({ to: ".", search: { topic: e.target.value } }))}>
            {!topics.some((x) => x.name === name) && <option>{name ?? ""}</option>}
            {topics.map((x) => (
              <option key={x.name}>{x.name}</option>
            ))}
          </select>
        </label>
        <LiveButton live={live} set={setLive} off={!t} />
        <SendButton c={c} off={!t} onClick={() => setSend({})} />
      </PathBar>
      {t && !error ? (
        <Messages key={name} topic={t} live={live} onResend={setSend} />
      ) : (
        <div className="page">{error ? <ErrorNote error={error} retry={q.error ? q.refetch : list.refetch} /> : list.data && !name ? <Empty pic="message" title="No messages yet"><p>Messages live in topics, and this cluster has none yet. Make a topic first.</p><Link className="btn go" to="/c/$cluster/topics" params={{ cluster: c.id }}>Go to topics</Link></Empty> : <Loading />}</div>
      )}
      {send && t && <Produce topic={t.name} partitions={t.partitions} init={send} onClose={() => setSend(null)} />}
    </>
  );
}

/** `status = PAID` or `value.amount.currency = INR` -> JSON field filter; anything else is text. */
export function whereQuery(where: string): Record<string, string> {
  const m = /^\s*(?:value\.)?([\w$-]+(?:\.[\w$-]+)*)\s*=\s*(.*?)\s*$/.exec(where);
  if (m) return { path: m[1], eq: m[2].replace(/^"(.*)"$/, "$1") };
  return where.trim() ? { q: where.trim() } : {};
}

const PAGES = [25, 50, 100, 500];
/** Columns of the message list: name in the URL, heading, width. */
const COLS: { k: string; label: string; w: string; cls?: string; cell: (m: Rec) => React.ReactNode }[] = [
  { k: "time", label: "Time", w: "98px", cell: (m) => when(m.timestamp) },
  { k: "key", label: "Key", w: "minmax(0, .8fr)", cls: st.key, cell: (m) => show(m.key, 60) },
  { k: "value", label: "Message", w: "minmax(0, 2.6fr)", cls: st.fields, cell: (m) => fields(m.value, raw(m.key)) },
  { k: "headers", label: "Headers", w: "minmax(0, 1.4fr)", cell: (m) => m.headers.map(([k, h]) => `${k}: ${raw(h).slice(0, 60)}`).join(", ") },
  { k: "partition", label: "Partition", w: "62px", cls: st.r, cell: (m) => m.partition },
  { k: "offset", label: "Offset", w: "86px", cls: st.r, cell: (m) => int(m.offset) },
  { k: "size", label: "Size", w: "68px", cls: st.r, cell: (m) => (m.value ? bytes(m.value.size) : "none") },
];
const SHOWN = "time,key,value,partition";
const LIVE_ROWS = 500;

function Messages({ topic: t, live, onResend }: { topic: T; live: boolean; onResend: (r: Rec) => void }) {
  const c = useCluster();
  const s = useSearch({ strict: false }) as MsgSearch;
  const nav = useNavigate();
  const qc = useQueryClient();
  const [where, setWhere] = useState(s.where ?? "");
  const [at, setAt] = useState(s.at ?? "");
  const [tail, setTail] = useState<Rec[]>([]);
  const [tailErr, setTailErr] = useState<string | null>(null);
  const from = s.from ?? "latest";
  const limit = s.limit ?? 50;
  const params = useMemo(() => {
    const p: Record<string, string> = { from, limit: String(limit), ...whereQuery(s.where ?? "") };
    if (s.in && p.q) p.in = s.in;
    if (s.partition) p.partition = s.partition;
    if ((from === "offset" || from === "time") && s.at) p.at = from === "time" ? String(Date.parse(s.at)) : s.at;
    if (s.before) p.before = s.before;
    else if (s.after) p.after = s.after;
    return new URLSearchParams(p).toString();
  }, [from, limit, s.where, s.in, s.partition, s.at, s.before, s.after]);
  const base = `/clusters/${enc(c.id)}/topics/${enc(t.name)}`;
  const page = useQuery({ queryKey: [c.id, "messages", t.name, params], queryFn: () => api<Page>(`${base}/messages?${params}`), staleTime: Infinity, placeholderData: keepPreviousData });
  // A page position belongs to one set of choices: any change starts again.
  const set = (x: Partial<MsgSearch>) => nav({ to: ".", search: (old: MsgSearch) => ({ ...old, before: undefined, after: undefined, ...x }) });
  const p = page.data;
  const { older, newer } = p ?? {};
  const rows = live ? tail : (p?.records ?? []);
  // -1 while watching live: whatever is newest. A row picked there stays picked as others arrive above it.
  const [sel, setSel] = useRowKeys(rows.length, () => {});
  const r = rows[Math.min(Math.max(sel, 0), rows.length - 1)];
  useEffect(() => setSel(live ? -1 : 0), [p, live, setSel]);

  useEffect(() => {
    if (!live) return;
    setTail([]);
    setTailErr(null);
    const es = new EventSource(`/api${base}/tail?${params}`);
    es.onmessage = (e) => {
      const { records } = JSON.parse(e.data) as { records: Rec[] };
      // They come partition by partition: show them by time.
      records.sort((a, b) => b.timestamp - a.timestamp || b.offset - a.offset);
      setTail((old) => [...records, ...old].slice(0, LIVE_ROWS));
      setSel((i) => (i < 0 ? i : Math.min(i + records.length, LIVE_ROWS - 1)));
    };
    es.addEventListener("problem", (e) => setTailErr(JSON.parse((e as MessageEvent).data).error));
    return () => es.close();
  }, [live, base, params, setSel]);

  const log = useRef<HTMLDivElement>(null);
  useEffect(() => {
    // In braces: the call returns a promise in newer browsers, which React would take for a clean-up.
    log.current?.querySelector("[aria-selected=true]")?.scrollIntoView({ block: "nearest" });
  }, [sel]);
  const run = (e: React.FormEvent) => {
    e.preventDefault();
    set({ where: where || undefined, at: at || undefined });
    qc.invalidateQueries({ queryKey: [c.id, "messages", t.name] });
  };
  const turn = (e: KeyboardEvent) => {
    if ((e.target as HTMLElement).closest("input, textarea, select, [role=dialog]") || e.ctrlKey || e.metaKey || live) return;
    if (e.key === "[" && newer) set({ after: newer });
    if (e.key === "]" && older) set({ before: older });
  };
  useEffect(() => {
    addEventListener("keydown", turn);
    return () => removeEventListener("keydown", turn);
  });
  const names = (s.cols ?? SHOWN).split(",");
  const cols = COLS.filter((x) => names.includes(x.k));
  if (!cols.length) cols.push(...COLS.filter((x) => x.k === "value"));
  const dated = rows.some((m) => when(m.timestamp).length > 12);
  const grid = { gridTemplateColumns: cols.map((x) => (x.k === "time" && dated ? "184px" : x.w)).join(" ") };
  const pick = (k: string) => {
    const next = COLS.map((x) => x.k).filter((x) => (x === k) !== cols.some((y) => y.k === x)).join(",");
    nav({ to: ".", search: (old: MsgSearch) => ({ ...old, cols: next === SHOWN ? undefined : next }), replace: true });
  };
  const none = !rows.length && !live && !page.isFetching && !page.error && !p?.filtered && t.messages === 0;
  return (
    <div className={`page ${st.browser}`}>
      <form className="tools" onSubmit={run}>
        <label className={`field ${st.find}`}>
          <Icon name="search" />
          <input data-filter value={where} onChange={(e) => setWhere(e.target.value)} placeholder="Search messages, or a JSON field: status = PAID" aria-label="Filter messages" />
        </label>
        {where && !where.includes("=") && (
          <span className="field">
            <select aria-label="Search in" value={s.in ?? "any"} onChange={(e) => set({ in: e.target.value === "any" ? undefined : e.target.value })}>
              <option value="any">Anywhere</option>
              <option value="key">In the key</option>
              <option value="value">In the message</option>
              <option value="headers">In the headers</option>
            </select>
          </span>
        )}
        <span className="field">
          <select aria-label="Start from" value={from} onChange={(e) => set({ from: e.target.value === "latest" ? undefined : e.target.value })}>
            <option value="latest">Newest first</option>
            <option value="earliest">Oldest first</option>
            <option value="offset">From an offset</option>
            <option value="time">From a time</option>
          </select>
        </span>
        {from === "offset" && (
          <span className="field">
            <input aria-label="Offset to start from" value={at} onChange={(e) => setAt(e.target.value)} placeholder="Offset" style={{ width: 90 }} inputMode="numeric" />
          </span>
        )}
        {from === "time" && (
          <span className="field">
            <input aria-label="Time to start from" value={at} onChange={(e) => setAt(e.target.value)} type="datetime-local" step={1} />
          </span>
        )}
        <span className="field">
          <select aria-label="Partition" value={s.partition ?? ""} onChange={(e) => set({ partition: e.target.value || undefined })}>
            <option value="">All partitions</option>
            {t.partition_list.map((x) => (
              <option key={x.partition} value={x.partition}>
                Partition {x.partition}
              </option>
            ))}
          </select>
        </span>
        <button className="btn">Search</button>
        <details className={st.cols} onBlur={(e) => !e.currentTarget.contains(e.relatedTarget) && (e.currentTarget.open = false)} onKeyDown={(e) => e.key === "Escape" && (e.currentTarget.open = false)}>
          <summary className="btn">
            Columns
            <Icon name="down" />
          </summary>
          <div tabIndex={-1}>
            {COLS.map((x) => {
              const on = cols.includes(x);
              return (
                <label key={x.k} className="check">
                  <input type="checkbox" checked={on} disabled={on && cols.length === 1} onChange={() => pick(x.k)} />
                  {x.label}
                </label>
              );
            })}
          </div>
        </details>
      </form>
      <div className={`${st.panes} ${r ? st.both : ""}`}>
        <section className={`box ${st.list}`}>
          <div
            className={`${st.log} ${page.isPlaceholderData && !live ? st.old : ""}`}
            ref={log}
            role={rows.length ? "listbox" : "group"}
            aria-label="Messages"
            tabIndex={0}
            onKeyDown={(e) => {
              const d = { ArrowDown: 1, ArrowUp: -1 }[e.key];
              if (d) (e.preventDefault(), setSel((i) => Math.min(Math.max(i + d, 0), rows.length - 1)));
            }}
          >
            {rows.length > 0 && (
              <div className={`${st.row} ${st.h}`} style={grid} role="presentation">
                {cols.map((x) => (
                  <span key={x.k} className={x.cls === st.r ? st.r : ""} title={x.k === "time" ? "Your local time" : undefined}>
                    {x.label}
                  </span>
                ))}
              </div>
            )}
            {page.error && !live && (
              <div className={st.pad}>
                <ErrorNote error={page.error} retry={page.refetch} />
              </div>
            )}
            {rows.map((m, i) => (
              <div key={`${m.partition}-${m.offset}`} role="option" aria-selected={m === r} className={`${st.row} ${m === r ? st.sel : ""}`} style={grid} onClick={() => setSel(i)}>
                {cols.map((x) => (
                  <span key={x.k} className={x.cls}>
                    {x.cell(m)}
                  </span>
                ))}
              </div>
            ))}
            {none && <Empty bare pic="message" title="This topic has no messages yet"><p>Send one from here, or start an app that writes to it.</p></Empty>}
            {!rows.length && !live && page.isFetching && <Loading bare rows={9} />}
            {!rows.length && !none && !(page.isFetching && !live) && (live || !page.error) && (
              <div className="empty">
                {live
                  ? "Waiting for new messages."
                  : p?.filtered
                      ? older || newer
                        ? "Nothing matches in this part of the topic. Go on with Older or Newer."
                        : "Nothing matches."
                      : "No messages here."}
              </div>
            )}
          </div>
          <div className={st.foot}>
            <span role="status">
              {live ? (
                <>
                  {tailErr && <span className="bad">{tailErr} </span>}
                  Watching live, {plural(tail.length, s.where ? "match" : "message", s.where ? "matches" : "messages")} so far
                </>
              ) : page.isFetching ? (
                "Reading…"
              ) : p ? (
                <>
                  {plural(p.count, "message")}, {int(p.scanned)} scanned
                  {!!p.away?.length && <em>Partition {p.away.join(", ")} {p.away.length === 1 ? "does" : "do"} not answer, so {p.away.length === 1 ? "its" : "their"} messages are missing here.</em>}
                  {p.stopped === "time" ? <em>Stopped after 8 seconds. Pick a partition or narrow the search.</em> : p.stopped === "budget" ? <em>Stopped at the scan limit.</em> : p.truncated ? <em>The page is full at 1 MB.</em> : null}
                </>
              ) : null}
            </span>
            <button type="button" className="btn sm" disabled={!rows.length} title="Download these messages as JSON" onClick={() => download(`${t.name}.json`, JSON.stringify(rows, null, 2), "application/json")}>
              Export
            </button>
            <select aria-label="Messages per page" value={limit} onChange={(e) => set({ limit: Number(e.target.value) === 50 ? undefined : Number(e.target.value) })}>
              {(PAGES.includes(limit) ? PAGES : [limit, ...PAGES]).map((x) => (
                <option key={x} value={x}>
                  {x} per page
                </option>
              ))}
            </select>
            <button type="button" className="btn sm" disabled={live || !newer} onClick={() => set({ after: newer! })} title="Key: [" aria-keyshortcuts="[">
              Newer
            </button>
            <button type="button" className="btn sm" disabled={live || !older} onClick={() => set({ before: older! })} title="Key: ]" aria-keyshortcuts="]">
              Older
            </button>
          </div>
        </section>
        {r && <Detail key={`${r.partition}-${r.offset}`} r={r} topic={t.name} onResend={onResend} />}
      </div>
    </div>
  );
}

const raw = (b: Bytesish) => (b == null ? "" : b.decoded?.text ?? b.text ?? b.b64 ?? "");
function show(b: Bytesish, n: number) {
  if (b == null) return <span className="dim">null</span>;
  if (b.decoded) return b.decoded.text.slice(0, n);
  if (b.text == null) return <span className="dim">binary {b.b64!.slice(0, n)}</span>;
  return (connectPayload(b.text) ?? b.text).slice(0, n);
}
/** Kafka Connect's JSON converter puts the whole schema before each value; in the list only the value matters. */
function connectPayload(t: string) {
  const i = t.startsWith('{"schema":{') ? t.indexOf(',"payload":') : -1;
  return i < 0 ? null : t.slice(i + 11, t.endsWith("}") ? -1 : undefined);
}
/** A JSON object as "name value" pairs: in the list the words matter, not the quotes and brackets.
 *  Reads the text as it is, so long numbers keep every digit and a message cut short still shows.
 *  A field that only repeats the key is left out: the key is in the column beside it. */
function fields(b: Bytesish, key: string) {
  const t = show(b, 2000);
  if (typeof t !== "string" || !/^\s*\{/.test(t)) return typeof t === "string" ? t.slice(0, 400) : t;
  const out: React.ReactNode[] = [];
  let n = 0;
  let named = false; // the word before this one was a field name
  for (const [all, word, colon] of t.matchAll(/"((?:[^"\\]|\\.)*)"(\s*:)?|[[\]]|[^\s{}[\],"]+/g)) {
    if (named && !colon && key && word === key) out.pop();
    else out.push(colon ? <i key={n}>{word} </i> : `${word || all} `);
    named = !!colon;
    if (++n === 60) break;
  }
  return out.length ? out : t;
}
function isJson(s: string | undefined) {
  if (!s || !/^\s*[[{]/.test(s)) return false;
  try {
    JSON.parse(s);
    return true;
  } catch {
    return false;
  }
}

/** What a key or value is made of: "Avro, schema 12, shop.Order", "JSON", "Text". */
function kindOf(b: NonNullable<Bytesish>) {
  if (b.decoded) return [KIND[b.decoded.kind], `schema ${b.decoded.schema_id}`, b.decoded.message].filter(Boolean).join(", ");
  return b.text == null ? "Binary, shown as base64" : isJson(b.text) ? "JSON" : "Text";
}

/** The selected message in full. */
function Detail({ r, topic, onResend }: { r: Rec; topic: string; onResend: (r: Rec) => void }) {
  const c = useCluster();
  const v = r.value;
  const key = raw(r.key);
  const link = `${location.origin}/c/${enc(c.id)}/topics/${enc(topic)}?from=offset&at=${r.offset}&partition=${r.partition}&limit=1`;
  const bad = v?.decode_error ?? r.key?.decode_error;
  const why = c.writes ? cannotResend(r) : whyNot(c);
  return (
    <section className={`box ${st.detail}`} aria-label="Selected message">
      <header>
        <h2 className={key ? "" : "dim"} title={key.slice(0, 500)}>
          {r.key == null ? "No key" : key.slice(0, 200) || "Empty key"}
        </h2>
        <Copy text={raw(v)} title="Copy the message" />
        <Copy text={link} label="Link" title="Copy a link to this message" />
      </header>
      <div className={st.body} tabIndex={0}>
        <dl>
          <dt>Time</dt>
          <dd title="Your local time">{stamp(r.timestamp)}</dd>
          <dt>Partition, offset</dt>
          <dd>
            {r.partition}, {int(r.offset)}
          </dd>
          {r.key && kindOf(r.key) !== "Text" && (
            <>
              <dt>Key</dt>
              <dd>{kindOf(r.key)}</dd>
            </>
          )}
          <dt>Message</dt>
          <dd>{v ? `${kindOf(v)}, ${bytes(v.size)}` : "Null, a delete marker (tombstone)"}</dd>
        </dl>
        {r.headers.length > 0 && (
          <details open={r.headers.length <= 6}>
            <summary>{plural(r.headers.length, "header")}</summary>
            <dl>
              {r.headers.map(([k, h], i) => (
                <Fragment key={i}>
                  <dt>{k}</dt>
                  <dd>{h == null ? <span className="dim">null</span> : raw(h)}</dd>
                </Fragment>
              ))}
            </dl>
          </details>
        )}
        {bad && <div className="note bad">Not decoded: {bad}</div>}
        {[r.key, v, ...r.headers.map((h) => h[1])].some((b) => b?.masked) && <div className="note">A masking rule hides part of this message.</div>}
        {key.length > 30 && (
          <div>
            <span className="lbl">Whole key</span>
            <pre className={`pre ${st.longKey}`} tabIndex={0}>{key}</pre>
          </div>
        )}
        <pre className="pre" tabIndex={0}>
          {v == null ? <span className="j-l">null</span> : <JsonText text={raw(v)} />}
        </pre>
        {v?.cut && !v.decoded && <p className="dim small">Only the first part of this message is shown and copied. The whole message is {bytes(v.size)}.</p>}
      </div>
      <button className="btn" disabled={!!why} title={why ?? ""} onClick={() => onResend(r)}>
        Send again
      </button>
    </section>
  );
}

type PartAction = { kind: "add" } | { kind: "trim"; p: number | null } | { kind: "move"; p: number; replicas: number[] };

function Partitions({ t }: { t: T }) {
  const c = useCluster();
  const rows = useMemo(() => t.partition_list.map((p) => ({ ...p, messages: p.end == null || p.start == null ? null : p.end - p.start })), [t]);
  const { sorted, th, key, down } = useSort(rows, "partition");
  const { shown, pager } = usePage(sorted, `${key} ${down}`);
  const [act, setAct] = useState<PartAction | null>(null);
  const many = (useOverview(c.id).data?.brokers ?? 1) > 1;
  const tiered = rows.some((p) => p.local != null);
  const most = Math.max(1, ...rows.map((p) => p.bytes ?? 0));
  return (
    <>
      {c.writes && (
        <div className="tools">
          <button className="btn" onClick={() => setAct({ kind: "add" })}>
            <Icon name="plus" />
            Add partitions
          </button>
          <button className="btn" onClick={() => setAct({ kind: "trim", p: null })} disabled={t.internal}>
            <Icon name="trash" />
            Delete messages
          </button>
        </div>
      )}
      <div className="box scroll" tabIndex={0}>
        <table className="t">
          <thead>
            <tr>
              {th("partition", "partition")}
              {th("leader", "leader")}
              <th title="Replicas: the brokers that hold a copy">copies on brokers</th>
              {th("start", "first offset", true)}
              {tiered && <th className="r" title="Older messages are only in object storage">on brokers from</th>}
              {th("end", "next offset", true)}
              {th("messages", compacted(t) ? "messages, at most" : "messages", true)}
              {th("bytes", "size")}
              {c.writes && <th><span className="sr">Actions</span></th>}
            </tr>
          </thead>
          <tbody>
            {shown.map((p) => {
              const late = p.replicas.filter((x) => !p.isr.includes(x));
              return (
                <tr key={p.partition}>
                  <td>
                    <b>{p.partition}</b>
                  </td>
                  <td>{p.leader < 0 ? <span className="pill bad">no leader</span> : `Broker ${p.leader}`}</td>
                  <td>
                    {p.replicas.join(", ")}{" "}
                    {late.length ? (
                      <span className="pill warn" title={`In sync: ${p.isr.join(", ") || "none"}`}>
                        {late.join(", ")} not in sync
                      </span>
                    ) : (
                      <span className="dim">in sync</span>
                    )}
                  </td>
                  <td className="n">{int(p.start)}</td>
                  {tiered && <td className="n">{p.local == null ? "–" : int(p.local)}</td>}
                  <td className="n">{int(p.end)}</td>
                  <td className="n">
                    <b>{int(p.messages)}</b>
                  </td>
                  <td className={st.size}>
                    {bytes(p.bytes)}
                    <span className="meter">
                      <i style={{ width: `${((p.bytes ?? 0) / most) * 100}%` }} />
                    </span>
                  </td>
                  {c.writes && (
                    <td className={`r ${st.rowActs}`}>
                      {many && c.manages && (
                        <button className="link" onClick={() => setAct({ kind: "move", p: p.partition, replicas: p.replicas })}>
                          Move
                        </button>
                      )}
                      <button className="link" disabled={t.internal} onClick={() => setAct({ kind: "trim", p: p.partition })}>
                        Delete messages
                      </button>
                    </td>
                  )}
                </tr>
              );
            })}
          </tbody>
        </table>
        {pager}
      </div>
      {act && <PartitionDialog t={t} act={act} onClose={() => setAct(null)} />}
    </>
  );
}

/** Add partitions, delete records up to an offset, or move one partition's replicas. */
function PartitionDialog({ t, act, onClose }: { t: T; act: PartAction; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const [done, setDone] = useState<string | null>(null);
  const base = `/clusters/${enc(c.id)}/topics/${enc(t.name)}`;
  const one = act.kind === "trim" && act.p != null ? t.partition_list.find((x) => x.partition === act.p) : undefined;
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    setErr(null);
    try {
      if (act.kind === "add") {
        await api(`${base}/partitions`, "POST", { count: Number(f.count) });
        setDone(`${t.name} now has ${f.count} partitions.`);
      } else if (act.kind === "trim") {
        const r = await api<{ partitions: { partition: number; low_watermark: number }[] }>(`${base}/delete-records`, "POST", { partition: act.p, offset: f.offset === "" ? -1 : Number(f.offset) });
        setDone(`Deleted. Messages now start at ${r.partitions.map((x) => `offset ${int(x.low_watermark)} in partition ${x.partition}`).join(", ")}.`);
      } else {
        const replicas = f.replicas.split(/[\s,]+/).filter(Boolean).map(Number);
        await api(`${base}/reassign`, "POST", { partition: act.p, replicas });
        setDone("The move has started. The list of copies changes when it finishes.");
      }
      qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
    }
  };
  const title = act.kind === "add" ? `Add partitions to ${t.name}` : act.kind === "trim" ? `Delete messages from ${t.name}${act.p != null ? `, partition ${act.p}` : ""}` : `Move partition ${act.p} of ${t.name}`;
  return (
    <Modal title={title} onClose={onClose}>
      <form className="form" onSubmit={submit}>
        {act.kind === "add" && (
          <>
            <p>Partitions can only be added, never removed. The key decides the partition, so messages with the same key may land in a new partition from now on.</p>
            <label>
              New total
              <input name="count" type="number" min={t.partitions + 1} defaultValue={t.partitions + 1} required autoFocus />
            </label>
          </>
        )}
        {act.kind === "trim" && (
          <>
            <p>Messages before the offset are deleted for good. Leave it empty to delete everything{act.p == null ? " in every partition" : ""}.</p>
            <label>
              Delete before offset
              <input name="offset" type="number" min={one?.start ?? 0} max={one?.end ?? undefined} placeholder={one?.end != null ? `the end (${one.end})` : "the end of each partition"} autoFocus disabled={act.p == null} />
            </label>
          </>
        )}
        {act.kind === "move" && (
          <label>
            Brokers that should hold a copy (replicas), by id, leader first
            <input name="replicas" defaultValue={act.replicas.join(", ")} required autoFocus />
          </label>
        )}
        <ErrorNote error={err} />
        {done && <div className="note">{done}</div>}
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          {!done && <button className={act.kind === "trim" ? "btn danger" : "btn go"}>{act.kind === "add" ? "Add" : act.kind === "trim" ? "Delete messages" : "Move"}</button>}
        </div>
      </form>
    </Modal>
  );
}

type Consumer = { group: string; state: string; members: number; lag: number; offsets: { partition: number; committed: number; end: number; lag: number }[] };

function Consumers({ topic }: { topic: string }) {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "consumers", topic], queryFn: () => api<{ groups: Consumer[] }>(`/clusters/${enc(c.id)}/topics/${enc(topic)}/consumers`), refetchInterval: 5000 });
  const [open, setOpen] = useState<string | null>(null);
  if (q.error) return <ErrorNote error={q.error} retry={q.refetch} />;
  if (!q.data) return <Loading />;
  if (!q.data.groups.length) return <div className={`box empty ${st.wrap}`}>No consumer group has committed offsets on {topic}.</div>;
  return (
    <div className="box scroll" tabIndex={0}>
      <table className="t">
        <thead>
          <tr>
            <th>consumer group</th>
            <th>state</th>
            <th className="r">members</th>
            <th className="r" title="Lag: messages not read yet">
              waiting
            </th>
            <th className="r">partitions</th>
            <th><span className="sr">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          {q.data.groups.map((g) => (
            <Fragment key={g.group}>
              <tr className="click" onClick={() => setOpen(open === g.group ? null : g.group)}>
                <td className="trunc">
                  <div className="name">
                    <Tile icon="group" />
                    <div>
                      <Link to="/c/$cluster/groups/$group" params={{ cluster: c.id, group: g.group }} onClick={(e) => e.stopPropagation()}>
                        {g.group}
                      </Link>
                    </div>
                  </div>
                </td>
                <td>
                  <span className={`pill ${g.members ? "ok" : g.lag ? "warn" : ""}`}>{groupState(g.state)}</span>
                </td>
                <td className="n">{g.members}</td>
                <td className="n">
                  <b>{int(g.lag)}</b>
                </td>
                <td className="n">{g.offsets.length}</td>
                <td className={`r ${st.rowActs}`}>
                  <button className="link" aria-expanded={open === g.group}>
                    {open === g.group ? "Hide partitions" : "Show partitions"}
                  </button>
                </td>
              </tr>
              {open === g.group && (
                <tr>
                  <td colSpan={6} className={st.nested}>
                    <table className="t">
                      <thead>
                        <tr>
                          <th>partition</th>
                          <th className="r">committed offset</th>
                          <th className="r">next offset</th>
                          <th className="r">waiting</th>
                        </tr>
                      </thead>
                      <tbody>
                        {[...g.offsets].sort((a, b) => a.partition - b.partition).map((o) => (
                          <tr key={o.partition}>
                            <td>{o.partition}</td>
                            <td className="n">{int(o.committed)}</td>
                            <td className="n">{int(o.end)}</td>
                            <td className="n">{int(o.lag)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </td>
                </tr>
              )}
            </Fragment>
          ))}
        </tbody>
      </table>
    </div>
  );
}

type Acl = { principal: string; host: string; operation: string; permission: string; name: string; pattern: string };

/** ACLs that apply to this topic: on its name, on a matching prefix, or on every topic (*). */
function Acls({ topic }: { topic: string }) {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "acls", topic], queryFn: () => api<{ authorizer: boolean; acls: Acl[] }>(`/clusters/${enc(c.id)}/topics/${enc(topic)}/acls`) });
  const { sorted, th } = useSort(q.data?.acls ?? [], "principal");
  if (q.error) return <ErrorNote error={q.error} retry={q.refetch} />;
  if (!q.data) return <Loading />;
  if (!q.data.authorizer) return <div className={`box empty ${st.wrap}`}>This cluster runs without an authorizer: every client can use {topic}.</div>;
  if (!q.data.acls.length) return <div className={`box empty ${st.wrap}`}>No ACL applies to {topic}.</div>;
  return (
    <>
      <p className="dim">The access rules (ACLs) that apply to this topic. Change them under Security.</p>
      <div className="box scroll" tabIndex={0}>
        <table className="t">
          <thead>
            <tr>
              {th("principal", "who")}
              {th("permission", "permission")}
              {th("operation", "operation")}
              {th("host", "from host")}
              {th("name", "rule is on")}
              {th("pattern", "pattern")}
            </tr>
          </thead>
          <tbody>
            {sorted.map((a, i) => (
              <tr key={i}>
                <td className="trunc">
                  <div className="name">
                    <Tile icon="user" />
                    <b className={st.cut} title={a.principal}>
                      {a.principal}
                    </b>
                  </div>
                </td>
                <td>
                  <span className={`pill ${a.permission === "deny" ? "bad" : "ok"}`}>{a.permission}</span>
                </td>
                <td>{a.operation}</td>
                <td>{a.host === "*" ? "anywhere" : a.host}</td>
                <td className="trunc" title={a.name}>
                  {a.name === "*" ? "every topic (*)" : a.name}
                </td>
                <td className="dim">{a.pattern === "prefixed" ? "prefixed: every topic starting with it" : a.name === "*" ? "every topic" : "literal: this topic only"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}

function DeleteTopic({ topic, onClose }: { topic: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/topics/${enc(topic)}`, "DELETE");
      announce("Topic deleted", topic);
      await qc.invalidateQueries({ queryKey: [c.id, "topics"], exact: true, refetchType: "all" }); // the list must not show it again
      await nav({ to: "/c/$cluster/topics", params: { cluster: c.id } });
      qc.removeQueries({ queryKey: [c.id, "topic", topic] });
      qc.removeQueries({ queryKey: [c.id, "messages", topic] });
      qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete ${topic}`} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), typed === topic && go())}>
        <p>This deletes the topic and every message in it, and cannot be undone. Type the topic name to confirm.</p>
        <label>
          Topic name
          <input value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus autoComplete="off" />
        </label>
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" disabled={typed !== topic}>
            Delete topic
          </button>
        </div>
      </form>
    </Modal>
  );
}
