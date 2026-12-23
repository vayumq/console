// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// One topic: messages (log + pager, filters, live tail, produce), partitions, consumers, config.

import { Fragment, useEffect, useMemo, useState } from "react";
import { useNavigate, useParams, useSearch } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Bytesish, type Config, type Page, type Rec, type Topic as T } from "./api";
import type { MsgSearch } from "./main";
import { PathBar, useCluster, useOverview, useRowKeys, useTopics } from "./shell";
import { ErrorNote, JsonText, Modal, download, useSort } from "./ui";
import { bytes, clock, duration, int, plural, stamp } from "./format";
import st from "./topic.module.css";

const TABS = ["messages", "partitions", "consumers", "config", "acls"] as const;

export const useTopic = (c: string, t: string) =>
  useQuery({ queryKey: [c, "topic", t], queryFn: () => api<T>(`/clusters/${enc(c)}/topics/${enc(t)}`), refetchInterval: 10000, enabled: !!t });

export function Topic() {
  const c = useCluster();
  const { topic } = useParams({ strict: false }) as { topic: string };
  const search = useSearch({ strict: false }) as MsgSearch;
  const nav = useNavigate();
  const q = useTopic(c.id, topic);
  const tab = (TABS as readonly string[]).includes(search.tab ?? "") ? search.tab! : "messages";
  const [produce, setProduce] = useState<Partial<Rec> | null>(null);
  const [del, setDel] = useState(false);
  const t = q.data;
  const meta = t ? `${plural(t.partitions, "partition")} · rf ${t.replication} · ${duration(t.retention_ms)}${t.cleanup_policy?.includes("compact") ? " · compacted" : ""}` : "";
  return (
    <>
      <PathBar parts={[["topics", `/c/${enc(c.id)}/topics`], topic]} meta={meta}>
        <button className="btn" disabled={!c.writes} title={c.writes ? "" : "Read-only console"} onClick={() => setProduce({})}>
          Produce
        </button>
        <button className="btn danger" disabled={!c.writes || t?.internal} onClick={() => setDel(true)}>
          Delete
        </button>
      </PathBar>
      <div className={st.tabs} role="tablist">
        {TABS.map((x) => (
          <button key={x} role="tab" aria-selected={x === tab} className={x === tab ? st.on : ""} onClick={() => nav({ to: ".", search: { tab: x === "messages" ? undefined : x } })}>
            {x}
          </button>
        ))}
      </div>
      {q.error ? (
        <div className={st.pad}>
          <ErrorNote error={q.error} />
        </div>
      ) : !t ? null : tab === "messages" ? (
        <Messages topic={t} onResend={(r) => setProduce(r)} />
      ) : tab === "partitions" ? (
        <Partitions t={t} />
      ) : tab === "consumers" ? (
        <Consumers topic={topic} />
      ) : tab === "acls" ? (
        <Acls topic={topic} />
      ) : (
        <Configs configs={t.configs} edit={c.writes ? `/clusters/${enc(c.id)}/topics/${enc(topic)}/configs` : null} queryKey={[c.id, "topic", topic]} />
      )}
      {produce && <Produce topic={topic} partitions={t?.partitions ?? 1} init={produce} onClose={() => setProduce(null)} />}
      {del && <DeleteTopic topic={topic} onClose={() => setDel(false)} />}
    </>
  );
}

/** "Messages" in the sidebar: the same view with a topic picker. */
export function MessagesPage() {
  const c = useCluster();
  const search = useSearch({ strict: false }) as MsgSearch & { topic?: string };
  const nav = useNavigate();
  const topics = useTopics(c.id).data?.topics ?? [];
  const name = search.topic ?? [...topics].filter((t) => !t.internal).sort((a, b) => b.messages - a.messages)[0]?.name;
  const t = useTopic(c.id, name ?? "");
  return (
    <>
      <PathBar parts={["messages"]}>
        <label className="field">
          topic
          <select value={name ?? ""} onChange={(e) => nav({ to: ".", search: { topic: e.target.value } })}>
            {topics.map((x) => (
              <option key={x.name}>{x.name}</option>
            ))}
          </select>
        </label>
      </PathBar>
      {t.error && (
        <div className={st.pad}>
          <ErrorNote error={t.error} />
        </div>
      )}
      {name && t.data && <Messages key={name} topic={t.data} />}
    </>
  );
}

/** `status = PAID` or `value.amount.currency = INR` -> JSON field filter; anything else is text. */
export function whereQuery(where: string): Record<string, string> {
  const m = /^\s*(?:value\.)?([\w$-]+(?:\.[\w$-]+)*)\s*=\s*(.*?)\s*$/.exec(where);
  if (m) return { path: m[1], eq: m[2].replace(/^"(.*)"$/, "$1") };
  return where.trim() ? { q: where.trim() } : {};
}

function Messages({ topic: t, onResend }: { topic: T; onResend?: (r: Rec) => void }) {
  const c = useCluster();
  const s = useSearch({ strict: false }) as MsgSearch;
  const nav = useNavigate();
  const [where, setWhere] = useState(s.where ?? "");
  const [at, setAt] = useState(s.at ?? "");
  const [tail, setTail] = useState<Rec[] | null>(null);
  const [tailErr, setTailErr] = useState<string | null>(null);
  const from = s.from ?? "latest";
  const limit = s.limit ?? 50;
  const params = useMemo(() => {
    const p: Record<string, string> = { from, limit: String(limit), ...whereQuery(s.where ?? "") };
    if (s.in && p.q) p.in = s.in;
    if (s.partition) p.partition = s.partition;
    if ((from === "offset" || from === "time") && s.at) p.at = from === "time" ? String(Date.parse(s.at)) : s.at;
    return new URLSearchParams(p).toString();
  }, [from, limit, s.where, s.in, s.partition, s.at]);
  const base = `/clusters/${enc(c.id)}/topics/${enc(t.name)}`;
  const page = useQuery({ queryKey: [c.id, "messages", t.name, params], queryFn: () => api<Page>(`${base}/messages?${params}`), staleTime: Infinity });
  const set = (x: Partial<MsgSearch>) => nav({ to: ".", search: (old: MsgSearch) => ({ ...old, ...x }) });
  const tailing = tail != null;

  // Live tail: new records on top, as they arrive.
  useEffect(() => {
    if (!tailing) return;
    const es = new EventSource(`/api${base}/tail?${params}`);
    es.onmessage = (e) => {
      const v = JSON.parse(e.data) as { records: Rec[] };
      setTail((old) => [...v.records.reverse(), ...(old ?? [])].slice(0, 500));
    };
    es.addEventListener("problem", (e) => setTailErr(JSON.parse((e as MessageEvent).data).error));
    return () => es.close();
  }, [tailing, base, params]);

  const rows = tail ?? page.data?.records ?? [];
  const [sel, setSel] = useRowKeys(rows.length, () => {});
  useEffect(() => setSel(0), [page.data, tailing, setSel]);
  const r = rows[Math.min(sel, rows.length - 1)];
  const run = (e: React.FormEvent) => {
    e.preventDefault();
    if ((s.where ?? "") === where && (s.at ?? "") === at) page.refetch();
    else set({ where: where || undefined, at: at || undefined });
  };
  const p = page.data;
  return (
    <div className={st.msgs}>
      <form className={st.qline} onSubmit={run}>
        <label className="field">
          from
          <select value={from} onChange={(e) => set({ from: e.target.value === "latest" ? undefined : e.target.value })}>
            <option value="latest">newest</option>
            <option value="earliest">oldest</option>
            <option value="offset">offset</option>
            <option value="time">time</option>
          </select>
        </label>
        {from === "offset" && (
          <label className="field">
            at
            <input value={at} onChange={(e) => setAt(e.target.value)} placeholder="0" style={{ width: 90 }} inputMode="numeric" />
          </label>
        )}
        {from === "time" && (
          <label className="field">
            since
            <input value={at} onChange={(e) => setAt(e.target.value)} type="datetime-local" step={1} />
          </label>
        )}
        <label className="field">
          partition
          <select value={s.partition ?? ""} onChange={(e) => set({ partition: e.target.value || undefined })}>
            <option value="">all</option>
            {t.partition_list.map((x) => (
              <option key={x.partition}>{x.partition}</option>
            ))}
          </select>
        </label>
        <label className={`field ${st.big}`}>
          where
          <input data-filter value={where} onChange={(e) => setWhere(e.target.value)} placeholder="text anywhere, or a JSON field: status = PAID" aria-label="Filter messages" />
        </label>
        {where && !where.includes("=") && (
          <label className="field">
            in
            <select value={s.in ?? "any"} onChange={(e) => set({ in: e.target.value === "any" ? undefined : e.target.value })}>
              <option>any</option>
              <option>key</option>
              <option>value</option>
              <option>headers</option>
            </select>
          </label>
        )}
        <button className="btn go">Run</button>
        <button type="button" className={`btn ${tailing ? "on" : ""}`} onClick={() => (setTailErr(null), setTail(tailing ? null : []))} aria-pressed={tailing}>
          {tailing ? "Stop tail" : "Live tail"}
        </button>
      </form>
      <div className={st.log}>
        <div className={`${st.row} ${st.h}`}>
          <span>time</span>
          <span>p</span>
          <span>offset</span>
          <span>key</span>
          <span>value</span>
          <span className={st.r}>bytes</span>
        </div>
        {page.error && !tailing && (
          <div className={st.pad}>
            <ErrorNote error={page.error} />
          </div>
        )}
        {rows.map((m, i) => (
          <div key={`${m.partition}-${m.offset}`} className={`${st.row} ${m === r ? st.sel : ""}`} onClick={() => setSel(i)}>
            <span>{clock(m.timestamp)}</span>
            <span className="dim">p{m.partition}</span>
            <span>{m.offset}</span>
            <span>{show(m.key, 60)}</span>
            <span>{show(m.value, 400)}</span>
            <span className={`dim ${st.r}`}>{m.value?.size ?? "null"}</span>
          </div>
        ))}
        <div className={`${st.row} ${st.foot}`}>
          <span>…</span>
          <span />
          <span />
          <span />
          <span>
            {tailing ? (
              <>
                {tailErr ? <span className="bad">{tailErr} · </span> : null}tailing{s.where ? " matching records" : ""} · {plural(tail.length, "record")} so far
              </>
            ) : page.isFetching ? (
              "reading…"
            ) : p ? (
              <>
                {plural(p.count, "record")} · scanned {int(p.scanned)}
                {p.stopped === "budget" ? " (scan limit: narrow the filter or pick a partition)" : p.stopped === "time" ? " (time limit)" : p.truncated ? " (1 MB page limit)" : ""}
                {p.count >= limit && limit < 500 && (
                  <>
                    {" · "}
                    <button type="button" className="link" onClick={() => set({ limit: Math.min(500, limit * 2) })}>
                      show {Math.min(500, limit * 2)}
                    </button>
                  </>
                )}
                {" · "}
                <button type="button" className="link" onClick={() => download(`${t.name}.json`, JSON.stringify(rows, null, 2), "application/json")}>
                  export json
                </button>
              </>
            ) : null}
          </span>
          <span />
        </div>
      </div>
      {r && <Pager r={r} topic={t.name} onResend={onResend} />}
    </div>
  );
}

const raw = (b: Bytesish) => (b == null ? "" : b.decoded?.text ?? b.text ?? b.b64 ?? "");
function show(b: Bytesish, n: number) {
  if (b == null) return <span className="dim">null</span>;
  if (b.decoded) return b.decoded.text.slice(0, n);
  if (b.text == null) return <span className="dim">binary · {b.b64!.slice(0, n)}</span>;
  return b.text.slice(0, n);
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

function Pager({ r, topic, onResend }: { r: Rec; topic: string; onResend?: (r: Rec) => void }) {
  const c = useCluster();
  const [copied, setCopied] = useState("");
  const v = r.value;
  const json = !!v?.decoded || isJson(v?.text);
  const copy = (what: string, s: string) => navigator.clipboard.writeText(s).then(() => (setCopied(what), setTimeout(() => setCopied(""), 1200)));
  const link = `${location.origin}/c/${enc(c.id)}/topics/${enc(topic)}?from=offset&at=${r.offset}&partition=${r.partition}&limit=1`;
  return (
    <div className={st.pager}>
      <div className={st.val}>
        <div className={st.hd}>
          <span>
            p{r.partition} @ {r.offset}
          </span>
          <span>{stamp(r.timestamp)}</span>
          <span>
            {v == null ? "tombstone" : v.decoded ? `${v.decoded.kind} · schema ${v.decoded.schema_id}` : v.text == null ? "binary, base64" : json ? "json" : "text"} · {v?.size ?? 0} B{v?.cut && !v.decoded ? " (cut)" : ""}
          </span>
          <div className={st.acts}>
            <button className="chip" onClick={() => copy("value", raw(v))}>
              {copied === "value" ? "copied" : "copy"}
            </button>
            <button className="chip" onClick={() => copy("link", link)}>
              {copied === "link" ? "copied" : "link"}
            </button>
            {onResend && c.writes && !v?.decoded && !r.key?.decoded && (
              <button className="chip" onClick={() => onResend(r)}>
                send again
              </button>
            )}
          </div>
        </div>
        {v?.decode_error && <div className="bad small" style={{ marginTop: 8 }}>Not decoded: {v.decode_error}</div>}
        <pre className={st.pre}>{v == null ? <span className="dim">null</span> : json ? <JsonText text={raw(v)} /> : raw(v)}</pre>
      </div>
      <div className={st.meta}>
        <span className="lbl">key</span>
        <dl>
          <dt>{r.key == null ? "" : r.key.decoded ? r.key.decoded.kind : r.key.text != null ? "text" : "base64"}</dt>
          <dd>{r.key == null ? <span className="dim">null</span> : raw(r.key)}</dd>
        </dl>
        <div className="lbl" style={{ marginTop: 14 }}>
          headers · {r.headers.length}
        </div>
        <dl>
          {r.headers.map(([k, h], i) => (
            <Fragment key={i}>
              <dt title={k}>{k}</dt>
              <dd title={raw(h)}>{h == null ? <span className="dim">null</span> : raw(h)}</dd>
            </Fragment>
          ))}
        </dl>
      </div>
    </div>
  );
}

type PartAction = { kind: "add" } | { kind: "trim"; p: number | null } | { kind: "move"; p: number; replicas: number[] };

function Partitions({ t }: { t: T }) {
  const c = useCluster();
  const rows = useMemo(() => t.partition_list.map((p) => ({ ...p, messages: p.end - p.start })), [t]);
  const { sorted, th } = useSort(rows, "partition");
  const [act, setAct] = useState<PartAction | null>(null);
  const many = (useOverview(c.id).data?.brokers ?? 1) > 1;
  return (
    <div className={st.pad}>
      {c.writes && (
        <div className={st.cfgbar}>
          <button className="btn" onClick={() => setAct({ kind: "add" })}>
            Add partitions
          </button>
          <button className="btn" onClick={() => setAct({ kind: "trim", p: null })} disabled={t.internal}>
            Delete records
          </button>
        </div>
      )}
      <table className="t">
        <thead>
          <tr>
            {th("partition", "partition")}
            {th("leader", "leader", true)}
            <th>replicas</th>
            <th>in sync</th>
            {th("start", "start", true)}
            {th("end", "end", true)}
            {th("messages", "messages", true)}
            {th("bytes", "size", true)}
            {c.writes && <th />}
          </tr>
        </thead>
        <tbody>
          {sorted.map((p) => (
            <tr key={p.partition}>
              <td className="mono">{p.partition}</td>
              <td className={`n ${p.leader < 0 ? "bad" : ""}`}>{p.leader < 0 ? "none" : p.leader}</td>
              <td className="mono small">{p.replicas.join(", ")}</td>
              <td className={`mono small ${p.isr.length < p.replicas.length ? "warn" : ""}`}>{p.isr.join(", ")}</td>
              <td className="n">{int(p.start)}</td>
              <td className="n">{int(p.end)}</td>
              <td className="n">{int(p.messages)}</td>
              <td className="n">{bytes(p.bytes)}</td>
              {c.writes && (
                <td className="r">
                  {many && (
                    <button className="link dim small" onClick={() => setAct({ kind: "move", p: p.partition, replicas: p.replicas })}>
                      move
                    </button>
                  )}
                  {"  "}
                  <button className="link dim small" disabled={t.internal} onClick={() => setAct({ kind: "trim", p: p.partition })}>
                    delete records
                  </button>
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
      {act && <PartitionDialog t={t} act={act} onClose={() => setAct(null)} />}
    </div>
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
        setDone(`Deleted. New start: ${r.partitions.map((x) => `p${x.partition} @ ${x.low_watermark}`).join(", ")}`);
      } else {
        const replicas = f.replicas.split(/[\s,]+/).filter(Boolean).map(Number);
        await api(`${base}/reassign`, "POST", { partition: act.p, replicas });
        setDone("Reassignment started; the replicas list updates when it finishes.");
      }
      qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
    }
  };
  const title = act.kind === "add" ? `Add partitions to ${t.name}` : act.kind === "trim" ? `Delete records from ${t.name}${act.p != null ? ` p${act.p}` : ""}` : `Move ${t.name} p${act.p}`;
  return (
    <Modal title={title} onClose={onClose}>
      <form className="form" onSubmit={submit}>
        {act.kind === "add" && (
          <>
            <p className="small">Partitions can only be added. Keys map to partitions by hash, so records with the same key may land in a new partition from now on.</p>
            <label>
              New total
              <input name="count" type="number" min={t.partitions + 1} defaultValue={t.partitions + 1} required autoFocus />
            </label>
          </>
        )}
        {act.kind === "trim" && (
          <>
            <p className="small">Records before the offset are deleted for good. Leave it empty to delete everything{act.p == null ? " in every partition" : ""}.</p>
            <label>
              Delete before offset
              <input name="offset" type="number" min={one?.start ?? 0} max={one?.end} placeholder={one ? `end (${one.end})` : "end of each partition"} autoFocus disabled={act.p == null} />
            </label>
          </>
        )}
        {act.kind === "move" && (
          <label>
            Replicas, broker ids, leader first
            <input name="replicas" defaultValue={act.replicas.join(", ")} required autoFocus />
          </label>
        )}
        <ErrorNote error={err} />
        {done && <div className="note">{done}</div>}
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          {!done && <button className={act.kind === "trim" ? "btn danger" : "btn go"}>{act.kind === "add" ? "Add" : act.kind === "trim" ? "Delete records" : "Move"}</button>}
        </div>
      </form>
    </Modal>
  );
}

type Consumer = { group: string; state: string; members: number; lag: number; offsets: { partition: number; offset: number; end: number; lag: number }[] };

function Consumers({ topic }: { topic: string }) {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "consumers", topic], queryFn: () => api<{ groups: Consumer[] }>(`/clusters/${enc(c.id)}/topics/${enc(topic)}/consumers`), refetchInterval: 5000 });
  const [open, setOpen] = useState<string | null>(null);
  if (q.error) return <div className={st.pad}><ErrorNote error={q.error} /></div>;
  if (!q.data) return <div className={`${st.pad} dim`}>…</div>;
  if (!q.data.groups.length) return <div className={`${st.pad} dim`}>No consumer group has committed offsets on {topic}.</div>;
  return (
    <div className={st.pad}>
      <table className="t">
        <thead>
          <tr>
            <th>group</th>
            <th>state</th>
            <th className="r">members</th>
            <th className="r">behind</th>
            <th className="r">partitions</th>
          </tr>
        </thead>
        <tbody>
          {q.data.groups.map((g) => (
            <Fragment key={g.group}>
              <tr className="click" onClick={() => setOpen(open === g.group ? null : g.group)} aria-expanded={open === g.group}>
                <td>
                  <span className="dim mono">{open === g.group ? "− " : "+ "}</span>
                  {g.group}
                </td>
                <td className="dim">{g.state.toLowerCase()}</td>
                <td className="n">{g.members}</td>
                <td className="n">{int(g.lag)}</td>
                <td className="n">{g.offsets.length}</td>
              </tr>
              {open === g.group && (
                <tr>
                  <td colSpan={5} className={st.nested}>
                    <table className="t">
                      <thead>
                        <tr>
                          <th>partition</th>
                          <th className="r">committed</th>
                          <th className="r">end</th>
                          <th className="r">behind</th>
                        </tr>
                      </thead>
                      <tbody>
                        {[...g.offsets].sort((a, b) => a.partition - b.partition).map((o) => (
                          <tr key={o.partition}>
                            <td className="mono">{o.partition}</td>
                            <td className="n">{int(o.offset)}</td>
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
  if (q.error) return <div className={st.pad}><ErrorNote error={q.error} /></div>;
  if (!q.data) return <div className={`${st.pad} dim`}>…</div>;
  if (!q.data.authorizer) return <div className={`${st.pad} dim`}>This cluster runs without an authorizer: every client can use {topic}.</div>;
  if (!q.data.acls.length) return <div className={`${st.pad} dim`}>No ACL applies to {topic}.</div>;
  return (
    <div className={st.pad}>
      <table className="t">
        <thead>
          <tr>
            {th("principal", "principal")}
            {th("permission", "permission")}
            {th("operation", "operation")}
            {th("host", "host")}
            {th("name", "resource")}
            {th("pattern", "pattern")}
          </tr>
        </thead>
        <tbody>
          {sorted.map((a, i) => (
            <tr key={i}>
              <td className="mono small">{a.principal}</td>
              <td className={a.permission === "deny" ? "bad" : ""}>{a.permission}</td>
              <td>{a.operation}</td>
              <td className="mono small">{a.host}</td>
              <td className="mono small">{a.name}</td>
              <td className="dim">{a.pattern}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** Config table; with `edit`, overrides can be set and reset (PATCH {set, delete}). */
export function Configs({ configs, edit, queryKey }: { configs: Config[]; edit: string | null; queryKey: unknown[] }) {
  const [text, setText] = useState("");
  const [onlySet, setOnlySet] = useState(false);
  const [editing, setEditing] = useState<Config | null>(null);
  const rows = configs.filter((x) => x.name.includes(text.trim()) && (!onlySet || x.source === "topic" || x.source.includes("dynamic")));
  return (
    <div className={st.pad}>
      <div className={st.cfgbar}>
        <label className="field" style={{ width: 320 }}>
          /
          <input data-filter value={text} onChange={(e) => setText(e.target.value)} placeholder="filter by name" />
        </label>
        <button className={`chip ${onlySet ? "on" : ""}`} onClick={() => setOnlySet(!onlySet)} aria-pressed={onlySet}>
          overrides only
        </button>
      </div>
      <table className="t">
        <thead>
          <tr>
            <th>name</th>
            <th>value</th>
            <th>source</th>
            {edit && <th />}
          </tr>
        </thead>
        <tbody>
          {rows.map((x) => (
            <tr key={x.name} title={x.doc ?? ""}>
              <td className={x.source === "topic" ? "" : "dim"}>{x.name}</td>
              <td className="mono small trunc">
                {x.sensitive ? "(hidden)" : x.value ?? "null"}
                {/\.ms$/.test(x.name) && x.value && Math.abs(Number(x.value)) >= 1000 ? <span className="dim"> · {duration(x.value)}</span> : null}
              </td>
              <td className={x.source === "topic" ? "warn small" : "dim small"}>{x.source}</td>
              {edit && (
                <td className="r">
                  {!x.read_only && (
                    <button className="link dim small" onClick={() => setEditing(x)}>
                      edit
                    </button>
                  )}
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
      {editing && edit && <EditConfig c={editing} path={edit} queryKey={queryKey} onClose={() => setEditing(null)} />}
    </div>
  );
}

function EditConfig({ c, path, queryKey, onClose }: { c: Config; path: string; queryKey: unknown[]; onClose: () => void }) {
  const qc = useQueryClient();
  const [v, setV] = useState(c.value ?? "");
  const [err, setErr] = useState<unknown>(null);
  const send = async (body: object) => {
    try {
      await api(path, "PATCH", body);
      await qc.invalidateQueries({ queryKey });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={c.name} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), send({ set: { [c.name]: v } }))}>
        {c.doc && <p className="dim small">{c.doc}</p>}
        <label>
          Value
          <input value={v} onChange={(e) => setV(e.target.value)} autoFocus />
        </label>
        <ErrorNote error={err} />
        <div className="row">
          {c.source === "topic" && (
            <button type="button" className="btn" onClick={() => send({ delete: [c.name] })}>
              Reset to default
            </button>
          )}
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go">Save</button>
        </div>
      </form>
    </Modal>
  );
}

function Produce({ topic, partitions, init, onClose }: { topic: string; partitions: number; init: Partial<Rec>; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const [done, setDone] = useState<string | null>(null);
  const [when, setWhen] = useState("now");
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setErr(null);
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    const headers = f.headers
      .split("\n")
      .filter((l) => l.trim())
      .map((l) => {
        const i = l.indexOf(":");
        return i < 0 ? [l.trim(), ""] : [l.slice(0, i).trim(), l.slice(i + 1).trim()];
      });
    const body: Record<string, unknown> = { key: f.key, value: f.value, headers, partition: f.partition === "" ? null : Number(f.partition) };
    if (when === "after") body.deliver_after_ms = Math.round(Number(f.after) * 1000);
    if (when === "at") body.deliver_at = new Date(f.at).toISOString();
    try {
      const r = await api<{ partition: number; offset: number; scheduled: boolean; topic: string }>(`/clusters/${enc(c.id)}/topics/${enc(topic)}/produce`, "POST", body);
      setDone(r.scheduled ? `Scheduled: held in ${r.topic} p${r.partition} @ ${r.offset}` : `Written to p${r.partition} @ ${r.offset}`);
      qc.invalidateQueries({ queryKey: [c.id, "messages", topic] });
    } catch (x) {
      setErr(x);
    }
  };
  const hdrs = (init.headers ?? []).map(([k, v]) => `${k}: ${v?.text ?? ""}`).join("\n");
  return (
    <Modal title={`Produce to ${topic}`} onClose={onClose} wide>
      <form className="form" onSubmit={submit}>
        <div className="two">
          <label>
            Key
            <input name="key" defaultValue={init.key?.text ?? ""} placeholder="none" />
          </label>
          <label>
            Partition
            <select name="partition" defaultValue={init.partition ?? ""}>
              <option value="">by key hash</option>
              {Array.from({ length: partitions }, (_, i) => (
                <option key={i}>{i}</option>
              ))}
            </select>
          </label>
        </div>
        <label>
          Value
          <textarea name="value" defaultValue={init.value?.text ?? ""} autoFocus />
        </label>
        <label>
          Headers, one name: value per line
          <textarea name="headers" defaultValue={hdrs} style={{ minHeight: 48 }} />
        </label>
        <div className="two">
          <label>
            Deliver
            <select value={when} onChange={(e) => setWhen(e.target.value)}>
              <option value="now">now</option>
              <option value="after">after a delay (VayuMQ)</option>
              <option value="at">at a time (VayuMQ)</option>
            </select>
          </label>
          {when === "after" && (
            <label>
              Delay in seconds
              <input name="after" type="number" min={1} defaultValue={60} />
            </label>
          )}
          {when === "at" && (
            <label>
              Time
              <input name="at" type="datetime-local" required />
            </label>
          )}
        </div>
        <ErrorNote error={err} />
        {done && <div className="note">{done}</div>}
        <div className="row">
          <span className="dim small">As {c.user ?? "the console's service account"}</span>
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          <button className="btn go">Send</button>
        </div>
      </form>
    </Modal>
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
        <p className="small">This deletes the topic and every message in it, and cannot be undone. Type the topic name to confirm.</p>
        <input value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus aria-label="Topic name" />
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
