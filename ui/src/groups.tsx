// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Consumer groups: list with lag trend; one group with members, offsets, reset, delete.

import { usePage, Capped } from "./pages";
import { announce } from "./notch";
import { Fragment, useCallback, useMemo, useRef, useState } from "react";
import { Link, useNavigate, useParams } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Group as Listed } from "./api";
import { whyNot, PathBar, useCluster, useRowKeys, useUrl } from "./shell";
import { useGroups, useTrends } from "./overview";
import { ErrorNote, isMissing, Missing, Modal, Tile, useSort, Empty, Loading } from "./ui";
import { groupState, int, plural } from "./format";
import { Icon } from "./icons";
import ov from "./overview.module.css";
import st from "./groups.module.css";

const TREND = { growing: "growing", shrinking: "catching up", steady: "steady" } as const;

const SHOW = ["running", "stopped", "rebalancing"] as const;

const pill = (state: string, lag: number) => (state === "running" ? "ok" : state === "rebalancing" || (state === "stopped" && lag) ? "warn" : "");

/** How the members of a group work together. Most groups are ordinary consumers. */
const KIND: Record<string, [name: string, text: string]> = {
  share: ["shared queue", "A share group: any member can take the next message, and one that fails is tried again by another."],
  streams: ["Streams app", "A Kafka Streams app. The broker divides its work between the running copies."],
};

/** What a group is for, in the line below its name. */
const reads = (g: Listed) =>
  g.protocol_type === "share" && !g.topics.length ? "nothing read yet" : g.protocol_type === "connect" ? "Kafka Connect workers" : !g.topics.length ? "nothing committed yet" : g.topics.length === 1 ? `reads ${g.topics[0]}` : `reads ${g.topics.length} topics`;

export function Groups() {
  const c = useCluster();
  const q = useGroups(c.id);
  const trends = useTrends(q.data?.groups);
  const [text, setText] = useUrl("find");
  const [show, setShow] = useUrl("state");
  const [behind, setBehind] = useUrl("behind");
  const nav = useNavigate();
  const rows = useMemo(() => {
    const tl = text.toLowerCase();
    return (q.data?.groups ?? [])
      .filter((g) => (!behind || g.lag !== 0) && (!show || groupState(g.state) === show) && (g.group.toLowerCase().includes(tl) || g.topics.some((t) => t.toLowerCase().includes(tl))))
      .map((g) => ({ ...g, raw: g.state, state: groupState(g.state), trend: trends[g.group] ?? "" }));
  }, [q.data, text, behind, show, trends]);
  const { sorted, th, key, down } = useSort(rows, "lag", true);
  const { shown, pager, page } = usePage(sorted, `${text} ${show} ${behind} ${key} ${down}`);
  const open = useCallback((i: number) => shown[i] && nav({ to: "/c/$cluster/groups/$group", params: { cluster: c.id, group: shown[i].group } }), [shown, nav, c.id]);
  const [sel, setSel] = useRowKeys(shown.length, open, page);
  const all = q.data?.groups ?? [];
  const running = all.filter((g) => groupState(g.state) === "running").length;
  return (
    <>
      <PathBar parts={["consumer groups"]} meta={q.data ? `${plural(q.data.total, "group")}, ${running} running` : ""} />
      <div className="page">
        <div className="tools">
          <label className="field" style={{ width: 320 }}>
            <Icon name="search" />
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="Find a group or topic" aria-label="Filter groups" />
          </label>
          {SHOW.map((k) => (
            <button key={k} className={`chip ${show === k ? "on" : ""}`} onClick={() => setShow(show === k ? "" : k)} aria-pressed={show === k}>
              {k} {q.data && <small aria-hidden="true">{all.filter((g) => groupState(g.state) === k).length}</small>}
            </button>
          ))}
          <button className={`chip ${behind ? "on" : ""}`} onClick={() => setBehind(behind ? "" : "yes")} aria-pressed={!!behind}>
            messages waiting {q.data && <small aria-hidden="true">{all.filter((g) => g.lag !== 0).length}</small>}
          </button>
          <span className="dim end">Trend is over the last minute</span>
        </div>
        {q.data && <Capped shown={all.length + q.data.unread.length} total={q.data.total} what="consumer groups" />}
        {!!q.data?.unread.length && (
          <p className="note" role="status">
            No answer about {q.data.unread.slice(0, 3).join(", ")}
            {q.data.unread.length > 3 && ` and ${q.data.unread.length - 3} more`}. Their broker may be restarting. The console keeps trying.
          </p>
        )}
        {q.error && <ErrorNote error={q.error} retry={q.refetch} />}
        {!q.data && !q.error && <Loading />}
        {sorted.length > 0 && (
          <div className="box scroll">
            <table className="t">
              <thead>
                <tr>
                  {th("group", "group")}
                  {th("state", "state")}
                  {th("lag", "messages waiting", true)}
                  {th("trend", "trend")}
                  {th("members", "members", true)}
                  {th("protocol", "assignment")}
                  {th("coordinator", "coordinator")}
                </tr>
              </thead>
              <tbody>
                {shown.map((g, i) => (
                  <tr key={g.group} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                    <td className="trunc">
                      <div className="name">
                        <Tile icon="group" />
                        <div>
                          <Link to="/c/$cluster/groups/$group" params={{ cluster: c.id, group: g.group }} title={g.group} onClick={(e) => e.stopPropagation()}>
                            {g.group}
                          </Link>
                          <small title={g.topics.join(", ")}>{reads(g)}</small>
                        </div>
                        {KIND[g.protocol_type] && (
                          <span className="pill" title={KIND[g.protocol_type][1]}>
                            {KIND[g.protocol_type][0]}
                          </span>
                        )}
                      </div>
                    </td>
                    <td title={`Kafka state: ${g.raw}`}>
                      <span className={`pill ${pill(g.state, g.lag ?? 0)}`}>{g.state}</span>
                    </td>
                    <td className="n">
                      <b>{int(g.lag)}</b>
                    </td>
                    <td className={g.trend === "growing" ? "warn" : "dim"}>{g.trend ? TREND[g.trend] : "measuring"}</td>
                    <td className="n">{int(g.members)}</td>
                    <td className="dim">{g.protocol || "–"}</td>
                    <td className="dim">{g.coordinator == null ? "–" : `broker ${g.coordinator}`}</td>
                  </tr>
                ))}
              </tbody>
            </table>
{pager}
          </div>
        )}
        {q.data && !sorted.length && (all.length ? <div className="box empty">No group matches.</div> : <Empty pic="group" title="No consumer groups yet"><p>One appears here by itself when an app starts to read. Connect an app shows how.</p><Link className="btn go" to="/c/$cluster" params={{ cluster: c.id }} search={{ connect: 1 }}>Connect an app</Link></Empty>)}
      </div>
    </>
  );
}

type Member = { member_id: string; instance_id: string | null; client_id: string; host: string; assigned: { topic: string; partitions: number[] }[] };
type Offset = { topic: string; partition: number; committed: number; end: number | null; lag: number | null; member: string | null };
type Detail = { group: string; state: string; protocol_type: string; protocol: string; coordinator: number | null; members: Member[]; offsets: Offset[]; lag: number | null };

/** The console's API lists this many partitions of a group, and adds up only those. */
const MAX_OFFSETS = 1000;

const keyOf = (o: Offset) => `${o.topic}/${o.partition}`;

/** Partitions of a running group with messages waiting and no new commit for 10 s or more: seconds since the last one seen. */
function useStill(d: Detail | undefined, at: number): Map<string, number> {
  const seen = useRef(new Map<string, { committed: number; since: number }>());
  const out = new Map<string, number>();
  if (!d || groupState(d.state) !== "running") {
    seen.current.clear();
    return out;
  }
  for (const o of d.offsets) {
    const k = `${d.group}/${keyOf(o)}`;
    const was = seen.current.get(k);
    if (!was || was.committed !== o.committed || !o.lag) seen.current.set(k, { committed: o.committed, since: at });
    else if (o.member && at - was.since >= 10_000) out.set(keyOf(o), Math.round((at - was.since) / 1000));
  }
  return out;
}

const UNKNOWN = "Some partitions do not answer right now, so how many messages are waiting is not known.";

/** Is it running, is it keeping up, and what to do when it is not. */
function verdict(d: Detail, trend: string | undefined, stuck: number, unread: number): [title: string, text: string] {
  const state = groupState(d.state);
  if (state === "rebalancing") return ["Sharing out its partitions", "A consumer joined or left (a rebalance). Reading can pause until every partition has a reader again."];
  if (state === "not ready") return ["Not ready yet", "The topics this app reads are missing, or their partition counts do not match. It starts once they do."];
  if (!d.members.length) {
    if (!d.offsets.length) return ["Stopped, and nothing committed", "No consumer is connected. The next one starts from its auto.offset.reset setting."];
    if (d.lag == null) return ["Stopped", UNKNOWN];
    if (d.lag) return [`Stopped, ${plural(d.lag, "message")} waiting`, "Nothing is reading for this group. Start its consumers and they continue where they stopped."];
    return ["Stopped, nothing waiting", "Nothing is reading for this group, and no message is waiting for it."];
  }
  if (d.lag == null && d.protocol_type !== "connect") return ["Running", UNKNOWN];
  if (d.protocol_type === "share") {
    if (!d.lag) return ["Running and up to date", "Every message is done."];
    return [`Running, ${plural(d.lag, "message")} left`, "Members take messages from the same queue. One counts as left until it, and every message before it, is done."];
  }
  if (d.protocol_type === "connect") return ["Running Kafka Connect", "The workers use this group to share connectors and tasks between them. It reads no partitions itself."];
  if (!d.offsets.length) return ["Running, nothing committed yet", "Its consumers are connected but have not saved a position, so how far behind they are is not known."];
  if (stuck) return [`Running, but ${plural(stuck, "partition")} ${stuck === 1 ? "is" : "are"} stuck`, "Messages wait there and the committed offset does not move. Check the consumer that reads it."];
  if (unread) return [`Running, but nobody reads ${plural(unread, "partition")}`, "Messages wait there and no consumer has them assigned. The consumers may no longer subscribe to that topic."];
  if (!d.lag) return ["Running and up to date", "No message is waiting for it."];
  if (trend === "growing") return ["Running, but falling behind", "Messages arrive faster than this group reads them. More consumers help, up to one for each partition."];
  if (trend === "shrinking") return ["Running and catching up", "It reads faster than new messages arrive."];
  if (trend === "steady") return ["Running and keeping up", "It reads as fast as new messages arrive."];
  return [`Running, ${plural(d.lag ?? 0, "message")} waiting`, "Watching for a few seconds to see if it keeps up."];
}

/** [0,1,2,5] -> "0 to 2, 5" */
function ranges(ps: number[]): string {
  const out: [number, number][] = [];
  for (const p of [...ps].sort((a, b) => a - b)) {
    const last = out[out.length - 1];
    if (last && p === last[1] + 1) last[1] = p;
    else out.push([p, p]);
  }
  return out.map(([a, b]) => (a === b ? a : b === a + 1 ? `${a}, ${b}` : `${a} to ${b}`)).join(", ");
}

/** A member as people can tell it apart: its fixed name, or the client's name and the start of its random id. */
function memberName(m: Member): string {
  if (m.instance_id) return m.instance_id;
  const rest = m.member_id.startsWith(`${m.client_id}-`) ? m.member_id.slice(m.client_id.length + 1) : "";
  return rest ? `${m.client_id}-${rest.slice(0, 8)}` : m.member_id;
}

export function Group() {
  const c = useCluster();
  const { group } = useParams({ strict: false }) as { group: string };
  const q = useQuery({ queryKey: [c.id, "group", group], queryFn: () => api<Detail>(`/clusters/${enc(c.id)}/groups/${enc(group)}`), refetchInterval: 5000 });
  const [reset, setReset] = useState<string | null>(null);
  const [delOffsets, setDelOffsets] = useState<string | null>(null);
  const [del, setDel] = useState(false);
  const [behind, setBehind] = useUrl("behind");
  const d = q.data;
  const still = useStill(d, q.dataUpdatedAt);
  // Many consumers commit every 5 s: after 30 s it is stuck, before that it is too early to say it keeps up.
  const stuck = new Map([...still].filter(([, s]) => s >= 30));
  const trend = useTrends(d && [d as unknown as Listed])[group];
  const byTopic = useMemo(() => {
    const m = new Map<string, Offset[]>();
    for (const o of d?.offsets ?? []) if (!behind || o.lag !== 0) m.set(o.topic, [...(m.get(o.topic) ?? []), o]);
    return [...m].sort((a, b) => a[0].localeCompare(b[0]));
  }, [d, behind]);
  const names = useMemo(() => new Map(d?.members.map((m) => [m.member_id, memberName(m)])), [d]);
  const parts: [[string, string], string] = [["consumer groups", `/c/${enc(c.id)}/groups`], group];
  if (!d)
    return (
      <>
        <PathBar parts={parts} />
        <div className="page">{isMissing(q.error) ? <Missing what="consumer group" name={group}><Link className="btn go" to="/c/$cluster/groups" params={{ cluster: c.id }}>Show all groups</Link></Missing> : q.error ? <ErrorNote error={q.error} retry={q.refetch} /> : <Loading />}</div>
      </>
    );
  const state = groupState(d.state);
  const topics = new Set(d.offsets.map((o) => o.topic));
  const kind = KIND[d.protocol_type];
  const queue = d.protocol_type === "share";
  const unread = state === "running" ? d.offsets.filter((o) => o.lag && !o.member).length : 0;
  const unknown = d.offsets.filter((o) => o.end == null).length;
  const worst = d.offsets.reduce<Offset | null>((w, o) => ((o.lag ?? 0) > (w?.lag ?? 0) ? o : w), null);
  const assigned = d.members.reduce((s, m) => s + m.assigned.reduce((x, a) => x + a.partitions.length, 0), 0);
  const idle = d.members.filter((m) => !m.assigned.length).length;
  const [title, text] = verdict(d, still.size && trend === "steady" ? undefined : trend, stuck.size, unread);
  // A handful of messages in flight is not a problem: the bar is full from 100 up.
  const most = Math.max(100, worst?.lag ?? 0);
  const none = !d.offsets.length;
  const figures: [string, string, string][] = [
    ["Messages waiting", none ? "–" : int(d.lag), none ? "nothing committed" : trend && d.members.length ? `${TREND[trend]} over the last minute` : `across ${plural(d.offsets.length, "partition")}`],
    ["Furthest behind", worst ? `Partition ${worst.partition}` : none || d.lag == null ? "–" : "None", worst ? `${int(worst.lag)} waiting in ${worst.topic}` : none ? "nothing committed" : d.lag == null ? "not every partition answers" : "no message is waiting"],
    ["Members", int(d.members.length), !d.members.length ? "no consumer connected" : idle && assigned ? `${int(idle)} of them with nothing to read` : `reading ${plural(assigned, "partition")}`],
    ["Coordinator", d.coordinator == null ? "–" : `Broker ${d.coordinator}`, "keeps this group's offsets"],
  ];
  return (
    <>
      <PathBar parts={parts} meta={topics.size ? `Reads ${topics.size === 1 ? [...topics][0] : `${topics.size} topics`}` : ""}>
        {!kind && (
          <button className="btn" onClick={() => setReset("")}>
            Reset offsets
          </button>
        )}
        <button className="btn danger" disabled={!c.writes} title={c.writes ? "" : whyNot(c)} onClick={() => setDel(true)}>
          Delete group
        </button>
      </PathBar>
      <div className="page">
        <ErrorNote error={q.error} retry={q.refetch} />
        <section className="box">
          <div className={st.say}>
            <span className={`pill ${pill(state, d.lag ?? 0)}`} title={`Kafka state: ${d.state}`}>
              {state}
            </span>
            <h2>{title}</h2>
            <p>{text}</p>
            {kind && <p className="dim">{kind[1]}</p>}
          </div>
          <div className={`${ov.stats} ${st.stats}`}>
            {figures.map(([l, v, more]) => (
              <div key={l}>
                <span>{l}</span>
                <b>{v}</b>
                <small title={more}>{more}</small>
              </div>
            ))}
          </div>
        </section>
        {unknown > 0 && (
          <div className="note warn">
            The end of {plural(unknown, "partition")} is not known, so messages waiting there are not counted. The topic may be deleted, or the partition has no leader.
          </div>
        )}
        {d.offsets.length >= MAX_OFFSETS && <div className="note">The first {int(MAX_OFFSETS)} partitions are shown, and the numbers above cover only those.</div>}
        <div className={st.cols}>
          <section className="box">
            <div className="h">
              <h2>Partitions</h2>
              {!none && (
                <label className="dim check">
                  <input type="checkbox" checked={!!behind} onChange={(e) => setBehind(e.target.checked ? "yes" : "")} /> Only partitions with messages waiting
                </label>
              )}
            </div>
            {!byTopic.length ? (
              <div className="empty">{none ? "No committed offsets." : "Every partition is caught up."}</div>
            ) : (
              <div className="scroll">
                <table className="t">
                  <thead>
                    <tr>
                      <th>partition</th>
                      <th>waiting</th>
                      <th className="r">{queue ? "done up to" : "committed"}</th>
                      <th className="r">end</th>
                      <th>read by</th>
                    </tr>
                  </thead>
                  <tbody>
                    {byTopic.map(([t, os]) => (
                      <Fragment key={t}>
                        <tr className={st.topic}>
                          <td colSpan={5}>
                            <div className="name">
                              <Tile icon="topic" />
                              <div>
                                <Link to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t }} title={t}>
                                  {t}
                                </Link>
                                <small>
                                  {plural(os.length, "partition")}, {int(os.some((o) => o.lag == null) ? null : os.reduce((s, o) => s + o.lag!, 0))} waiting
                                </small>
                              </div>
                              {!kind && (
                                <button className="btn sm" onClick={() => setReset(t)} title={`Reset offsets on ${t}`}>
                                  Reset
                                </button>
                              )}
                              {c.writes && !kind && (
                                <button className="btn sm danger" onClick={() => setDelOffsets(t)}>
                                  Delete offsets
                                </button>
                              )}
                            </div>
                          </td>
                        </tr>
                        {os.map((o) => {
                          const since = stuck.get(keyOf(o));
                          const alone = state === "running" && !!o.lag && !o.member;
                          return (
                            <tr key={o.partition}>
                              <td>
                                <b>{o.partition}</b>
                                {(since != null || alone) && (
                                  <span className={`pill warn ${st.flag}`} title={alone ? "No member has it assigned" : `No new commit for ${since} seconds`}>
                                    {alone ? "no reader" : "stuck"}
                                  </span>
                                )}
                              </td>
                              <td className={`${st.lag} ${since != null || alone ? st.slow : ""}`}>
                                {o.end == null ? (
                                  <span className="dim">not known</span>
                                ) : (
                                  <div>
                                    <span className="meter">
                                      <i style={{ width: `${o.lag ? Math.max(2, (o.lag / most) * 100) : 0}%` }} />
                                    </span>
                                    <b>{int(o.lag)}</b>
                                  </div>
                                )}
                              </td>
                              <td className="n">{int(o.committed)}</td>
                              <td className="n">{int(o.end)}</td>
                              <td className={`dim ${st.who}`} title={o.member ?? undefined}>
                                {o.member ? (names.get(o.member) ?? o.member) : "no one"}
                              </td>
                            </tr>
                          );
                        })}
                      </Fragment>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
          <section className="box">
            <div className="h">
              <h2>Who is reading</h2>
              <span className="dim" title="How partitions are shared between the members">
                {d.protocol}
              </span>
            </div>
            {!d.members.length ? (
              <div className="empty">No members right now.</div>
            ) : (
              <ul className={st.members}>
                {d.members.map((m) => (
                  <li key={m.member_id}>
                    <Tile icon="user" />
                    <div>
                      <b title={m.member_id}>{memberName(m)}</b>
                      <small>
                        {m.client_id || "no client id"} at {m.host.replace(/^\//, "") || "an unknown address"}
                      </small>
                      {m.assigned.length > 0 && (
                        <dl>
                          {m.assigned.map((a) => (
                            <div key={a.topic}>
                              <dt title={a.topic}>{a.topic}</dt>
                              <dd>{ranges(a.partitions)}</dd>
                            </div>
                          ))}
                        </dl>
                      )}
                      {!m.assigned.length && d.protocol_type !== "connect" && <small>No partition assigned</small>}
                    </div>
                  </li>
                ))}
              </ul>
            )}
          </section>
        </div>
      </div>
      {reset != null && <Reset d={d} topic={reset} onClose={() => setReset(null)} />}
      {delOffsets && <DeleteOffsets group={group} topic={delOffsets} onClose={() => setDelOffsets(null)} />}
      {del && <DeleteGroup group={group} onClose={() => setDel(false)} />}
    </>
  );
}

type PlanRow = { topic: string; partition: number; current: number | null; start: number; end: number; target: number; lag_before: number | null; lag_after: number; moves: number };
type Plan = { state: string; resettable: boolean; executed: boolean; rows: PlanRow[] };

function Reset({ d, topic: initTopic, onClose }: { d: Detail; topic: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [topic, setTopic] = useState(initTopic);
  const [parts, setParts] = useState("");
  const [to, setTo] = useState("earliest");
  const [arg, setArg] = useState("");
  const [plan, setPlan] = useState<Plan | null>(null);
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const topics = [...new Set(d.offsets.map((o) => o.topic))].sort();
  const body = (dry_run: boolean) => {
    const b: Record<string, unknown> = { to, dry_run };
    if (topic) b.topic = topic;
    if (topic && parts.trim()) b.partitions = parts.split(/[\s,]+/).filter(Boolean).map(Number);
    if (to === "offset") b.offset = arg;
    if (to === "shift") b.by = arg;
    if (to === "time") b.at = Date.parse(arg);
    return b;
  };
  // Counts edits: a preview that arrives after one is of the old form, and Apply must not follow it.
  const edits = useRef(0);
  const send = async (dry: boolean) => {
    const at = edits.current;
    setErr(null);
    setBusy(true);
    try {
      const p = await api<Plan>(`/clusters/${enc(c.id)}/groups/${enc(d.group)}/reset`, "POST", body(dry));
      if (!dry || at === edits.current) setPlan(p);
      if (!dry) qc.invalidateQueries({ queryKey: [c.id] });
      if (!dry) announce("Offsets reset", d.group);
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  const change = <T,>(f: (v: T) => void) => (v: T) => (f(v), setPlan(null), edits.current++);
  const sum = (k: "lag_before" | "lag_after") => plan?.rows.reduce((s, r) => s + (r[k] ?? 0), 0) ?? 0;
  return (
    <Modal title={`Reset offsets of ${d.group}`} onClose={onClose} wide sheet>
      <form className="form" onSubmit={(e) => (e.preventDefault(), send(true))}>
        <div className="two">
          <label>
            Topic
            <select value={topic} onChange={(e) => change(setTopic)(e.target.value)}>
              <option value="">Every topic this group reads</option>
              {topics.map((t) => (
                <option key={t}>{t}</option>
              ))}
            </select>
          </label>
          <label>
            Partitions
            <input value={parts} onChange={(e) => change(setParts)(e.target.value)} placeholder="all" disabled={!topic} />
          </label>
        </div>
        <div className="two">
          <label>
            Move to
            <select value={to} onChange={(e) => (change(setTo)(e.target.value), setArg(""))}>
              <option value="earliest">The oldest message</option>
              <option value="latest">The newest message</option>
              <option value="offset">An offset you choose</option>
              <option value="time">A time you choose</option>
              <option value="shift">Back or forward by a number</option>
            </select>
          </label>
          {to === "offset" && (
            <label>
              Offset
              <input type="number" min={0} required value={arg} onChange={(e) => change(setArg)(e.target.value)} />
            </label>
          )}
          {to === "shift" && (
            <label>
              Shift by (negative moves back)
              <input type="number" required value={arg} onChange={(e) => change(setArg)(e.target.value)} />
            </label>
          )}
          {to === "time" && (
            <label>
              Time
              <input type="datetime-local" step={1} required value={arg} onChange={(e) => change(setArg)(e.target.value)} />
            </label>
          )}
        </div>
        {plan && (
          <div className={st.plan} tabIndex={0} role="region" aria-label="What would change">
            <table className="t">
              <thead>
                <tr>
                  <th>partition</th>
                  <th className="r">now</th>
                  <th className="r">new</th>
                  <th className="r">moves</th>
                  <th className="r">waiting after</th>
                </tr>
              </thead>
              <tbody>
                {plan.rows.map((r) => (
                  <tr key={`${r.topic}-${r.partition}`}>
                    <td className="trunc" title={`${r.topic}-${r.partition}`}>
                      <b>{r.partition}</b> <span className="dim">{r.topic}</span>
                    </td>
                    <td className="n">{int(r.current)}</td>
                    <td className="n">{int(r.target)}</td>
                    <td className={`n ${r.moves < 0 ? "warn" : ""}`}>{r.moves > 0 ? `+${int(r.moves)}` : int(r.moves)}</td>
                    <td className="n">{int(r.lag_after)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {plan && !plan.executed && (
          <div className={`note ${plan.resettable ? "" : "warn"}`}>
            {plan.resettable
              ? `${plural(plan.rows.length, "partition")}: waiting goes from ${int(sum("lag_before"))} to ${int(sum("lag_after"))}.`
              : `The group is ${plan.state.toLowerCase()}: stop its consumers first. Kafka resets only groups with no members.`}
          </div>
        )}
        {plan?.executed && <div className="note">Done: {plural(plan.rows.length, "partition")} moved.</div>}
        <ErrorNote error={err} />
        <div className="row">
          <span className="dim small">Preview first; nothing changes until you apply.</span>
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          <button className="btn" disabled={busy}>
            Preview
          </button>
          <button
            type="button"
            className="btn go"
            disabled={busy || !plan || plan.executed || !plan.resettable || !c.writes}
            title={c.writes ? "" : whyNot(c)}
            onClick={() => send(false)}
          >
            Apply
          </button>
        </div>
      </form>
    </Modal>
  );
}

function DeleteOffsets({ group, topic, onClose }: { group: string; topic: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/groups/${enc(group)}/offsets/delete`, "POST", { topic });
      await qc.invalidateQueries({ queryKey: [c.id] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete offsets of ${group} on ${topic}`} onClose={onClose}>
      <div className="form">
        <p>The group forgets where it was in {topic}. Its next consumer starts from its auto.offset.reset setting.</p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus>
            Delete offsets
          </button>
        </div>
      </div>
    </Modal>
  );
}

function DeleteGroup({ group, onClose }: { group: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/groups/${enc(group)}`, "DELETE");
      announce("Group deleted", group);
      await qc.invalidateQueries({ queryKey: [c.id, "groups"], exact: true, refetchType: "all" }); // the list must not show it again
      await nav({ to: "/c/$cluster/groups", params: { cluster: c.id } });
      qc.removeQueries({ queryKey: [c.id, "group", group] });
      qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete ${group}`} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), typed === group && go())}>
        <p>This deletes the group and all its committed offsets. Only a group with no members can be deleted. Type the group name to confirm.</p>
        <input value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus aria-label="Group name" />
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" disabled={typed !== group}>
            Delete group
          </button>
        </div>
      </form>
    </Modal>
  );
}
