// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Consumer groups: list with lag trend; one group with members, offsets, reset, delete.

import { Fragment, useCallback, useMemo, useState } from "react";
import { useNavigate, useParams } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc } from "./api";
import { PathBar, useCluster, useRowKeys } from "./shell";
import { useGroups, useTrends } from "./overview";
import { ErrorNote, Modal, useSort } from "./ui";
import { int, plural } from "./format";
import st from "./groups.module.css";

const TREND = { growing: "+ growing", shrinking: "− shrinking", steady: "= steady" } as const;
const RO = "The console runs read-only (start it with --allow-writes)";

export function Groups() {
  const c = useCluster();
  const q = useGroups(c.id);
  const trends = useTrends(q.data?.groups);
  const [text, setText] = useState("");
  const [behind, setBehind] = useState(false);
  const nav = useNavigate();
  const rows = useMemo(() => {
    const tl = text.toLowerCase();
    return (q.data?.groups ?? [])
      .filter((g) => (!behind || g.lag > 0) && (g.group.toLowerCase().includes(tl) || g.topics.some((t) => t.toLowerCase().includes(tl))))
      .map((g) => ({ ...g, ntopics: g.topics.length, state: g.state.toLowerCase(), trend: trends[g.group] ?? "" }));
  }, [q.data, text, behind, trends]);
  const { sorted, th } = useSort(rows, "group");
  const open = useCallback((i: number) => sorted[i] && nav({ to: "/c/$cluster/groups/$group", params: { cluster: c.id, group: sorted[i].group } }), [sorted, nav, c.id]);
  const [sel, setSel] = useRowKeys(sorted.length, open);
  return (
    <>
      <PathBar parts={["groups"]} meta={q.data ? int(q.data.total) : ""} />
      <div className={st.body}>
        <div className={st.filter}>
          <label className="field" style={{ width: 360 }}>
            /
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="filter by group or topic" aria-label="Filter groups" />
          </label>
          <button className={`chip ${behind ? "on" : ""}`} onClick={() => setBehind(!behind)} aria-pressed={behind}>
            behind
          </button>
          <span className="dim mono small" style={{ marginLeft: "auto" }}>
            trend over the last minute · j/k to move · enter to open
          </span>
        </div>
        {q.error && <ErrorNote error={q.error} />}
        <table className="t" style={{ marginTop: 12 }}>
          <thead>
            <tr>
              {th("group", "group")}
              {th("state", "state")}
              {th("protocol_type", "protocol")}
              {th("members", "members", true)}
              {th("ntopics", "topics", true)}
              {th("committed", "committed", true)}
              {th("lag", "behind", true)}
              {th("trend", "trend")}
            </tr>
          </thead>
          <tbody>
            {sorted.map((g, i) => (
              <tr key={g.group} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                <td>{g.group}</td>
                <td className={g.state === "stable" ? "dim" : g.state === "empty" && g.lag ? "warn" : "dim"}>{g.state}</td>
                <td className="dim">{g.protocol_type || "–"}</td>
                <td className="n">{g.members}</td>
                <td className="n" title={g.topics.join(", ")}>
                  {g.ntopics}
                </td>
                <td className="n">{int(g.committed)}</td>
                <td className="n">{int(g.lag)}</td>
                <td className={`mono small ${g.trend === "growing" ? "warn" : "dim"}`}>{g.trend ? TREND[g.trend] : "…"}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {q.data && !sorted.length && <div className="empty">{q.data.groups.length ? "No group matches." : "No consumer groups yet."}</div>}
      </div>
    </>
  );
}

type Member = { member_id: string; instance_id: string | null; client_id: string; host: string; assigned: { topic: string; partitions: number[] }[] };
type Offset = { topic: string; partition: number; committed: number; end: number | null; lag: number; member: string | null };
type Detail = { group: string; state: string; protocol_type: string; protocol: string; members: Member[]; offsets: Offset[]; lag: number };

export function Group() {
  const c = useCluster();
  const { group } = useParams({ strict: false }) as { group: string };
  const q = useQuery({ queryKey: [c.id, "group", group], queryFn: () => api<Detail>(`/clusters/${enc(c.id)}/groups/${enc(group)}`), refetchInterval: 5000 });
  const [reset, setReset] = useState<string | null>(null);
  const [delOffsets, setDelOffsets] = useState<string | null>(null);
  const [del, setDel] = useState(false);
  const d = q.data;
  const byTopic = useMemo(() => {
    const m = new Map<string, Offset[]>();
    for (const o of d?.offsets ?? []) m.set(o.topic, [...(m.get(o.topic) ?? []), o]);
    return [...m].sort((a, b) => a[0].localeCompare(b[0]));
  }, [d]);
  const short = (id: string | null) => (id ? (id.length > 28 ? `${id.slice(0, 26)}…` : id) : "–");
  const meta = d ? `${d.state.toLowerCase()} · ${plural(d.members.length, "member")} · ${int(d.lag)} behind${d.protocol ? ` · ${d.protocol}` : ""}` : "";
  return (
    <>
      <PathBar parts={[["groups", `/c/${enc(c.id)}/groups`], group]} meta={meta}>
        <button className="btn" onClick={() => setReset("")} disabled={!d}>
          Reset offsets
        </button>
        <button className="btn danger" disabled={!c.writes || !d} title={c.writes ? "" : RO} onClick={() => setDel(true)}>
          Delete
        </button>
      </PathBar>
      <div className={st.body}>
        {q.error && <ErrorNote error={q.error} />}
        {d && (
          <>
            <div className="box">
              <div className="h">
                <span className="lbl">members</span>
                <span className="dim small">{plural(d.members.length, "member")}</span>
              </div>
              {!d.members.length ? (
                <div className="empty">No members: nothing reads for this group right now.</div>
              ) : (
                <table className="t">
                  <thead>
                    <tr>
                      <th>member</th>
                      <th>client</th>
                      <th>host</th>
                      <th>assigned</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.members.map((m) => (
                      <tr key={m.member_id}>
                        <td className="mono small" title={m.member_id}>
                          {short(m.instance_id ?? m.member_id)}
                        </td>
                        <td>{m.client_id}</td>
                        <td className="mono small dim">{m.host}</td>
                        <td className="mono small trunc">{m.assigned.map((a) => `${a.topic} [${a.partitions.join(", ")}]`).join(" · ") || "–"}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>
            <div className="box" style={{ marginTop: 18 }}>
              <div className="h">
                <span className="lbl">committed offsets</span>
                <span className="dim small">{plural(d.offsets.length, "partition")}</span>
              </div>
              {!byTopic.length ? (
                <div className="empty">No committed offsets.</div>
              ) : (
                <table className="t">
                  <thead>
                    <tr>
                      <th>partition</th>
                      <th className="r">committed</th>
                      <th className="r">end</th>
                      <th className="r">behind</th>
                      <th>member</th>
                      <th />
                    </tr>
                  </thead>
                  <tbody>
                    {byTopic.map(([t, os]) => (
                      <Fragment key={t}>
                        <tr className={st.topic}>
                          <td colSpan={3}>
                            {t}
                            <span className="dim mono small"> · {plural(os.length, "partition")}</span>
                          </td>
                          <td className="n">{int(os.reduce((s, o) => s + o.lag, 0))}</td>
                          <td />
                          <td className="r">
                            <button className="link dim small" onClick={() => setReset(t)}>
                              reset
                            </button>
                            {c.writes && (
                              <>
                                {" · "}
                                <button className="link dim small" onClick={() => setDelOffsets(t)}>
                                  delete offsets
                                </button>
                              </>
                            )}
                          </td>
                        </tr>
                        {os.map((o) => (
                          <tr key={o.partition}>
                            <td className="mono" style={{ paddingLeft: 24 }}>
                              {o.partition}
                            </td>
                            <td className="n">{int(o.committed)}</td>
                            <td className="n">{int(o.end)}</td>
                            <td className={`n ${o.lag && !o.member ? "warn" : ""}`}>{int(o.lag)}</td>
                            <td className="mono small dim">{short(o.member)}</td>
                            <td />
                          </tr>
                        ))}
                      </Fragment>
                    ))}
                  </tbody>
                </table>
              )}
            </div>
          </>
        )}
      </div>
      {reset != null && d && <Reset d={d} topic={reset} onClose={() => setReset(null)} />}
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
  const send = async (dry: boolean) => {
    setErr(null);
    setBusy(true);
    try {
      const p = await api<Plan>(`/clusters/${enc(c.id)}/groups/${enc(d.group)}/reset`, "POST", body(dry));
      setPlan(p);
      if (!dry) qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  const change = <T,>(f: (v: T) => void) => (v: T) => (f(v), setPlan(null));
  const sum = (k: "lag_before" | "lag_after") => plan?.rows.reduce((s, r) => s + (r[k] ?? 0), 0) ?? 0;
  return (
    <Modal title={`Reset offsets of ${d.group}`} onClose={onClose} wide>
      <form className="form" onSubmit={(e) => (e.preventDefault(), send(true))}>
        <div className="two">
          <label>
            Topic
            <select value={topic} onChange={(e) => change(setTopic)(e.target.value)}>
              <option value="">every topic the group has committed</option>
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
              <option value="earliest">earliest (re-read everything kept)</option>
              <option value="latest">latest (skip to the end)</option>
              <option value="offset">an offset</option>
              <option value="time">a time</option>
              <option value="shift">shift by n</option>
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
          <div className={st.plan}>
            <table className="t">
              <thead>
                <tr>
                  <th>partition</th>
                  <th className="r">now</th>
                  <th className="r">new</th>
                  <th className="r">moves</th>
                  <th className="r">behind after</th>
                </tr>
              </thead>
              <tbody>
                {plan.rows.map((r) => (
                  <tr key={`${r.topic}-${r.partition}`}>
                    <td className="mono small">
                      {r.topic}-{r.partition}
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
          <div className={`note ${plan.resettable ? "" : "bad"}`}>
            {plan.resettable
              ? `${plural(plan.rows.length, "partition")}: behind goes from ${int(sum("lag_before"))} to ${int(sum("lag_after"))}.`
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
            title={c.writes ? "" : RO}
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
        <p className="small">The group forgets where it was in {topic}. Its next consumer starts from its auto.offset.reset setting.</p>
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
        <p className="small">This deletes the group and all its committed offsets. Only a group with no members can be deleted. Type the group name to confirm.</p>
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
