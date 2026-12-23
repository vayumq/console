// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Scheduled messages (VayuMQ): pending per node and per target topic, next due time.

import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { api, enc } from "./api";
import { PathBar, useCluster } from "./shell";
import { ErrorNote } from "./ui";
import { bytes, int, plural, stamp } from "./format";
import st from "./scheduled.module.css";

type Part = { partition: number; pending: number; more_beyond_index: boolean; next_due: number | null; log_bytes: number | null; end: number | null };
type Node = { node_id?: number; partitions?: Part[]; upcoming?: number[]; delivered_total?: number; error?: string };
type Sched = {
  admin: boolean;
  now: number;
  nodes: Node[];
  scan: { exists: boolean; topics: { topic: string; pending: number; next_due: number }[]; read?: number; complete?: boolean };
};

/** "in 4 min" / "4 min late" */
export function due(t: number | null | undefined, now: number) {
  if (t == null) return "–";
  const d = Math.round((t - now) / 1000);
  const a = Math.abs(d);
  const s = a < 60 ? `${a} s` : a < 3600 ? `${Math.round(a / 60)} min` : a < 86400 ? `${(a / 3600).toFixed(1)} h` : `${(a / 86400).toFixed(1)} days`;
  return d >= 0 ? `in ${s}` : `${s} late`;
}

export function Scheduled() {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "schedule"], queryFn: () => api<Sched>(`/clusters/${enc(c.id)}/schedule`), refetchInterval: 5000 });
  const d = q.data;
  const parts = (d?.nodes ?? []).flatMap((n) => (n.partitions ?? []).map((p) => ({ ...p, node: n.node_id })));
  const pending = parts.reduce((s, p) => s + p.pending, 0);
  const next = Math.min(...parts.map((p) => p.next_due ?? Infinity));
  const upcoming = (d?.nodes ?? []).flatMap((n) => n.upcoming ?? []);
  // The admin port lists only the soonest 200 per node: a full list means "at least".
  const count = (ms: number) => {
    const n = upcoming.filter((t) => d && t - d.now <= ms).length;
    return n === upcoming.length && n >= 200 ? `${int(n)}+` : int(n);
  };
  const meta = d?.admin ? `${plural(pending, "message")} pending${isFinite(next) ? ` · next ${due(next, d.now)}` : ""}` : "";
  return (
    <>
      <PathBar parts={["scheduled"]} meta={meta} />
      <div className={st.body}>
        {q.error && <ErrorNote error={q.error} />}
        {d && !d.admin && (
          <div className="note" style={{ marginBottom: 18 }}>
            Totals and next due times come from each node's admin port: start the console with <span className="mono">--admin URL</span> (and the broker with{" "}
            <span className="mono">vayu start --admin</span>). Below: what a read of vayu.schedule finds.
          </div>
        )}
        {d?.admin && (
          <>
            <div className={st.figs}>
              <div>
                <div className="lbl">pending</div>
                <div className={st.v}>{int(pending)}</div>
              </div>
              <div>
                <div className="lbl">next due</div>
                <div className={st.v}>{isFinite(next) ? due(next, d.now) : "–"}</div>
                <div className={st.s}>{isFinite(next) ? stamp(next) : "nothing waiting"}</div>
              </div>
              <div>
                <div className="lbl">due within</div>
                <div className={st.v}>
                  {count(60_000)}
                  <small> in 1 min · </small>
                  {count(3_600_000)}
                  <small> in 1 h</small>
                </div>
                <div className={st.s}>of the soonest {int(upcoming.length)}</div>
              </div>
              <div>
                <div className="lbl">delivered</div>
                <div className={st.v}>{int((d.nodes ?? []).reduce((s, n) => s + (n.delivered_total ?? 0), 0))}</div>
                <div className={st.s}>since the nodes started</div>
              </div>
            </div>
            <div className="box" style={{ marginTop: 18 }}>
              <div className="h">
                <span className="lbl">vayu.schedule partitions</span>
                <span className="dim small">{plural(d.nodes.length, "node")}</span>
              </div>
              {d.nodes
                .filter((n) => n.error)
                .map((n, i) => (
                  <div key={i} className="empty bad">
                    {n.error}
                  </div>
                ))}
              {!parts.length ? (
                <div className="empty">No schedule partition is led by these nodes yet: nothing was scheduled.</div>
              ) : (
                <table className="t">
                  <thead>
                    <tr>
                      <th>partition</th>
                      <th className="r">node</th>
                      <th className="r">pending</th>
                      <th>next due</th>
                      <th className="r">log end</th>
                      <th className="r">log size</th>
                    </tr>
                  </thead>
                  <tbody>
                    {parts
                      .sort((a, b) => a.partition - b.partition)
                      .map((p) => (
                        <tr key={p.partition}>
                          <td className="mono">{p.partition}</td>
                          <td className="n">{p.node ?? "–"}</td>
                          <td className="n">
                            {int(p.pending)}
                            {p.more_beyond_index ? "+" : ""}
                          </td>
                          <td className={`mono small ${p.next_due != null && p.next_due < d.now - 5000 ? "warn" : ""}`}>
                            {p.next_due == null ? "–" : `${stamp(p.next_due)} · ${due(p.next_due, d.now)}`}
                          </td>
                          <td className="n">{int(p.end)}</td>
                          <td className="n">{bytes(p.log_bytes)}</td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              )}
            </div>
          </>
        )}
        {d && (
          <div className="box" style={{ marginTop: 18 }}>
            <div className="h">
              <span className="lbl">pending by target topic</span>
              <span className="dim small">
                {d.scan.exists ? `read ${int(d.scan.read ?? 0)} records${d.scan.complete ? "" : " (stopped early: counts are partial)"}` : ""}
              </span>
            </div>
            {!d.scan.exists ? (
              <div className="empty">No vayu.schedule topic: nothing was ever scheduled on this cluster.</div>
            ) : !d.scan.topics.length ? (
              <div className="empty">Nothing pending.</div>
            ) : (
              <table className="t">
                <thead>
                  <tr>
                    <th>topic</th>
                    <th className="r">pending</th>
                    <th>next due</th>
                  </tr>
                </thead>
                <tbody>
                  {d.scan.topics.map((t) => (
                    <tr key={t.topic}>
                      <td>
                        <Link to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t.topic }}>
                          {t.topic}
                        </Link>
                      </td>
                      <td className="n">{int(t.pending)}</td>
                      <td className="mono small">
                        {stamp(t.next_due)} · {due(t.next_due, d.now)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}
        <p className="dim small" style={{ marginTop: 14 }}>
          Schedule a message from a topic's Produce dialog, or produce to vayu.schedule with headers vayu-target and vayu-deliver-at (or vayu-deliver-after).
        </p>
      </div>
    </>
  );
}
