// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Scheduled messages (VayuMQ): pending per node and per target topic, next due time.

import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { api, enc } from "./api";
import { PathBar, useCluster } from "./shell";
import { ErrorNote, Tile, Empty, Loading } from "./ui";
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
  const delivered = (d?.nodes ?? []).reduce((s, n) => s + (n.delivered_total ?? 0), 0);
  return (
    <>
      <PathBar parts={["scheduled"]} meta="Messages the cluster holds back until their time comes" />
      <div className="page">
        {q.error ? <ErrorNote error={q.error} retry={q.refetch} /> : !d && <Loading />}
        {d && !d.admin && (
          <div className="note">
            Totals and next due times come from each node's admin port: start the console with <span className="mono">--admin URL</span> (and the broker with <span className="mono">vayu start --admin</span>). Below is what reading vayu.schedule finds.
          </div>
        )}
        {d?.admin && (
          <section className={`box ${st.figs}`} aria-label="Key figures">
            {(
              [
                ["Waiting", int(pending), pending === 1 ? "message" : "messages"],
                ["Next one due", isFinite(next) ? due(next, d.now) : "–", isFinite(next) ? stamp(next) : "nothing waiting"],
                ["Due within an hour", count(3_600_000), `${count(60_000)} of them within a minute`],
                ["Delivered", int(delivered), "since the nodes started"],
              ] as const
            ).map(([l, v, more]) => (
              <div key={l}>
                <span>{l}</span>
                <b>{v}</b>
                <small>{more}</small>
              </div>
            ))}
          </section>
        )}
        {d?.nodes.filter((n) => n.error).map((n, i) => (
          <div key={i} className="note bad">
            {n.error}
          </div>
        ))}
        {d && (
          <section className="box">
            <div className="h">
              <h2>Waiting, by topic</h2>
              <span className={`small ${d.scan.complete === false ? "warn" : "dim"}`}>
                {d.scan.exists ? `${plural(d.scan.read ?? 0, "message")} scanned${d.scan.complete ? "" : ", stopped early: the counts are partial"}` : ""}
              </span>
            </div>
            {!d.scan.exists ? (
              <Empty bare pic="clock" title="Nothing was ever scheduled on this cluster"><p>To deliver a message later, choose Send a message on a topic, and set when.</p><Link className="btn go" to="/c/$cluster/topics" params={{ cluster: c.id }}>Choose a topic</Link></Empty>
            ) : !d.scan.topics.length ? (
              <Empty bare pic="clock" title="Nothing is waiting"><p>To deliver a message later, choose Send a message on a topic, and set when.</p><Link className="btn go" to="/c/$cluster/topics" params={{ cluster: c.id }}>Choose a topic</Link></Empty>
            ) : (
              <div className="scroll" tabIndex={0}>
                <table className="t">
                  <thead>
                    <tr>
                      <th>goes to topic</th>
                      <th className="r">waiting</th>
                      <th>next one due</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.scan.topics.map((t) => (
                      <tr key={t.topic}>
                        <td className="trunc">
                          <div className="name">
                            <Tile icon="topic" />
                            <div>
                              <Link to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t.topic }}>
                                {t.topic}
                              </Link>
                            </div>
                          </div>
                        </td>
                        <td className="n">
                          <b>{int(t.pending)}</b>
                        </td>
                        <td>
                          <Due t={t.next_due} now={d.now} />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}
        {d?.admin && (
          <section className="box">
            <div className="h">
              <h2>Where they are held</h2>
              <span className="dim small">partitions of vayu.schedule, on {plural(d.nodes.length, "node")}</span>
            </div>
            {!parts.length ? (
              <div className="empty">No schedule partition is led by these nodes yet: nothing was scheduled.</div>
            ) : (
              <div className="scroll" tabIndex={0}>
                <table className="t">
                  <thead>
                    <tr>
                      <th>partition</th>
                      <th>node</th>
                      <th className="r">waiting</th>
                      <th>next one due</th>
                      <th className="r">next offset</th>
                      <th className="r">size</th>
                    </tr>
                  </thead>
                  <tbody>
                    {parts
                      .sort((a, b) => a.partition - b.partition)
                      .map((p) => (
                        <tr key={p.partition}>
                          <td>
                            <b>{p.partition}</b>
                          </td>
                          <td>{p.node ?? "–"}</td>
                          <td className="n">
                            {int(p.pending)}
                            {p.more_beyond_index ? "+" : ""}
                          </td>
                          <td>
                            <Due t={p.next_due} now={d.now} />
                          </td>
                          <td className="n">{int(p.end)}</td>
                          <td className="n">{bytes(p.log_bytes)}</td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}
        <p className="dim">
          An app can schedule too: produce to vayu.schedule with the headers <span className="mono">vayu-target</span> and <span className="mono">vayu-deliver-at</span> (or <span className="mono">vayu-deliver-after</span>).
        </p>
      </div>
    </>
  );
}

const Due = ({ t, now }: { t: number | null; now: number }) =>
  t == null ? (
    <span className="dim">nothing waiting</span>
  ) : (
    <>
      {t < now - 5000 ? <span className="pill warn">{due(t, now)}</span> : `${due(t, now)},`} <span className="dim">{stamp(t)}</span>
    </>
  );
