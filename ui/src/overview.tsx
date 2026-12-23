// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Overview: a one-line plain-language health headline, the metric row, live charts, checks,
// consumer groups by lag and the brokers.

import { useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api, enc, type Brokers, type Group, type Overview as Ov } from "./api";
import { PathBar, useCluster, useOverview, useTopics } from "./shell";
import { useLive } from "./live";
import { ErrorNote, Spark } from "./ui";
import { bytes, int, plural, short, uptime } from "./format";
import { Connect, useDiagnostics } from "./connect";
import st from "./overview.module.css";

export const useBrokers = (c: string) => useQuery({ queryKey: [c, "brokers"], queryFn: () => api<Brokers>(`/clusters/${enc(c)}/brokers`), refetchInterval: 10000 });
export const useGroups = (c: string) => useQuery({ queryKey: [c, "groups"], queryFn: () => api<{ groups: Group[]; total: number }>(`/clusters/${enc(c)}/groups`), refetchInterval: 5000 });

type Trend = "growing" | "shrinking" | "steady";
/** Lag over the last minute of polls, per group: is it getting worse? */
export function useTrends(groups: Group[] | undefined): Record<string, Trend> {
  const hist = useRef(new Map<string, { t: number; lag: number }[]>());
  const now = Date.now();
  for (const g of groups ?? []) {
    const h = hist.current.get(g.group) ?? [];
    if (!h.length || now - h[h.length - 1].t > 2000) h.push({ t: now, lag: g.lag });
    while (h.length > 1 && now - h[0].t > 60_000) h.shift();
    hist.current.set(g.group, h);
  }
  const out: Record<string, Trend> = {};
  for (const [k, h] of hist.current) {
    // Need ~10 s of polls before saying anything.
    if (h.length < 3) continue;
    const d = h[h.length - 1].lag - h[0].lag;
    // Ignore jitter: a consumer that keeps up still shows a few messages in flight.
    out[k] = d > Math.max(20, h[0].lag * 0.01) ? "growing" : d < -Math.max(20, h[0].lag * 0.01) ? "shrinking" : "steady";
  }
  return out;
}

type Check = { level: "ok" | "warn" | "bad"; text: string };

function checks(o: Ov, b: Brokers | undefined, groups: Group[], trends: Record<string, Trend>, p99: number | null): Check[] {
  const out: Check[] = [];
  const down = b ? b.brokers.filter((x) => x.fenced).length : 0;
  out.push(down ? { level: "bad", text: `${plural(down, "broker")} fenced (not serving)` } : { level: "ok", text: `${o.brokers === 1 ? "The broker is" : `All ${o.brokers} brokers are`} in the cluster${b?.brokers.some((x) => x.fenced != null) ? " and unfenced" : ""}` });
  if (o.offline) out.push({ level: "bad", text: `${plural(o.offline, "partition")} offline: no leader, nothing can be read or written` });
  if (o.under_replicated) out.push({ level: "warn", text: `${plural(o.under_replicated, "partition")} under-replicated` });
  if (!o.offline && !o.under_replicated) out.push({ level: "ok", text: "Every partition has a leader and a full ISR" });
  for (const g of groups.filter((g) => trends[g.group] === "growing").slice(0, 3)) out.push({ level: "warn", text: `${g.group} is ${int(g.lag)} messages behind and falling further` });
  const stopped = groups.filter((g) => g.members === 0 && g.lag > 0);
  if (stopped.length) out.push({ level: "warn", text: `${stopped.length === 1 ? stopped[0].group + " has" : stopped.length + " groups have"} no members and ${int(stopped.reduce((s, g) => s + g.lag, 0))} unread messages` });
  const disks = (b?.brokers ?? []).filter((x) => x.disk_total && x.disk_usable != null);
  const fullest = disks.sort((x, y) => x.disk_usable! / x.disk_total! - y.disk_usable! / y.disk_total!)[0];
  if (fullest) {
    const used = 1 - fullest.disk_usable! / fullest.disk_total!;
    out.push({ level: used > 0.85 ? "warn" : "ok", text: `Fullest disk is broker ${fullest.id} at ${Math.round(used * 100)}% (${bytes(fullest.disk_usable)} free)` });
  }
  if (o.fsync_before_ack != null) {
    const fast = o.ack_before_fsync_topics?.length ?? 0;
    const lat = p99 != null ? `Produce p99 ${p99.toFixed(1)} ms, ` : "";
    out.push(fast ? { level: "ok", text: `${lat}${plural(fast, "topic")} acknowledged before fsync (opt-in)` } : { level: "ok", text: `${lat}fsync before ack on all topics` });
  }
  return out;
}

/** "prod-mumbai is healthy · 2 groups falling behind" */
function headline(name: string, o: Ov, groups: Group[], trends: Record<string, Trend>, fenced: number): [string, string[], boolean] {
  const issues: string[] = [];
  if (o.offline) issues.push(`${plural(o.offline, "partition")} offline`);
  if (fenced) issues.push(`${plural(fenced, "broker")} fenced`);
  if (o.under_replicated) issues.push(`${plural(o.under_replicated, "partition")} under-replicated`);
  const serious = issues.length > 0;
  const behind = groups.filter((g) => trends[g.group] === "growing").length;
  if (behind) issues.push(`${plural(behind, "group")} falling behind`);
  const stopped = groups.filter((g) => g.members === 0 && g.lag > 0).length;
  if (stopped) issues.push(`${plural(stopped, "stopped group")} with unread messages`);
  return [o.offline ? `${name} is partly down` : serious ? `${name} needs attention` : `${name} is healthy`, issues, serious];
}

export function Overview() {
  const c = useCluster();
  const ov = useOverview(c.id);
  const br = useBrokers(c.id);
  const gr = useGroups(c.id);
  const live = useLive(c.id);
  const trends = useTrends(gr.data?.groups);
  const tl = useTopics(c.id).data?.topics;
  const [connect, setConnect] = useState(false);
  const diagnostics = useDiagnostics(c);
  const s = live.samples;
  const last = s[s.length - 1];
  const o = ov.data;
  if (!o) return (<><PathBar parts={["overview"]} /><div className={st.body}>{ov.error ? <ErrorNote error={ov.error} /> : <span className="dim">Asking the cluster…</span>}</div></>);
  const groups = gr.data?.groups ?? [];
  const fenced = br.data?.brokers.filter((b) => b.fenced).length ?? 0;
  const [head, issues, bad] = headline(c.name, o, groups, trends, fenced);
  const racks = [...new Set((br.data?.brokers ?? []).map((b) => b.rack).filter(Boolean))];
  const internal = tl?.filter((t) => t.internal).length;
  const byLag = [...groups].sort((a, b) => b.lag - a.lag).slice(0, 6);
  const nodeUp = new Map((o.nodes ?? []).map((n) => [n.node_id, n.uptime_s]));
  const p99s = s.map((x) => x.p99 ?? 0);
  const charts: [string, number[], string, number?][] = [
    ["in msg/s", s.map((x) => x.in[0]), short(last?.in[0])],
    ["out msg/s", s.map((x) => x.out[0]), short(last?.out[0])],
    c.admin ? ["produce p99 ms", p99s, last?.p99 != null ? last.p99.toFixed(1) : "–"] : ["in bytes/s", s.map((x) => x.in[1] ?? 0), bytes(last?.in[1])],
    c.admin ? ["connections", s.map((x) => x.conns ?? 0), int(last?.conns)] : ["out bytes/s", s.map((x) => x.out[1] ?? 0), bytes(last?.out[1])],
  ];
  return (
    <>
      <PathBar parts={["overview"]} meta={`${o.kind_label}${o.cluster_id ? ` · ${o.cluster_id}` : ""}`}>
        <button className="btn" onClick={() => setConnect(true)}>
          Connect
        </button>
        <button className="btn" onClick={diagnostics} title="Download what the console sees as one JSON file, for a support ticket">
          Diagnostics bundle
        </button>
      </PathBar>
      {connect && <Connect c={c} onClose={() => setConnect(false)} />}
      <div className={st.body}>
        <h1 className={st.head}>
          <span className={bad ? "bad" : ""}>{head}</span>
          {issues.map((i) => (
            <span key={i} className={st.issue}>
              {" · "}
              {i}
            </span>
          ))}
        </h1>
        <div className={st.health}>
          <div>
            <div className="lbl">brokers</div>
            <div className={st.v}>
              {o.brokers - fenced}
              <small>/{o.brokers} up</small>
            </div>
            <div className={st.s}>
              controller {o.controller}
              {racks.length ? ` · racks ${racks.join(" ")}` : ""}
            </div>
          </div>
          <div>
            <div className="lbl">partitions</div>
            <div className={st.v}>{int(o.partitions)}</div>
            <div className={st.s}>
              {o.under_replicated} under-replicated · {o.offline} offline
            </div>
          </div>
          <div>
            <div className="lbl">topics</div>
            <div className={st.v}>{int(o.topics)}</div>
            <div className={st.s}>{internal == null ? "…" : `${o.topics - internal} user · ${internal} internal`}</div>
          </div>
          <div>
            <div className="lbl">stored</div>
            <div className={st.v}>
              {o.data_bytes == null ? "–" : bytes(o.data_bytes).split(" ")[0]}
              <small> {o.data_bytes == null ? "" : bytes(o.data_bytes).split(" ")[1]}</small>
            </div>
            <div className={st.s}>{o.data_bytes == null ? "the cluster does not report disk use" : `${bytes(o.data_bytes / Math.max(1, o.brokers))} per broker`}</div>
          </div>
        </div>
        <div className={st.charts}>
          {charts.map(([l, v, now]) => (
            <div key={l}>
              <div className={st.top}>
                <span className="lbl">{l}</span>
                <span className="mono">{now}</span>
              </div>
              <Spark values={v} />
            </div>
          ))}
        </div>
        <div className={st.cols}>
          <div className="box">
            <div className="h">
              <span className="lbl">checks</span>
            </div>
            <div className={st.checks}>
              {checks(o, br.data, groups, trends, last?.p99 ?? null).map((k, i) => (
                <div key={i}>
                  <span className={k.level === "ok" ? "dim" : k.level}>{k.level}</span>
                  {k.text}
                </div>
              ))}
            </div>
          </div>
          <div className="box">
            <div className="h">
              <span className="lbl">consumer groups by lag</span>
              {gr.data && <span className="dim small">{plural(gr.data.total, "group")}</span>}
            </div>
            {gr.error ? (
              <div className="empty">{(gr.error as Error).message}</div>
            ) : !byLag.length ? (
              <div className="empty">{gr.data ? "No consumer groups yet." : "…"}</div>
            ) : (
              <table className="t">
                <thead>
                  <tr>
                    <th>group</th>
                    <th>state</th>
                    <th className="r">members</th>
                    <th className="r">behind</th>
                    <th>trend</th>
                  </tr>
                </thead>
                <tbody>
                  {byLag.map((g) => (
                    <tr key={g.group}>
                      <td className="trunc">{g.group}</td>
                      <td className="dim">{g.state.toLowerCase()}</td>
                      <td className="n">{g.members}</td>
                      <td className="n">{int(g.lag)}</td>
                      <td className={`mono small ${trends[g.group] === "growing" ? "warn" : "dim"}`}>{({ growing: "+ growing", shrinking: "− shrinking", steady: "= steady" } as const)[trends[g.group]] ?? "…"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
        <div className="box" style={{ marginTop: 18 }}>
          <div className="h">
            <span className="lbl">brokers</span>
          </div>
          <table className="t">
            <thead>
              <tr>
                <th>id</th>
                <th>address</th>
                <th>rack</th>
                <th className="r">leaders</th>
                <th className="r">replicas</th>
                <th className="r">stored</th>
                <th className="r">disk free</th>
                <th className="r">up</th>
                <th>role</th>
              </tr>
            </thead>
            <tbody>
              {(br.data?.brokers ?? []).map((b) => (
                <tr key={b.id}>
                  <td className="mono">{b.id}</td>
                  <td className="mono small">
                    {b.host}:{b.port}
                  </td>
                  <td className="dim">{b.rack ?? "–"}</td>
                  <td className="n">{int(b.leaders)}</td>
                  <td className="n">{int(b.replicas)}</td>
                  <td className="n">{bytes(b.bytes)}</td>
                  <td className="n">{b.disk_usable == null ? "–" : bytes(b.disk_usable)}</td>
                  <td className="n">{uptime(nodeUp.get(b.id))}</td>
                  <td className={b.fenced ? "bad" : "dim"}>{[b.controller ? "controller" : "broker", b.fenced && "fenced", b.maintenance && "maintenance"].filter(Boolean).join(" · ")}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </>
  );
}
