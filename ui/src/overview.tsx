// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Overview: how the cluster is, in one sentence, and what needs care; then the key figures, live
// traffic, the consumer groups furthest behind, checks and the brokers.

import { useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useSearch } from "@tanstack/react-router";
import { api, enc, type Brokers, type Group, type Overview as Ov } from "./api";
import type { ConnectCluster } from "./connectors";
import { PathBar, useCluster, useOverview, useTopics } from "./shell";
import { topicRates, useLive } from "./live";
import { Icon } from "./icons";
import { Chart, Empty, Loading } from "./ui";
import { bytes, groupState, int, plural, short } from "./format";
import { Connect, useDiagnostics } from "./connect";
import { CreateTopic } from "./topics";
import { Produce } from "./produce";
import type { Issue } from "./news";
import st from "./overview.module.css";

export const useBrokers = (c: string) => useQuery({ queryKey: [c, "brokers"], queryFn: () => api<Brokers>(`/clusters/${enc(c)}/brokers`), refetchInterval: 10000 });
export const useGroups = (c: string) => useQuery({ queryKey: [c, "groups"], queryFn: () => api<{ groups: Group[]; total: number; unread: string[] }>(`/clusters/${enc(c)}/groups`), refetchInterval: 5000 });

type Trend = "growing" | "shrinking" | "steady";
/** Lag over the last minute of polls, per group: is it getting worse? */
export function useTrends(groups: Group[] | undefined): Record<string, Trend> {
  const hist = useRef(new Map<string, { t: number; lag: number }[]>());
  const now = Date.now();
  for (const g of groups ?? []) {
    const h = hist.current.get(g.group) ?? [];
    if (g.lag != null && (!h.length || now - h[h.length - 1].t > 2000)) h.push({ t: now, lag: g.lag });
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

/** "prod-mumbai is healthy", and what needs care, worst first. */
export function health(name: string, base: string, o: Ov, groups: Group[], trends: Record<string, Trend>, fenced: number, connect: ConnectCluster[] = []): { title: string; level: "ok" | "warn" | "bad"; issues: Issue[] } {
  const issues: Issue[] = [];
  const add = (id: string, n: number | string[], text: string, to: string, label: string, more: Partial<Issue> = {}) => issues.push({ id, n: typeof n === "number" ? n : n.length, who: typeof n === "number" ? [] : n, text, to: base + to, label, ...more });
  if (o.offline) add("offline", o.offline, `${plural(o.offline, "partition")} offline: nobody can read or write there.`, "/brokers", "Open brokers", { bad: true });
  if (fenced) add("fenced", fenced, `${plural(fenced, "broker")} not serving.`, "/brokers", "Open brokers");
  if (o.under_replicated) add("copies", o.under_replicated, `${plural(o.under_replicated, "partition")} with a copy missing or behind.`, "/topics?show=under-replicated", "Show topics");
  const serious = issues.length > 0;
  const say = (id: string, gs: Group[], one: (g: Group) => string, more: string, q: string) => {
    const who = gs.map((g) => g.group), soft = id === "behind";
    if (gs.length === 1) add(id, who, one(gs[0]), `/groups/${enc(gs[0].group)}`, "Open group", { soft });
    else if (gs.length) add(id, who, `${plural(gs.length, "group")} ${more}`, `/groups${q}`, "Show groups", { soft });
  };
  say("behind", groups.filter((g) => trends[g.group] === "growing" && g.members > 0), (g) => `${g.group} is falling behind${g.lag == null ? "" : `: ${plural(g.lag, "message")} to read`}.`, "are falling behind.", "?behind=1");
  say("stopped", groups.filter((g) => g.members === 0 && !!g.lag), (g) => `${g.group} has stopped. ${plural(g.lag!, "message")} ${g.lag === 1 ? "is" : "are"} waiting.`, "have stopped with messages still to read.", "?state=stopped");
  for (const k of connect) if (k.error) add(`connect ${k.name}`, 1, `Kafka Connect ${k.name} is not answering.`, "/connectors", "Show connectors");
  const failed = connect.flatMap((k) => k.connectors).filter((x) => x.failed > 0 || x.state === "FAILED");
  if (failed.length) add("failing", failed.map((x) => x.name), failed.length === 1 ? `Connector ${failed[0].name} is failing.` : `${failed.length} connectors are failing.`, "/connectors?show=failing", failed.length === 1 ? "Show connector" : "Show connectors");
  return { title: o.offline ? `${name} is partly down` : serious ? `${name} needs attention` : `${name} is healthy`, level: o.offline ? "bad" : serious ? "warn" : "ok", issues };
}

/** What needs care in this cluster, for the cutout, the menu and the overview: the same everywhere. `ready` once
 *  every answer is in, so that a slow one is not taken for a new problem. */
export function useHealth(c: { id: string; name: string; connect: boolean }) {
  const o = useOverview(c.id).data;
  const groups = useGroups(c.id).data?.groups;
  const br = useBrokers(c.id);
  const fenced = br.data?.brokers.filter((b) => b.fenced).length ?? 0;
  const cn = useQuery({ queryKey: [c.id, "connect"], enabled: c.connect, queryFn: () => api<{ connect: ConnectCluster[] }>(`/clusters/${enc(c.id)}/connect`), refetchInterval: 15000 });
  const trends = useTrends(groups);
  // A consumer that keeps up is always a few seconds behind, because it commits every few seconds. Not a problem.
  const rates = topicRates(useLive(c.id).samples);
  for (const g of groups ?? []) if (g.lag != null && g.lag < 30 * g.topics.reduce((n, t) => n + (rates[t] ?? 0), 0)) delete trends[g.group];
  return o && groups ? { ...health(c.name, `/c/${enc(c.id)}`, o, groups, trends, fenced, cn.data?.connect), ready: !!br.data && (!c.connect || !!cn.data) } : null;
}

/** The way to a first message, until this cluster has been used. */
function Start({ topic, sent, read, onConnect }: { topic?: { name: string; partitions: number }; sent: boolean; read: boolean; onConnect: () => void }) {
  const c = useCluster();
  const [open, setOpen] = useState<"topic" | "send" | null>(null);
  const steps = [
    { done: !!topic, title: "Make a topic", text: "A topic is a named list of messages. Make one for each kind, for example orders.", label: "Make a topic", go: () => setOpen("topic") },
    { done: sent, title: "Send a message", text: topic ? `Write any text and send it to ${topic.name}. You see it arrive at once.` : "Write any text and see it arrive.", label: "Send a message", go: () => setOpen("send") },
    { done: read, title: "Connect your app", text: "Copy a few lines into your app, so that it sends and reads by itself.", label: "Show me how", go: onConnect },
  ];
  const now = steps.findIndex((s) => !s.done);
  return (
    <section className={`box ${st.start}`}>
      <h2>Your first message, in 3 steps</h2>
      <ol>
        {steps.map((s, i) => (
          <li key={s.title} aria-current={i === now ? "step" : undefined}>
            <span className={s.done ? st.did : ""}>{s.done ? <Icon name="ok" /> : i + 1}</span>
            <div><b>{s.title}{s.done && <span className="sr"> (done)</span>}</b><p>{s.text}</p></div>
            {i === now && <button className="btn go" disabled={i < 2 && !c.writes} onClick={s.go}>{s.label}</button>}
          </li>
        ))}
      </ol>
      {!c.writes && now < 2 && <p className="dim">This console may only look. Start it with <code>--allow-writes</code>, or ask the person who runs it.</p>}
      {open === "topic" && <CreateTopic stay onClose={() => setOpen(null)} />}
      {open === "send" && topic && <Produce topic={topic.name} partitions={topic.partitions} init={{}} onClose={() => setOpen(null)} />}
    </section>
  );
}

export function Overview() {
  const c = useCluster();
  const ov = useOverview(c.id);
  const br = useBrokers(c.id);
  const gr = useGroups(c.id);
  const live = useLive(c.id);
  const h = useHealth(c);
  const tl = useTopics(c.id).data?.topics;
  const [connect, setConnect] = useState((useSearch({ strict: false }) as { connect?: number }).connect === 1);
  const diagnostics = useDiagnostics(c);
  const s = live.samples;
  const o = ov.data;
  if (!o) return (<><PathBar parts={["overview"]} /><div className="page">{ov.error ? <Empty pic="offline" title="The cluster does not answer"><p role="alert">{ov.error.message}</p><p>Check that the brokers are running, and that this machine can reach {c.bootstrap}. This page tries again by itself.</p><button className="btn go" onClick={() => ov.refetch()}>Try again</button></Empty> : <Loading />}</div></>);
  const groups = gr.data?.groups ?? [];
  const fenced = br.data?.brokers.filter((b) => b.fenced).length ?? 0;
  const rates = topicRates(s);
  const busy = (tl ?? []).filter((t) => !t.internal).sort((a, b) => (rates[b.name] ?? 0) - (rates[a.name] ?? 0) || (b.messages ?? 0) - (a.messages ?? 0)).slice(0, 5);
  const mine = (tl ?? []).filter((t) => !t.internal);
  const sent = mine.some((t) => t.messages);
  const fresh = !!tl && !!gr.data && mine.length < 4 && !(sent && groups.length);
  const byLag = [...groups].sort((a, b) => (b.lag ?? 0) - (a.lag ?? 0)).slice(0, 5);
  const recent = s.slice(-30);
  const down = o.offline ? `${plural(o.offline, "partition")} can’t be used` : fenced ? `${fenced} of ${plural(br.data?.brokers.length ?? o.brokers, "broker")} not working` : o.brokers === 1 ? "The broker is working" : `All ${o.brokers} brokers are working`;
  return (
    <>
      <PathBar parts={["overview"]}>
        <button className="btn" onClick={diagnostics} title="Download what the console sees as one JSON file, for a support ticket">Diagnostics bundle</button>
        <button className={`btn ${fresh ? "" : "go"}`} onClick={() => setConnect(true)}>Connect an app</button>
      </PathBar>
      {connect && <Connect c={c} topic={busy[0]?.name} onClose={() => setConnect(false)} />}
      <div className="page">
        <section className={`box ${st.cluster}`}>
          <div>
            <p>{c.name}</p>
            <h2>{down}</h2>
            <p>
              {!tl ? "" : mine.length ? `${plural(mine.length, "topic")}, ` : "No topics yet, "}{bytes(o.data_bytes)} stored. <Link to="/c/$cluster/brokers" params={{ cluster: c.id }}>View brokers</Link>
            </p>
            {h?.issues.length ? (
              <ul>
                {h.issues.slice(0, 4).map((i) => (
                  <li key={i.id} className={i.bad ? st.worse : ""}>
                    <Icon name="warn" />
                    <span>{i.text}</span>
                    <Link className="btn sm" to={i.to}>{i.label}</Link>
                  </li>
                ))}
              </ul>
            ) : (
              h && <p className={st.fine}><Icon name="ok" /> Nothing needs your attention</p>
            )}
          </div>
          <img src="/wind.webp" alt="" />
        </section>
        {fresh && <Start topic={mine[0]} sent={sent} read={groups.length > 0} onConnect={() => setConnect(true)} />}
        <section className={`box ${st.live}`}>
          {([["Messages coming in", 0, "var(--saffron)"], ["Messages going out", 1, "var(--ink-3)"]] as const).map(([label, k, color]) => {
            const v = recent.map((x) => (k ? x.out : x.in)[0]);
            return (
              <div key={label}>
                <div>
                  <h2>{label}</h2>
                  {v.length ? <p><b>{short(v[v.length - 1])}</b> per second</p> : <p>Waiting for readings</p>}
                </div>
                {v.length > 1 && <Chart height={64} label={`${label}, the last minute and a half`} lines={[{ values: v, color }]} />}
              </div>
            );
          })}
        </section>
        {!!(busy.length || groups.length) && <div className={st.two}>
          <section className="box">
            <div className="h">
              <h2>Busiest topics</h2>
              <Link to="/c/$cluster/topics" params={{ cluster: c.id }}>View all</Link>
            </div>
            <table className="t">
              <thead><tr><th>Topic</th><th className="r">Messages</th><th className="r">Per second</th></tr></thead>
              <tbody>
                {busy.map((t) => (
                  <tr key={t.name}>
                    <td className="trunc"><Link to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t.name }}>{t.name}</Link></td>
                    <td className="n">{int(t.messages)}</td>
                    <td className="n">{short(rates[t.name] ?? 0)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {tl && !busy.length && <div className="empty">No topics yet.</div>}
          </section>
          <section className="box">
            <div className="h">
              <h2>Consumer groups</h2>
              <Link to="/c/$cluster/groups" params={{ cluster: c.id }}>View all</Link>
            </div>
            {gr.error ? <div className="empty">{(gr.error as Error).message}</div> : (
              <table className="t">
                <thead><tr><th>Group</th><th>State</th><th className="r">Messages waiting</th></tr></thead>
                <tbody>
                  {byLag.map((g) => (
                    <tr key={g.group}>
                      <td className="trunc"><Link to="/c/$cluster/groups/$group" params={{ cluster: c.id, group: g.group }}>{g.group}</Link></td>
                      <td><span className={`${st.state} ${g.members ? "" : g.lag ? "warn" : "dim"}`}>{groupState(g.state)}</span></td>
                      <td className="n">{int(g.lag)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            {gr.data && !byLag.length && <div className="empty">No consumer groups yet.</div>}
          </section>
        </div>}
      </div>
    </>
  );
}
