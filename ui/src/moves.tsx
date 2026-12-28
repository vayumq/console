// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Move partitions: what is on each broker, moves in progress, and a planner whose result is
// reviewed before anything happens. The server makes the plan (src/kafka/plan.rs).

import { usePage } from "./pages";
import { Fragment, useEffect, useRef, useState } from "react";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Broker, type Limit, type MoveResults, type Moving, type Plan, type Topic, type TopicRow } from "./api";
import { PathBar, useCluster, useOverview, useTopics, whyNot } from "./shell";
import { useBrokers } from "./overview";
import { Step, Warn } from "./security";
import { Icon } from "./icons";
import { ErrorNote, Modal, Tile, useSort, Empty, Pic, Loading } from "./ui";
import { bytes, int, plural } from "./format";
import type { MovesSearch } from "./main";
import sec from "./security.module.css";
import st from "./moves.module.css";

type InProgress = { moving: Moving[]; gone: { id: number; replicas: number }[] };
type LimitState = { supported: boolean; set: Limit[]; ours: boolean };

// Also this often while nothing moves: a cluster lists a new move only some time after accepting it.
const useMoves = (c: string) =>
  useQuery({ queryKey: [c, "moves"], queryFn: () => api<InProgress>(`/clusters/${enc(c)}/moves`), refetchInterval: 2000 });
const useLimit = (c: string, moving: boolean) =>
  useQuery({ queryKey: [c, "moves", "limit"], queryFn: () => api<LimitState>(`/clusters/${enc(c)}/moves/limit`), refetchInterval: moving ? 5000 : 15000 });

export function Moves() {
  const c = useCluster();
  const qc = useQueryClient();
  const br = useBrokers(c.id);
  const mv = useMoves(c.id);
  const moving = mv.data?.moving ?? [];
  const [done, setDone] = useState<MoveResults | null>(null);
  const [finished, setFinished] = useState(false);
  const before = useRef(0);
  useEffect(() => {
    if (before.current && !moving.length) {
      setFinished(true);
      qc.invalidateQueries({ queryKey: [c.id] });
    } else if (moving.length) setFinished(false);
    before.current = moving.length;
  }, [moving.length, qc, c.id]);
  const one = br.data?.brokers.length === 1 && !mv.data?.gone.length;
  const gone = mv.data?.gone ?? [];
  return (
    <>
      <PathBar parts={["move partitions"]} meta={!mv.data || one ? "" : <span role="status">{moving.length ? `${plural(moving.length, "partition")} moving now` : finished ? "Nothing is moving any more." : "Nothing is moving."}</span>} />
      <div className="page">
        <ErrorNote error={br.error ?? mv.error} />
        {!br.data && !br.error && <Loading />}
        {one ? (
          <Empty pic="spread" title="This cluster has one broker"><p>There is nowhere to move partitions to. Add a second broker first.</p></Empty>
        ) : (
          br.data && (
            <>
              {done && <Outcome r={done} />}
              {mv.data && <Running moving={moving} />}
              <OnBrokers brokers={br.data.brokers} gone={gone} />
              <Planner brokers={br.data.brokers} gone={gone} onDone={setDone} />
            </>
          )
        )}
      </div>
    </>
  );
}

function Bar({ n, most }: { n: number | null; most: number }) {
  return (
    <span className="meter" aria-hidden="true">
      <i style={{ width: `${n ? Math.max(2, (n / Math.max(1, most)) * 100) : 0}%` }} />
    </span>
  );
}

function OnBrokers({ brokers, gone }: { brokers: Broker[]; gone: InProgress["gone"] }) {
  const { sorted } = useSort(brokers, "id");
  const most = (k: "leaders" | "replicas" | "bytes") => Math.max(...brokers.map((b) => b[k] ?? 0));
  const cell = (b: Broker, k: "leaders" | "replicas" | "bytes") => (
    <td className={st.load}>
      {k === "bytes" ? bytes(b[k]) : int(b[k])}
      <Bar n={b[k]} most={most(k)} />
    </td>
  );
  const name = (id: number, more: string | null) => (
    <td>
      <div className="name">
        <Tile icon="broker" />
        <div>
          <b>Broker {id}</b>
          {more && <small>{more}</small>}
        </div>
      </div>
    </td>
  );
  return (
    <section className="box">
      <div className="h">
        <h2>On each broker</h2>
      </div>
      <div className={st.scroll} tabIndex={0} role="group" aria-label="Load of each broker">
        <table className="t">
          <thead>
            <tr>
              <th>broker</th>
              <th>leaders</th>
              <th>copies</th>
              <th>stored</th>
              <th>state</th>
            </tr>
          </thead>
          <tbody>
            {sorted.map((b) => (
              <tr key={b.id}>
                {name(b.id, b.rack && `rack ${b.rack}`)}
                {cell(b, "leaders")}
                {cell(b, "replicas")}
                {cell(b, "bytes")}
                <td>
                  <span className={`pill ${b.fenced ? "bad" : b.maintenance ? "warn" : "ok"}`}>{b.fenced ? "off" : b.maintenance ? "out for a restart" : "serving"}</span>
                </td>
              </tr>
            ))}
            {gone.map((g) => (
              <tr key={g.id}>
                {name(g.id, null)}
                <td>–</td>
                <td>{int(g.replicas)}</td>
                <td>–</td>
                <td>
                  <span className="pill warn">not in the cluster now</span>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

// ---------------------------------------------------------------------------
// Moves in progress

type Seen = { t: number; copied: number };
const WINDOW = 20_000;
const keyOf = (m: { topic: string; partition: number }) => `${m.topic}-${m.partition}`;

/** What each move had copied at the last polls, to work out its speed. */
function useSpeeds(moving: Moving[], at: number) {
  const seen = useRef(new Map<string, Seen[]>());
  if (at && !seen.current.has(`@${at}`)) {
    const next = new Map<string, Seen[]>([[`@${at}`, []]]);
    for (const m of moving) {
      const old = (seen.current.get(keyOf(m)) ?? []).filter((s) => at - s.t <= WINDOW);
      next.set(keyOf(m), m.copied == null ? old : [...old, { t: at, copied: m.copied }]);
    }
    seen.current = next;
  }
  return seen.current;
}

const seconds = (s: number) => (s < 60 ? `${Math.max(1, Math.round(s))} s` : s < 3600 ? `${Math.round(s / 60)} min` : `${Math.floor(s / 3600)} h ${Math.round((s % 3600) / 60)} min`);

/** Time left from measured progress only. */
function timeLeft(total: number | null, copied: number | null, s: Seen[] = []): string {
  if (total == null || copied == null) return "not known";
  if (copied >= total) return "finishing";
  const a = s[0], b = s[s.length - 1];
  if (!a || b.t - a.t < 1500) return "measuring";
  if (b.copied > a.copied) return seconds(((total - copied) / (b.copied - a.copied)) * ((b.t - a.t) / 1000));
  return b.t - a.t < WINDOW / 2 ? "measuring" : "no progress now";
}

function Running({ moving }: { moving: Moving[] }) {
  const c = useCluster();
  const qc = useQueryClient();
  const limit = useLimit(c.id, moving.length > 0);
  const at = useMoves(c.id).dataUpdatedAt;
  const seen = useSpeeds(moving, at);
  const [err, setErr] = useState<unknown>(null);
  const [ask, setAsk] = useState(false);
  const moves = usePage(moving, "", "moving");

  const cancel = async (list: Moving[]) => {
    setErr(null);
    setAsk(false);
    try {
      const r = await api<MoveResults>(`/clusters/${enc(c.id)}/moves/cancel`, "POST", { moves: list.map((m) => ({ topic: m.topic, partition: m.partition })) });
      const bad = r.results.filter((x) => x.error);
      if (bad.length) setErr(`${plural(bad.length, "move")} not cancelled. ${keyOf(bad[0])}: ${bad[0].error}`);
    } catch (x) {
      setErr(x);
    }
    qc.invalidateQueries({ queryKey: [c.id, "moves"] });
  };

  const known = moving.every((m) => m.total != null && m.copied != null);
  const sum = (f: (m: Moving) => number | null) => moving.reduce((n, m) => n + (f(m) ?? 0), 0);
  const total = sum((m) => m.total), copied = sum((m) => m.copied);
  return (
    <>
      <ErrorNote error={err ?? limit.error} />
      {moving.length > 0 && (
        <section className="box">
          <div className="h">
            <h2>Moves in progress</h2>
            <button className="btn sm danger" disabled={!c.manages} title={c.manages ? "" : whyNot(c)} onClick={() => setAsk(true)}>
              Cancel all
            </button>
          </div>
          <div className={st.total}>
            {known && total > 0 && <b>{Math.floor((copied / total) * 100)}%</b>}
            <span>{known ? `${bytes(copied)} of ${bytes(total)} copied` : "The size to copy is not known"}</span>
            {known && total > 0 && (
              <span className="meter" role="progressbar" aria-label="Copied" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.floor((copied / total) * 100)}>
                <i style={{ width: `${(copied / total) * 100}%` }} />
              </span>
            )}
          </div>
          <div className={st.scroll} tabIndex={0} role="group" aria-label="Partitions that are moving">
            <table className="t">
              <thead>
                <tr>
                  <th>topic</th>
                  <th>from brokers</th>
                  <th>to brokers</th>
                  <th>copied</th>
                  <th>time left</th>
                  <th><span className="sr">Actions</span></th>
                </tr>
              </thead>
              <tbody>
                {moves.shown.map((m) => (
                  <tr key={keyOf(m)}>
                    <PartitionName m={m} />
                    <td>{m.from.join(", ")}</td>
                    <td>{m.to.join(", ")}</td>
                    <td className={st.load}>
                      {m.total == null || m.copied == null ? (
                        "not known"
                      ) : m.total === 0 ? (
                        "no data"
                      ) : (
                        <>
                          {Math.floor((m.copied / m.total) * 100)}% of {bytes(m.total)}
                          <Bar n={m.copied} most={m.total} />
                        </>
                      )}
                    </td>
                    <td>{timeLeft(m.total, m.copied, seen.get(keyOf(m)))}</td>
                    <td className="r">
                      <button className="btn sm" disabled={!c.manages} title={c.manages ? "" : whyNot(c)} aria-label={`Cancel ${keyOf(m)}`} onClick={() => cancel([m])}>
                        Cancel
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            {moves.pager}
          </div>
        </section>
      )}
      {limit.data && <LimitNote limit={limit.data} moving={moving.length > 0} />}
      {ask && (
        <Modal title="Cancel all moves" onClose={() => setAsk(false)}>
          <div className="form">
            <p>
              Cancel {plural(moving.length, "move")}? These partitions stay on the brokers they were on, and what was copied so far is thrown away. No messages are lost. Moves that already finished stay, and one that is almost done may still finish.
            </p>
            <div className="row">
              <button className="btn" onClick={() => setAsk(false)}>
                Keep moving
              </button>
              <button className="btn danger" autoFocus onClick={() => cancel(moving)}>
                Cancel {plural(moving.length, "move")}
              </button>
            </div>
          </div>
        </Modal>
      )}
    </>
  );
}

const PartitionName = ({ m }: { m: { topic: string; partition: number } }) => (
  <td className="trunc" title={m.topic}>
    <div className="name">
      <Tile icon="topic" />
      <div>
        <b className={st.topic}>{m.topic}</b>
        <small>partition {m.partition}</small>
      </div>
    </div>
  </td>
);

/** A replication speed limit that is set now, and the way to remove it. */
function LimitNote({ limit, moving }: { limit: LimitState; moving: boolean }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  if (!limit.set.length || (limit.ours && !moving)) return null;
  const rates = [...new Set(limit.set.filter((l) => l.broker).map((l) => `${Number(l.value) / 1e6} MB/s`))];
  const remove = async () => {
    try {
      const r = await api<{ left: Limit[] }>(`/clusters/${enc(c.id)}/moves/limit/remove`, "POST", { set: limit.set });
      setErr(r.left.length ? `Still set on ${r.left.map((l) => l.name).join(", ")}. It may be a default for all brokers: remove it with kafka-configs.` : null);
    } catch (x) {
      setErr(x);
    }
    qc.invalidateQueries({ queryKey: [c.id, "moves", "limit"] });
  };
  return (
    <>
      <div className={`note ${moving ? "" : "warn"} ${st.line}`}>
        <span>
          {rates.length ? `Speed limit: ${rates.join(", ")} per broker. ` : "Settings of a speed limit are left on some topics. "}
          {limit.ours
            ? "This console removes it when the moves finish."
            : moving
              ? "This console will not remove it: it was set by another tool or person, or before the console restarted."
              : "Nothing is moving, so it is probably left over. It would slow down the next move and brokers that catch up."}
        </span>
        <button className="btn sm" disabled={!c.manages} title={c.manages ? "" : whyNot(c)} onClick={remove}>
          Remove limit
        </button>
      </div>
      <ErrorNote error={err} />
    </>
  );
}

// ---------------------------------------------------------------------------
// Planner

/** Chosen topics (null = every partition), in the URL as `orders,clicks:0.2`. */
type Sel = Map<string, number[] | null>;
const readSel = (s = ""): Sel =>
  new Map(
    s.split(",").filter(Boolean).map((x) => {
      const [t, ps] = x.split(":");
      return [t, ps == null ? null : ps.split(".").map(Number)];
    }),
  );
const writeSel = (s: Sel) => [...s].map(([t, ps]) => (ps ? `${t}:${ps.join(".")}` : t)).join(",") || undefined;

const MODES = [
  ["spread", "Spread evenly", "About the same number of copies on every broker. For after you add a broker."],
  ["only", "Use only some brokers", "Keep the chosen partitions on the brokers you tick."],
  ["empty", "Empty a broker", "Move everything off one broker before you remove it, internal topics too."],
  ["copies", "Change the number of copies", "More copies survive more broken brokers, and take more disk."],
] as const;

function Planner({ brokers, gone, onDone }: { brokers: Broker[]; gone: InProgress["gone"]; onDone: (r: MoveResults | null) => void }) {
  const c = useCluster();
  const s = useSearch({ strict: false }) as MovesSearch;
  const nav = useNavigate();
  const redpanda = useOverview(c.id).data?.kind === "redpanda";
  const set = (x: Partial<MovesSearch>) => nav({ to: "/c/$cluster/moves", params: { cluster: c.id }, search: { ...s, ...x }, replace: true });
  const [plan, setPlan] = useState<Plan | null>(null);
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);

  const mode = MODES.some((m) => m[0] === s.mode) ? s.mode! : "spread";
  const sel = readSel(s.sel);
  const ticked = (s.brokers ?? "").split(",").filter(Boolean).map(Number);
  const ids = brokers.map((b) => b.id).sort((a, b) => a - b);
  const missing =
    mode === "empty" ? (s.broker ? "" : "Choose the broker to empty.")
    : !sel.size ? "Choose topics or partitions."
    : mode === "only" && !ticked.length ? "Tick at least one broker."
    : mode === "copies" && !s.copies ? "Say how many copies."
    : "";

  const review = async () => {
    setBusy(true);
    setErr(null);
    onDone(null);
    try {
      setPlan(
        await api<Plan>(`/clusters/${enc(c.id)}/moves/plan`, "POST", {
          mode,
          brokers: ticked,
          broker: s.broker ? Number(s.broker) : undefined,
          copies: s.copies ? Number(s.copies) : undefined,
          select: mode === "empty" ? [] : [...sel].map(([topic, partitions]) => ({ topic, partitions })),
        }),
      );
    } catch (x) {
      setPlan(null);
      setErr(x);
    } finally {
      setBusy(false);
    }
  };

  const start = (r: MoveResults) => {
    setPlan(null);
    onDone(r);
    if (!r.failed) set({ sel: undefined });
    // What moves now is the first thing on the page.
    document.querySelector("main")?.scrollTo(0, 0);
  };
  if (plan?.moves.length) return <Review plan={plan} n={mode === "empty" ? 2 : 3} brokers={brokers} again={review} onBack={() => setPlan(null)} onDone={start} />;
  const whole = [...sel.values()].filter((p) => !p).length;
  const single = [...sel.values()].reduce((n, p) => n + (p?.length ?? 0), 0);
  return (
    <>
      <Step n={1} title="What should happen?">
        <div className={sec.cards} role="radiogroup" aria-label="What should happen?">
          {MODES.map(([k, label, what]) => (
            <label key={k} className={`pick ${st.scene}`}>
              <Pic name={k} />
              <input type="radio" name="mode" checked={mode === k} onChange={() => (setPlan(null), setErr(null), set({ mode: k }))} />
              <span>
                <b>{label}</b>
                {what}
              </span>
            </label>
          ))}
        </div>
        {mode === "only" && (
          <div className={st.line} role="group" aria-label="Brokers to use">
            <b>Brokers to use</b>
            {ids.map((id) => (
              <label key={id} className="check">
                <input type="checkbox" checked={ticked.includes(id)} onChange={(e) => (setPlan(null), set({ brokers: (e.target.checked ? [...ticked, id] : ticked.filter((x) => x !== id)).sort((a, b) => a - b).join(",") || undefined }))} />
                Broker {id}
                <span className="dim">{brokers.find((b) => b.id === id)?.rack}</span>
              </label>
            ))}
          </div>
        )}
        {mode === "empty" && (
          <label className={st.short}>
            Broker to empty
            <select value={s.broker ?? ""} onChange={(e) => (setPlan(null), set({ broker: e.target.value || undefined }))}>
              <option value="">Choose</option>
              {ids.map((id) => (
                <option key={id}>{id}</option>
              ))}
              {gone.map((g) => (
                <option key={g.id} value={g.id}>
                  {g.id} (not in the cluster now)
                </option>
              ))}
            </select>
          </label>
        )}
        {mode === "copies" && (
          <div className={st.line}>
            <label className={st.short}>
              Copies of each partition
              <input type="number" min={1} max={ids.length} step={redpanda ? 2 : 1} value={s.copies ?? ""} onChange={(e) => (setPlan(null), set({ copies: e.target.value || undefined }))} />
            </label>
            {redpanda && <span className="dim">Redpanda takes 1, 3, 5 and so on, for whole topics, and picks the brokers itself.</span>}
          </div>
        )}
      </Step>
      {mode !== "empty" && <Picker sel={sel} onSel={(x) => (setPlan(null), set({ sel: writeSel(x) }))} s={s} set={set} />}
      <div className={`box ${st.bar} ${missing ? "" : st.stay}`}>
        <ErrorNote error={err} />
        {plan && <div className="note">Nothing to move: these partitions are already where this would put them.</div>}
        <div className={st.line}>
          <p>
            <b>{missing || (mode === "empty" ? `Everything on broker ${s.broker} will move.` : `${[whole && plural(whole, "whole topic"), single && plural(single, "single partition")].filter(Boolean).join(" and ")} chosen.`)}</b>
            <span className="dim">You see the plan before anything moves. Copies of a partition go to different racks when there are enough.</span>
          </p>
          <button className="btn go" disabled={!!missing || busy} aria-busy={!!busy} onClick={review}>
            {busy ? "Planning…" : "Review plan"}
          </button>
        </div>
      </div>
    </>
  );
}

function Picker({ sel, onSel, s, set }: { sel: Sel; onSel: (s: Sel) => void; s: MovesSearch; set: (x: Partial<MovesSearch>) => void }) {
  const c = useCluster();
  const q = useTopics(c.id);
  const [open, setOpen] = useState<string | null>(null);
  const text = (s.q ?? "").toLowerCase();
  const all = q.data?.topics ?? [];
  const internal = all.filter((t) => t.internal);
  const { sorted, th } = useSort(all.filter((t) => (s.internal || !t.internal) && t.name.toLowerCase().includes(text)), "name");
  const put = (names: string[], ps: number[] | null, on: boolean) => {
    const n = new Map(sel);
    for (const t of names) if (on) n.set(t, ps);
      else n.delete(t);
    onSel(n);
  };
  const shown = sorted.map((t) => t.name);
  const every = shown.length > 0 && shown.every((t) => sel.get(t) === null);
  const partly = (el: HTMLInputElement | null, on: boolean) => {
    if (el) el.indeterminate = on;
  };
  return (
    <section className="box">
      <div className="h">
        <h2 className={sec.step}>
          <span>2</span>
          Which topics?
        </h2>
      </div>
      <div className={`tools ${st.find}`}>
        <label className="field" style={{ width: 320 }}>
          <Icon name="search" />
          <input data-filter value={s.q ?? ""} onChange={(e) => set({ q: e.target.value || undefined })} placeholder="Find a topic" aria-label="Filter topics by name" />
        </label>
        {internal.length > 0 && (
          <label className="check">
            <input
              type="checkbox"
              checked={!!s.internal}
              onChange={(e) => {
                const keep = new Map([...sel].filter(([t]) => !internal.some((x) => x.name === t)));
                set({ internal: e.target.checked ? "yes" : undefined, sel: writeSel(e.target.checked ? sel : keep) });
              }}
            />
            Show internal topics
          </label>
        )}
        {q.data && q.data.total > all.length && <span className="warn">Only the first {int(all.length)} of {int(q.data.total)} topics are listed.</span>}
      </div>
      <ErrorNote error={q.error} retry={q.refetch} />
      <div className={st.scroll} tabIndex={0} role="group" aria-label="Topics to choose from">
        {sorted.length > 0 && (
          <table className={`t ${st.pick}`}>
            <thead>
              <tr>
                <th>
                  <input type="checkbox" aria-label="Choose all topics shown" checked={every} ref={(el) => partly(el, !every && shown.some((t) => sel.has(t)))} onChange={(e) => put(shown, null, e.target.checked)} />
                </th>
                {th("name", "topic")}
                {th("partitions", "partitions", true)}
                {th("replication", "copies", true)}
                {th("bytes", "size", true)}
                <th><span className="sr">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {sorted.map((t) => {
                const ps = sel.get(t.name);
                return (
                  <Fragment key={t.name}>
                    <tr className={sel.has(t.name) ? "sel" : ""}>
                      <td>
                        <input type="checkbox" aria-label={`Choose ${t.name}`} checked={ps === null} ref={(el) => partly(el, !!ps)} onChange={(e) => put([t.name], null, e.target.checked)} />
                      </td>
                      <td className="trunc" title={t.name}>
                        <b>{t.name}</b>
                        {t.under_replicated > 0 && <span className="pill warn">{t.under_replicated} under-replicated</span>}
                      </td>
                      <td className="n">{ps ? `${ps.length} of ${t.partitions}` : t.partitions}</td>
                      <td className="n">{t.replication}</td>
                      <td className="n">{bytes(t.bytes)}</td>
                      <td className="r">
                        <button className="btn sm" aria-expanded={open === t.name} aria-label={`Partitions of ${t.name}`} onClick={() => setOpen(open === t.name ? null : t.name)}>
                          {open === t.name ? "Hide partitions" : "Choose partitions"}
                        </button>
                      </td>
                    </tr>
                    {open === t.name && <PartitionRows t={t} chosen={ps} onPick={(x) => put([t.name], x.length === t.partitions ? null : x, x.length > 0)} />}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
        )}
        {!q.data && !q.error && <Loading bare />}
        {q.data && !sorted.length && <div className="empty">{all.length ? "No topic matches." : "There are no topics yet."}</div>}
      </div>
    </section>
  );
}

function PartitionRows({ t, chosen, onPick }: { t: TopicRow; chosen: number[] | null | undefined; onPick: (ps: number[]) => void }) {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "topic", t.name], queryFn: () => api<Topic>(`/clusters/${enc(c.id)}/topics/${enc(t.name)}`) });
  if (q.error) return <tr><td colSpan={6}><ErrorNote error={q.error} retry={q.refetch} /></td></tr>;
  const all = q.data?.partition_list ?? [];
  const on = chosen === null ? all.map((p) => p.partition) : (chosen ?? []);
  return all.map((p) => (
    <tr key={p.partition} className={st.sub}>
      <td>
        <input
          type="checkbox"
          aria-label={`Choose ${t.name} partition ${p.partition}`}
          checked={on.includes(p.partition)}
          onChange={(e) => onPick(e.target.checked ? [...on, p.partition].sort((a, b) => a - b) : on.filter((x) => x !== p.partition))}
        />
      </td>
      <td>
        Partition {p.partition}
        {p.leader < 0 && <span className="pill bad">offline</span>}
      </td>
      <td className="r dim" colSpan={2}>
        on {p.replicas.length === 1 ? "broker" : "brokers"} {p.replicas.join(", ")}
      </td>
      <td className="n">{bytes(p.bytes)}</td>
      <td />
    </tr>
  ));
}

function Outcome({ r }: { r: MoveResults }) {
  const bad = r.results.filter((x) => x.error);
  return (
    <div className={`note ${bad.length ? "bad" : ""}`} role="status">
      {r.started ? `Started: ${plural(r.started, "partition")}. ` : "Nothing was started. "}
      {bad.length > 0 && `The cluster refused ${plural(bad.length, "partition")}:`}
      {bad.slice(0, 10).map((x) => (
        <div key={keyOf(x)} className={st.refused}>
          <b>{keyOf(x)}</b>: {x.error}
        </div>
      ))}
      {bad.length > 10 && <div>and {int(bad.length - 10)} more.</div>}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Review

function Review({ plan, n, brokers, again, onBack, onDone }: { plan: Plan; /** The number of this step. */ n: number; brokers: Broker[]; again: () => void; onBack: () => void; onDone: (r: MoveResults) => void }) {
  const c = useCluster();
  const moves = usePage(plan.moves, "");
  const qc = useQueryClient();
  const limit = useLimit(c.id, false).data;
  const [mbs, setMbs] = useState("");
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const title = useRef<HTMLHeadingElement>(null);
  useEffect(() => title.current?.focus(), []);
  useEffect(() => setErr(null), [plan]);
  const topics = new Set(plan.moves.map((m) => m.topic)).size;
  const free = new Map(brokers.map((b) => [b.id, b.disk_usable]));
  const full = plan.brokers.filter((b) => b.incoming > (free.get(b.id) ?? Infinity));
  const picks = plan.copies != null;
  const blocked = limit?.supported && limit.set.length > 0;

  const start = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setErr(null);
    try {
      const r = await api<MoveResults>(`/clusters/${enc(c.id)}/moves/apply`, "POST", {
        moves: plan.moves.map(({ topic, partition, from, to }) => ({ topic, partition, from, to })),
        copies: plan.copies,
        limit: mbs ? Math.round(Number(mbs) * 1e6) : null,
      });
      onDone(r);
      qc.invalidateQueries({ queryKey: [c.id] });
    } catch (x) {
      setErr(x);
      setBusy(false);
    }
  };
  return (
    // One form, so that the buttons stay in view over all of the review.
    <form onSubmit={start} className={sec.stack}>
      <div className="box">
        <div className="h">
          <h2 className={sec.step} ref={title} tabIndex={-1}>
            <span aria-hidden="true">{n}</span>
            Review: {plural(plan.moves.length, "partition")} of {plural(topics, "topic")} will change
          </h2>
        </div>
        <div className={st.facts}>
          <p>
            {plan.copying === 0 ? (
              <>
                <strong>No data is copied.</strong> Only {plan.moves.every((m) => m.to && m.to.length === m.from.length) ? "the first choice for leader changes." : "copies are removed, or the first choice for leader changes."}
              </>
            ) : (
              <>
                <strong>{plan.copy == null ? "The size to copy is not known" : `${bytes(plan.copy)} to copy`}</strong> for {plural(plan.copying, "partition")}. Until it is done, the brokers involved use more network and disk.
              </>
            )}{" "}
            Producers and consumers keep working. A partition can change its leader, and clients follow by themselves.
          </p>
          {plan.copying > 0 && limit && !limit.supported && (
            <p>
              Redpanda limits the copy speed itself, with its cluster setting <span className="mono">raft_learner_recovery_rate</span>. It cannot be set from here.
            </p>
          )}
          {picks && <p>Redpanda picks the brokers for the new number of copies ({plan.copies}).</p>}
          {full.map((b) => (
            <div key={b.id} className={`note bad ${sec.warnbox}`} role="alert">
              <Icon name="warn" />
              <div>
                Broker {b.id} would get {bytes(b.incoming)} and has {bytes(free.get(b.id))} of disk free. It would run full.
              </div>
            </div>
          ))}
          {plan.under_replicated.length > 0 && (
            <Warn>
              Under-replicated right now: {plan.under_replicated.slice(0, 5).join(", ")}
              {plan.under_replicated.length > 5 && ` and ${int(plan.under_replicated.length - 5)} more`}. A copy is missing or behind. If you can, wait until it has caught up.
            </Warn>
          )}
        </div>
        {plan.brokers.length > 0 && (
          <div className={st.scroll} tabIndex={0} role="group" aria-label="What changes on each broker">
            <table className="t">
              <thead>
                <tr>
                  <th>broker</th>
                  <th>copies</th>
                  {plan.brokers[0].leaders && <th>first choice for leader</th>}
                  <th className="r">data coming in</th>
                </tr>
              </thead>
              <tbody>
                {plan.brokers.map((b) => (
                  <tr key={b.id}>
                    <td>
                      <b>Broker {b.id}</b> <span className="dim">{b.rack && `rack ${b.rack}`}</span>
                    </td>
                    <td>{change(b.replicas)}</td>
                    {b.leaders && <td>{change(b.leaders)}</td>}
                    <td className="n">{b.incoming ? bytes(b.incoming) : "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      <div className="box">
        <div className="h">
          <h2>Partition by partition</h2>
        </div>
        <div className={st.scroll} tabIndex={0} role="group" aria-label="Partitions in this plan">
          <table className="t">
            <thead>
              <tr>
                <th>topic</th>
                <th>on brokers now</th>
                <th>after</th>
                <th className="r">to copy</th>
              </tr>
            </thead>
            <tbody>
              {moves.shown.map((m) => (
                <tr key={keyOf(m)}>
                  <PartitionName m={m} />
                  <td>{m.from.join(", ")}</td>
                  <td>
                    {m.to
                      ? m.to.map((b, i) => (
                          <Fragment key={b}>
                            {i > 0 && ", "}
                            {m.from.includes(b) ? b : <b className={st.new} title="New on this broker">{b}</b>}
                          </Fragment>
                        ))
                      : `${plan.copies}, chosen by the cluster`}
                  </td>
                  <td className="n">{m.copy == null ? "not known" : m.copy ? bytes(m.copy) : "–"}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {moves.pager}
        </div>
      </div>

      {plan.copying > 0 && limit?.supported && (
        <Step n={n + 1} title="How fast?">
          <div className={sec.help}>
            <label className={st.short}>
              Speed limit per broker, MB/s
              <input type="number" min={0.1} max={100000} step="any" value={mbs} onChange={(e) => setMbs(e.target.value)} placeholder="none" disabled={!c.manages || blocked} title={c.manages ? "" : whyNot(c)} />
            </label>
            <p className="dim">
              {blocked
                ? "A speed limit is already set on this cluster. Remove it above to set another one."
                : "Keep it above what producers write, or the moves never finish. The console removes the limit afterwards. If it stops or you log out before that, this page shows the limit and lets you remove it."}
            </p>
          </div>
        </Step>
      )}
      <div className={`box ${st.bar} ${st.stay}`}>
        <ErrorNote error={err} />
        <div className={st.line}>
          <p>
            <b>Nothing has moved yet.</b>
            <span className="dim">{c.manages ? "You can cancel a move while it is copying." : `${whyNot(c)}.`}</span>
          </p>
          <button type="button" className="btn" onClick={onBack}>
            Back
          </button>
          {!!err && (
            <button type="button" className="btn" onClick={again}>
              Plan again
            </button>
          )}
          <button className="btn go" disabled={!c.manages || busy} aria-busy={!!busy} title={c.manages ? "" : whyNot(c)}>
            {busy ? "Starting…" : "Start moving"}
          </button>
        </div>
      </div>
    </form>
  );
}

const change = ([a, b]: [number, number]) =>
  a === b ? (
    int(a)
  ) : (
    <>
      <b>{int(b)}</b> <span className="dim">was {int(a)}</span>
    </>
  );
