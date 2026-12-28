// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Topics: a filterable, sortable list with live rates, and the create-topic dialog.

import { usePage, Capped } from "./pages";
import { announce } from "./notch";
import { useCallback, useMemo, useState } from "react";
import { Link, useNavigate } from "@tanstack/react-router";
import { useQueryClient } from "@tanstack/react-query";
import { api, enc, type TopicRow } from "./api";
import { whyNot, PathBar, useCluster, useOverview, useRowKeys, useTopics, useUrl } from "./shell";
import { useGroups } from "./overview";
import { topicRates, useLive } from "./live";
import { Icon } from "./icons";
import { ErrorNote, Modal, Tile, useSort, Empty, Loading } from "./ui";
import { bytes, cleanup, duration, int, plural, short } from "./format";
import st from "./topics.module.css";

const CHIPS = ["internal", "compacted", "under-replicated", "empty"] as const;
type Chip = (typeof CHIPS)[number];

function keep(t: TopicRow, on: Set<Chip>): boolean {
  if (t.internal && !on.has("internal")) return false;
  if (on.has("compacted") && !t.cleanup_policy?.includes("compact")) return false;
  if (on.has("under-replicated") && !t.under_replicated) return false;
  if (on.has("empty") && t.messages) return false;
  return true;
}

export function Topics() {
  const c = useCluster();
  const q = useTopics(c.id);
  const groups = useGroups(c.id).data?.groups;
  const rates = topicRates(useLive(c.id).samples);
  const [text, setText] = useUrl("find");
  const [show, setShow] = useUrl("show");
  const on = useMemo(() => new Set(show.split(",") as Chip[]), [show]);
  const [create, setCreate] = useState(false);
  const nav = useNavigate();

  const rows = useMemo(() => {
    const g = new Map<string, number>();
    for (const x of groups ?? []) for (const t of x.topics) g.set(t, (g.get(t) ?? 0) + 1);
    const tl = text.toLowerCase();
    return (q.data?.topics ?? [])
      .filter((t) => keep(t, on) && t.name.toLowerCase().includes(tl))
      .map((t) => ({ ...t, rate: rates[t.name] ?? 0, groups: g.get(t.name) ?? 0 }));
  }, [q.data, groups, rates, text, on]);
  const { sorted, th, key, down } = useSort(rows, "messages", true);
  const { shown, pager, page } = usePage(sorted, `${text} ${[...on]} ${key} ${down}`);
  const most = Math.max(1, ...sorted.map((t) => t.bytes ?? 0));
  const open = useCallback((i: number) => shown[i] && nav({ to: "/c/$cluster/topics/$topic", params: { cluster: c.id, topic: shown[i].name } }), [shown, nav, c.id]);
  const [sel, setSel] = useRowKeys(shown.length, open, page);
  const toggle = (k: Chip) => {
    const n = new Set(on);
    if (n.has(k)) n.delete(k);
    else n.add(k);
    setShow(CHIPS.filter((x) => n.has(x)).join(","));
  };
  const all = q.data?.topics ?? [];
  const hidden = on.has("internal") ? 0 : all.filter((t) => t.internal).length;
  const partitions = all.reduce((s, t) => s + t.partitions, 0);

  return (
    <>
      <PathBar parts={["topics"]} meta={q.data ? `${plural(q.data.total, "topic")}, ${plural(partitions, "partition")}` : ""}>
        <button className="btn go" disabled={!c.writes} title={c.writes ? "" : whyNot(c)} onClick={() => setCreate(true)}>
          <Icon name="plus" />
          New topic
        </button>
      </PathBar>
      <div className="page">
        <div className="tools">
          <label className="field" style={{ width: 320 }}>
            <Icon name="search" />
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="Find a topic" aria-label="Filter topics by name" />
          </label>
          {CHIPS.map((k) => (
            <button key={k} className={`chip ${on.has(k) ? "on" : ""}`} onClick={() => toggle(k)} aria-pressed={on.has(k)}>
              {k} {q.data && <small aria-hidden="true">{all.filter((t) => (k === "internal" || !t.internal) && keep(t, new Set([k, "internal"]))).filter((t) => k !== "internal" || t.internal).length}</small>}
            </button>
          ))}
          <span className="dim end">
            {hidden ? `${plural(hidden, "internal topic")} hidden` : ""}
          </span>
        </div>
        {q.data && <Capped shown={all.length} total={q.data.total} what="topics" />}
        {q.error && <ErrorNote error={q.error} retry={q.refetch} />}
        {!q.data && !q.error && <Loading />}
        {sorted.length > 0 && (
          <div className="box scroll">
          <table className="t">
            <thead>
              <tr>
                {th("name", "topic")}
                {th("messages", "messages", true)}
                {th("rate", "per second", true)}
                {th("bytes", "size")}
                {th("partitions", "partitions")}
                {th("retention_ms", "kept for")}
                {th("groups", "read by")}
              </tr>
            </thead>
            <tbody>
              {shown.map((t, i) => (
                <tr key={t.name} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                  <td className="trunc">
                    <div className="name">
                      <Tile icon="topic" />
                      <div>
                        <Link to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t.name }} onClick={(e) => e.stopPropagation()}>
                          {t.name}
                        </Link>
                        <small title={`cleanup.policy=${t.cleanup_policy}`}>{t.under_replicated ? <span className="warn">{plural(t.under_replicated, "partition")} under-replicated</span> : cleanup(t.cleanup_policy)}</small>
                      </div>
                    </div>
                  </td>
                  <td className="n">
                    <b>{int(t.messages)}</b>
                  </td>
                  <td className="n">{short(t.rate)}</td>
                  <td className={st.size}>
                    {bytes(t.bytes)}
                    <span className="meter">
                      <i style={{ width: `${t.bytes ? Math.max(2, (t.bytes / most) * 100) : 0}%` }} />
                    </span>
                  </td>
                  <td>
                    {t.partitions} <span className="dim">with {plural(t.replication, "copy", "copies")}</span>
                  </td>
                  <td>{t.cleanup_policy === "compact" ? "forever" : duration(t.retention_ms)}</td>
                  <td>{t.groups ? <span className="pill ok">{plural(t.groups, "group")}</span> : <span className="dim">no one yet</span>}</td>
                </tr>
              ))}
            </tbody>
          </table>
{pager}
          </div>
        )}
        {q.data && !sorted.length && (all.length === hidden ? <Empty pic="topic" title="No topics yet"><p>Make one for each kind of message, for example orders.</p>{c.writes && <button className="btn go" onClick={() => setCreate(true)}>New topic</button>}</Empty> : <div className="box empty">No topic matches.</div>)}
      </div>
      {create && <CreateTopic onClose={() => setCreate(false)} />}
    </>
  );
}

export function CreateTopic({ onClose, stay }: { onClose: () => void; /** Do not open the new topic. */ stay?: boolean }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const brokers = useOverview(c.id).data?.brokers;
  const [err, setErr] = useState<unknown>(null);
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    const configs: Record<string, string> = {};
    if (f.retention) configs["retention.ms"] = f.retention;
    if (f.cleanup !== "delete") configs["cleanup.policy"] = f.cleanup;
    for (const line of f.extra.split("\n")) {
      const [k, ...v] = line.split("=");
      if (k.trim()) configs[k.trim()] = v.join("=").trim();
    }
    try {
      await api(`/clusters/${enc(c.id)}/topics`, "POST", { name: f.name, partitions: Number(f.partitions), replication_factor: f.replication ? Number(f.replication) : -1, configs });
      await qc.invalidateQueries({ queryKey: [c.id] });
      announce("Topic created", f.name);
      if (stay) onClose();
      else nav({ to: "/c/$cluster/topics/$topic", params: { cluster: c.id, topic: f.name } });
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="New topic" onClose={onClose} sheet>
      <form className="form" onSubmit={submit}>
        <div className="field">
          <label>
            Name
            <input name="name" required autoFocus pattern="[a-zA-Z0-9._\-]{1,249}" title="Letters, digits, . _ and -" placeholder="orders" aria-describedby="hint-n" />
          </label>
          <span id="hint-n" className="dim small">What the messages are about. Letters, digits, dots, dashes and underscores. It cannot be changed later.</span>
        </div>
        <p className="dim">The rest is fine as it is for a first topic.</p>
        <div className="two">
          <div className="field">
            <label>
              Partitions
              <input name="partitions" type="number" min={1} defaultValue={6} required aria-describedby="hint-p" />
            </label>
            <span id="hint-p" className="dim small">As many consumers of one group can read at the same time. You can add more later, never fewer.</span>
          </div>
          <div className="field">
            <label>
              Copies (replication factor)
              <input name="replication" type="number" min={1} max={brokers} placeholder="Cluster default" aria-describedby="hint-r" />
            </label>
            <span id="hint-r" className="dim small">{brokers === 1 ? "This cluster has one broker, so one copy." : "3 copies survive the loss of a broker without stopping writes."}</span>
          </div>
        </div>
        <div className="two">
          <label>
            Keep messages for
            <select name="retention" defaultValue="">
              <option value="">Cluster default</option>
              <option value="3600000">1 hour</option>
              <option value="86400000">1 day</option>
              <option value="604800000">7 days</option>
              <option value="2592000000">30 days</option>
              <option value="-1">Forever</option>
            </select>
          </label>
          <label>
            Clean-up
            <select name="cleanup" defaultValue="delete">
              <option value="delete">Delete old messages</option>
              <option value="compact">Keep the newest per key</option>
              <option value="compact,delete">Both</option>
            </select>
          </label>
        </div>
        <label>
          Other settings, one key=value per line
          <textarea name="extra" placeholder="max.message.bytes=2097152" style={{ minHeight: 60 }} />
        </label>
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go">Create topic</button>
        </div>
      </form>
    </Modal>
  );
}
