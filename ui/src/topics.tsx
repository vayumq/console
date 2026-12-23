// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Topics: a filterable, sortable list with live rates, and the create-topic dialog.

import { useCallback, useMemo, useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import { useQueryClient } from "@tanstack/react-query";
import { api, enc, type TopicRow } from "./api";
import { PathBar, useCluster, useRowKeys, useTopics } from "./shell";
import { useGroups } from "./overview";
import { topicRates, useLive } from "./live";
import { ErrorNote, Modal, useSort } from "./ui";
import { bytes, duration, int, short } from "./format";
import st from "./topics.module.css";

const CHIPS = ["user", "internal", "compacted", "under-replicated", "empty"] as const;
type Chip = (typeof CHIPS)[number];

function keep(t: TopicRow, on: Set<Chip>): boolean {
  if (!on.has(t.internal ? "internal" : "user")) return false;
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
  const [text, setText] = useState("");
  const [on, setOn] = useState(new Set<Chip>(["user", "internal"]));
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
  const { sorted, th } = useSort(rows, "name");
  const most = Math.max(1, ...sorted.map((t) => t.bytes ?? 0));
  const open = useCallback((i: number) => sorted[i] && nav({ to: "/c/$cluster/topics/$topic", params: { cluster: c.id, topic: sorted[i].name } }), [sorted, nav, c.id]);
  const [sel, setSel] = useRowKeys(sorted.length, open);
  const toggle = (k: Chip) => {
    const n = new Set(on);
    if (n.has(k)) n.delete(k);
    else n.add(k);
    setOn(n);
  };

  return (
    <>
      <PathBar parts={["topics"]} meta={q.data ? int(q.data.topics.length) : ""}>
        <button className="btn" disabled={!c.writes} title={c.writes ? "" : "The console runs read-only (start it with --allow-writes)"} onClick={() => setCreate(true)}>
          New topic
        </button>
      </PathBar>
      <div className={st.body}>
        <div className={st.filter}>
          <label className="field" style={{ width: 360 }}>
            /
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="filter by name" aria-label="Filter topics by name" />
          </label>
          {CHIPS.map((k) => (
            <button key={k} className={`chip ${on.has(k) ? "on" : ""}`} onClick={() => toggle(k)} aria-pressed={on.has(k)}>
              {k}
            </button>
          ))}
          <span className="dim mono small" style={{ marginLeft: "auto" }}>
            j/k to move · enter to open
          </span>
        </div>
        {q.error && <ErrorNote error={q.error} />}
        <table className="t" style={{ marginTop: 12 }}>
          <thead>
            <tr>
              {th("name", "name")}
              {th("partitions", "parts", true)}
              {th("replication", "rf", true)}
              {th("messages", "messages", true)}
              {th("bytes", "size", true)}
              <th>share of stored</th>
              {th("retention_ms", "retention")}
              {th("cleanup_policy", "cleanup")}
              {th("rate", "in/s", true)}
              {th("groups", "groups", true)}
            </tr>
          </thead>
          <tbody>
            {sorted.map((t, i) => (
              <tr key={t.name} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                <td className={t.internal ? "dim" : ""}>
                  {t.name}
                  {t.under_replicated ? <span className="warn mono small"> · {t.under_replicated} under-replicated</span> : null}
                </td>
                <td className="n">{t.partitions}</td>
                <td className="n">{t.replication}</td>
                <td className="n">{int(t.messages)}</td>
                <td className="n">{bytes(t.bytes)}</td>
                <td>
                  <span className={st.bar}>
                    <i style={{ width: `${t.bytes ? Math.max(2, (t.bytes / most) * 100) : 0}%` }} />
                  </span>
                </td>
                <td className="mono small">{duration(t.retention_ms)}</td>
                <td className="dim">{t.cleanup_policy ?? "–"}</td>
                <td className="n">{short(t.rate)}</td>
                <td className="n">{t.groups}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {q.data && !sorted.length && <div className="empty">No topic matches.</div>}
      </div>
      {create && <CreateTopic onClose={() => setCreate(false)} />}
    </>
  );
}

function CreateTopic({ onClose }: { onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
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
      nav({ to: "/c/$cluster/topics/$topic", params: { cluster: c.id, topic: f.name } });
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="New topic" onClose={onClose}>
      <form className="form" onSubmit={submit}>
        <label>
          Name
          <input name="name" required autoFocus pattern="[a-zA-Z0-9._\-]{1,249}" title="Letters, digits, . _ and -" />
        </label>
        <div className="two">
          <label>
            Partitions
            <input name="partitions" type="number" min={1} defaultValue={6} required />
          </label>
          <label>
            Replication factor
            <input name="replication" type="number" min={1} placeholder="cluster default" />
          </label>
        </div>
        <div className="two">
          <label>
            Retention
            <select name="retention" defaultValue="">
              <option value="">cluster default</option>
              <option value="3600000">1 hour</option>
              <option value="86400000">1 day</option>
              <option value="604800000">7 days</option>
              <option value="2592000000">30 days</option>
              <option value="-1">forever</option>
            </select>
          </label>
          <label>
            Cleanup
            <select name="cleanup" defaultValue="delete">
              <option>delete</option>
              <option>compact</option>
              <option value="compact,delete">compact, delete</option>
            </select>
          </label>
        </div>
        <label>
          Other configs, one key=value per line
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
