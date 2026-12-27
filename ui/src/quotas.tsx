// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Client quotas: how fast a user or a client id may go. List, set, change, remove.

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api, enc } from "./api";
import { whyNot, useCluster } from "./shell";
import { Icon } from "./icons";
import { ErrorNote, Modal, Tile, Loading } from "./ui";
import { bytes, int } from "./format";
import { useReload, Warn } from "./security";
import st from "./security.module.css";

type Part = { type: string; name: string | null };
type Quota = { entity: Part[]; values: Record<string, number> };
type Options = { keys: string[]; user: boolean; both: boolean; error: string | null };

const KEYS: Record<string, { label: string; col: string; unit: string; help?: string }> = {
  producer_byte_rate: { label: "Producing", col: "producing", unit: "/s" },
  consumer_byte_rate: { label: "Consuming", col: "consuming", unit: "/s" },
  request_percentage: { label: "Request time", col: "request time", unit: "%", help: "Percent of one broker thread. 200 is two threads." },
  controller_mutation_rate: { label: "Topic changes", col: "topic changes", unit: "per second", help: "Partitions created or deleted per second." },
  connection_creation_rate: { label: "New connections", col: "new connections", unit: "per second" },
};
const UNITS: [string, number][] = [["B/s", 1], ["KB/s", 1e3], ["MB/s", 1e6], ["GB/s", 1e9]];
const isRate = (k: string) => k.endsWith("byte_rate");
const show = (k: string, v: number) => (isRate(k) ? `${bytes(v)}/s` : k === "request_percentage" ? `${v}%` : `${v < 10 ? v : int(v)}/s`);

const kindName = (t: string) => (t === "client-id" ? "client id" : t === "client-id-prefix" ? "client ids starting with" : t === "ip" ? "address" : t);
function Who({ entity }: { entity: Part[] }) {
  return (
    <>
      {[...entity].sort((a, b) => b.type.localeCompare(a.type)).map((e, i) => (
        <span key={e.type}>
          {i > 0 && " with "}
          {e.name == null ? `any ${kindName(e.type)} (default)` : <>{kindName(e.type)} <b>{e.name}</b></>}
        </span>
      ))}
    </>
  );
}

export function Quotas({ creating, onClose }: { creating: boolean; onClose: () => void }) {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "quotas"], queryFn: () => api<{ quotas: Quota[]; unsupported?: boolean }>(`/clusters/${enc(c.id)}/quotas`) });
  const [edit, setEdit] = useState<Quota | null>(null);
  const [del, setDel] = useState<Quota | null>(null);
  const none = q.data?.unsupported;
  const keys = [...new Set((q.data?.quotas ?? []).flatMap((x) => Object.keys(x.values)))].sort((a, b) => Object.keys(KEYS).indexOf(a) - Object.keys(KEYS).indexOf(b));
  const off = { disabled: !c.manages, title: c.manages ? "" : whyNot(c) };
  return (
    <>
      <ErrorNote error={q.error} retry={q.refetch} />
      {!q.data ? (
        !q.error && <Loading />
      ) : none ? (
        <div className="note">This cluster does not support client quotas.</div>
      ) : (
        <>
          <p className="dim">
            A client over its limit is slowed down: the broker holds back its answers. No data is lost. Each broker counts on its own.
          </p>
          {!q.data.quotas.length ? (
            <div className="box empty">No client quotas: every client may go as fast as the brokers can.</div>
          ) : (
            <div className="box scroll">
              <table className="t">
                <thead>
                  <tr>
                    <th>applies to</th>
                    {keys.map((k) => (
                      <th key={k} className="r">
                        {KEYS[k]?.col ?? k}
                      </th>
                    ))}
                    <th aria-label="Actions" />
                  </tr>
                </thead>
                <tbody>
                  {q.data.quotas.map((x) => (
                    <tr key={JSON.stringify(x.entity)}>
                      <td className={st.long} title={x.entity.map((e) => e.name).filter(Boolean).join(", ")}>
                        <div className="name">
                          <Tile icon={x.entity.some((e) => e.type === "user") ? "user" : "connector"} />
                          <div className={st.clip}>
                            <Who entity={x.entity} />
                          </div>
                        </div>
                      </td>
                      {keys.map((k) => (
                        <td key={k} className={`n ${x.values[k] == null ? "dim" : ""}`} title={x.values[k] == null ? "" : `${k} = ${x.values[k]}`}>
                          {x.values[k] == null ? "no limit" : <b>{show(k, x.values[k])}</b>}
                        </td>
                      ))}
                      <td className={`r ${st.acts}`}>
                        <button className="btn sm" {...off} onClick={() => setEdit(x)}>
                          Change
                        </button>
                        <button className="btn sm icon danger" {...off} title={off.title || "Remove this quota"} aria-label="Remove this quota" onClick={() => setDel(x)}>
                          <Icon name="trash" />
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
      {creating && (none ? (
        <Modal title="New quota" onClose={onClose}>
          <div className="form">This cluster does not support client quotas.</div>
        </Modal>
      ) : (
        <QuotaForm all={q.data?.quotas ?? []} onClose={onClose} />
      ))}
      {edit && <QuotaForm quota={edit} all={q.data?.quotas ?? []} onClose={() => setEdit(null)} />}
      {del && <RemoveQuota quota={del} onClose={() => setDel(null)} />}
    </>
  );
}

/** 1048576 -> ["1048576", 1]; 5000000 -> ["5", 1e6]: the largest unit that keeps it exact. */
function amount(k: string, v: number | undefined): [string, number] {
  if (!isRate(k)) return [v == null ? "" : String(v), 1];
  if (v == null) return ["", 1e6];
  const u = [...UNITS].reverse().find(([, n]) => v % n === 0) ?? UNITS[0];
  return [String(v / u[1]), u[1]];
}

const same = (a: Part[], b: Part[]) => a.length === b.length && a.every((x) => b.some((y) => x.type === y.type && x.name === y.name));

function QuotaForm({ quota, all, onClose }: { quota?: Quota; all: Quota[]; onClose: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const o = useQuery({ queryKey: [c.id, "quotas", "options"], queryFn: () => api<Options>(`/clusters/${enc(c.id)}/quotas/options`), staleTime: 60_000 });
  const [kind, setKind] = useState("client-id");
  const [names, setNames] = useState<Record<string, string>>({});
  const [every, setEvery] = useState<Record<string, boolean>>({});
  const [vals, setVals] = useState<Record<string, [string, number]>>(() => Object.fromEntries(Object.entries(quota?.values ?? {}).map(([k, v]) => [k, amount(k, v)])));
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const title = quota ? "Change quota" : "New quota";
  if (!o.data || o.data.error)
    return (
      <Modal title={title} onClose={onClose}>
        <div className="form">
          {o.error || o.data ? <ErrorNote error={o.error ?? `This broker does not let the console set quotas: ${o.data?.error}`} /> : <span className="dim">Asking the broker which quotas it accepts…</span>}
        </div>
      </Modal>
    );
  const types = kind === "both" ? ["user", "client-id"] : [kind];
  const entity: Part[] = quota?.entity ?? types.map((t) => ({ type: t, name: every[t] ? null : (names[t] ?? "").trim() }));
  const exists = !quota && all.find((x) => same(x.entity, entity));
  // An address has its own kind of limit, which this form changes but does not offer.
  const keys = [...new Set([...(quota?.entity[0].type === "ip" ? [] : o.data.keys), ...Object.keys(quota?.values ?? {})])];
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    const set: Record<string, number> = {}, remove: string[] = [];
    for (const k of keys) {
      const [text, unit] = vals[k] ?? ["", 1];
      const old = quota?.values[k];
      if (!text.trim()) {
        if (old != null) remove.push(k);
        continue;
      }
      // 1.1 * 1e6 is 1100000.0000000001
      const v = isRate(k) ? Math.round(Number(text) * unit) : Number(text);
      if (!(v > 0)) return setErr(new Error(`${KEYS[k]?.label ?? k}: enter a number above 0, or leave it empty for no limit.`));
      if (v !== old) set[k] = v;
    }
    if (!Object.keys(set).length && !remove.length) return quota ? onClose() : setErr(new Error("Set at least one limit."));
    setBusy(true);
    setErr(null);
    try {
      await api(`/clusters/${enc(c.id)}/quotas`, "POST", { entity, set, remove });
      await reload("quotas");
      onClose();
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Modal title={title} onClose={onClose} sheet>
      <form className={`form ${st.quota}`} onSubmit={submit} onChange={() => setErr(null)}>
        {quota ? (
          <p>
            For <Who entity={quota.entity} />
          </p>
        ) : (
          <>
            <fieldset>
              <legend>Applies to</legend>
              <div className={st.ops}>
                {[["client-id", "a client id", true], ["user", "a user", o.data.user], ["both", "a user with a client id", o.data.both]].map(
                  ([k, label, ok]) =>
                    ok && (
                      <label key={k as string} className="check">
                        <input type="radio" name="kind" checked={kind === k} onChange={() => setKind(k as string)} />
                        {label}
                      </label>
                    ),
                )}
              </div>
            </fieldset>
            <div className={types.length > 1 ? "two" : ""}>
              {types.map((t) => (
                <div key={t} className={st.help}>
                  <label>
                    {t === "user" ? "User" : "Client id"}
                    <input value={every[t] ? "" : (names[t] ?? "")} onChange={(e) => setNames({ ...names, [t]: e.target.value })} disabled={every[t]} required={!every[t]} autoComplete="off" spellCheck={false} placeholder={every[t] ? "default" : t === "user" ? "alice" : "loadtest"} />
                  </label>
                  <label className="check">
                    <input type="checkbox" checked={!!every[t]} onChange={(e) => setEvery({ ...every, [t]: e.target.checked })} />
                    {t === "user" ? "Default for all users" : "Default for all client ids"}
                  </label>
                </div>
              ))}
            </div>
            <p className="dim small">A default is for everyone without a quota of their own. If several match, one counts: the most specific, and users before client ids.</p>
          </>
        )}
        <fieldset>
          <legend>Limits per broker (empty for no limit)</legend>
          <div className="two">
            {keys.map((k) => {
              const [text, unit] = vals[k] ?? amount(k, undefined);
              const label = KEYS[k]?.label ?? k;
              return (
                <label key={k}>
                  {label}
                  <span className={st.amount}>
                    <input type="number" min={0} step={isRate(k) || k === "request_percentage" ? "any" : 1} value={text} onChange={(e) => setVals({ ...vals, [k]: [e.target.value, unit] })} aria-label={label} />
                    {isRate(k) ? (
                      <select value={unit} onChange={(e) => setVals({ ...vals, [k]: [text, Number(e.target.value)] })} aria-label={`${label} unit`}>
                        {UNITS.map(([u, n]) => (
                          <option key={u} value={n}>
                            {u}
                          </option>
                        ))}
                      </select>
                    ) : (
                      <span className="dim">
                        {KEYS[k]?.unit}
                      </span>
                    )}
                  </span>
                  {KEYS[k]?.help && <span className="dim">{KEYS[k].help}</span>}
                </label>
              );
            })}
          </div>
        </fieldset>
        {exists && <Warn>There is already a quota for this. The limits you fill in here replace the same ones there; the others stay.</Warn>}
        <ErrorNote error={err} />
        <div className="row">
          <span className="dim small">The broker checks it before anything changes.</span>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go" disabled={busy} aria-busy={!!busy}>
            {quota ? "Save" : "Set quota"}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function RemoveQuota({ quota, onClose }: { quota: Quota; onClose: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/quotas`, "POST", { entity: quota.entity, remove: Object.keys(quota.values) });
      await reload("quotas");
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="Remove quota" onClose={onClose}>
      <div className="form">
        <p>
          For <Who entity={quota.entity} />, these limits go: {Object.entries(quota.values).map(([k, v]) => `${(KEYS[k]?.label ?? k).toLowerCase()} ${show(k, v)}`).join(", ")}. A default that matches applies instead; without one there is no limit.
        </p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus>
            Remove quota
          </button>
        </div>
      </div>
    </Modal>
  );
}
