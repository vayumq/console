// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Schemas (the cluster's Schema Registry): subjects, versions, diff, compatibility, register,
// delete, references.

import { useCallback, useMemo, useState } from "react";
import { Link, useNavigate, useParams } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc } from "./api";
import { PathBar, useCluster, useRowKeys } from "./shell";
import { ErrorNote, JsonText, Modal, useSort } from "./ui";
import { int, plural } from "./format";
import st from "./schemas.module.css";

type Ref = { name: string; subject: string; version: number };
type Version = { subject: string; version: number; id: number; schemaType?: string; schema: string; references?: Ref[]; deleted?: boolean };
const LEVELS = ["NONE", "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE"];
const RO = "The console runs read-only (start it with --allow-writes)";

/** The registry API through the console: `reg(c, "subjects", s, "versions")`. */
const reg = (c: string, ...parts: (string | number)[]) => `/clusters/${enc(c)}/registry/${parts.map((p) => enc(String(p))).join("/")}`;

function useGlobalLevel(c: string) {
  return useQuery({ queryKey: [c, "registry", "config"], queryFn: () => api<{ compatibilityLevel: string }>(reg(c, "config")) });
}

function NoRegistry() {
  return (
    <div className={st.body}>
      <div className="note">
        This cluster has no Schema Registry set. Start the console with <span className="mono">--registry URL</span>, or add{" "}
        <span className="mono">registry = "…"</span> to the cluster in its config file.
      </div>
    </div>
  );
}

export function Schemas() {
  const c = useCluster();
  const [deleted, setDeleted] = useState(false);
  const [text, setText] = useState("");
  const [register, setRegister] = useState(false);
  const [level, setLevel] = useState(false);
  const nav = useNavigate();
  const q = useQuery({
    queryKey: [c.id, "registry", "subjects", deleted],
    enabled: c.registry,
    queryFn: async () => {
      const names = await api<string[]>(`${reg(c.id, "subjects")}${deleted ? "?deleted=true" : ""}`);
      // ponytail: one request per subject, fine up to a few hundred; the registry has no bulk call.
      const latest = await Promise.all(
        names.slice(0, 500).map((s) =>
          api<Version>(`${reg(c.id, "subjects", s, "versions", "latest")}${deleted ? "?deleted=true" : ""}`).catch(() => ({ subject: s, version: 0, id: 0, schema: "" }) as Version),
        ),
      );
      return { total: names.length, rows: latest };
    },
  });
  const global = useGlobalLevel(c.id);
  const rows = useMemo(
    () =>
      (q.data?.rows ?? [])
        .filter((v) => v.subject.toLowerCase().includes(text.toLowerCase()))
        .map((v) => ({ ...v, type: v.schemaType ?? "AVRO", refs: v.references?.length ?? 0, size: v.schema.length })),
    [q.data, text],
  );
  const { sorted, th } = useSort(rows, "subject");
  const open = useCallback((i: number) => sorted[i] && nav({ to: "/c/$cluster/schemas/$subject", params: { cluster: c.id, subject: sorted[i].subject } }), [sorted, nav, c.id]);
  const [sel, setSel] = useRowKeys(sorted.length, open);
  if (!c.registry)
    return (
      <>
        <PathBar parts={["schemas"]} />
        <NoRegistry />
      </>
    );
  return (
    <>
      <PathBar parts={["schemas"]} meta={q.data ? `${int(q.data.total)} · compatibility ${global.data?.compatibilityLevel ?? "…"}` : ""}>
        <button className="btn" onClick={() => setLevel(true)}>
          Compatibility
        </button>
        <button className="btn" disabled={!c.writes} title={c.writes ? "" : RO} onClick={() => setRegister(true)}>
          Register schema
        </button>
      </PathBar>
      <div className={st.body}>
        <div className={st.filter}>
          <label className="field" style={{ width: 360 }}>
            /
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="filter by subject" aria-label="Filter subjects" />
          </label>
          <button className={`chip ${deleted ? "on" : ""}`} onClick={() => setDeleted(!deleted)} aria-pressed={deleted}>
            soft-deleted
          </button>
          <span className="dim mono small" style={{ marginLeft: "auto" }}>
            j/k to move · enter to open
          </span>
        </div>
        {q.error && <ErrorNote error={q.error} />}
        <table className="t" style={{ marginTop: 12 }}>
          <thead>
            <tr>
              {th("subject", "subject")}
              {th("type", "type")}
              {th("version", "latest", true)}
              {th("id", "id", true)}
              {th("refs", "references", true)}
              {th("size", "size", true)}
            </tr>
          </thead>
          <tbody>
            {sorted.map((v, i) => (
              <tr key={v.subject} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                <td>{v.subject}</td>
                <td className="dim">{v.type.toLowerCase()}</td>
                <td className="n">v{v.version}</td>
                <td className="n">{v.id}</td>
                <td className="n">{v.refs || "–"}</td>
                <td className="n">{int(v.size)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {q.data && !sorted.length && <div className="empty">{q.data.total ? "No subject matches." : "No schemas registered yet."}</div>}
      </div>
      {register && <Register onClose={() => setRegister(false)} />}
      {level && <Level onClose={() => setLevel(false)} />}
    </>
  );
}

const TABS = ["schema", "diff", "references"] as const;

export function Subject() {
  const c = useCluster();
  const { subject } = useParams({ strict: false }) as { subject: string };
  const qc = useQueryClient();
  const nav = useNavigate();
  const [tab, setTab] = useState<(typeof TABS)[number]>("schema");
  const [pick, setPick] = useState<number | null>(null);
  const [other, setOther] = useState<number | null>(null);
  const [register, setRegister] = useState(false);
  const [level, setLevel] = useState(false);
  const [del, setDel] = useState<{ version?: number; permanent: boolean } | null>(null);
  const versions = useQuery({
    queryKey: [c.id, "registry", "versions", subject],
    enabled: c.registry,
    queryFn: async () => {
      const all = await api<number[]>(`${reg(c.id, "subjects", subject, "versions")}?deleted=true`);
      const live = new Set(await api<number[]>(reg(c.id, "subjects", subject, "versions")).catch(() => [] as number[]));
      return all.map((v) => ({ v, deleted: !live.has(v) }));
    },
  });
  const list = versions.data ?? [];
  const latestLive = [...list].reverse().find((x) => !x.deleted)?.v;
  const cur = pick ?? latestLive ?? list[list.length - 1]?.v;
  const curDeleted = list.find((x) => x.v === cur)?.deleted ?? false;
  const one = (v: number | undefined) => ({
    queryKey: [c.id, "registry", "version", subject, v],
    enabled: v != null,
    queryFn: () => api<Version>(`${reg(c.id, "subjects", subject, "versions", v!)}?deleted=true`),
    staleTime: Infinity,
  });
  const ver = useQuery(one(cur));
  const prev = list.filter((x) => x.v < (cur ?? 0)).pop()?.v;
  const cmp = other ?? prev;
  const verOther = useQuery({ ...one(cmp), enabled: tab === "diff" && cmp != null });
  const refBy = useQuery({
    queryKey: [c.id, "registry", "refby", subject, cur],
    enabled: tab === "references" && cur != null,
    queryFn: async () => {
      const ids = await api<number[]>(reg(c.id, "subjects", subject, "versions", cur!, "referencedby"));
      return (await Promise.all(ids.map((id) => api<{ subject: string; version: number }[]>(reg(c.id, "schemas", "ids", id, "versions"))))).flat();
    },
  });
  const level1 = useQuery({
    queryKey: [c.id, "registry", "config", subject],
    enabled: c.registry,
    queryFn: async () => {
      const own = await api<{ compatibilityLevel: string }>(reg(c.id, "config", subject)).catch(() => null);
      if (own) return { level: own.compatibilityLevel, own: true };
      const g = await api<{ compatibilityLevel: string }>(reg(c.id, "config"));
      return { level: g.compatibilityLevel, own: false };
    },
  });
  if (!c.registry)
    return (
      <>
        <PathBar parts={[["schemas", `/c/${enc(c.id)}/schemas`], subject]} />
        <NoRegistry />
      </>
    );
  const v = ver.data;
  const lv = level1.data;
  const meta = v ? `${(v.schemaType ?? "AVRO").toLowerCase()} · ${plural(list.filter((x) => !x.deleted).length, "version")} · compatibility ${lv ? `${lv.level}${lv.own ? "" : " (global)"}` : "…"}` : "";
  const after = async () => {
    await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
    setPick(null);
    setOther(null);
  };
  return (
    <>
      <PathBar parts={[["schemas", `/c/${enc(c.id)}/schemas`], subject]} meta={meta}>
        <button className="btn" onClick={() => setLevel(true)}>
          Compatibility
        </button>
        <button className="btn" disabled={!c.writes} title={c.writes ? "" : RO} onClick={() => setRegister(true)}>
          New version
        </button>
        <button className="btn danger" disabled={!c.writes || !list.length} title={c.writes ? "" : RO} onClick={() => setDel({ permanent: latestLive == null })}>
          {latestLive == null ? "Delete for good" : "Delete subject"}
        </button>
      </PathBar>
      {versions.error ? (
        <div className={st.body}>
          <ErrorNote error={versions.error} />
        </div>
      ) : (
        <div className={st.split}>
          <div className={st.versions} role="listbox" aria-label="Versions">
            <div className="lbl" style={{ padding: "0 12px 6px" }}>
              versions
            </div>
            {[...list].reverse().map((x) => (
              <button key={x.v} role="option" aria-selected={x.v === cur} className={x.v === cur ? st.on : ""} onClick={() => setPick(x.v)}>
                v{x.v}
                {x.deleted && <span className="dim small"> deleted</span>}
              </button>
            ))}
          </div>
          <div className={st.main}>
            <div className={st.tabs} role="tablist">
              {TABS.map((t) => (
                <button key={t} role="tab" aria-selected={t === tab} className={t === tab ? st.tabOn : ""} onClick={() => setTab(t)}>
                  {t}
                </button>
              ))}
              {v && (
                <span className={st.vmeta}>
                  v{v.version} · id {v.id}
                  {curDeleted && <span className="warn"> · soft-deleted</span>}
                  {c.writes && (
                    <>
                      {" · "}
                      <button className="link dim" onClick={() => setDel({ version: v.version, permanent: curDeleted })}>
                        {curDeleted ? "delete for good" : "delete version"}
                      </button>
                    </>
                  )}
                </span>
              )}
            </div>
            <div className={st.pane}>
              <ErrorNote error={ver.error} />
              {v && tab === "schema" && (
                <pre className={st.pre}>
                  <JsonText text={v.schema} />
                </pre>
              )}
              {v && tab === "diff" && (
                <>
                  <div className={st.cmp}>
                    <label className="field">
                      compare v{v.version} with
                      <select value={cmp ?? ""} onChange={(e) => setOther(Number(e.target.value))} aria-label="Compare with version">
                        {list
                          .filter((x) => x.v !== cur)
                          .map((x) => (
                            <option key={x.v} value={x.v}>
                              v{x.v}
                              {x.deleted ? " (deleted)" : ""}
                            </option>
                          ))}
                      </select>
                    </label>
                  </div>
                  {cmp == null ? (
                    <div className="empty">Only one version: nothing to compare.</div>
                  ) : verOther.data ? (
                    <Diff a={verOther.data.schema} b={v.schema} />
                  ) : (
                    <ErrorNote error={verOther.error} />
                  )}
                </>
              )}
              {v && tab === "references" && (
                <div className={st.refs}>
                  <div className="box">
                    <div className="h">
                      <span className="lbl">v{v.version} uses</span>
                    </div>
                    {!v.references?.length ? (
                      <div className="empty">No references.</div>
                    ) : (
                      <table className="t">
                        <thead>
                          <tr>
                            <th>name</th>
                            <th>subject</th>
                            <th className="r">version</th>
                          </tr>
                        </thead>
                        <tbody>
                          {v.references.map((r) => (
                            <tr key={r.name}>
                              <td className="mono small">{r.name}</td>
                              <td>
                                <Link to="/c/$cluster/schemas/$subject" params={{ cluster: c.id, subject: r.subject }}>
                                  {r.subject}
                                </Link>
                              </td>
                              <td className="n">v{r.version}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    )}
                  </div>
                  <div className="box">
                    <div className="h">
                      <span className="lbl">used by</span>
                    </div>
                    {refBy.error ? (
                      <div className="empty">{(refBy.error as Error).message}</div>
                    ) : !refBy.data ? (
                      <div className="empty">…</div>
                    ) : !refBy.data.length ? (
                      <div className="empty">No schema references v{v.version}.</div>
                    ) : (
                      <table className="t">
                        <thead>
                          <tr>
                            <th>subject</th>
                            <th className="r">version</th>
                          </tr>
                        </thead>
                        <tbody>
                          {refBy.data.map((r) => (
                            <tr key={`${r.subject}-${r.version}`} className="click" onClick={() => nav({ to: "/c/$cluster/schemas/$subject", params: { cluster: c.id, subject: r.subject } })}>
                              <td>{r.subject}</td>
                              <td className="n">v{r.version}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    )}
                  </div>
                </div>
              )}
            </div>
          </div>
        </div>
      )}
      {register && <Register subject={subject} init={v} onClose={() => (setRegister(false), after())} />}
      {level && <Level subject={subject} onClose={() => setLevel(false)} />}
      {del && (
        <DeleteSchema
          subject={subject}
          version={del.version}
          permanent={del.permanent}
          onClose={() => setDel(null)}
          onDone={async (gone) => {
            setDel(null);
            if (gone) {
              await nav({ to: "/c/$cluster/schemas", params: { cluster: c.id } });
              qc.invalidateQueries({ queryKey: [c.id, "registry"] });
            } else await after();
          }}
        />
      )}
    </>
  );
}

/** Pretty JSON for JSON-based schemas, the text itself otherwise (Protobuf). */
function pretty(s: string) {
  try {
    return JSON.stringify(JSON.parse(s), null, 2);
  } catch {
    return s;
  }
}

/** Line diff (longest common subsequence) of two schemas. */
export function diffLines(a: string, b: string): [" " | "-" | "+", string][] {
  const x = a.split("\n"), y = b.split("\n");
  // ponytail: O(n·m) table; schemas are hundreds of lines, not tens of thousands.
  const n = x.length, m = y.length;
  const L = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) L[i][j] = x[i] === y[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1]);
  const out: [" " | "-" | "+", string][] = [];
  let i = 0, j = 0;
  while (i < n && j < m) {
    if (x[i] === y[j]) (out.push([" ", x[i]]), i++, j++);
    else if (L[i + 1][j] >= L[i][j + 1]) out.push(["-", x[i++]]);
    else out.push(["+", y[j++]]);
  }
  while (i < n) out.push(["-", x[i++]]);
  while (j < m) out.push(["+", y[j++]]);
  return out;
}

function Diff({ a, b }: { a: string; b: string }) {
  const lines = useMemo(() => diffLines(pretty(a), pretty(b)), [a, b]);
  const changed = lines.filter((l) => l[0] !== " ").length;
  return (
    <>
      <div className="dim small" style={{ margin: "10px 0 6px" }}>
        {changed ? `${plural(lines.filter((l) => l[0] === "-").length, "line")} removed, ${plural(lines.filter((l) => l[0] === "+").length, "line")} added` : "The two versions are the same text."}
      </div>
      <pre className={st.pre}>
        {lines.map(([k, t], i) => (
          <div key={i} className={k === "-" ? st.del : k === "+" ? st.add : ""}>
            <span className={st.sign}>{k}</span>
            {t}
          </div>
        ))}
      </pre>
    </>
  );
}

function Register({ subject, init, onClose }: { subject?: string; init?: Version; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const [name, setName] = useState(subject ?? "");
  const [type, setType] = useState(init?.schemaType ?? "AVRO");
  const [schema, setSchema] = useState(init ? pretty(init.schema) : "");
  const [refs, setRefs] = useState((init?.references ?? []).map((r) => `${r.name} ${r.subject} ${r.version}`).join("\n"));
  const [err, setErr] = useState<unknown>(null);
  const [note, setNote] = useState<{ ok: boolean; text: string } | null>(null);
  const body = () => {
    const references = refs
      .split("\n")
      .map((l) => l.trim().split(/\s+/))
      .filter((p) => p[0])
      .map(([n, s, v]) => ({ name: n, subject: s, version: Number(v) }));
    const b: Record<string, unknown> = { schema, schemaType: type };
    if (references.length) b.references = references;
    return b;
  };
  const check = async () => {
    setErr(null);
    setNote(null);
    try {
      const r = await api<{ is_compatible: boolean; messages?: string[] }>(`${reg(c.id, "compatibility", "subjects", name, "versions", "latest")}?verbose=true`, "POST", body());
      setNote(r.is_compatible ? { ok: true, text: "Compatible with the latest version." } : { ok: false, text: `Not compatible: ${(r.messages ?? []).join("; ") || "the registry gave no reason"}` });
    } catch (x) {
      if ((x as { status?: number }).status === 404) setNote({ ok: true, text: "New subject: nothing to check against." });
      else setErr(x);
    }
  };
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setErr(null);
    try {
      const r = await api<{ id: number }>(reg(c.id, "subjects", name, "versions"), "POST", body());
      await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
      setNote({ ok: true, text: `Registered as schema id ${r.id}.` });
      if (!subject) nav({ to: "/c/$cluster/schemas/$subject", params: { cluster: c.id, subject: name } });
      else onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={subject ? `New version of ${subject}` : "Register schema"} onClose={onClose} wide>
      <form className="form" onSubmit={submit}>
        <div className="two">
          <label>
            Subject
            <input aria-label="Subject" value={name} onChange={(e) => setName(e.target.value)} required disabled={!!subject} placeholder="orders.v2-value" autoFocus={!subject} />
          </label>
          <label>
            Type
            <select value={type} onChange={(e) => setType(e.target.value)}>
              <option>AVRO</option>
              <option>JSON</option>
              <option>PROTOBUF</option>
            </select>
          </label>
        </div>
        <label>
          Schema
          <textarea aria-label="Schema" value={schema} onChange={(e) => (setSchema(e.target.value), setNote(null))} required style={{ minHeight: 220 }} autoFocus={!!subject} spellCheck={false} />
        </label>
        <label>
          References, one "name subject version" per line
          <textarea value={refs} onChange={(e) => setRefs(e.target.value)} style={{ minHeight: 44 }} placeholder="common.avsc common-value 1" spellCheck={false} />
        </label>
        {note && <div className={`note ${note.ok ? "" : "bad"}`}>{note.text}</div>}
        <ErrorNote error={err} />
        <div className="row">
          <span className="dim small">Checked against the subject's compatibility setting.</span>
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          <button type="button" className="btn" onClick={check} disabled={!name || !schema}>
            Check compatibility
          </button>
          <button className="btn go">Register</button>
        </div>
      </form>
    </Modal>
  );
}

function Level({ subject, onClose }: { subject?: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const global = useGlobalLevel(c.id);
  const own = useQuery({
    queryKey: [c.id, "registry", "config", subject, "own"],
    enabled: !!subject,
    queryFn: () => api<{ compatibilityLevel: string }>(reg(c.id, "config", subject!)).catch(() => null),
  });
  const now = subject ? (own.data?.compatibilityLevel ?? "") : (global.data?.compatibilityLevel ?? "");
  const [pick, setPick] = useState<string | null>(null);
  const [err, setErr] = useState<unknown>(null);
  const value = pick ?? now;
  const path = subject ? reg(c.id, "config", subject) : reg(c.id, "config");
  const save = async () => {
    try {
      if (value === "") await api(path, "DELETE");
      else await api(path, "PUT", { compatibility: value });
      await qc.invalidateQueries({ queryKey: [c.id, "registry", "config"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={subject ? `Compatibility of ${subject}` : "Global compatibility"} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), save())}>
        <p className="small dim">New versions must pass this check against older ones. BACKWARD: consumers on the new schema can read data written with the last one.</p>
        <label>
          Level
          <select value={value} onChange={(e) => setPick(e.target.value)} aria-label="Compatibility level">
            {subject && <option value="">use the global setting ({global.data?.compatibilityLevel ?? "…"})</option>}
            {LEVELS.map((l) => (
              <option key={l}>{l}</option>
            ))}
          </select>
        </label>
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go" disabled={!c.writes || value === now} title={c.writes ? "" : RO}>
            Save
          </button>
        </div>
      </form>
    </Modal>
  );
}

function DeleteSchema({ subject, version, permanent, onClose, onDone }: { subject: string; version?: number; permanent: boolean; onClose: () => void; onDone: (gone: boolean) => void }) {
  const c = useCluster();
  const [err, setErr] = useState<unknown>(null);
  const what = version == null ? `subject ${subject}` : `${subject} v${version}`;
  const go = async () => {
    try {
      const path = version == null ? reg(c.id, "subjects", subject) : reg(c.id, "subjects", subject, "versions", version);
      await api(`${path}${permanent ? "?permanent=true" : ""}`, "DELETE");
      onDone(version == null && permanent);
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete ${what}`} onClose={onClose}>
      <div className="form">
        <p className="small">
          {permanent
            ? "This removes it from the registry for good. Records written with it can no longer be decoded by its id."
            : "Soft delete: hidden from clients, still readable by id, and can be deleted for good later."}
        </p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus>
            {permanent ? "Delete for good" : "Delete"}
          </button>
        </div>
      </div>
    </Modal>
  );
}
