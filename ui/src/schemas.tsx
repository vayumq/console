// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Schemas (the cluster's Schema Registry): subjects, versions, diff, compatibility, register,
// delete, references.

import { usePage } from "./pages";
import { announce } from "./notch";
import { useCallback, useMemo, useState, type ReactNode } from "react";
import { Link, useNavigate, useParams } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc } from "./api";
import { whyNot, PathBar, useCluster, useRowKeys, useTopics, useUrl } from "./shell";
import { Copy, ErrorNote, isMissing, Missing, Facts, JsonText, Modal, prettyJson, Tile, useSort, Empty, Loading } from "./ui";
import { bytes, int, plural } from "./format";
import { Icon } from "./icons";
import ov from "./overview.module.css";
import st from "./schemas.module.css";

type Ref = { name: string; subject: string; version: number };
type Version = { subject: string; version: number; id: number; schemaType?: string; schema: string; references?: Ref[]; deleted?: boolean };
type Listed = {
  total: number;
  /** Registry-wide settings; null when the registry has none or keeps them from this user. */
  compatibility: string | null;
  mode: string | null;
  subjects: { subject: string; version: number | null; id: number | null; type: string; references: number; size: number; compatibility: string | null; mode: string | null }[];
};
const TYPES: Record<string, string> = { AVRO: "Avro", JSON: "JSON", PROTOBUF: "Protobuf" };
/** What each level lets a new version do, and who to upgrade first. */
const LEVELS: Record<string, string> = {
  BACKWARD: "Consumers on the new version can read messages written with the last one. Upgrade consumers first.",
  BACKWARD_TRANSITIVE: "Consumers on the new version can read messages written with any older one. Upgrade consumers first.",
  FORWARD: "Consumers still on the last version can read messages written with the new one. Upgrade producers first.",
  FORWARD_TRANSITIVE: "Consumers on any older version can read messages written with the new one. Upgrade producers first.",
  FULL: "The new and the last version can read each other's messages. Upgrade in any order.",
  FULL_TRANSITIVE: "The new and every older version can read each other's messages. Upgrade in any order.",
  NONE: "No check. A new version may break running consumers.",
};
const MODES: Record<string, string> = {
  READWRITE: "Normal: schemas can be read and registered.",
  READONLY: "Schemas can be read, nothing can be registered. For a standby copy.",
  IMPORT: "Schemas are registered with the ids you give them and no compatibility check. Only for moving schemas from another registry: a wrong id makes messages unreadable.",
};

/** The registry API through the console: `reg(c, "subjects", s, "versions")`. */
const reg = (c: string, ...parts: (string | number)[]) => `/clusters/${enc(c)}/registry/${parts.map((p) => enc(String(p))).join("/")}`;

function useGlobalLevel(c: string) {
  return useQuery({ queryKey: [c, "registry", "config"], queryFn: () => api<{ compatibilityLevel: string }>(reg(c, "config")) });
}

function NoRegistry() {
  return (
    <div className="page">
      <Empty pic="schema" title="This cluster has no Schema Registry set">
        <p>Start the console with <span className="mono">--registry URL</span>, or add{" "}
        <span className="mono">registry = "…"</span> to the cluster in its config file.</p>
      </Empty>
    </div>
  );
}

const levelName = (l: string | null | undefined) => (l ? l[0] + l.slice(1).toLowerCase().replace("_", " ") : "–");
/** By custom a subject is a topic's name, then -value or -key. */
const usedFor = (subject: string) => {
  const m = /^(.+)-(value|key)$/.exec(subject);
  return m ? `${m[2]}s of ${m[1]}` : "";
};
const modeName = (m: string | null) => (m == null ? "–" : m === "READWRITE" ? "read and write" : m === "READONLY" ? "read only" : m.toLowerCase());

export function Schemas() {
  const c = useCluster();
  const [deleted, setDeleted] = useUrl("deleted");
  const [type, setType] = useUrl("type");
  const [text, setText] = useUrl("find");
  const [register, setRegister] = useState(false);
  const [level, setLevel] = useState(false);
  const [mode, setMode] = useState(false);
  const nav = useNavigate();
  const q = useQuery({
    queryKey: [c.id, "registry", "subjects", !!deleted],
    enabled: c.registry,
    queryFn: () => api<Listed>(`/clusters/${enc(c.id)}/schemas${deleted ? "?deleted=true" : ""}`),
  });
  const rows = useMemo(() => {
    const t = text.trim().toLowerCase();
    return (q.data?.subjects ?? [])
      .filter((v) => (!type || v.type === type) && (v.subject.toLowerCase().includes(t) || String(v.id) === t))
      .map((v) => ({ ...v, level: v.compatibility ?? "" }));
  }, [q.data, text, type]);
  const { sorted, th, key, down } = useSort(rows, "subject");
  const { shown, pager, page } = usePage(sorted, `${text} ${type} ${deleted} ${key} ${down}`);
  const open = useCallback((i: number) => shown[i] && nav({ to: "/c/$cluster/schemas/$subject", params: { cluster: c.id, subject: shown[i].subject } }), [shown, nav, c.id]);
  const [sel, setSel] = useRowKeys(shown.length, open, page);
  if (!c.registry)
    return (
      <>
        <PathBar parts={["schemas"]} />
        <NoRegistry />
      </>
    );
  return (
    <>
      <PathBar parts={["schemas"]} meta={q.data ? plural(q.data.total, "subject") : ""}>
        <button className="btn" onClick={() => setLevel(true)}>
          Compatibility
        </button>
        {q.data?.mode && (
          <button className="btn" onClick={() => setMode(true)}>
            Mode
          </button>
        )}
        <button className="btn go" disabled={!c.writes} title={c.writes ? "" : whyNot(c)} onClick={() => setRegister(true)}>
          <Icon name="plus" />
          Register schema
        </button>
      </PathBar>
      <div className="page">
        {q.data && (
          <section className={`box ${ov.stats} ${st.rules}`} aria-label="Settings of the registry">
            <div>
              <span>Compatibility</span>
              <b>{levelName(q.data.compatibility)}</b>
              <small>{LEVELS[q.data.compatibility ?? ""] ?? "The registry does not say."}</small>
            </div>
            <div>
              <span>Mode</span>
              <b>{modeName(q.data.mode)}</b>
              <small>{MODES[q.data.mode ?? ""] ?? "The registry does not say."}</small>
            </div>
          </section>
        )}
        {q.data?.mode && q.data.mode !== "READWRITE" && (
          <div className="note warn">
            The registry is in <b>{modeName(q.data.mode)}</b> mode. {MODES[q.data.mode]}
          </div>
        )}
        <div className="tools">
          <label className="field" style={{ width: 320 }}>
            <Icon name="search" />
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="Find a subject or schema id" aria-label="Filter subjects" />
          </label>
          {Object.entries(TYPES).map(([t, label]) => (
            <button key={t} className={`chip ${type === t ? "on" : ""}`} onClick={() => setType(type === t ? "" : t)} aria-pressed={type === t}>
              {label}
            </button>
          ))}
          <label className="dim check end">
            <input type="checkbox" checked={!!deleted} onChange={(e) => setDeleted(e.target.checked ? "yes" : "")} /> Include soft-deleted
          </label>
        </div>
        {q.error && <ErrorNote error={q.error} retry={q.refetch} />}
        {!q.data && !q.error && <Loading of="the registry" />}
        {sorted.length > 0 && (
          <div className="box scroll">
            <table className="t">
              <thead>
                <tr>
                  {th("subject", "subject")}
                  {th("type", "type")}
                  {th("version", "latest version", true)}
                  {th("id", "schema id", true)}
                  {th("level", "compatibility")}
                  {th("references", "references", true)}
                  {th("size", "size", true)}
                </tr>
              </thead>
              <tbody>
                {shown.map((v, i) => (
                  <tr key={v.subject} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                    <td className="trunc">
                      <div className="name">
                        <Tile icon="schema" />
                        <div>
                          <Link to="/c/$cluster/schemas/$subject" params={{ cluster: c.id, subject: v.subject }} title={v.subject} onClick={(e) => e.stopPropagation()}>
                            {v.subject}
                          </Link>
                          <small>{v.mode && v.mode !== "READWRITE" ? <span className="warn">{modeName(v.mode)}</span> : usedFor(v.subject)}</small>
                        </div>
                      </div>
                    </td>
                    <td>{TYPES[v.type] ?? v.type}</td>
                    <td className="n">
                      <b>{v.version ?? "–"}</b>
                    </td>
                    <td className="n">{v.id ?? "–"}</td>
                    <td className={v.compatibility ? "" : "dim"} title={LEVELS[v.compatibility ?? q.data?.compatibility ?? ""]}>
                      {v.compatibility ? levelName(v.compatibility) : "registry setting"}
                    </td>
                    <td className="n">{v.references || "–"}</td>
                    <td className="n">{bytes(v.size)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
{pager}
          </div>
        )}
        {q.data && q.data.total > q.data.subjects.length && (
          <span className="dim">
            Showing the first {int(q.data.subjects.length)} of {int(q.data.total)}.
          </span>
        )}
        {q.data && !sorted.length && (q.data.total ? <div className="box empty">No subject matches.</div> : <Empty pic="schema" title="No schemas registered yet"><p>A schema says which fields a message has, so every app reads it the same way.</p></Empty>)}
      </div>
      {register && <Register onClose={() => setRegister(false)} />}
      {level && <Level onClose={() => setLevel(false)} />}
      {mode && <Mode now={q.data!.mode!} onClose={() => setMode(false)} />}
    </>
  );
}

const TABS = ["schema", "diff", "references"] as const;

export function Subject() {
  const { subject } = useParams({ strict: false }) as { subject: string };
  // A picked version belongs to its subject: start afresh when a reference leads to another one.
  return <OneSubject key={subject} subject={subject} />;
}

function OneSubject({ subject }: { subject: string }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const [tab, setTab] = useUrl("tab", "schema");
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
  // The one before by default; the oldest version is compared with the next.
  const cmp = other !== cur && other != null ? other : (prev ?? list.find((x) => x.v !== cur)?.v);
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
  const live = list.filter((x) => !x.deleted).length;
  const after = async () => {
    await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
    setPick(null);
    setOther(null);
  };
  if (isMissing(versions.error))
    return (
      <>
        <PathBar parts={[["schemas", `/c/${enc(c.id)}/schemas`], subject]} />
        <div className="page">
          <Missing what="schema subject" name={subject}><Link className="btn go" to="/c/$cluster/schemas" params={{ cluster: c.id }}>Show all schemas</Link></Missing>
        </div>
      </>
    );
  return (
    <>
      <PathBar parts={[["schemas", `/c/${enc(c.id)}/schemas`], subject]} meta={usedFor(subject) && `For the ${usedFor(subject)}`}>
        <button className="btn danger" disabled={!c.writes || !list.length} title={c.writes ? "" : whyNot(c)} onClick={() => setDel({ permanent: latestLive == null })}>
          {latestLive == null ? "Delete for good" : "Delete subject"}
        </button>
        <button className="btn" onClick={() => setLevel(true)}>
          Compatibility
        </button>
        <button className="btn go" disabled={!c.writes || !v} title={c.writes ? "" : whyNot(c)} onClick={() => setRegister(true)}>
          <Icon name="plus" />
          New version
        </button>
      </PathBar>
      <div className="page">
        <ErrorNote error={versions.error} retry={versions.refetch} />
        {versions.isPending && <Loading of="the registry" />}
        {list.length > 0 && (
          <>
            <Facts
              rows={[
                ["Type", v ? (TYPES[v.schemaType ?? "AVRO"] ?? v.schemaType) : "–"],
                ["Versions", live === list.length ? int(live) : `${int(live)} and ${int(list.length - live)} deleted`],
                ["Compatibility", <span className={st.cap}>{lv ? levelName(lv.level) : "–"}</span>, LEVELS[lv?.level ?? ""]],
                ["Set by", lv ? (lv.own ? "This subject" : "The registry") : "–", "Where the compatibility level comes from"],
              ]}
            />
            <div className={st.split}>
              <section className={`box ${st.versions}`}>
                <div className="h">
                  <h2>Versions</h2>
                </div>
                <div role="listbox" aria-label="Versions">
                  {[...list].reverse().map((x) => (
                    <button key={x.v} role="option" aria-selected={x.v === cur} onClick={() => setPick(x.v)}>
                      v{x.v}
                      {x.deleted ? <span className="pill warn">deleted</span> : x.v === latestLive && <span className="pill">latest</span>}
                    </button>
                  ))}
                </div>
              </section>
              <div className={st.main}>
                <div className="tabs" role="tablist">
                  {TABS.map((t) => (
                    <button key={t} role="tab" aria-selected={t === tab} onClick={() => setTab(t)}>
                      {t}
                    </button>
                  ))}
                </div>
                <ErrorNote error={ver.error} retry={ver.refetch} />
                {v && tab === "schema" && (
                  <section className="box">
                    <div className="h">
                      <h2>
                        Version {v.version}
                        <span className={st.id}>schema id {v.id}</span>
                      </h2>
                      <div className="tools">
                        {curDeleted && <span className="pill warn">soft-deleted</span>}
                        <Copy text={prettyJson(v.schema) ?? v.schema} />
                        {c.writes && (
                          <button className="btn sm danger" onClick={() => setDel({ version: v.version, permanent: curDeleted })}>
                            {curDeleted ? "Delete for good" : "Delete version"}
                          </button>
                        )}
                      </div>
                    </div>
                    <pre className={`pre ${st.code}`}>
                      <JsonText text={v.schema} />
                    </pre>
                  </section>
                )}
                {v && tab === "diff" && cmp == null && <div className="box empty">Only one version: nothing to compare.</div>}
                {v && tab === "diff" && cmp != null && (
                  <section className="box">
                    <div className="h">
                      <h2>
                        From v{cmp} to v{v.version}
                      </h2>
                      <label className="field">
                        Compare with
                        <select value={cmp} onChange={(e) => setOther(Number(e.target.value))} aria-label="Compare with version">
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
                    {verOther.data ? <Diff a={verOther.data.schema} b={v.schema} /> : <div className="empty">{verOther.error ? verOther.error.message : "Asking the registry…"}</div>}
                  </section>
                )}
                {v && tab === "references" && (
                  <>
                    <section className="box">
                      <div className="h">
                        <h2>Version {v.version} uses</h2>
                      </div>
                      {!v.references?.length ? (
                        <div className="empty">No references.</div>
                      ) : (
                        <div className="scroll">
                          <table className="t">
                            <thead>
                              <tr>
                                <th>name in this schema</th>
                                <th>subject</th>
                                <th className="r">version</th>
                              </tr>
                            </thead>
                            <tbody>
                              {v.references.map((r) => (
                                <tr key={r.name}>
                                  <td className="trunc mono" title={r.name}>{r.name}</td>
                                  <td className="trunc" title={r.subject}>
                                    <Link to="/c/$cluster/schemas/$subject" params={{ cluster: c.id, subject: r.subject }}>
                                      {r.subject}
                                    </Link>
                                  </td>
                                  <td className="n">v{r.version}</td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      )}
                    </section>
                    <section className="box">
                      <div className="h">
                        <h2>Used by</h2>
                      </div>
                      {refBy.error ? (
                        <div className="empty">{refBy.error.message}</div>
                      ) : !refBy.data ? (
                        <Loading bare rows={3} of="the registry" />
                      ) : !refBy.data.length ? (
                        <div className="empty">No schema references v{v.version}.</div>
                      ) : (
                        <div className="scroll">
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
                                  <td className="trunc" title={r.subject}>
                                    <Link to="/c/$cluster/schemas/$subject" params={{ cluster: c.id, subject: r.subject }} onClick={(e) => e.stopPropagation()}>
                                      {r.subject}
                                    </Link>
                                  </td>
                                  <td className="n">v{r.version}</td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      )}
                    </section>
                  </>
                )}
              </div>
            </div>
          </>
        )}
      </div>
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
              await qc.invalidateQueries({ queryKey: [c.id, "registry", "subjects"], refetchType: "all" }); // the list must not show it again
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
const pretty = (s: string) => prettyJson(s) ?? s;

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

/** Unchanged lines around a change that stay in view; longer runs fold away. */
const NEAR = 3;

function Diff({ a, b }: { a: string; b: string }) {
  const lines = useMemo(() => diffLines(pretty(a), pretty(b)), [a, b]);
  const removed = lines.filter((l) => l[0] === "-").length;
  const added = lines.filter((l) => l[0] === "+").length;
  if (!removed && !added) return <div className="empty">The two versions are the same text.</div>;
  const show = (from: number, to: number) =>
    lines.slice(from, to).map(([k, t], i) => {
      const Line = k === "-" ? "del" : k === "+" ? "ins" : "div";
      return (
        <Line key={from + i} className={k === "-" ? st.del : k === "+" ? st.add : st.same}>
          <span className={st.sign}>{k}</span>
          {t}
        </Line>
      );
    });
  const out: ReactNode[] = [];
  for (let i = 0; i < lines.length; ) {
    let j = i;
    while (j < lines.length && (lines[j][0] === " ") === (lines[i][0] === " ")) j++;
    const from = i === 0 ? 0 : i + NEAR, to = j === lines.length ? j : j - NEAR;
    if (lines[i][0] === " " && to - from > NEAR)
      out.push(
        show(i, from),
        <details key={`fold-${i}`}>
          <summary>{plural(to - from, "unchanged line")}</summary>
          {show(from, to)}
        </details>,
        show(to, j),
      );
    else out.push(show(i, j));
    i = j;
  }
  return (
    <>
      <p className={st.sum}>{`${plural(removed, "line")} removed, ${plural(added, "line")} added`}</p>
      <div className={`pre ${st.code}`}>{out}</div>
    </>
  );
}

function Register({ subject, init, onClose }: { subject?: string; init?: Version; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const nav = useNavigate();
  const topics = (useTopics(c.id).data?.topics ?? []).filter((t) => !t.internal);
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
      announce("Schema saved", name);
      await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
      setNote({ ok: true, text: `Registered as schema id ${r.id}.` });
      if (!subject) nav({ to: "/c/$cluster/schemas/$subject", params: { cluster: c.id, subject: name } });
      else onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={subject ? `New version of ${subject}` : "Register schema"} onClose={onClose} wide sheet>
      <form className="form" onSubmit={submit}>
        <div className="two">
          <label>
            Subject
            <input aria-label="Subject" value={name} onChange={(e) => setName(e.target.value)} required disabled={!!subject} placeholder="orders.v2-value" autoFocus={!subject} list="subjects" aria-describedby="hint-s" />
            {!subject && (
              <>
                <datalist id="subjects">
                  {topics.flatMap((t) => [`${t.name}-value`, `${t.name}-key`]).map((n) => (
                    <option key={n} value={n} />
                  ))}
                </datalist>
                <span id="hint-s" className="dim small">
                  Usually the topic's name, then -value or -key.
                </span>
              </>
            )}
          </label>
          <label>
            Type
            <select value={type} onChange={(e) => setType(e.target.value)}>
              {Object.entries(TYPES).map(([t, label]) => (
                <option key={t} value={t}>
                  {label}
                </option>
              ))}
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
      await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={subject ? `Compatibility of ${subject}` : "Global compatibility"} onClose={onClose}>
      <form className="form" onSubmit={(e) => (e.preventDefault(), save())}>
        <p className="dim">New versions must pass this check against older ones. {LEVELS[value || (global.data?.compatibilityLevel ?? "")]}</p>
        <label>
          Level
          <select value={value} onChange={(e) => setPick(e.target.value)} aria-label="Compatibility level">
            {subject && <option value="">Use the global setting ({levelName(global.data?.compatibilityLevel)})</option>}
            {Object.keys(LEVELS).map((l) => (
              <option key={l} value={l}>
                {levelName(l)}
              </option>
            ))}
          </select>
        </label>
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go" disabled={!c.writes || value === now} title={c.writes ? "" : whyNot(c)}>
            Save
          </button>
        </div>
      </form>
    </Modal>
  );
}

function Mode({ now, onClose }: { now: string; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [value, setValue] = useState(now);
  const [err, setErr] = useState<unknown>(null);
  const save = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      await api(reg(c.id, "mode"), "PUT", { mode: value });
      await qc.invalidateQueries({ queryKey: [c.id, "registry"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="Registry mode" onClose={onClose}>
      <form className="form" onSubmit={save}>
        {Object.entries(MODES).map(([m, what]) => (
          <label key={m} className="pick">
            <input type="radio" name="mode" value={m} checked={value === m} onChange={() => setValue(m)} />
            <span>
              <b>{modeName(m)}</b>
              {what}
            </span>
          </label>
        ))}
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go" disabled={!c.manages || value === now} title={c.manages ? "" : whyNot(c)}>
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
      announce("Schema deleted", what);
      onDone(version == null && permanent);
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete ${what}`} onClose={onClose}>
      <div className="form">
        <p>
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
