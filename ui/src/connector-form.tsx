// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Create or edit a connector: a form built from the worker's own definitions, or JSON. The worker
// checks every save. Hidden values come as •••• and go back as ••••: the server puts them back.

import { announce } from "./notch";
import { useEffect, useMemo, useRef, useState } from "react";
import { api, type ClusterInfo } from "./api";
import { at } from "./connectors";
import { Icon } from "./icons";
import { ErrorNote, Modal, Loading } from "./ui";
import { plural } from "./format";
import st from "./connectors.module.css";

type Conf = Record<string, string>;
type Field = {
  name: string;
  type: string | null;
  required: boolean | null;
  importance: string | null;
  group: string | null;
  order: number | null;
  doc: string | null;
  default: string | null;
  recommended: string[];
  errors: string[];
  visible: boolean;
};
type Change = { key: string; old: string | null; new: string | null };
type Checked = { errors: number; groups: string[]; fields: Field[]; changes: Change[] | null };

const HIDDEN = "••••";
/** Groups every connector has: shown after the connector's own. */
const SHARED = ["Common", "Transforms", "Predicates", "Error Handling", "Topic Creation", "Exactly Once Support", "offsets.topic"];
/** Which plugins a config uses: enough for the worker to list every setting. */
const namesPlugin = (k: string) => /^(connector\.class|connector\.plugin\.version|transforms|predicates|(key|value|header)\.converter|(transforms|predicates)\..*\.type)$/.test(k);
const only = (o: Conf, keep: (k: string) => boolean): Conf => Object.fromEntries(Object.entries(o).filter(([k]) => keep(k)));

function groupName(g: string) {
  const w = g.replace(/_/g, " ");
  return w === w.toUpperCase() ? (w[0] + w.slice(1).toLowerCase()).replace(/\bssl\b/, "SSL") : w;
}

function parse(text: string): Conf {
  let v: unknown;
  try {
    v = JSON.parse(text);
  } catch (e) {
    throw new Error(`This is not valid JSON: ${(e as Error).message}`);
  }
  if (!v || typeof v !== "object" || Array.isArray(v)) throw new Error('The config must be one JSON object: { "setting": "value" }');
  return Object.fromEntries(
    Object.entries(v).map(([k, x]) => {
      if (x !== null && typeof x === "object") throw new Error(`${k} must be text, a number, true or false. Put lists in one text, separated by commas.`);
      return [k, x === null ? "" : String(x)];
    }),
  );
}

/** `name`: the connector being edited; without it, a new one. `onDone` gets the saved name, or nothing on cancel. */
export function ConnectorForm({ c, connect, name, start, hidden, onDone }: { c: ClusterInfo; connect: string; name?: string; start: Conf; hidden: string[]; onDone: (saved?: string) => void }) {
  // The config as it was when editing began: the page behind refreshes itself.
  const from = useRef(start).current;
  const secret = useRef(new Set(hidden)).current;
  const [vals, setVals] = useState<Conf>(from);
  const [json, setJson] = useState<string | null>(null);
  const [checked, setChecked] = useState<Checked | null>(null);
  const [needed, setNeeded] = useState<Set<string>>(new Set());
  const [open, setOpen] = useState<Set<string>>(new Set());
  const [state, setState] = useState<"" | "loading" | "checking" | "saving">("loading");
  const [err, setErr] = useState<unknown>(null);
  const [ok, setOk] = useState(false);
  const [review, setReview] = useState<Change[] | null>(null);
  const [focus, setFocus] = useState(0);
  const body = useRef<HTMLDivElement>(null);

  const ask = (config: Conf) => api<Checked>(at(c.id, connect, "validate"), "POST", { config, name });
  const show = (r: Checked, v: Conf) => {
    setChecked(r);
    setOpen((o) => new Set([...o, ...r.fields.filter((f) => f.name in v || f.importance === "HIGH" || f.errors.length).map((f) => f.name)]));
  };

  useEffect(() => {
    // Only the plugin names: every setting without a usable default comes back with an error,
    // which is how we know what must be filled in.
    ask(only(from, namesPlugin))
      .then((r) => {
        setNeeded(new Set(r.fields.filter((f) => f.required || f.errors.length || f.name === "name").map((f) => f.name)));
        show({ ...r, fields: r.fields.map((f) => ({ ...f, errors: [] })) }, from);
      })
      .catch(setErr)
      .finally(() => setState(""));
  }, []);

  useEffect(() => {
    if (focus) body.current?.querySelector<HTMLElement>("[aria-invalid=true]")?.focus();
  }, [focus]);

  const set = (k: string, v: string | undefined) => {
    setOk(false);
    setVals((o) => {
      const n = { ...o };
      if (v === undefined) delete n[k];
      else n[k] = v;
      return n;
    });
  };
  /** The config to send. An emptied field means "use the default". */
  const current = () => {
    const v = json === null ? vals : parse(json);
    return only(v, (k) => v[k] !== "" || from[k] === "");
  };

  const save = async (config: Conf) => {
    setState("saving");
    setErr(null);
    try {
      const r = name
        ? await api<{ name: string }>(`${at(c.id, connect, "connectors", name)}/config`, "PUT", { config, from })
        : await api<{ name: string }>(at(c.id, connect, "connectors"), "POST", { config });
      announce(name ? "Connector saved" : "Connector created", r.name);
      onDone(r.name);
    } catch (x) {
      setErr(x);
      setState("");
    }
  };

  const check = async (then: "stay" | "save") => {
    setErr(null);
    setOk(false);
    let config: Conf;
    try {
      config = current();
    } catch (x) {
      return setErr(x);
    }
    setState("checking");
    try {
      const r = await ask(config);
      show(r, config);
      setState("");
      if (r.errors) setFocus((n) => n + 1);
      else if (then === "stay") setOk(true);
      else if (name) setReview(r.changes ?? []);
      else await save(config);
    } catch (x) {
      setErr(x);
      setState("");
    }
  };

  const swap = () => {
    setErr(null);
    if (json === null) return setJson(JSON.stringify(vals, null, 2));
    try {
      const v = parse(json);
      setVals(v);
      setJson(null);
      if (checked) show(checked, v);
    } catch (x) {
      setErr(x);
    }
  };

  const fields = (checked?.fields ?? []).filter((f) => f.visible && f.name !== "connector.class");
  const groups = useMemo(() => {
    const names = [...new Set([...(checked?.groups ?? []), ...fields.map((f) => f.group ?? "Other")])];
    const last = (g: string) => (SHARED.includes(g) || /^(Transforms|Predicates): /.test(g) ? 1 : 0);
    return names
      .sort((a, b) => last(a) - last(b))
      .map((g) => {
        const all = fields.filter((f) => (f.group ?? "Other") === g && !needed.has(f.name)).sort((a, b) => (a.order ?? 0) - (b.order ?? 0));
        return { g, top: all.filter((f) => open.has(f.name)), rest: all.filter((f) => !open.has(f.name)) };
      })
      .filter((x) => x.top.length || x.rest.length);
  }, [checked, needed, open]);
  const known = new Set(checked?.fields.map((f) => f.name));
  const extra = Object.keys(vals).filter((k) => !known.has(k));
  const wrong = (checked?.fields ?? []).filter((f) => f.errors.length);
  // Said beside the field when it is on screen, else in full in the summary.
  const loose = json !== null ? wrong : wrong.filter((f) => !f.visible || f.name === "connector.class");
  const row = (f: Field) => <Input key={f.name} f={f} v={vals[f.name]} kept={secret.has(f.name) ? from[f.name] : undefined} fixed={!!name && f.name === "name"} must={needed.has(f.name) && !f.name.startsWith("topics")} set={(v) => set(f.name, v)} />;
  const busy = state !== "";
  const folded = groups.filter((x) => !x.top.length);

  return (
    <div className={st.edit}>
      <div className={st.form} ref={body}>
        {state === "loading" && <Loading of="the worker" />}
        {json !== null ? (
          <textarea className={`pre ${st.area}`} aria-label="Connector config as JSON" spellCheck={false} value={json} onChange={(e) => (setJson(e.target.value), setOk(false))} />
        ) : (
          checked && (
            <>
              <section className={`box ${st.group}`}>
                <h2>Required</h2>
                {fields.filter((f) => needed.has(f.name)).sort((a, b) => Number(b.name === "name") - Number(a.name === "name")).map(row)}
              </section>
              {groups.filter((x) => x.top.length).map(({ g, top, rest }) => (
                <section key={g} className={`box ${st.group}`}>
                  <h2>{groupName(g)}</h2>
                  {top.map(row)}
                  {rest.length > 0 && (
                    <details>
                      <summary>{plural(rest.length, "more setting")}</summary>
                      {rest.map(row)}
                    </details>
                  )}
                </section>
              ))}
              {extra.length > 0 && (
                <section className={`box ${st.group}`}>
                  <h2>Other settings</h2>
                  {extra.map((k) => row({ name: k, type: null, required: false, importance: null, group: null, order: null, doc: "The plugin does not describe this one. It is passed on as it is.", default: null, recommended: [], errors: [], visible: true }))}
                </section>
              )}
              {folded.length > 0 && (
                <section className={`box ${st.group}`}>
                  <h2>Settings with good defaults</h2>
                  {folded.map(({ g, rest }) => (
                    <details key={g}>
                      <summary>
                        {groupName(g)} <span className="dim">{rest.length}</span>
                      </summary>
                      {rest.map(row)}
                    </details>
                  ))}
                </section>
              )}
            </>
          )
        )}
      </div>
      <aside className={`box ${st.side}`} aria-label="Check and save">
        <div className={st.as} role="group" aria-label="Edit as">
          <button className={`chip ${json === null ? "on" : ""}`} aria-pressed={json === null} onClick={() => json !== null && swap()}>
            Form
          </button>
          <button className={`chip ${json !== null ? "on" : ""}`} aria-pressed={json !== null} onClick={() => json === null && swap()}>
            JSON
          </button>
        </div>
        <p className="small dim">
          {name && secret.size > 0 ? `${HIDDEN} keeps the stored value.` : "For a password, a reference such as ${env:DB_PASSWORD} keeps it out of the config."}
        </p>
        {!review && <ErrorNote error={err} />}
        <div role="status">
          {state === "checking" ? (
            <p>The worker is checking the config…</p>
          ) : state === "saving" ? (
            <p>Saving…</p>
          ) : wrong.length ? (
            <p className="bad">
              <b>{plural(wrong.length, "setting needs", "settings need")} attention</b>
            </p>
          ) : ok ? (
            <p className="pill ok">The worker accepts this config.</p>
          ) : null}
        </div>
        {wrong.length > 0 && (
          <ul className={st.wrong}>
            {wrong.map((f) => (
              <li key={f.name}>
                {loose.includes(f) ? (
                  <>
                    <span className="mono">{f.name}</span>: {f.errors.join(" ")}
                  </>
                ) : (
                  <button type="button" className="link mono" onClick={() => document.getElementById(`f-${f.name}`)?.focus()}>
                    {f.name}
                  </button>
                )}
              </li>
            ))}
          </ul>
        )}
        <div className={st.acts}>
          <button className="btn go" disabled={busy || !checked} aria-busy={!!busy} onClick={() => check("save")}>
            {name ? "Review changes" : "Create connector"}
          </button>
          <button className="btn" disabled={busy || !checked} onClick={() => check("stay")}>
            <Icon name="ok" />
            Check
          </button>
          <button className="btn" onClick={() => onDone()}>
            Cancel
          </button>
        </div>
      </aside>
      {review && (
        <Modal title={`Changes to ${name}`} onClose={() => (setReview(null), setErr(null))} wide>
          <div className="form">
            {review.length ? (
              <div className={st.diff}>
                <table className={`t ${st.kv}`}>
                  <thead>
                    <tr>
                      <th>setting</th>
                      <th>now</th>
                      <th>after saving</th>
                    </tr>
                  </thead>
                  <tbody>
                    {review.map((x) => (
                      <tr key={x.key}>
                        <td className="mono">{x.key}</td>
                        <td>{x.old ?? <span className="dim">(not set)</span>}</td>
                        <td>{x.new === null ? <span className="dim">(removed)</span> : x.new === x.old ? `${x.new} (new value, hidden)` : x.new}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <p>Nothing changed.</p>
            )}
            {review.length > 0 && <p className="dim">Saving restarts the connector and its tasks with the new config.</p>}
            <ErrorNote error={err} />
            <div className="row">
              <button className="btn go" autoFocus disabled={busy || !review.length} aria-busy={!!busy} onClick={() => save(current())}>
                Save changes
              </button>
            </div>
          </div>
        </Modal>
      )}
    </div>
  );
}

function Input({ f, v, kept, fixed, must, set }: { f: Field; v?: string; kept?: string; fixed: boolean; must: boolean; set: (v: string | undefined) => void }) {
  const id = `f-${f.name}`;
  const password = f.type === "PASSWORD" || kept === HIDDEN;
  const untouched = kept !== undefined && v === kept;
  const props = { id, "aria-invalid": f.errors.length > 0, "aria-describedby": `${id}-d`, "aria-required": must };
  // First sentence; the rest on hover.
  const either = f.name === "topics" || f.name === "topics.regex";
  const doc = (either ? "Fill in topics or topics.regex, not both. " : "") + (f.doc?.split(/(?<=\.)\s/)[0] ?? "");
  return (
    <div className={st.field}>
      <label htmlFor={id}>{f.name}</label>
      <div>
        {f.type === "BOOLEAN" ? (
          <select {...props} value={v ?? ""} onChange={(e) => set(e.target.value || undefined)}>
            <option value="">{f.default ? `${f.default} (default)` : "not set"}</option>
            <option value="true">true</option>
            <option value="false">false</option>
            {v && v !== "true" && v !== "false" && <option value={v}>{v}</option>}
          </select>
        ) : (
          <input
            {...props}
            type={password ? "password" : "text"}
            autoComplete={password ? "new-password" : "off"}
            spellCheck={false}
            readOnly={fixed}
            list={f.recommended.length ? `${id}-l` : undefined}
            value={password && untouched ? "" : (v ?? "")}
            placeholder={password && kept !== undefined ? (v === undefined ? "will be removed" : "stored, not shown") : (f.default ?? "")}
            // Emptying a stored password goes back to keeping it; "remove" takes it out.
            onChange={(e) => set(e.target.value || (password && kept !== undefined ? kept : ""))}
          />
        )}
        {f.recommended.length > 0 && (
          <datalist id={`${id}-l`}>
            {f.recommended.map((r) => (
              <option key={r} value={r} />
            ))}
          </datalist>
        )}
        <div id={`${id}-d`}>
          {f.errors.map((e, i) => (
            <p key={i} className={st.err}>
              {e}
            </p>
          ))}
          {doc && <p title={f.doc ?? ""}>{doc}</p>}
          {!password && kept !== undefined && <p>To change this, type the full value with the password.</p>}
        </div>
        {password && kept !== undefined && (
          <button type="button" className="link" onClick={() => set(v === undefined ? kept : undefined)}>
            {v === undefined ? "Keep the stored value" : "Remove"}
          </button>
        )}
      </div>
    </div>
  );
}
