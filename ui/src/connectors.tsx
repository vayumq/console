// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Kafka Connect: the list of connectors, and one connector with its tasks, config and offsets.
// The server hides secrets before anything gets here (src/connect_secrets.rs).

import { usePage } from "./pages";
import { announce } from "./notch";
import { Fragment, useCallback, useMemo, useState } from "react";
import { Link, useNavigate, useParams, useSearch } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type ClusterInfo } from "./api";
import { ConnectorForm } from "./connector-form";
import { Icon, type IconName } from "./icons";
import { PathBar, useCluster, useRowKeys, useUrl, whyNot } from "./shell";
import { Copy, ErrorNote, isMissing, Missing, Facts, JsonText, Modal, Tile, useSort, Empty, Loading } from "./ui";
import { int, plural } from "./format";
import st from "./connectors.module.css";

type Row = {
  name: string;
  kind: string | null;
  class: string | null;
  state: string | null;
  worker: string | null;
  tasks: number;
  running: number;
  failed: number;
  error: string | null;
  topics: string[];
  topics_regex: string | null;
};
export type ConnectCluster = { id: string; name: string; url: string; writes: boolean; error?: string; connectors: Row[] };
type Task = { id: number; state: string; worker: string; trace: string | null };
export type Detail = {
  name: string;
  connect: string;
  writes: boolean;
  kind: string | null;
  class: string | null;
  plugin_known: boolean;
  state: string | null;
  worker: string | null;
  trace: string | null;
  tasks: Task[];
  topics: string[];
  topics_regex: string | null;
  config: Record<string, string>;
  hidden: string[];
};
type Offset = { partition: Record<string, unknown>; offset: Record<string, unknown> | null };

/** The console's own path for a Connect cluster. */
export const at = (c: string, k: string, ...rest: string[]) => `/clusters/${enc(c)}/connect/${[k, ...rest].map(enc).join("/")}`;

/** Why changes are off here, or "". */
export const locked = (c: ClusterInfo, k: { name: string; writes: boolean }) =>
  !c.manages ? whyNot(c) : k.writes ? "" : `Changes are off for ${k.name}: set writes = true in its [[cluster.connect]] entry`;

/** Names that splitting a class name at its capitals gets wrong. */
const NAMES: Record<string, string> = {
  Jdbc: "JDBC",
  MySql: "MySQL",
  MariaDb: "MariaDB",
  MongoDb: "MongoDB",
  SqlServer: "SQL Server",
  CockroachDB: "CockroachDB",
  As400Rpc: "IBM i (AS/400)",
  Mirror: "Kafka topics",
  MirrorCheckpoint: "Kafka group offsets",
  MirrorHeartbeat: "Kafka heartbeats",
};

/** io.debezium.connector.postgresql.PostgresConnector -> Postgres (Debezium) */
export function plainType(cls: string | null) {
  if (!cls) return "unknown";
  const short = cls
    .split(".")
    .pop()!
    .replace(/Connector$/, "")
    .replace(/(Sink|Source)$/, "");
  const by = /^io\.debezium\./.test(cls) ? "Debezium" : /^io\.confluent\./.test(cls) ? "Confluent" : /\.connect\.mirror\./.test(cls) ? "MirrorMaker" : "";
  const words = short
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .split(" ")
    .map((w, i) => (i && !/^[A-Z]{2,}$/.test(w) ? w.toLowerCase() : w))
    .join(" ");
  return (NAMES[short] ?? (words || cls)) + (by ? ` (${by})` : "");
}

/** What a kind of connector does, in one line. */
export function about(cls: string, type: string): { icon: IconName; text: string } {
  const sink = type === "sink";
  if (/MirrorCheckpoint/.test(cls)) return { icon: "move", text: "Copies how far each group has read from another Kafka cluster" };
  if (/MirrorHeartbeat/.test(cls)) return { icon: "move", text: "Shows that copying between two Kafka clusters works" };
  if (/\.connect\.mirror\./.test(cls)) return { icon: "move", text: "Copies topics from another Kafka cluster" };
  if (/FileStream/.test(cls)) return { icon: "file", text: sink ? "Writes messages to a file on the worker. Good for a first try" : "Reads lines from a file on the worker. Good for a first try" };
  if (/jdbc/i.test(cls)) return { icon: "database", text: sink ? "Writes messages into database tables" : "Copies rows from database tables" };
  if (/^io\.debezium\./.test(cls)) return { icon: "database", text: sink ? "Writes messages into a database" : "Copies every change in the database as it happens" };
  return { icon: "connector", text: sink ? "Copies messages out of Kafka" : "Copies data into Kafka" };
}

/** The message of a Java error without the class in front of it. */
const reason = (error: string) => error.replace(/^(?:[\w$]+\.)+[\w$]+: (?=\S)/, "");

/** What is going on, in words; `bad` when someone has to look. */
function health(state: string | null, tasks: number, running: number, failed: number): { text: string; cls: string; rank: number } {
  if (state === "FAILED") return { text: "Failed", cls: "bad", rank: 0 };
  if (failed) return { text: failed === tasks ? "Tasks failed" : "Partly failed", cls: "bad", rank: 0 };
  if (state === "RUNNING") return !tasks || running < tasks ? { text: tasks ? "Starting" : "No tasks", cls: "warn", rank: 1 } : { text: "Running", cls: "ok", rank: 4 };
  if (state === "PAUSED") return { text: "Paused", cls: "warn", rank: 2 };
  if (state === "STOPPED") return { text: "Stopped", cls: "plain", rank: 3 };
  if (state === "UNASSIGNED") return { text: "Waiting for a worker", cls: "warn", rank: 1 };
  return { text: state ? state[0] + state.slice(1).toLowerCase() : "Unknown", cls: "warn", rank: 1 };
}

function NoConnect() {
  return (
    <div className="page">
      <Empty pic="plug" title="This cluster has no Kafka Connect set">
        <p>Start the console with <span className="mono">--connect URL</span>, or add a <span className="mono">[[cluster.connect]]</span> entry to the
        cluster in its config file.</p>
      </Empty>
    </div>
  );
}

const SHOW: Record<string, (x: Row) => boolean> = {
  failing: (x) => x.failed > 0 || x.state === "FAILED",
  sources: (x) => x.kind === "source",
  sinks: (x) => x.kind === "sink",
};

export function Connectors() {
  const c = useCluster();
  const nav = useNavigate();
  const [text, setText] = useUrl("q");
  const [show, setShow] = useUrl("show");
  const q = useQuery({
    queryKey: [c.id, "connect"],
    enabled: c.connect,
    queryFn: () => api<{ connect: ConnectCluster[] }>(`/clusters/${enc(c.id)}/connect`),
    refetchInterval: 5000,
  });
  const all = q.data?.connect ?? [];
  const rows = useMemo(
    () =>
      all.flatMap((k) =>
        k.connectors
          .filter((x) => x.name.toLowerCase().includes(text.toLowerCase()) && (SHOW[show]?.(x) ?? true))
          .map((x) => {
            const h = health(x.state, x.tasks, x.running, x.failed);
            const to = x.topics.length ? x.topics.join(", ") : x.topics_regex ? `matching ${x.topics_regex}` : "–";
            return { ...x, h, order: `${h.rank} ${x.name}`, type: plainType(x.class), on: k.name, id: k.id, to };
          }),
      ),
    [q.data, text, show],
  );
  const { sorted, th, key, down } = useSort(rows, "order");
  const { shown, pager, page } = usePage(sorted, `${text} ${show} ${key} ${down}`);
  const open = useCallback(
    (i: number) => shown[i] && nav({ to: "/c/$cluster/connectors/$connect/$connector", params: { cluster: c.id, connect: shown[i].id, connector: shown[i].name } }),
    [shown, nav, c.id],
  );
  const [sel, setSel] = useRowKeys(shown.length, open, page);
  if (!c.connect)
    return (
      <>
        <PathBar parts={["connectors"]} />
        <NoConnect />
      </>
    );
  const each = all.flatMap((k) => k.connectors);
  const failing = each.filter(SHOW.failing).length;
  const target = all.find((k) => !k.error && !locked(c, k)) ?? all[0];
  const off = target ? locked(c, target) : "";
  return (
    <>
      <PathBar
        parts={["connectors"]}
        meta={
          q.data && (
            <>
              {plural(each.length, "connector")}
              {all.length > 1 && ` on ${plural(all.length, "Connect cluster")}`}
              {failing > 0 && <span className="bad">, {failing} failing</span>}
            </>
          )
        }
      >
        <button className="btn go" disabled={!target || !!off} title={off} onClick={() => nav({ to: "/c/$cluster/connectors/$connect", params: { cluster: c.id, connect: target.id } })}>
          <Icon name="plus" />
          New connector
        </button>
      </PathBar>
      <div className="page">
        <div className="tools">
          <label className="field" style={{ width: 320 }}>
            <Icon name="search" />
            <input data-filter value={text} onChange={(e) => (setText(e.target.value), setSel(-1))} placeholder="Find a connector" aria-label="Filter connectors" />
          </label>
          {Object.keys(SHOW).map((k) => (
            <button key={k} className={`chip ${show === k ? "on" : ""}`} aria-pressed={show === k} onClick={() => (setShow(show === k ? "" : k), setSel(-1))}>
              {k} {q.data && <small aria-hidden="true">{each.filter(SHOW[k]).length}</small>}
            </button>
          ))}
        </div>
        <ErrorNote error={q.error} retry={q.refetch} />
        {all.filter((k) => k.error).map((k) => (
          <div key={k.id} className="note bad">
            <b>{k.error}</b>
            <p>Its connectors are not in this list. Check that the worker is running and that its url in the console’s config file is right.</p>
          </div>
        ))}
        {!q.data && !q.error && <Loading of="the workers" />}
        {sorted.length > 0 && (
          <div className="box scroll">
            <table className="t">
              <thead>
                <tr>
                  {th("name", "connector")}
                  {th("order", "state")}
                  {th("running", "tasks running")}
                  {th("to", "topics")}
                  {th("on", "runs on")}
                </tr>
              </thead>
              <tbody>
                {shown.map((x, i) => (
                  <Fragment key={`${x.id}/${x.name}`}>
                    <tr className={`click ${i === sel ? "sel" : ""} ${x.error ? st.joined : ""}`} onClick={() => open(i)}>
                      <td className="trunc">
                        <div className="name">
                          <Tile icon={about(x.class ?? "", x.kind ?? "").icon} />
                          <div>
                            <Link to="/c/$cluster/connectors/$connect/$connector" params={{ cluster: c.id, connect: x.id, connector: x.name }} title={x.name} onClick={(e) => e.stopPropagation()}>
                              {x.name}
                            </Link>
                            <small title={x.class ?? ""}>
                              {x.type} {x.kind}
                            </small>
                          </div>
                        </div>
                      </td>
                      <td>
                        <span className={`pill ${x.h.cls}`}>{x.h.text}</span>
                      </td>
                      <td>
                        <b>{x.running}</b> <span className="dim">of {x.tasks}</span>
                      </td>
                      <td className={st.topics} title={x.to}>
                        {x.to}
                      </td>
                      <td>
                        {x.on}
                        {x.worker && <small className={st.sub}>{x.worker}</small>}
                      </td>
                    </tr>
                    {x.error && (
                      <tr className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                        <td colSpan={5} className={st.why}>
                          <div>
                            <Icon name="warn" />
                            <p title={x.error}>{reason(x.error)}</p>
                            <Link
                              to="/c/$cluster/connectors/$connect/$connector"
                              params={{ cluster: c.id, connect: x.id, connector: x.name }}
                              search={{ error: 1 } as never}
                              aria-label={`Full error of ${x.name}`}
                              onClick={(e) => e.stopPropagation()}
                            >
                              Full error
                            </Link>
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))}
              </tbody>
            </table>
{pager}
          </div>
        )}
        {q.data && !sorted.length && all.some((k) => !k.error) && (
          (each.length ? <div className="box empty">No connector matches.</div> : <Empty pic="plug" title="No connectors yet"><p>A connector copies data between Kafka and another system, such as a database.</p></Empty>)
        )}
      </div>
    </>
  );
}

const TABS = ["tasks", "config", "offsets"] as const;
type Tab = (typeof TABS)[number];
type Ask = "restart" | "stop" | "delete" | null;

export function Connector() {
  const c = useCluster();
  const nav = useNavigate();
  const qc = useQueryClient();
  const { connect, connector: name } = useParams({ strict: false }) as { connect: string; connector: string };
  const s = useSearch({ strict: false }) as { tab?: string; edit?: boolean; error?: number };
  const tab: Tab = TABS.find((t) => t === s.tab) ?? "tasks";
  const [ask, setAsk] = useState<Ask>(null);
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const url = at(c.id, connect, "connectors", name);
  const key = [c.id, "connector", connect, name];
  const q = useQuery({ queryKey: key, enabled: c.connect, queryFn: () => api<Detail>(url), refetchInterval: 4000 });
  const d = q.data;
  const off = d ? locked(c, { name: d.connect, writes: d.writes }) : "…";
  const go = (search: { tab?: string; edit?: boolean }) => nav({ to: ".", search: search as never });
  const parts: (string | [string, string])[] = [["connectors", `/c/${enc(c.id)}/connectors`], name];

  const act = async (body: object) => {
    setBusy(true);
    setErr(null);
    try {
      await api(`${url}/state`, "POST", body);
      setAsk(null);
      // The workers act on it a moment after they answer.
      await new Promise((r) => setTimeout(r, 1200));
      await qc.invalidateQueries({ queryKey: key });
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  const close = () => (setAsk(null), setErr(null));

  if (!c.connect || (!d && q.error))
    return (
      <>
        <PathBar parts={parts} />
        {c.connect ? (
          <div className="page">
            {isMissing(q.error) ? <Missing what="connector" name={name}><Link className="btn go" to="/c/$cluster/connectors" params={{ cluster: c.id }}>Show all connectors</Link></Missing> : <ErrorNote error={q.error} retry={q.refetch} />}
          </div>
        ) : (
          <NoConnect />
        )}
      </>
    );
  if (!d)
    return (
      <>
        <PathBar parts={parts} />
        <div className="page">
          <Loading of="the worker" />
        </div>
      </>
    );
  const running = d.tasks.filter((t) => t.state === "RUNNING").length;
  const failed = d.tasks.filter((t) => t.state === "FAILED").length;
  const h = health(d.state, d.tasks.length, running, failed);
  const editing = tab === "config" && !!s.edit && !off;
  const idle = d.state === "PAUSED" || d.state === "STOPPED";
  return (
    <>
      <PathBar
        parts={parts}
        meta={
          <span className={st.state}>
            <span className={`pill ${h.cls}`}>{h.text}</span>
            <span title={d.class ?? ""}>
              {plainType(d.class)} {d.kind}
            </span>
          </span>
        }
      >
        <button
          className={`btn ${idle && !editing ? "go" : ""}`}
          disabled={!!off || busy}
          title={off || (idle ? "Carry on from where it stopped" : "Stop moving data for now; tasks stay on their workers")}
          onClick={() => act({ do: idle ? "resume" : "pause" })}
        >
          <Icon name={idle ? "play" : "pause"} />
          {idle ? "Resume" : "Pause"}
        </button>
        <button className="btn" disabled={!!off || busy || d.state === "STOPPED"} title={off} onClick={() => setAsk("stop")}>
          <Icon name="stop" />
          Stop
        </button>
        <button className={`btn ${h.cls === "bad" && !editing ? "go" : ""}`} disabled={!!off || busy} title={off} onClick={() => setAsk("restart")}>
          <Icon name="restart" />
          Restart
        </button>
        <button className="btn danger" disabled={!!off || busy} title={off} onClick={() => setAsk("delete")}>
          <Icon name="trash" />
          Delete
        </button>
      </PathBar>
      <div className="page">
        <Facts
          rows={[
            ["tasks running", `${running} of ${d.tasks.length}`],
            [d.kind === "sink" ? "reads from" : "writes to", <Topics key="t" c={c} d={d} />],
            ["Connect cluster", d.connect],
            ["worker", d.worker ?? "–"],
          ]}
        />
        <div className="tabs" role="tablist">
          {TABS.map((t) => (
            <button key={t} role="tab" aria-selected={t === tab} onClick={() => go({ tab: t === "tasks" ? undefined : t })}>
              {t === "config" ? "Settings" : t[0].toUpperCase() + t.slice(1)}
            </button>
          ))}
        </div>
        {/* Keep what is on screen when one refresh fails. */}
        <ErrorNote error={q.error} retry={q.refetch} />
        {!ask && <ErrorNote error={err} />}
        {tab === "tasks" && <Tasks d={d} off={off} busy={busy} full={!!s.error} restart={(task) => act({ do: "restart", task })} />}
        {tab === "config" &&
          (editing ? (
            <ConnectorForm
              c={c}
              connect={connect}
              name={name}
              start={d.config}
              hidden={d.hidden}
              onDone={(saved) => {
                if (saved) qc.invalidateQueries({ queryKey: key });
                go({ tab: "config" });
              }}
            />
          ) : (
            <Config d={d} off={off} edit={() => go({ tab: "config", edit: true })} />
          ))}
        {tab === "offsets" && <Offsets url={url} k={[...key, "offsets"]} d={d} off={off} />}
      </div>
      {ask === "stop" && (
        <Modal title={`Stop ${name}`} onClose={close}>
          <div className="form">
            <p>Stopping shuts down its tasks until you resume it. It then carries on from where it was. Offsets can only be changed while it is stopped.</p>
            <ErrorNote error={err} />
            <div className="row">
              <button className="btn go" autoFocus disabled={busy} aria-busy={!!busy} onClick={() => act({ do: "stop" })}>
                Stop connector
              </button>
            </div>
          </div>
        </Modal>
      )}
      {ask === "restart" && (
        <Modal title={`Restart ${name}`} onClose={close}>
          <div className="form">
            <button className={st.choice} autoFocus={failed > 0} disabled={busy || !failed} onClick={() => act({ do: "restart", what: "failed" })}>
              Failed tasks only
              <span>{failed ? `${plural(failed, "task")} will start again; the others keep running` : "No task has failed"}</span>
            </button>
            <button className={st.choice} autoFocus={!failed} disabled={busy} onClick={() => act({ do: "restart", what: "connector" })}>
              Connector only
              <span>Looks for new tables, files or topics again; tasks keep running</span>
            </button>
            <button className={st.choice} disabled={busy} onClick={() => act({ do: "restart", what: "all" })}>
              Connector and all tasks
              <span>Data stops for a moment</span>
            </button>
            <ErrorNote error={err} />
          </div>
        </Modal>
      )}
      {ask === "delete" && (
        <Delete
          name={name}
          url={url}
          onClose={close}
          onDone={async () => {
            await qc.invalidateQueries({ queryKey: [c.id, "connect"], exact: true, refetchType: "all" }); // the list must not show it again
            await nav({ to: "/c/$cluster/connectors", params: { cluster: c.id }, search: {} as never });
            qc.removeQueries({ queryKey: key });
            qc.invalidateQueries({ queryKey: [c.id, "connect"] });
          }}
        />
      )}
    </>
  );
}

function Topics({ c, d }: { c: ClusterInfo; d: Detail }) {
  const [all, setAll] = useState(false);
  const shown = all ? d.topics : d.topics.slice(0, 2);
  if (!d.topics.length) return <>{d.topics_regex ? `topics matching ${d.topics_regex}` : "no topic yet"}</>;
  return (
    <span className={st.links}>
      {shown.map((t) => (
        <Link key={t} to="/c/$cluster/topics/$topic" params={{ cluster: c.id, topic: t }}>
          {t}
        </Link>
      ))}
      {shown.length < d.topics.length && (
        <button className="link" onClick={() => setAll(true)}>
          and {d.topics.length - shown.length} more
        </button>
      )}
    </span>
  );
}

const MANY = 5;
/** "Task 0", "Tasks 0 and 2", "100 tasks" */
const which = (ids: number[]) => (ids.length === 1 ? `Task ${ids[0]}` : ids.length > 4 ? plural(ids.length, "task") : `Tasks ${ids.slice(0, -1).join(", ")} and ${ids[ids.length - 1]}`);

/** What went wrong first, one panel per error however many tasks have it; then the tasks. */
function Tasks({ d, off, busy, full, restart }: { d: Detail; off: string; busy: boolean; full: boolean; restart: (id: number) => void }) {
  const [every, setEvery] = useState(false);
  const errors = new Map<string, number[]>();
  for (const t of d.tasks) if (t.trace) errors.set(t.trace, [...(errors.get(t.trace) ?? []), t.id]);
  const list = [...errors];
  const tasks = [...d.tasks].sort((a, b) => Number(b.state === "FAILED") - Number(a.state === "FAILED") || a.id - b.id);
  return (
    <>
      {d.trace && <Trace title="The connector itself failed" text={d.trace} full={full} />}
      {(every ? list : list.slice(0, MANY)).map(([text, ids], i) => (
        <Trace key={ids[0]} title={`${which(ids)} failed${ids.length > 1 ? " with the same error" : ""}`} text={text} full={full && !d.trace && !i} />
      ))}
      {!every && list.length > MANY && (
        <button className={`btn ${st.more}`} onClick={() => setEvery(true)}>
          Show {plural(list.length - MANY, "more error")}
        </button>
      )}
      {(d.trace || list.length > 0) && <p className="dim">What has failed does not start again by itself. Fix the cause, then restart it.</p>}
      {tasks.length > 0 && (
        <table className="t">
          <thead>
            <tr>
              <th>task</th>
              <th>state</th>
              <th>worker</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {tasks.map((t) => (
              <tr key={t.id}>
                <td>
                  <b>Task {t.id}</b>
                </td>
                <td>
                  <span className={`pill ${t.state === "FAILED" ? "bad" : t.state === "RUNNING" ? "ok" : "warn"}`}>{t.state.toLowerCase()}</span>
                </td>
                <td className="dim">{t.worker}</td>
                <td className="r">
                  <button className="btn sm" disabled={!!off || busy} title={off} aria-label={`Restart task ${t.id}`} onClick={() => restart(t.id)}>
                    Restart
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {!d.tasks.length && <div className="box empty">{d.state === "STOPPED" ? "Stopped: no tasks are running. Resume to start them." : "No tasks yet. The connector may have found nothing to do."}</div>}
    </>
  );
}

/** The reason in words, the last cause, and the whole trace on demand. */
function Trace({ title, text, full }: { title: string; text: string; full: boolean }) {
  const [open, setOpen] = useState(full);
  const lines = text.split("\n");
  const first = reason(lines[0]);
  const cause = reason(lines.filter((l) => l.startsWith("Caused by: ")).pop()?.slice(11) ?? "");
  return (
    <section className={`box ${st.trace}`}>
      <div className="h">
        <h2>{title}</h2>
        <span className={st.state}>
          <button className="btn sm" aria-expanded={open} onClick={() => setOpen(!open)}>
            {open ? "Hide full error" : "Show full error"}
          </button>
          <Copy text={text} />
        </span>
      </div>
      <div className={`note bad ${st.reason}`}>
        <Icon name="warn" />
        <div>
          <p>{first}</p>
          {cause && !first.includes(cause) && <p>Cause: {cause}</p>}
        </div>
      </div>
      {open && (
        <pre className="pre" tabIndex={0} aria-label="Full error">
          {text}
        </pre>
      )}
    </section>
  );
}

function Config({ d, off, edit }: { d: Detail; off: string; edit: () => void }) {
  return (
    <>
      <div className="tools">
        <span className="dim">
          {d.hidden.length ? "Passwords and keys stay on the server and are shown as ••••." : "Nothing in this config looks like a secret."}
          {!d.plugin_known && " The worker could not describe this plugin, so most values are hidden."}
        </span>
        <button className="btn end" disabled={!!off} title={off} onClick={edit}>
          <Icon name="edit" />
          Edit settings
        </button>
      </div>
      <table className={`t ${st.kv}`}>
        <thead>
          <tr>
            <th>setting</th>
            <th>value</th>
          </tr>
        </thead>
        <tbody>
          {Object.entries(d.config).map(([k, v]) => (
            <tr key={k}>
              <td className="mono">{k}</td>
              <td>{v || <span className="dim">(empty)</span>}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

/** A sink's place is a topic, a partition and a number. A source's is whatever its plugin writes, so JSON. */
function place(o: Offset): { at: React.ReactNode; offset: React.ReactNode } {
  const { kafka_topic: topic, kafka_partition: partition } = o.partition;
  const n = o.offset?.kafka_offset;
  const json = (v: unknown) => <span className="mono">{JSON.stringify(v)}</span>;
  return {
    at: topic !== undefined && partition !== undefined ? (<><b>{String(topic)}</b>, partition {String(partition)}</>) : json(o.partition),
    offset: n !== undefined && Object.keys(o.offset!).length === 1 ? int(Number(n)) : json(o.offset),
  };
}

function Offsets({ url, k, d, off }: { url: string; k: string[]; d: Detail; off: string }) {
  const qc = useQueryClient();
  const q = useQuery({ queryKey: k, queryFn: () => api<{ offsets: Offset[] | null }>(`${url}/offsets`) });
  const [edit, setEdit] = useState<Offset | null>(null);
  const [reset, setReset] = useState(false);
  const why = off || (d.state === "STOPPED" ? "" : "Stop the connector first");
  const done = () => (setEdit(null), setReset(false), qc.invalidateQueries({ queryKey: k }));
  const list = q.data?.offsets ?? [];
  return (
    <>
      <div className="tools">
        <span className="dim">
          How far this connector has got. {d.state !== "STOPPED" && "Offsets can only be changed while the connector is stopped."}
        </span>
        <button className="btn danger end" disabled={!!why || !list.length} title={why} onClick={() => setReset(true)}>
          Reset all
        </button>
      </div>
      <ErrorNote error={q.error} retry={q.refetch} />
      {!q.data && !q.error && <Loading of="the worker" />}
      {list.length > 0 && (
        <table className={`t ${st.kv}`}>
          <thead>
            <tr>
              <th>{d.kind === "sink" ? "topic and partition" : "source"}</th>
              <th>{d.kind === "sink" ? "read up to offset" : "offset"}</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {list.map((o) => {
              const p = place(o);
              return (
                <tr key={JSON.stringify(o.partition)}>
                  <td>{p.at}</td>
                  <td>{p.offset}</td>
                  <td className="r">
                    <button className="btn sm" disabled={!!why} title={why} onClick={() => setEdit(o)}>
                      Change
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
      {q.data && !list.length && <div className="box empty">No offsets saved yet.</div>}
      {edit && <EditOffset url={url} o={edit} onClose={() => setEdit(null)} onDone={done} />}
      {reset && <ResetOffsets url={url} d={d} onClose={() => setReset(false)} onDone={done} />}
    </>
  );
}

function EditOffset({ url, o, onClose, onDone }: { url: string; o: Offset; onClose: () => void; onDone: () => void }) {
  const [text, setText] = useState(JSON.stringify(o.offset, null, 2));
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const save = async () => {
    setErr(null);
    let offset: unknown;
    try {
      offset = JSON.parse(text);
    } catch (e) {
      return setErr(`This is not valid JSON: ${(e as Error).message}`);
    }
    setBusy(true);
    try {
      await api(`${url}/offsets`, "PATCH", { offsets: [{ partition: o.partition, offset }] });
      onDone();
    } catch (x) {
      setErr(x);
      setBusy(false);
    }
  };
  return (
    <Modal title="Change offset" onClose={onClose} wide>
      <div className="form">
        <div>
          <div className="lbl">for</div>
          <pre className="pre">
            <JsonText text={JSON.stringify(o.partition)} />
          </pre>
        </div>
        <label>
          Offset (JSON, or null to start this one again)
          <textarea autoFocus spellCheck={false} value={text} onChange={(e) => setText(e.target.value)} />
        </label>
        <p className="small dim">Moving back copies records again. Moving forward skips the records in between for good.</p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn go" disabled={busy} aria-busy={!!busy} onClick={save}>
            Change offset
          </button>
        </div>
      </div>
    </Modal>
  );
}

function ResetOffsets({ url, d, onClose, onDone }: { url: string; d: Detail; onClose: () => void; onDone: () => void }) {
  return (
    <Typed
      title={`Reset offsets of ${d.name}`}
      name={d.name}
      button="Reset offsets"
      onClose={onClose}
      run={async () => {
        await api(`${url}/offsets`, "DELETE");
        onDone();
      }}
    >
      {d.kind === "sink"
        ? "When it resumes, it reads its topics from the start again and writes every record once more."
        : "When it resumes, it reads the source from the start again and writes every record to its topics once more."}
    </Typed>
  );
}

function Delete({ name, url, onClose, onDone }: { name: string; url: string; onClose: () => void; onDone: () => Promise<void> }) {
  return (
    <Typed
      title={`Delete ${name}`}
      name={name}
      button="Delete connector"
      onClose={onClose}
      run={async () => {
        await api(url, "DELETE");
        announce("Connector deleted", name);
        await onDone();
      }}
    >
      It stops copying data and its config is gone, with the passwords in it. Topics and the data already copied stay. Its offsets stay too: a new connector with the same name carries on from
      them.
    </Typed>
  );
}

/** A change that cannot be undone: type the name first. */
function Typed({ title, name, button, children, onClose, run }: { title: string; name: string; button: string; children: React.ReactNode; onClose: () => void; run: () => Promise<void> }) {
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  return (
    <Modal title={title} onClose={onClose}>
      <form
        className="form"
        onSubmit={async (e) => {
          e.preventDefault();
          setBusy(true);
          setErr(null);
          try {
            await run();
          } catch (x) {
            setErr(x);
            setBusy(false);
          }
        }}
      >
        <p>{children}</p>
        <label>
          <span className={st.wrap}>Type {name} to confirm</span>
          <input autoFocus autoComplete="off" value={typed} onChange={(e) => setTyped(e.target.value)} />
        </label>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn danger" disabled={busy || typed !== name} aria-busy={!!busy}>
            {button}
          </button>
        </div>
      </form>
    </Modal>
  );
}

const WAYS = [
  ["source", "Bring data into Kafka", "into Kafka"],
  ["sink", "Send data out of Kafka", "out of Kafka"],
] as const;

/** Pick a plugin, then fill in its form. The picked class is in the URL. */
export function ConnectorNew() {
  const c = useCluster();
  const nav = useNavigate();
  const qc = useQueryClient();
  const { connect } = useParams({ strict: false }) as { connect: string };
  const { class: cls } = useSearch({ strict: false }) as { class?: string };
  const [text, setText] = useState("");
  const [way, setWay] = useState("");
  const q = useQuery({
    queryKey: [c.id, "connect-plugins", connect],
    enabled: c.connect,
    queryFn: () => api<{ name: string; writes: boolean; plugins: { class: string; type: string; version?: string }[] }>(at(c.id, connect, "plugins")),
  });
  const others = useQuery({ queryKey: [c.id, "connect"], enabled: c.connect, queryFn: () => api<{ connect: ConnectCluster[] }>(`/clusters/${enc(c.id)}/connect`) });
  const open = (others.data?.connect ?? []).filter((k) => k.writes);
  const rows = useMemo(
    () => (q.data?.plugins ?? [])
        .map((p) => ({ ...p, name: plainType(p.class), ...about(p.class, p.type) }))
        .filter((p) => `${p.name} ${p.class} ${p.text}`.toLowerCase().includes(text.toLowerCase()) && (!way || p.type === way))
        .sort((a, b) => Number(b.type === "source") - Number(a.type === "source") || a.name.localeCompare(b.name)),
    [q.data, text, way],
  );
  const pick = (k: string) => nav({ to: ".", search: { class: k } as never });
  const [sel] = useRowKeys(cls ? 0 : rows.length, (i) => rows[i] && pick(rows[i].class));
  const kind = q.data?.plugins.find((p) => p.class === cls)?.type;
  const parts: (string | [string, string])[] = [["connectors", `/c/${enc(c.id)}/connectors`], cls ? `New ${plainType(cls)}${kind ? ` ${kind}` : ""}` : "New connector"];
  const off = q.data ? locked(c, q.data) : "";
  if (!c.connect || q.error || !q.data || off)
    return (
      <>
        <PathBar parts={parts} />
        {c.connect ? (
          <div className="page">
            <ErrorNote error={q.error} retry={q.refetch} />
            {!q.data && !q.error && <Loading of="the worker" />}
            {off && <div className="note">{off}.</div>}
          </div>
        ) : (
          <NoConnect />
        )}
      </>
    );
  if (cls)
    return (
      <>
        <PathBar parts={parts} meta={`${kind ? `${about(cls, kind).text}. ` : ""}Runs on ${q.data.name}`} />
        <div className="page">
          <ConnectorForm
            key={cls}
            c={c}
            connect={connect}
            start={{ "connector.class": cls }}
            hidden={[]}
            onDone={(name) => {
              if (!name) return nav({ to: ".", search: {} as never });
              qc.invalidateQueries({ queryKey: [c.id, "connect"] });
              return nav({ to: "/c/$cluster/connectors/$connect/$connector", params: { cluster: c.id, connect, connector: name } });
            }}
          />
        </div>
      </>
    );
  return (
    <>
      <PathBar parts={parts} meta="Pick what to connect to. These are the plugins installed on the workers." />
      <div className="page">
        <div className="tools">
          <label className="field" style={{ width: 320 }}>
            <Icon name="search" />
            <input data-filter autoFocus value={text} onChange={(e) => setText(e.target.value)} placeholder="Find a system, such as Postgres" aria-label="Filter connector types" />
          </label>
          {WAYS.map(([k, , chip]) => (
            <button key={k} className={`chip ${way === k ? "on" : ""}`} aria-pressed={way === k} onClick={() => setWay(way === k ? "" : k)}>
              {chip}
            </button>
          ))}
          {open.length > 1 && (
            <label className="field end">
              Connect cluster
              <select value={connect} onChange={(e) => nav({ to: "/c/$cluster/connectors/$connect", params: { cluster: c.id, connect: e.target.value } })}>
                {open.map((k) => (
                  <option key={k.id} value={k.id}>
                    {k.name}
                  </option>
                ))}
              </select>
            </label>
          )}
        </div>
        {WAYS.map(([k, title]) => {
          const some = rows.filter((p) => p.type === k);
          return (
            some.length > 0 && (
              <section key={k} className={st.kinds}>
                <h2>
                  {title} <span className="dim">{k}</span>
                </h2>
                <div>
                  {some.map((p) => (
                    <Link key={`${p.class} ${p.version}`} to="." search={{ class: p.class } as never} className={`box name ${rows[sel] === p ? st.sel : ""}`}>
                      <Tile icon={p.icon} />
                      <div>
                        <b>{p.name}</b> <span className="dim small">{p.version}</span>
                        <p>{p.text}</p>
                        <small className="mono" title={p.class}>
                          {p.class}
                        </small>
                      </div>
                    </Link>
                  ))}
                </div>
              </section>
            )
          );
        })}
        {!rows.length && <div className="box empty">{q.data.plugins.length ? "No plugin matches." : "This worker has no connector plugins installed."}</div>}
      </div>
    </>
  );
}
