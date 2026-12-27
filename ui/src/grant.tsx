// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Give access: pick who, what and on which topics and groups; see the exact rules; make them all.

import { useMemo, useState } from "react";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { api, enc } from "./api";
import { whyNot, PathBar, useCluster, useOverview, useTopics } from "./shell";
import { useBrokers, useGroups } from "./overview";
import { Icon } from "./icons";
import { ErrorNote } from "./ui";
import { plural } from "./format";
import { aclKey, applies, build, CHOICES, EVERYONE, explain, OPS, OPS_OF, place, readsWithoutGroup, shortName, toPrincipal, type Acl, type Choice } from "./access";
import { Enforcement, FirstRule, ruleText, Says, SelfWarning, Step, useAcls, useReload, useUsers, Warn, type Report } from "./security";
import st from "./security.module.css";

type Row = { how: string; name: string };
const filled = (rows: Row[]) => rows.filter((r) => r.how === "all" || r.name.trim()).map((r) => place(r.how, r.name));

export function GiveAccess() {
  const c = useCluster();
  const nav = useNavigate();
  const reload = useReload();
  const { user = "" } = useSearch({ strict: false }) as { user?: string };
  const acls = useAcls(c.id);
  const users = useUsers(c.id);
  const topics = useTopics(c.id).data?.topics;
  const groups = useGroups(c.id).data?.groups;
  const kind = useOverview(c.id).data?.kind;
  const apis = useBrokers(c.id).data?.apis;
  const [who, setWho] = useState(user.replace(/^User:(?!\*$)/, ""));
  const [choice, setChoice] = useState<Choice>("read");
  const [t, setT] = useState<Row[]>([{ how: "named", name: "" }]);
  const [g, setG] = useState<Row[]>([{ how: "named", name: "" }]);
  const [x, setX] = useState<Row[]>([{ how: "named", name: "" }]);
  const [topicOps, setTopicOps] = useState<number[]>([3]);
  const [groupOps, setGroupOps] = useState<number[]>([3]);
  const [host, setHost] = useState("*");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [report, setReport] = useState<{ rules: Acl[]; r: Report } | null>(null);

  const principal = who.trim() ? toPrincipal(who) : "";
  // Kafka 2.8 brought both DescribeCluster and idempotent writes without a cluster rule.
  const oldBroker = kind === "kafka" && !!apis?.length && !apis.includes("DescribeCluster");
  const rules = useMemo(
    () => (principal ? build({ principal, choice, topics: filled(t), groups: filled(g), txns: filled(x), host: host.trim() || "*", topicOps, groupOps, oldBroker }) : []),
    [principal, choice, t, g, x, host, topicOps, groupOps, oldBroker],
  );
  const there = useMemo(() => new Set(acls.data?.acls.map(aclKey)), [acls.data]);
  const add = rules.filter((r) => !there.has(aclKey(r)));
  const after = [...(acls.data?.acls ?? []), ...add];
  // Only what these rules lead to: the user's sentences for the same resource types, once made.
  const types = new Set(rules.map((r) => r.resource_type));
  const says = rules.length ? explain(after, principal).filter((s) => types.has(s.type)) : [];
  const known = !principal.startsWith("User:") || principal === EVERYONE || !users.data || !!users.data.user_error || users.data.users.some((u) => `User:${u.name}` === principal);
  const usesGroups = choice !== "write", usesTxns = choice !== "read" && choice !== "custom";

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setErr(null);
    setReport(null);
    try {
      const r = await api<Report>(`/clusters/${enc(c.id)}/acls`, "POST", { rules: add });
      if (r.done === add.length) nav({ to: "/c/$cluster/security/principals/$principal", params: { cluster: c.id, principal } });
      else setReport({ rules: add, r });
    } catch (e) {
      setErr(e);
    } finally {
      setBusy(false);
      reload("acls");
    }
  };

  return (
    <>
      <PathBar parts={[["security", `/c/${enc(c.id)}/security`], "Give access"]} meta="Say who may do what. You see the exact rules before anything is created." />
      <div className="page">
        <Enforcement />
        <ErrorNote error={acls.error} retry={acls.refetch} />
        {!c.manages && <div className="note">{whyNot(c)}, so nothing can be created here.</div>}
        <form className={st.grant} onSubmit={submit}>
          <div className={st.stack}>
            <Step n={1} title="Who">
              <div className={st.help}>
                <label>
                  User
                  <input value={who} onChange={(e) => setWho(e.target.value)} list="principals" required placeholder="alice" autoFocus={!user} autoComplete="off" spellCheck={false} aria-describedby="who-help" />
                </label>
                <span className="dim small" id="who-help">
                  {known ? `A user name, a certificate name such as CN=alice,O=Acme, or ${EVERYONE} for everyone.` : `No SCRAM user is called ${shortName(principal)}. The rules are still made, and wait for that name to log in.`}
                </span>
                <datalist id="principals">
                  {[...new Set([...(users.data?.users.map((u) => u.name) ?? []), ...(acls.data?.acls.map((a) => a.principal.replace(/^User:(?!\*$)/, "")) ?? [])])].slice(0, 500).map((n) => (
                    <option key={n} value={n} />
                  ))}
                </datalist>
              </div>
            </Step>
            <Step n={2} title="What they may do">
              <div className={st.cards} role="radiogroup" aria-label="Access">
                {Object.entries(CHOICES).map(([k, [label, text]]) => (
                  <label key={k} className="pick">
                    <input type="radio" name="choice" checked={choice === k} onChange={() => setChoice(k as Choice)} />
                    <span>
                      <b>{label}</b>
                      {text}
                    </span>
                  </label>
                ))}
              </div>
              {choice === "custom" && <OpPicker label="On topics" ops={OPS_OF[2]} value={topicOps} set={setTopicOps} />}
              {choice === "custom" && <OpPicker label="On consumer groups" ops={OPS_OF[3]} value={groupOps} set={setGroupOps} />}
            </Step>
            <Step n={3} title="On what">
              <Places label="Topics" one="topic" rows={t} set={setT} names={topics?.map((n) => n.name)} />
              {usesGroups && <Places label="Consumer groups" one="group" rows={g} set={setG} names={groups?.map((n) => n.group)} />}
              {usesTxns && <Places label="Transactional ids (only if the app uses transactions)" one="transactional id" rows={x} set={setX} />}
            </Step>
            <Step n={4} title="From where">
              <div className={st.help}>
                <label>
                  From address
                  <input value={host} onChange={(e) => setHost(e.target.value)} aria-describedby="host-help" />
                </label>
                <span className="dim small" id="host-help">
                  * for anywhere, or one IP address. Ranges such as 10.0.0.0/8 need VayuMQ or Kafka 4.4; other brokers take the rule but never match it.
                </span>
              </div>
            </Step>
          </div>

          <section className={`box ${st.side}`} aria-label="Preview">
            <div className="h">
              <h2>Preview</h2>
              <span className="dim">{rules.length ? plural(add.length, "new rule") : ""}</span>
            </div>
            <div className={st.preview} tabIndex={0} role="group" aria-label="What will be created">
              {!rules.length && <p className="dim">Pick a user and name at least one topic or group.</p>}
              {says.length > 0 && (
                <div>
                  <h3>What {shortName(principal)} can then do there</h3>
                  <Says lines={says.flatMap((s) => s.lines)} />
                </div>
              )}
              {rules.length > 0 && (
                <div>
                  <h3>Rules that will be created</h3>
                  <ul className={st.exact}>
                    {rules.map((r) => (
                      <li key={aclKey(r)}>
                        <span className={there.has(aclKey(r)) ? "dim" : ""}>{ruleText(r)}</span> {there.has(aclKey(r)) && <span className="pill">already there</span>}
                      </li>
                    ))}
                  </ul>
                </div>
              )}
              {oldBroker && rules.some((r) => r.operation === 12) && <p className="dim">This broker is older than Kafka 2.8, where producers also need idempotent write on the cluster.</p>}
              {rules.length > 0 && readsWithoutGroup(after, principal) && <Warn>Without a consumer group, ordinary consumers cannot read. Name the group the app uses.</Warn>}
              {acls.data?.acls.some((a) => a.permission === 2 && applies(a, principal)) && says.some((s) => s.lines.some((l) => l.kind === "warn")) && (
                <Warn>A deny rule that already exists blocks part of this. Delete it on the user's page if that is not what you want.</Warn>
              )}
              {add.length > 0 && <FirstRule rules={add} />}
              <SelfWarning add={add} />
            </div>
            <div className={st.make}>
              {report && (
                <div className={`note bad ${st.report}`} role="alert">
                  {plural(report.r.done, "rule")} of {report.rules.length} {report.r.done === 1 ? "was" : "were"} created. Not created:
                  <ul>
                    {report.rules.map((r, i) =>
                      report.r.results[i].error ? (
                        <li key={i}>
                          <b>{ruleText(r)}</b>: {report.r.results[i].error}
                        </li>
                      ) : null,
                    )}
                  </ul>
                </div>
              )}
              <ErrorNote error={err} />
              <button className="btn go" disabled={!c.manages || busy || !add.length} aria-busy={!!busy} title={c.manages ? "" : whyNot(c)}>
                {rules.length && !add.length ? "All of this is already there" : add.length ? `Create ${plural(add.length, "rule")}` : "Create rules"}
              </button>
            </div>
          </section>
        </form>
      </div>
    </>
  );
}

function Places({ label, one, rows, set, names }: { label: string; one: string; rows: Row[]; set: (r: Row[]) => void; names?: string[] }) {
  const id = `names-${one.replace(/ /g, "-")}`;
  const change = (i: number, x: Partial<Row>) => set(rows.map((r, j) => (j === i ? { ...r, ...x } : r)));
  return (
    <fieldset>
      <legend>{label}</legend>
      {rows.map((r, i) => (
        <div key={i} className={st.place}>
          <select value={r.how} onChange={(e) => change(i, { how: e.target.value })} aria-label={`Which ${one}s, line ${i + 1}`}>
            <option value="named">Named</option>
            <option value="prefix">Starting with</option>
            <option value="all">All</option>
          </select>
          {r.how !== "all" && <input value={r.name} onChange={(e) => change(i, { name: e.target.value })} list={r.how === "named" ? id : undefined} aria-label={`${one} name, line ${i + 1}`} autoComplete="off" spellCheck={false} />}
          {rows.length > 1 && (
            <button type="button" className="btn icon" onClick={() => set(rows.filter((_, j) => j !== i))} aria-label={`Remove line ${i + 1}`} title="Remove this line">
              <Icon name="close" />
            </button>
          )}
        </div>
      ))}
      <div>
        <button type="button" className="btn sm" onClick={() => set([...rows, { how: "named", name: "" }])}>
          <Icon name="plus" />
          Add another {one}
        </button>
      </div>
      <datalist id={id}>
        {names?.slice(0, 500).map((n) => (
          <option key={n} value={n} />
        ))}
      </datalist>
    </fieldset>
  );
}

function OpPicker({ label, ops, value, set }: { label: string; ops: number[]; value: number[]; set: (v: number[]) => void }) {
  return (
    <fieldset>
      <legend>{label}</legend>
      <div className={st.ops}>
        {ops.map((o) => (
          <label key={o} className="check">
            <input type="checkbox" checked={value.includes(o)} onChange={() => set(value.includes(o) ? value.filter((v) => v !== o) : [...value, o].sort((a, b) => a - b))} />
            {OPS[o]}
          </label>
        ))}
      </div>
    </fieldset>
  );
}
