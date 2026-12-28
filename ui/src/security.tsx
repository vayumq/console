// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Security: users with what rules they have, all ACLs, client quotas. The tab and the filters are
// in the URL. Also the pieces the principal and give-access pages share (rule table, dialogs).

import { usePage } from "./pages";
import { announce } from "./notch";
import { useCallback, useMemo, useState, type ReactNode } from "react";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc } from "./api";
import { whyNot, PathBar, useCluster, useOverview, useRowKeys } from "./shell";
import { Icon, type IconName } from "./icons";
import { ErrorNote, Modal, Tile, useSort, Empty, Loading } from "./ui";
import { int, plural } from "./format";
import { aclKey, applies, EVERYONE, explain, firstOn, forEveryone, losses, lossText, locksOut, noun, OPS, OPS_OF, PAT, PERM, RES, shortName, type Acl, type Line, type Text } from "./access";
import { Quotas } from "./quotas";
import type { SecuritySearch } from "./main";
import st from "./security.module.css";

export type User = { name: string; mechanisms: { mechanism: string; iterations: number }[] };
export type Acls = { authorizer: boolean; acl_error: string | null; acl_total: number; acls: Acl[]; me: string | null };

export const useAcls = (c: string) => useQuery({ queryKey: [c, "acls"], queryFn: () => api<Acls>(`/clusters/${enc(c)}/acls`) });
export const useUsers = (c: string) => useQuery({ queryKey: [c, "users"], queryFn: () => api<{ users: User[]; user_error: string | null }>(`/clusters/${enc(c)}/users`) });

/** Reload a list after a change, and again a little later: on Redpanda the broker that answers may
 * hear of the change after the one that made it. */
export function useReload() {
  const qc = useQueryClient();
  const c = useCluster();
  return (what: "users" | "acls" | "quotas") => {
    const load = () => qc.invalidateQueries({ queryKey: [c.id, what], exact: true });
    for (const ms of [500, 2000]) setTimeout(load, ms);
    return load();
  };
}

const TABS = ["users", "acls", "quotas"] as const;
/** More rows than this and the browser crawls; the filter finds the rest. */

function useSecuritySearch() {
  const c = useCluster();
  const nav = useNavigate();
  const s = useSearch({ strict: false }) as SecuritySearch;
  // Typing replaces the entry, so that back leaves the filter and not one letter of it.
  const set = (x: SecuritySearch, replace = false) => nav({ to: "/c/$cluster/security", params: { cluster: c.id }, search: { ...s, page: undefined, ...x }, replace });
  return [s, set] as const;
}

export function Security() {
  const c = useCluster();
  const [s, set] = useSecuritySearch();
  const tab = TABS.find((t) => t === s.tab) ?? "users";
  const [dialog, setDialog] = useState<"user" | "acl" | "quota" | null>(null);
  const off = useAcls(c.id).data?.authorizer === false;
  const button = (label: string, d: typeof dialog, main = false) => (
    <button className={`btn ${main ? "go" : ""}`} disabled={!c.manages || (d === "acl" && off)} title={!c.manages ? whyNot(c) : d === "acl" && off ? NO_RULES : ""} onClick={() => setDialog(d)}>
      <Icon name="plus" />
      {label}
    </button>
  );
  return (
    <>
      <PathBar parts={["security"]} meta={`Who may use this cluster, and what they may do.${c.user ? ` You are signed in as ${c.user}.` : ""}`}>
        {tab === "users" && button("New user", "user")}
        {tab === "acls" && button("New ACL", "acl")}
        {tab === "quotas" && button("New quota", "quota", true)}
        {tab !== "quotas" && <GiveAccessButton />}
      </PathBar>
      <div className="page">
        <div className="tabs" role="tablist">
          {TABS.map((x) => (
            <button key={x} role="tab" aria-selected={x === tab} onClick={() => set({ tab: x === "users" ? undefined : x, q: undefined, type: undefined, perm: undefined })}>
              {x === "acls" ? "Access rules (ACLs)" : x}
            </button>
          ))}
        </div>
        {tab === "users" ? <Users /> : tab === "acls" ? <AclList /> : <Quotas creating={dialog === "quota"} onClose={() => setDialog(null)} />}
      </div>
      {dialog === "user" && <UserForm onClose={() => setDialog(null)} />}
      {dialog === "acl" && <AclForm onClose={() => setDialog(null)} />}
    </>
  );
}

/** Without an authorizer the broker refuses every rule, so nothing here offers to make one. */
const NO_RULES = "This cluster does not use access rules";

export function GiveAccessButton({ user }: { user?: string }) {
  const c = useCluster();
  const nav = useNavigate();
  const off = useAcls(c.id).data?.authorizer === false;
  return (
    <button className="btn go" disabled={!c.manages || off} title={!c.manages ? whyNot(c) : off ? NO_RULES : ""} onClick={() => nav({ to: "/c/$cluster/security/give-access", params: { cluster: c.id }, search: { user } })}>
      <Icon name="security" />
      Give access
    </button>
  );
}

/** One numbered step of a guided form. */
export const Step = ({ n, title, children }: { n: number; title: string; children: ReactNode }) => (
  <section className="box">
    <div className="h">
      <h2 className={st.step}>
        <span>{n}</span>
        {title}
      </h2>
    </div>
    <div className="form">{children}</div>
  </section>
);

/** A warning, with its sign. */
export const Warn = ({ children }: { children: ReactNode }) => (
  <div className={`note warn ${st.warnbox}`} role="status">
    <Icon name="warn" />
    <div>{children}</div>
  </div>
);

/** What someone can and cannot do, one sentence a line: told apart by sign, first word and colour. */
export const Says = ({ lines }: { lines: Line[] }) => (
  <ul className={st.says}>
    {lines.map((l, i) => (
      <li key={i} className={st[l.kind]}>
        <Icon name={l.kind === "can" ? "ok" : l.kind === "cannot" ? "close" : "warn"} />
        <span>
          <Words text={l.text} />
        </span>
      </li>
    ))}
  </ul>
);

// ---------------------------------------------------------------------------
// What the console can and cannot know about enforcement

/** Says so when the rules are not, or perhaps not, enforced. */
export function Enforcement() {
  const c = useCluster();
  const q = useAcls(c.id);
  const kind = useOverview(c.id).data?.kind;
  if (!q.data) return null;
  if (q.data.acl_error) return <div className="note bad">The access rules cannot be read: {q.data.acl_error}</div>;
  if (!q.data.authorizer) return <div className="note">This cluster has no authorizer, so ACLs are not enforced and everyone may do everything{kind === "vayumq" ? " (turn it on with vayu start --authorizer)" : ""}.</div>;
  if (kind === "redpanda") return <div className="note">These rules count only when authorization is switched on in Redpanda. The console cannot see whether it is.</div>;
  return null;
}

export const Words = ({ text }: { text: Text }) => (
  <>
    {text.map((t, i) => (typeof t === "string" ? t : <b key={i}>{t[0]}</b>))}
  </>
);

/** Warns when a change takes something from the user this console is signed in as. */
export function SelfWarning({ add = [], remove = [] }: { add?: Acl[]; remove?: Acl[] }) {
  const q = useAcls(useCluster().id);
  const me = q.data?.me;
  if (!me || !q.data?.authorizer) return null;
  const gone = new Set(remove.map(aclKey));
  const lost = losses(q.data.acls, [...q.data.acls.filter((a) => !gone.has(aclKey(a))), ...add], me);
  if (!lost.length && !add.some((a) => a.permission === 2 && applies(a, me))) return null;
  return (
    <Warn>
      You are signed in to the cluster as <b>{shortName(me)}</b>, and this change is about you too.{" "}
      {lost.length > 0 && "You will no longer be able to:"}
      {lost.length > 0 && (
        <ul>
          {lost.slice(0, 6).map((l, i) => (
            <li key={i}>
              <Words text={lossText(l)} />
            </li>
          ))}
          {lost.length > 6 && <li>and {lost.length - 6} more</li>}
        </ul>
      )}
      {locksOut(lost) && <p>You could not undo this from the console.</p>}
      <p>Super users set on the broker are not held by any rule; the console cannot see who they are.</p>
    </Warn>
  );
}

/** Where a broker allows everyone while no rule exists, the first rule on a resource closes it. */
export function FirstRule({ rules }: { rules: Acl[] }) {
  const c = useCluster();
  const q = useAcls(c.id);
  const kind = useOverview(c.id).data?.kind;
  // Redpanda has no such setting.
  if (!q.data?.authorizer || kind === "redpanda") return null;
  const first = firstOn(q.data.acls, rules);
  if (!first.length) return null;
  return (
    <Warn>
      {q.data.acls.length ? "No rule touches " : "This is the first rule on this cluster. No rule touches "}
      {first.map((a, i) => (
        <span key={i}>
          {i > 0 && ", "}
          <Words text={noun(a.resource_type, a)} />
        </span>
      ))}{" "}
      yet. If the broker runs with <b className="mono">allow.everyone.if.no.acl.found</b>, everyone without a rule loses access there once this one exists. The console cannot see that setting; without it, nothing changes for others.
    </Warn>
  );
}

// ---------------------------------------------------------------------------
// Users

function Users() {
  const c = useCluster();
  const nav = useNavigate();
  const [{ q: text = "" }, set] = useSecuritySearch();
  const q = useUsers(c.id);
  const rules = useAcls(c.id);
  const [edit, setEdit] = useState<User | null>(null);
  const [del, setDel] = useState<string | null>(null);
  const known = rules.data?.authorizer ?? false;
  const rows = useMemo(() => {
    const acls = rules.data?.acls ?? [];
    const users = new Map((q.data?.users ?? []).map((u) => [`User:${u.name}`, u]));
    const all = new Set([...users.keys(), ...acls.map((a) => a.principal)]);
    // One pass over the rules, not one per user.
    const count = new Map<string, [number, number]>();
    for (const a of acls) {
      const n = count.get(a.principal) ?? [0, 0];
      n[a.permission === 2 ? 1 : 0]++;
      count.set(a.principal, n);
    }
    const shared = acls.filter((a) => a.principal === EVERYONE);
    return [...all]
      .map((principal) => {
        const user = users.get(principal);
        const [allow, deny] = count.get(principal) ?? [0, 0];
        const every = shared.filter((a) => forEveryone(a, principal));
        const denied = every.filter((a) => a.permission === 2).length;
        return { principal, name: shortName(principal), user, login: user?.mechanisms.map((m) => m.mechanism).join(", ") ?? "", allow: allow + every.length - denied, deny: deny + denied, every: every.length };
      })
      .filter((r) => r.principal.toLowerCase().includes(text.toLowerCase()) || r.name.toLowerCase().includes(text.toLowerCase()));
  }, [q.data, rules.data, text]);
  const { sorted, th, key, down } = useSort(rows, "name");
  const { shown, pager, page } = usePage(sorted, `${text} ${key} ${down}`);
  const said = useMemo(() => summaries(rules.data?.acls ?? []), [rules.data]);
  const open = useCallback((i: number) => shown[i] && nav({ to: "/c/$cluster/security/principals/$principal", params: { cluster: c.id, principal: shown[i].principal } }), [shown, nav, c.id]);
  const [sel, setSel] = useRowKeys(shown.length, open, page);
  if (q.error) return <ErrorNote error={q.error} retry={q.refetch} />;
  const everyone = rules.data?.acls.filter((a) => a.principal === EVERYONE).length ?? 0;
  const off = { disabled: !c.manages, title: c.manages ? "" : whyNot(c) };
  return (
    <>
      <Enforcement />
      <ErrorNote error={rules.error} retry={rules.refetch} />
      {q.data?.user_error && <div className="note bad">The SCRAM users cannot be listed, so this shows only names that have rules: {q.data.user_error}</div>}
      <div className="tools">
        <label className="field" style={{ width: 320 }}>
          <Icon name="search" />
          <input data-filter value={text} onChange={(e) => (set({ q: e.target.value || undefined }, true), setSel(-1))} placeholder="Find a user" aria-label="Filter users" />
        </label>
        {everyone > 0 && (
          <span className="dim end">
            {plural(everyone, "rule")} for everyone ({EVERYONE}) {everyone === 1 ? "is" : "are"} counted for each user.
          </span>
        )}
      </div>
      {!q.data && <Loading />}
      {shown.length > 0 && (
        <div className="box scroll">
          <table className="t">
            <thead>
              <tr>
                {th("name", "user")}
                {th("login", "login")}
                {th("allow", "allow rules", true)}
                {th("deny", "deny rules", true)}
                {everyone > 0 && th("every", "for everyone", true)}
                <th><span className="sr">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {shown.map((u, i) => (
                <tr key={u.principal} className={`click ${i === sel ? "sel" : ""}`} onClick={() => open(i)}>
                  <td className={st.long}>
                    <div className="name">
                      <Tile icon={u.principal.startsWith("User:") && u.principal !== EVERYONE ? "user" : "group"} />
                      <div>
                        <Link to="/c/$cluster/security/principals/$principal" params={{ cluster: c.id, principal: u.principal }} title={u.principal} onClick={(e) => e.stopPropagation()}>
                          {u.name}
                        </Link>
                        <small>
                          {u.principal === rules.data?.me ? (c.role ? "This console’s own account. " : "You. ") : ""}
                          {known ? said(u.principal) : ""}
                        </small>
                      </div>
                    </div>
                  </td>
                  <td className={u.user ? "" : "dim"}>{u.user ? u.login : u.principal === EVERYONE ? "every user" : q.data?.user_error || !q.data ? "–" : "no SCRAM user"}</td>
                  <td className="n">{known ? int(u.allow) : "–"}</td>
                  <td className="n">{!known ? "–" : u.deny ? <span className="pill bad">{int(u.deny)}</span> : 0}</td>
                  {everyone > 0 && <td className="n dim">{int(u.every)}</td>}
                  <td className={`r ${st.acts}`} onClick={(e) => e.stopPropagation()}>
                    {u.user && (
                      <>
                        <button className="btn sm" {...off} onClick={() => setEdit(u.user!)}>
                          Change password
                        </button>
                        <button className="btn sm icon danger" {...off} title={off.title || `Delete ${u.name}`} aria-label={`Delete ${u.name}`} onClick={() => setDel(u.user!.name)}>
                          <Icon name="trash" />
                        </button>
                      </>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {pager}
        </div>
      )}
      {q.data && rules.data && !sorted.length && (text ? <div className="box empty">No user matches.</div> : <Empty pic="lock" title={known ? "No users and no access rules yet" : "No users yet"}><p>{known ? "Make a user first, then give them access." : "Make a user for each app that logs in."}</p></Empty>)}
      {edit && <UserForm user={edit} onClose={() => setEdit(null)} />}
      {del && <DeleteUser name={del} onClose={() => setDel(null)} />}
    </>
  );
}

/** The first thing to say about each user, for the list. */
function summaries(acls: Acl[]): (principal: string) => string {
  const own = new Map<string, Acl[]>();
  for (const a of acls) own.set(a.principal, [...(own.get(a.principal) ?? []), a]);
  const done = new Map<string, string>();
  const say = (principal: string) => {
    const rules = [...(own.get(principal) ?? []), ...(own.get(EVERYONE) ?? []).filter((a) => forEveryone(a, principal))];
    if (!rules.length) return "No rules";
    // ponytail: comparing every rule with every other is too slow for a list; the user's own page does it.
    if (rules.length > 40) return "Open to see what they can do";
    const lines = explain(rules, principal).flatMap((g) => g.lines);
    return lines[0].text.flat().join("") + (lines.length > 1 ? ` (and ${lines.length - 1} more)` : "");
  };
  return (p) => done.get(p) ?? (done.set(p, say(p)), done.get(p)!);
}

export function UserForm({ user, onClose }: { user?: User; onClose: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const me = useAcls(c.id).data?.me;
  const [mech, setMech] = useState(user?.mechanisms[0]?.mechanism ?? "SCRAM-SHA-512");
  const others = user?.mechanisms.filter((m) => m.mechanism !== mech).map((m) => m.mechanism) ?? [];
  const [err, setErr] = useState<unknown>(null);
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    if (f.password !== f.again) return setErr(new Error("The two passwords differ."));
    try {
      await api(`/clusters/${enc(c.id)}/users`, "POST", { name: user?.name ?? f.name, mechanism: f.mechanism, password: f.password });
      announce(user ? "Password set" : "User created", user?.name ?? f.name);
      await reload("users");
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={user ? `Change password of ${user.name}` : "New user"} onClose={onClose}>
      <form className="form" onSubmit={submit}>
        <div className="two">
          <label>
            Name
            <input name="name" defaultValue={user?.name} disabled={!!user} required autoFocus={!user} autoComplete="off" />
          </label>
          <label>
            Mechanism
            <select name="mechanism" value={mech} onChange={(e) => setMech(e.target.value)}>
              <option>SCRAM-SHA-512</option>
              <option>SCRAM-SHA-256</option>
            </select>
          </label>
        </div>
        <div className="two">
          <label>
            Password
            <input name="password" type="password" minLength={8} required autoFocus={!!user} autoComplete="new-password" />
          </label>
          <label>
            Repeat password
            <input name="again" type="password" required autoComplete="new-password" />
          </label>
        </div>
        {others.length > 0 && <Warn>This sets the password for {mech} only. Except on Redpanda, which keeps one per user, the old password for {others.join(" and ")} goes on working until you change it too.</Warn>}
        {user && me === `User:${user.name}` && <Warn>This console is signed in to the cluster with this user. It needs the new password at its next connection.</Warn>}
        <ErrorNote error={err} />
        <div className="row">
          <span className="dim small">Salted here; the password itself is not sent to the broker.</span>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go">{user ? "Save" : "Create user"}</button>
        </div>
      </form>
    </Modal>
  );
}

export function DeleteUser({ name, onClose, onDone }: { name: string; onClose: () => void; onDone?: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const acls = useAcls(c.id).data;
  const rules = acls?.acls.filter((a) => a.principal === `User:${name}`) ?? [];
  const [also, setAlso] = useState(true);
  const [gone, setGone] = useState(false);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    setBusy(true);
    setErr(null);
    let deleted = gone;
    try {
      // The user first: without a deny rule a connection that is still open could do more.
      if (!deleted) await api(`/clusters/${enc(c.id)}/users/${enc(name)}`, "DELETE");
      setGone((deleted = true));
      if (also && rules.length) await deleteRules(c.id, rules);
      onClose();
      onDone?.();
    } catch (x) {
      setErr(deleted ? new Error(`The user is deleted, but not all of their rules: ${(x as Error).message}`) : x);
    } finally {
      setBusy(false);
      reload("users");
      reload("acls");
    }
  };
  return (
    <Modal title={`Delete ${name}`} onClose={onClose} wide={rules.length > 0}>
      <div className="form">
        <p>
          {name} can no longer log in with SCRAM. Open connections stay until they reconnect.
        </p>
        {acls?.me === `User:${name}` && <Warn>This console is signed in to the cluster with this user and will stop working.</Warn>}
        {acls?.acl_error && <p>The console may not read the access rules. Any for User:{name} stay, and apply again if someone creates a user with this name.</p>}
        {rules.length > 0 && (
          <>
            <label className="check">
              <input type="checkbox" checked={also} onChange={(e) => setAlso(e.target.checked)} />
              Also delete the {plural(rules.length, "access rule")} of this user
            </label>
            <RuleLines rules={rules} />
            {!also && <Warn>The rules stay and apply again to anyone who later gets the name {name}.</Warn>}
          </>
        )}
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            {gone ? "Close" : "Cancel"}
          </button>
          <button className="btn danger" onClick={go} autoFocus disabled={busy} aria-busy={!!busy}>
            {gone ? "Try the rules again" : "Delete user"}
          </button>
        </div>
      </div>
    </Modal>
  );
}

// ---------------------------------------------------------------------------
// Rules

function AclList() {
  const c = useCluster();
  const kind = useOverview(c.id).data?.kind;
  const q = useAcls(c.id);
  const [{ q: text = "", type, perm }, set] = useSecuritySearch();
  const rows = useMemo(() => {
    const tl = text.toLowerCase();
    return (q.data?.acls ?? []).filter(
      (a) => (!type || RES[a.resource_type] === type) && (!perm || PERM[a.permission] === perm) && (a.principal.toLowerCase().includes(tl) || a.name.toLowerCase().includes(tl)),
    );
  }, [q.data, text, type, perm]);
  if (q.error) return <ErrorNote error={q.error} retry={q.refetch} />;
  if (!q.data) return <Loading />;
  if (!q.data.authorizer) return <Empty pic="lock" title="This cluster does not use access rules"><p>Everyone who can reach the brokers may do everything.{kind === "vayumq" && <> To use rules, start the brokers with <code>--authorizer</code>.</>}</p></Empty>;
  const kinds = [...new Set(q.data.acls.map((a) => a.resource_type))].sort().map((k) => RES[k] ?? String(k));
  return (
    <>
      <Enforcement />
      <div className="tools">
        <label className="field" style={{ width: 320 }}>
          <Icon name="search" />
          <input data-filter value={text} onChange={(e) => set({ q: e.target.value || undefined }, true)} placeholder="Find a user or resource" aria-label="Filter ACLs" />
        </label>
        {["allow", "deny"].map((p) => (
          <button key={p} className={`chip ${perm === p ? "on" : ""}`} aria-pressed={perm === p} onClick={() => set({ perm: perm === p ? undefined : p })}>
            {p}
          </button>
        ))}
        {kinds.length > 0 && <span className={st.sep} />}
        {kinds.map((k) => (
          <button key={k} className={`chip ${type === k ? "on" : ""}`} aria-pressed={type === k} onClick={() => set({ type: type === k ? undefined : k })}>
            {k}
          </button>
        ))}
        <span className="dim end">
          {int(rows.length)} of {plural(q.data.acl_total, "rule")}
        </span>
      </div>
      {q.data.acls.length ? <RuleTable rules={rows} empty="No ACL matches." view={`${text} ${type} ${perm}`} /> : <Empty pic="lock" title="No ACLs yet"><p>An ACL says who may read, write or change what. Give access makes the usual ones for you.</p></Empty>}
    </>
  );
}

const RES_ICON: Record<number, IconName> = { 2: "topic", 3: "group", 4: "broker", 5: "move", 6: "licence", 7: "user" };
export const resIcon = (type: number) => RES_ICON[type] ?? "security";
/** "prefixed: every topic starting with it" */
const reach = (a: Acl) => {
  const res = RES[a.resource_type] ?? `resource ${a.resource_type}`;
  if (a.resource_type === 4) return "the cluster itself";
  if (a.pattern === 4) return `prefixed: every ${res} starting with it`;
  return a.name === "*" ? "literal: the name *" : `${PAT[a.pattern] ?? `pattern ${a.pattern}`}: this ${res} only`;
};

/** Rules with a checkbox each: delete one, or several at once. */
export function RuleTable({ rules, empty, view = "", panel = true }: { rules: Acl[]; empty: string; view?: string; panel?: boolean }) {
  const c = useCluster();
  const [picked, setPicked] = useState(new Set<string>());
  const [del, setDel] = useState<Acl[] | null>(null);
  const rows = useMemo(() => rules.map((a) => ({ ...a, key: aclKey(a), perm: PERM[a.permission] ?? String(a.permission), on: `${RES[a.resource_type] ?? a.resource_type} ${a.name}`, op: OPS[a.operation] ?? String(a.operation), a })), [rules]);
  const { sorted, th, key, down } = useSort(rows, "principal");
  const { shown, pager } = usePage(sorted, `${view} ${key} ${down}`);
  // Only what is on screen can be deleted: a row the filter hides is not picked.
  const chosen = shown.filter((r) => picked.has(r.key));
  if (!rows.length) return <div className={panel ? "box empty" : "empty"}>{empty}</div>;
  const toggle = (k: string) => {
    const n = new Set(picked);
    if (!n.delete(k)) n.add(k);
    setPicked(n);
  };
  const off = { disabled: !c.manages, title: c.manages ? "" : whyNot(c) };
  return (
    <>
      <div className={panel ? "box scroll" : "scroll"}>
        <table className={`t ${st.rules}`}>
          <thead>
            <tr>
              <th>
                <input type="checkbox" {...off} aria-label="Select all rules shown" checked={chosen.length === shown.length} onChange={() => setPicked(new Set(chosen.length === shown.length ? [] : shown.map((r) => r.key)))} />
              </th>
              {th("principal", "principal")}
              {th("perm", "permission")}
              {th("op", "operation")}
              {th("on", "on")}
              {th("host", "from address")}
              <th className="r">
                <span className="sr">Actions</span>
                {chosen.length > 0 && (
                  <button className="btn sm danger" onClick={() => setDel(chosen.map((r) => r.a))}>
                    Delete {chosen.length} selected
                  </button>
                )}
              </th>
            </tr>
          </thead>
          <tbody>
            {shown.map((a) => (
              <tr key={a.key} className={picked.has(a.key) ? "sel" : ""}>
                <td>
                  <input type="checkbox" {...off} aria-label={`Select ${ruleText(a.a)}`} checked={picked.has(a.key)} onChange={() => toggle(a.key)} />
                </td>
                <td className={st.long} title={a.principal}>
                  <Link to="/c/$cluster/security/principals/$principal" params={{ cluster: c.id, principal: a.principal }}>
                    {a.principal}
                  </Link>
                </td>
                <td>
                  <span className={`pill ${st.perm} ${a.permission === 2 ? "bad" : a.permission === 3 ? "ok" : ""}`}>
                    <Icon name={a.permission === 2 ? "close" : "ok"} />
                    {a.perm[0].toUpperCase() + a.perm.slice(1)}
                  </span>
                </td>
                <td>
                  <b>{a.op}</b>
                </td>
                <td className={st.long} title={a.name}>
                  <div className="name">
                    <Tile icon={resIcon(a.resource_type)} />
                    <div>
                      <span>{a.name === "*" && a.pattern === 3 ? `Every ${RES[a.resource_type] ?? "resource"}` : a.name}</span>
                      <small>{reach(a.a)}</small>
                    </div>
                  </div>
                </td>
                <td className={a.host === "*" ? "dim" : ""}>{a.host === "*" ? "anywhere (*)" : a.host}</td>
                <td className="r">
                  <button className="btn sm icon danger" {...off} title={off.title || "Delete this rule"} aria-label={`Delete ${ruleText(a.a)}`} onClick={() => setDel([a.a])}>
                    <Icon name="trash" />
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {pager}
      </div>
      {del && <DeleteRules rules={del} onClose={() => (setDel(null), setPicked(new Set()))} />}
    </>
  );
}

/** "User:a allow read on topic orders. (prefix) from 10.0.0.1" */
export const ruleText = (a: Acl) =>
  `${a.principal} ${PERM[a.permission] ?? a.permission} ${OPS[a.operation] ?? a.operation} on ${RES[a.resource_type] ?? a.resource_type} ${a.name}${a.pattern === 4 ? " (prefix)" : ""}${a.host === "*" ? "" : ` from ${a.host}`}`;

export const RuleLines = ({ rules }: { rules: Acl[] }) => (
  <div className={st.scroll} tabIndex={0} role="group" aria-label="Rules">
    <ul>
      {rules.map((a) => (
        <li key={aclKey(a)}>{ruleText(a)}</li>
      ))}
    </ul>
  </div>
);

export type Report = { results: { ok?: boolean; error?: string }[]; done: number };
/** The most rules the server takes in one request (MAX_RULES in kafka/access.rs). */
const BATCH = 500;

/** Throws with the rules that are still there. */
async function deleteRules(cluster: string, rules: Acl[]) {
  for (let i = 0; i < rules.length; i += BATCH) {
    const part = rules.slice(i, i + BATCH);
    const r = await api<Report>(`/clusters/${enc(cluster)}/acls/delete`, "POST", { rules: part });
    const failed = part.flatMap((a, j) => (r.results[j].error ? [`${ruleText(a)}: ${r.results[j].error}`] : []));
    if (failed.length) throw new Error(`${r.done} deleted, ${failed.length} not. ${failed.join("; ")}`);
  }
}

function DeleteRules({ rules, onClose }: { rules: Acl[]; onClose: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const now = useAcls(c.id).data?.acls;
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const go = async () => {
    setBusy(true);
    setErr(null);
    // On a second try, only those the first one left.
    const there = new Set(now?.map(aclKey));
    const left = rules.filter((a) => there.has(aclKey(a)));
    try {
      await deleteRules(c.id, left.length ? left : rules);
      onClose();
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
      reload("acls");
    }
  };
  const what = rules.length === 1 ? "ACL" : `${rules.length} ACLs`;
  const denies = rules.filter((a) => a.permission === 2).length;
  return (
    <Modal title={`Delete ${what}`} onClose={onClose} wide>
      <div className="form">
        <p>{rules.length === 1 ? "This rule goes:" : "Exactly these rules go:"}</p>
        <RuleLines rules={rules} />
        {denies > 0 && (
          <Warn>
            {denies === rules.length ? (denies === 1 ? "This is a deny rule" : "These are deny rules") : `${denies} of them ${denies === 1 ? "is a deny rule" : "are deny rules"}`}: without {denies === 1 ? "it" : "them"}, access that was blocked can open again.
          </Warn>
        )}
        {rules.some((a) => a.principal === EVERYONE) && <Warn>Rules for {EVERYONE} apply to every user, so everyone is affected.</Warn>}
        <SelfWarning remove={rules} />
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus disabled={busy} aria-busy={!!busy}>
            Delete {what}
          </button>
        </div>
      </div>
    </Modal>
  );
}

/** One rule with every field open. */
export function AclForm({ principal, onClose }: { principal?: string; onClose: () => void }) {
  const c = useCluster();
  const reload = useReload();
  const [err, setErr] = useState<unknown>(null);
  const [kind, setKind] = useState(2);
  const [draft, setDraft] = useState<Acl | null>(null);
  const read = (form: HTMLFormElement): Acl => {
    const f = Object.fromEntries(new FormData(form)) as Record<string, string>;
    const resource_type = Number(f.resource_type);
    const cluster = resource_type === 4;
    return {
      principal: f.principal.trim(),
      resource_type,
      name: cluster ? "kafka-cluster" : (f.name ?? "").trim(),
      pattern: cluster ? 3 : Number(f.pattern ?? 3),
      operation: Number(f.operation),
      permission: Number(f.permission),
      host: f.host.trim() || "*",
    };
  };
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    try {
      await api(`/clusters/${enc(c.id)}/acls`, "POST", read(e.currentTarget));
      await reload("acls");
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="New ACL" onClose={onClose} sheet>
      <form className="form" onSubmit={submit} onChange={(e) => setDraft(read(e.currentTarget))}>
        <label>
          Principal
          <input name="principal" required defaultValue={principal} placeholder="User:alice" autoFocus pattern=".+:.+" title="Like User:alice" />
        </label>
        <div className="two">
          <label>
            Permission
            <select name="permission" defaultValue="3">
              <option value="3">Allow</option>
              <option value="2">Deny</option>
            </select>
          </label>
          <label>
            Operation
            <select name="operation" key={kind}>
              {[...OPS_OF[kind], 2].map((k) => (
                <option key={k} value={k}>
                  {OPS[k]}
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="two">
          <label>
            Resource
            <select name="resource_type" value={kind} onChange={(e) => setKind(Number(e.target.value))} aria-label="Resource type">
              {Object.entries(RES).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
          {kind !== 4 && (
            <label>
              Pattern
              <select name="pattern" defaultValue="3">
                <option value="3">Literal</option>
                <option value="4">Prefixed</option>
              </select>
            </label>
          )}
        </div>
        {kind !== 4 && (
          <label>
            Name (* for all)
            <input name="name" required placeholder="orders.v2" />
          </label>
        )}
        <label>
          Host (* for any, or an IP address)
          <input name="host" defaultValue="*" />
        </label>
        {draft && draft.name && <SelfWarning add={[draft]} />}
        {draft && draft.name && <FirstRule rules={[draft]} />}
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn go">Create ACL</button>
        </div>
      </form>
    </Modal>
  );
}
