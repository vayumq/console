// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Security: SCRAM users, ACLs (with filters), client quotas (read-only).

import { useMemo, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc } from "./api";
import { PathBar, useCluster } from "./shell";
import { ErrorNote, Modal, useSort } from "./ui";
import { bytes, int, plural } from "./format";
import st from "./security.module.css";

const RO = "The console runs read-only (start it with --allow-writes)";
// Kafka's enums (ResourceType, PatternType, AclOperation, AclPermissionType).
const RES: Record<number, string> = { 2: "topic", 3: "group", 4: "cluster", 5: "transactional id", 6: "delegation token", 7: "user" };
const PAT: Record<number, string> = { 3: "literal", 4: "prefixed" };
const OPS: Record<number, string> = { 2: "all", 3: "read", 4: "write", 5: "create", 6: "delete", 7: "alter", 8: "describe", 9: "cluster action", 10: "describe configs", 11: "alter configs", 12: "idempotent write", 13: "create tokens", 14: "describe tokens", 15: "two phase commit" };
const PERM: Record<number, string> = { 2: "deny", 3: "allow" };

type User = { name: string; mechanisms: { mechanism: string; iterations: number }[] };
type Acl = { resource_type: number; name: string; pattern: number; principal: string; host: string; operation: number; permission: number };
type Acls = { authorizer: boolean; acl_error: string | null; acl_total: number; acls: Acl[] };
type Quota = { entity: { type: string; name: string | null }[]; values: Record<string, number> };

const TABS = ["users", "acls", "quotas"] as const;
type Tab = (typeof TABS)[number];

export function Security() {
  const c = useCluster();
  const [tab, setTab] = useState<Tab>("users");
  const [dialog, setDialog] = useState<"user" | "acl" | null>(null);
  return (
    <>
      <PathBar parts={["security"]} meta={c.user ? `as ${c.user}` : ""}>
        {tab === "users" && (
          <button className="btn" disabled={!c.writes} title={c.writes ? "" : RO} onClick={() => setDialog("user")}>
            New user
          </button>
        )}
        {tab === "acls" && (
          <button className="btn" disabled={!c.writes} title={c.writes ? "" : RO} onClick={() => setDialog("acl")}>
            New ACL
          </button>
        )}
      </PathBar>
      <div className={st.tabs} role="tablist">
        {TABS.map((x) => (
          <button key={x} role="tab" aria-selected={x === tab} className={x === tab ? st.on : ""} onClick={() => setTab(x)}>
            {x}
          </button>
        ))}
      </div>
      <div className={st.body}>{tab === "users" ? <Users /> : tab === "acls" ? <AclList /> : <Quotas />}</div>
      {dialog === "user" && <UserForm onClose={() => setDialog(null)} />}
      {dialog === "acl" && <AclForm onClose={() => setDialog(null)} />}
    </>
  );
}

function Users() {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "users"], queryFn: () => api<{ users: User[] }>(`/clusters/${enc(c.id)}/users`) });
  const [edit, setEdit] = useState<User | null>(null);
  const [del, setDel] = useState<User | null>(null);
  const rows = useMemo(() => (q.data?.users ?? []).map((u) => ({ ...u, mechs: u.mechanisms.map((m) => m.mechanism).join(", ") })), [q.data]);
  const { sorted, th } = useSort(rows, "name");
  if (q.error) return <ErrorNote error={q.error} />;
  return (
    <>
      <table className="t">
        <thead>
          <tr>
            {th("name", "user")}
            {th("mechs", "mechanisms")}
            <th className="r">iterations</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {sorted.map((u) => (
            <tr key={u.name}>
              <td>
                {u.name}
                {u.name === c.user && <span className="dim small"> · you</span>}
              </td>
              <td className="mono small">{u.mechs}</td>
              <td className="n">{u.mechanisms.map((m) => m.iterations).join(", ")}</td>
              <td className="r">
                {c.writes && (
                  <>
                    <button className="link dim small" onClick={() => setEdit(u)}>
                      change password
                    </button>
                    {" · "}
                    <button className="link dim small" onClick={() => setDel(u)}>
                      delete
                    </button>
                  </>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {q.data && !sorted.length && <div className="empty">No SCRAM users, or this user may not list them (needs DESCRIBE on the cluster).</div>}
      {edit && <UserForm user={edit} onClose={() => setEdit(null)} />}
      {del && <DeleteUser user={del} onClose={() => setDel(null)} />}
    </>
  );
}

function UserForm({ user, onClose }: { user?: User; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    if (f.password !== f.again) return setErr(new Error("The two passwords differ."));
    try {
      await api(`/clusters/${enc(c.id)}/users`, "POST", { name: user?.name ?? f.name, mechanism: f.mechanism, password: f.password });
      await qc.invalidateQueries({ queryKey: [c.id, "users"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={user ? `Change password of ${user.name}` : "New SCRAM user"} onClose={onClose}>
      <form className="form" onSubmit={submit}>
        <div className="two">
          <label>
            Name
            <input name="name" defaultValue={user?.name} disabled={!!user} required autoFocus={!user} autoComplete="off" />
          </label>
          <label>
            Mechanism
            <select name="mechanism" defaultValue={user?.mechanisms[0]?.mechanism ?? "SCRAM-SHA-512"}>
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
            Again
            <input name="again" type="password" required autoComplete="new-password" />
          </label>
        </div>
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

function DeleteUser({ user, onClose }: { user: User; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/users/${enc(user.name)}`, "DELETE");
      await qc.invalidateQueries({ queryKey: [c.id, "users"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title={`Delete ${user.name}`} onClose={onClose}>
      <div className="form">
        <p className="small">
          {user.name} can no longer log in with SCRAM. Open connections stay until they reconnect. ACLs that name User:{user.name} are kept.
        </p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus>
            Delete user
          </button>
        </div>
      </div>
    </Modal>
  );
}

function AclList() {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "acls"], queryFn: () => api<Acls>(`/clusters/${enc(c.id)}/acls`) });
  const [text, setText] = useState("");
  const [res, setRes] = useState<number | null>(null);
  const [perm, setPerm] = useState<number | null>(null);
  const [del, setDel] = useState<Acl | null>(null);
  const rows = useMemo(() => {
    const tl = text.toLowerCase();
    return (q.data?.acls ?? [])
      .filter((a) => (res == null || a.resource_type === res) && (perm == null || a.permission === perm) && (a.principal.toLowerCase().includes(tl) || a.name.toLowerCase().includes(tl)))
      .map((a) => ({ ...a, res: RES[a.resource_type] ?? String(a.resource_type), op: OPS[a.operation] ?? String(a.operation) }));
  }, [q.data, text, res, perm]);
  const { sorted, th } = useSort(rows, "principal");
  if (q.error) return <ErrorNote error={q.error} />;
  if (q.data && !q.data.authorizer)
    return <div className="note">{q.data.acl_error ?? "This cluster has no authorizer, so ACLs are not enforced (VayuMQ: vayu start --authorizer)."}</div>;
  const kinds = [...new Set((q.data?.acls ?? []).map((a) => a.resource_type))].sort();
  return (
    <>
      <div className={st.filter}>
        <label className="field" style={{ width: 320 }}>
          /
          <input data-filter value={text} onChange={(e) => setText(e.target.value)} placeholder="filter by principal or resource" aria-label="Filter ACLs" />
        </label>
        {kinds.map((k) => (
          <button key={k} className={`chip ${res === k ? "on" : ""}`} aria-pressed={res === k} onClick={() => setRes(res === k ? null : k)}>
            {RES[k] ?? k}
          </button>
        ))}
        <span className={st.sep} />
        {[3, 2].map((p) => (
          <button key={p} className={`chip ${perm === p ? "on" : ""}`} aria-pressed={perm === p} onClick={() => setPerm(perm === p ? null : p)}>
            {PERM[p]}
          </button>
        ))}
        <span className="dim mono small" style={{ marginLeft: "auto" }}>
          {q.data ? `${int(sorted.length)} of ${int(q.data.acl_total)}` : ""}
        </span>
      </div>
      <table className="t" style={{ marginTop: 12 }}>
        <thead>
          <tr>
            {th("principal", "principal")}
            {th("permission", "permission")}
            {th("op", "operation")}
            {th("res", "resource")}
            {th("name", "name")}
            {th("pattern", "pattern")}
            {th("host", "host")}
            <th />
          </tr>
        </thead>
        <tbody>
          {sorted.map((a, i) => (
            <tr key={i}>
              <td className="mono small">{a.principal}</td>
              <td className={a.permission === 2 ? "bad" : ""}>{PERM[a.permission] ?? a.permission}</td>
              <td>{a.op}</td>
              <td className="dim">{a.res}</td>
              <td className="mono small trunc">{a.name}</td>
              <td className="dim">{PAT[a.pattern] ?? a.pattern}</td>
              <td className="mono small dim">{a.host}</td>
              <td className="r">
                {c.writes && (
                  <button className="link dim small" onClick={() => setDel(a)}>
                    delete
                  </button>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {q.data && !sorted.length && <div className="empty">{q.data.acls.length ? "No ACL matches." : "No ACLs yet."}</div>}
      {del && <DeleteAcl acl={del} onClose={() => setDel(null)} />}
    </>
  );
}

function AclForm({ onClose }: { onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const [kind, setKind] = useState("2");
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    try {
      await api(`/clusters/${enc(c.id)}/acls`, "POST", {
        principal: f.principal,
        resource_type: Number(kind),
        name: f.name ?? "",
        pattern: Number(f.pattern ?? 3),
        operation: Number(f.operation),
        permission: Number(f.permission),
        host: f.host,
      });
      await qc.invalidateQueries({ queryKey: [c.id, "acls"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="New ACL" onClose={onClose}>
      <form className="form" onSubmit={submit}>
        <label>
          Principal
          <input name="principal" required placeholder="User:alice" autoFocus pattern=".+:.+" title="Like User:alice" />
        </label>
        <div className="two">
          <label>
            Permission
            <select name="permission" defaultValue="3">
              <option value="3">allow</option>
              <option value="2">deny</option>
            </select>
          </label>
          <label>
            Operation
            <select name="operation" defaultValue="3">
              {Object.entries(OPS).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="two">
          <label>
            Resource
            <select value={kind} onChange={(e) => setKind(e.target.value)} aria-label="Resource type">
              {Object.entries(RES).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
          {kind !== "4" && (
            <label>
              Pattern
              <select name="pattern" defaultValue="3">
                <option value="3">literal</option>
                <option value="4">prefixed</option>
              </select>
            </label>
          )}
        </div>
        {kind !== "4" && (
          <label>
            Name (* for all)
            <input name="name" required placeholder="orders.v2" />
          </label>
        )}
        <label>
          Host
          <input name="host" defaultValue="*" />
        </label>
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

function DeleteAcl({ acl, onClose }: { acl: Acl; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const go = async () => {
    try {
      await api(`/clusters/${enc(c.id)}/acls/delete`, "POST", acl);
      await qc.invalidateQueries({ queryKey: [c.id, "acls"] });
      onClose();
    } catch (x) {
      setErr(x);
    }
  };
  return (
    <Modal title="Delete ACL" onClose={onClose}>
      <div className="form">
        <p className="small">
          <span className="mono">{acl.principal}</span> loses: {PERM[acl.permission]} {OPS[acl.operation]} on {RES[acl.resource_type]} <span className="mono">{acl.name}</span>
          {acl.pattern === 4 ? " (prefix)" : ""} from {acl.host === "*" ? "any host" : acl.host}.
        </p>
        <ErrorNote error={err} />
        <div className="row">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn danger" onClick={go} autoFocus>
            Delete ACL
          </button>
        </div>
      </div>
    </Modal>
  );
}

/** producer_byte_rate 1048576 -> "1.0 MB/s" */
function quotaValue(k: string, v: number) {
  if (k.endsWith("byte_rate")) return `${bytes(v)}/s`;
  if (k === "request_percentage") return `${v}%`;
  return int(v);
}

function Quotas() {
  const c = useCluster();
  const q = useQuery({ queryKey: [c.id, "quotas"], queryFn: () => api<{ quotas: Quota[]; unsupported?: boolean }>(`/clusters/${enc(c.id)}/quotas`) });
  if (q.error) return <ErrorNote error={q.error} />;
  if (!q.data) return <div className="dim">…</div>;
  if (q.data.unsupported) return <div className="note">Quotas need DescribeClientQuotas, which this cluster or this console build does not speak.</div>;
  const keys = [...new Set(q.data.quotas.flatMap((x) => Object.keys(x.values)))].sort();
  return (
    <>
      <p className="dim small" style={{ marginBottom: 10 }}>
        Read-only. {plural(q.data.quotas.length, "entity", "entities")} with quotas; set them with kafka-configs.sh --alter --add-config.
      </p>
      {!q.data.quotas.length ? (
        <div className="empty">No client quotas.</div>
      ) : (
        <table className="t">
          <thead>
            <tr>
              <th>entity</th>
              {keys.map((k) => (
                <th key={k} className="r">
                  {k.replace(/_/g, " ")}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {q.data.quotas.map((x, i) => (
              <tr key={i}>
                <td className="mono small">{x.entity.map((e) => `${e.type} ${e.name ?? "(default)"}`).join(" · ")}</td>
                {keys.map((k) => (
                  <td key={k} className="n">
                    {x.values[k] == null ? "–" : quotaValue(k, x.values[k])}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}
