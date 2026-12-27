// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// One principal: what it can and cannot do in plain sentences, and the rules behind them.

import { useMemo, useState } from "react";
import { useNavigate, useParams } from "@tanstack/react-router";
import { enc } from "./api";
import { whyNot, PathBar, useCluster } from "./shell";
import { Icon } from "./icons";
import { ErrorNote, Tile, Loading } from "./ui";
import { plural } from "./format";
import { applies, EVERYONE, explain, readsWithoutGroup, shortName } from "./access";
import { AclForm, DeleteUser, Enforcement, GiveAccessButton, resIcon, RuleTable, Says, useAcls, useUsers, UserForm, Warn } from "./security";
import st from "./security.module.css";

const HEADS: Record<number, string> = { 2: "Topics", 3: "Consumer groups", 4: "Cluster", 5: "Transactions", 6: "Delegation tokens", 7: "Tokens for users" };

export function Principal() {
  const c = useCluster();
  const nav = useNavigate();
  const { principal } = useParams({ strict: false }) as { principal: string };
  const acls = useAcls(c.id);
  const users = useUsers(c.id);
  const [dialog, setDialog] = useState<"password" | "delete" | "rule" | null>(null);
  const user = users.data?.users.find((u) => `User:${u.name}` === principal);
  const all = acls.data?.acls;
  const rules = useMemo(() => (all ?? []).filter((a) => applies(a, principal)), [all, principal]);
  const says = useMemo(() => explain(all ?? [], principal), [all, principal]);
  const name = shortName(principal);
  const isUser = principal.startsWith("User:") && principal !== EVERYONE;
  const off = { disabled: !c.manages, title: c.manages ? "" : whyNot(c) };
  const shared = rules.filter((a) => a.principal !== principal).length;
  const loaded = acls.data && users.data;
  return (
    <>
      <PathBar parts={[["security", `/c/${enc(c.id)}/security`], name]} meta={user ? `Logs in with ${user.mechanisms.map((m) => `${m.mechanism} (${m.iterations} iterations)`).join(" and ")}` : principal === EVERYONE ? `Rules for ${EVERYONE} count for every user` : principal === name ? "" : principal}>
        {user && (
          <>
            <button className="btn" {...off} onClick={() => setDialog("password")}>
              Change password
            </button>
            <button className="btn danger" {...off} onClick={() => setDialog("delete")}>
              <Icon name="trash" />
              Delete user
            </button>
          </>
        )}
        <GiveAccessButton user={principal} />
      </PathBar>
      <div className="page">
        <ErrorNote error={acls.error ?? users.error} retry={() => Promise.all([acls.refetch(), users.refetch()])} />
        {!loaded && !acls.error && !users.error && <Loading />}
        {loaded && (
          <>
            {principal === acls.data.me && <div className="note">This is the user you are signed in to the cluster with.</div>}
            {isUser && !user && (
              <div className="note">
                {users.data.user_error
                  ? "The console cannot list the SCRAM users, so it cannot say whether this one exists."
                  : rules.length > shared
                    ? "No SCRAM user has this name. These rules may be for a certificate or single sign-on name, or were left behind by a deleted user. They apply to anyone who gets this name."
                    : "No SCRAM user and no rule has this name."}
              </div>
            )}
            {readsWithoutGroup(acls.data.acls, principal) && <Warn>{name} can read topics but may not use any consumer group, so ordinary consumers fail. Give access to a group too.</Warn>}
            {!acls.data.authorizer && <Enforcement />}
            {acls.data.authorizer && (
              <>
                <section className="box">
                  <div className="h">
                    <h2 className={st.clip}>What {name} can do</h2>
                    <span className="dim">A deny always wins over an allow.</span>
                  </div>
                  {!says.length ? (
                    <div className="empty">No rule names {name}. Where rules are enforced, everything is refused to {principal === EVERYONE ? "anyone without a rule of their own" : "this user"}, unless the broker's own settings say otherwise (super users, or allow.everyone.if.no.acl.found).</div>
                  ) : (
                    <dl className={st.about}>
                      {says.map((g) => (
                        <div key={g.type}>
                          <dt>
                            <Tile icon={resIcon(g.type)} />
                            {HEADS[g.type] ?? `Resource ${g.type}`}
                          </dt>
                          <dd>
                            <Says lines={g.lines} />
                          </dd>
                        </div>
                      ))}
                    </dl>
                  )}
                </section>
                <Enforcement />
                <section className="box">
                  <div className="h">
                    <h2>
                      {rules.length ? `The ${plural(rules.length, "rule")} behind it` : "Rules"}{shared > 0 && principal !== EVERYONE ? `, ${shared} of them for everyone (${EVERYONE})` : ""}
                    </h2>
                    <button className="btn sm" {...off} onClick={() => setDialog("rule")}>
                      <Icon name="plus" />
                      Add a single rule
                    </button>
                  </div>
                  <RuleTable rules={rules} empty="No rules." panel={false} />
                </section>
              </>
            )}
          </>
        )}
      </div>
      {dialog === "password" && user && <UserForm user={user} onClose={() => setDialog(null)} />}
      {dialog === "delete" && <DeleteUser name={name} onClose={() => setDialog(null)} onDone={() => nav({ to: "/c/$cluster/security", params: { cluster: c.id }, search: {} })} />}
      {dialog === "rule" && <AclForm principal={principal} onClose={() => setDialog(null)} />}
    </>
  );
}
