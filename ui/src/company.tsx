// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Company login on the login form of an Enterprise build. The Community console has no /api/sso.

import { useQuery } from "@tanstack/react-query";
import { api } from "./api";
import { Icon } from "./icons";
import { useSession } from "./shell";
import st from "./shell.module.css";

type Company = { name: string; start: string; active: boolean } | null;

const PATH = "vayu-return";
const MESSAGES: Record<string, string> = {
  no_access: "You are signed in, but nobody has given you access to this console. Ask the person who runs it.",
  unverified: "Your company account could not be confirmed. Ask the person who runs this console.",
  expired: "That took too long, or was started in another window. Try again.",
  unreachable: "Your company’s login service did not answer. Try again, or use a cluster user.",
  licence: "Company login is off because there is no active licence.",
};
// Read once, before the router changes the address. Only known codes are shown.
const problem = MESSAGES[new URLSearchParams(location.search).get("sso") ?? ""];

/** The page someone wanted before they went to log in. */
export function takeReturnPath() {
  const p = sessionStorage.getItem(PATH);
  sessionStorage.removeItem(PATH);
  return p?.startsWith("/c/") ? p : null;
}

export function CompanyLogin({ person, cluster }: { person?: string | null; cluster: string }) {
  const on = useSession().data?.enterprise === true;
  const q = useQuery({ queryKey: ["sso"], queryFn: () => api<Company>("/sso"), enabled: on });
  if (!q.data) return null;
  if (person)
    return (
      <div className={st.company}>
        <p className="note warn">
          You are signed in as {person}, but you have no access to {cluster}. Ask the person who runs this console.
        </p>
      </div>
    );
  return (
    <div className={st.company}>
      {problem && (
        <div className="note bad" role="alert">
          {problem}
        </div>
      )}
      {q.data.active ? (
        <a className="btn" href={q.data.start} onClick={() => sessionStorage.setItem(PATH, location.pathname)}>
          <Icon name="user" />
          Sign in with {q.data.name}
        </a>
      ) : (
        !problem && <p className="note warn">{MESSAGES.licence}</p>
      )}
    </div>
  );
}
