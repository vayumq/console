// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// The frame around every screen: sidebar with keyboard hints, path line, command bar, login,
// keyboard shortcuts and the command palette (Ctrl K).

import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Link, Outlet, useNavigate, useParams, useRouterState } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, ApiError, type ClusterInfo, type Overview, type Session, type TopicRow } from "./api";
import { closeLive, useLive } from "./live";
import { ErrorNote, Modal } from "./ui";
import st from "./shell.module.css";

export const useSession = () => useQuery({ queryKey: ["session"], queryFn: () => api<Session>("/session") });
export const useOverview = (c: string) => useQuery({ queryKey: [c, "overview"], queryFn: () => api<Overview>(`/clusters/${enc(c)}/overview`), refetchInterval: 5000 });
export const useTopics = (c: string) => useQuery({ queryKey: [c, "topics"], queryFn: () => api<{ topics: TopicRow[]; total: number }>(`/clusters/${enc(c)}/topics`), refetchInterval: 10000 });

/** The current cluster's settings from the session. */
export function useCluster(): ClusterInfo {
  const { cluster } = useParams({ strict: false }) as { cluster: string };
  const s = useSession();
  return s.data!.clusters.find((c) => c.id === cluster)!;
}

const LOGO = (
  <svg viewBox="0 0 128 118" aria-hidden="true">
    <path fill="#FF8700" d="M4 21 C25 8 63 4 94 10 C111 13 122 19 122 26 C122 39 95 47 65 51 C47 54 34 58 29 64 L22 53 C17 44 35 39 61 36 C89 33 111 29 112 24 C113 18 93 15 73 16 C49 17 26 23 13 33 Z M80 50 C99 46 108 50 108 58 C108 70 88 75 71 79 C57 82 48 86 45 91 L38 81 C33 73 47 70 65 67 C82 64 96 60 96 56 C96 53 90 51 80 50 Z M78 81 C90 77 97 79 95 86 C92 96 74 98 62 111 C57 103 62 97 73 91 C81 86 84 83 78 81 Z" />
  </svg>
);

type Nav = { label: string; to: string; key: string; vayu?: boolean };
const NAV: [string, Nav[]][] = [
  ["Cluster", [
    { label: "Overview", to: "", key: "o" },
    { label: "Brokers", to: "/brokers", key: "b" },
    { label: "Security", to: "/security", key: "s" },
  ]],
  ["Data", [
    { label: "Topics", to: "/topics", key: "t" },
    { label: "Messages", to: "/messages", key: "m" },
    { label: "Consumer groups", to: "/groups", key: "c" },
    { label: "Schemas", to: "/schemas", key: "r" },
  ]],
  ["VayuMQ", [{ label: "Scheduled", to: "/scheduled", key: "d", vayu: true }]],
];

/** Which nav entry a path belongs to. */
function active(path: string, base: string): string {
  const rest = path.slice(base.length);
  if (rest.startsWith("/topics")) return "/topics";
  return NAV.flatMap((g) => g[1]).find((n) => n.to && rest.startsWith(n.to))?.to ?? "";
}

export function Shell() {
  const { cluster } = useParams({ strict: false }) as { cluster: string };
  const s = useSession();
  if (s.error) return <div className={st.center}><ErrorNote error={s.error} /></div>;
  if (!s.data) return null;
  const c = s.data.clusters.find((x) => x.id === cluster);
  if (!c) return <div className={st.center}><ErrorNote error={`No cluster ${cluster}.`} /></div>;
  if (c.login && !c.user) return <Login c={c} />;
  return <Frame c={c} clusters={s.data.clusters} />;
}

function Frame({ c, clusters }: { c: ClusterInfo; clusters: ClusterInfo[] }) {
  const base = `/c/${enc(c.id)}`;
  const path = useRouterState({ select: (r) => r.location.pathname });
  const on = active(decodeURIComponent(path), decodeURIComponent(base));
  const ov = useOverview(c.id);
  const live = useLive(c.id);
  const qc = useQueryClient();
  const [palette, setPalette] = useState(false);
  const [help, setHelp] = useState(false);
  const [switcher, setSwitcher] = useState(false);
  const nav = useNavigate();
  const vayu = ov.data?.kind === "vayumq";

  // A 401 anywhere means the login expired: back to the login form.
  useEffect(() => {
    const u = qc.getQueryCache().subscribe((e) => {
      const err = e.query.state.error;
      if (err instanceof ApiError && err.login) qc.invalidateQueries({ queryKey: ["session"] });
    });
    return u;
  }, [qc]);

  useEffect(() => {
    let g = 0;
    const k = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "k") {
        e.preventDefault();
        setPalette((p) => !p);
        return;
      }
      const el = e.target as HTMLElement;
      if (e.ctrlKey || e.metaKey || e.altKey || el.closest("input, textarea, select, [role=dialog]")) return;
      if (e.key === "g") {
        g = Date.now();
        return;
      }
      if (Date.now() - g < 1200) {
        g = 0;
        const n = NAV.flatMap((x) => x[1]).find((x) => x.key === e.key);
        if (n) nav({ to: base + n.to });
        return;
      }
      if (e.key === "/") {
        const f = document.querySelector<HTMLInputElement>("[data-filter]");
        if (f) {
          e.preventDefault();
          f.focus();
        }
      } else if (e.key === "?") setHelp(true);
    };
    addEventListener("keydown", k);
    return () => removeEventListener("keydown", k);
  }, [base, nav]);

  const logout = async () => {
    await api(`/clusters/${enc(c.id)}/logout`, "POST", {});
    closeLive(c.id);
    qc.removeQueries({ queryKey: [c.id] });
    qc.invalidateQueries({ queryKey: ["session"] });
  };

  const nodes = ov.data?.brokers;
  return (
    <div className={st.shell}>
      <aside className={st.side}>
        <Link to={base} className={st.brand}>
          {LOGO}VayuMQ console
        </Link>
        <button className={st.cl} onClick={() => clusters.length > 1 && setSwitcher(true)} title={clusters.length > 1 ? "Switch cluster" : c.bootstrap}>
          <b>{c.name}</b>
          <span>
            {ov.data ? `${ov.data.kind_label}${ov.data.version ? ` ${ov.data.version}` : ""} · ${nodes} ${nodes === 1 ? "node" : "nodes"}` : "connecting…"}
          </span>
        </button>
        {NAV.map(([g, items]) => (
          <div key={g}>
            <div className={st.grp}>{g}</div>
            {items.filter((n) => !n.vayu || vayu).map((n) => (
              <Link key={n.to} to={base + n.to} className={`${st.nav} ${on === n.to ? st.on : ""}`}>
                {n.label}
                <kbd>g {n.key}</kbd>
              </Link>
            ))}
          </div>
        ))}
        <div className={st.who}>
          {c.user ? (
            <>
              Signed in as <b>{c.user}</b>
            </>
          ) : (
            "No login"
          )}
          <div>
            {[c.sasl, c.writes ? "writes allowed" : "read-only"].filter(Boolean).join(" · ")}
            {c.login && (
              <>
                {" · "}
                <button className="link" onClick={logout}>
                  log out
                </button>
              </>
            )}
          </div>
        </div>
      </aside>
      <main className={st.main}>
        <Outlet />
      </main>
      <div className={st.cmd}>
        <span>
          <b>/</b> filter
        </span>
        <span>
          <b>ctrl k</b> go to
        </span>
        <span>
          <b>?</b> keys
        </span>
        <span className={st.live}>
          <i className={live.connected ? st.dotOn : st.dotOff} />
          {live.connected ? `live · ${c.admin ? "every 1 s" : "every 3 s"}` : "live: reconnecting"} · {c.bootstrap}
        </span>
      </div>
      {palette && <Palette base={base} cluster={c.id} onClose={() => setPalette(false)} />}
      {help && <Keys onClose={() => setHelp(false)} />}
      {switcher && (
        <Modal title="Switch cluster" onClose={() => setSwitcher(false)}>
          <div className={st.plist}>
            {clusters.map((x) => (
              <Link key={x.id} to="/c/$cluster" params={{ cluster: x.id }} onClick={() => setSwitcher(false)} className={x.id === c.id ? st.psel : ""}>
                {x.name}
                <span className="mono dim">{x.bootstrap}</span>
              </Link>
            ))}
          </div>
        </Modal>
      )}
    </div>
  );
}

/** The line at the top of each screen: `cluster / topics / orders`, then actions. */
export function PathBar({ parts, meta, children }: { parts: (string | [string, string])[]; meta?: ReactNode; children?: ReactNode }) {
  const c = useCluster();
  return (
    <div className={st.path}>
      <Link to="/c/$cluster" params={{ cluster: c.id }}>
        {c.name}
      </Link>
      {parts.map((p, i) => (
        <span key={i}>
          {" / "}
          {typeof p === "string" ? <b>{p}</b> : <Link to={p[1]}>{p[0]}</Link>}
        </span>
      ))}
      {meta && <span className={st.meta}>{meta}</span>}
      <div className={st.acts}>{children}</div>
    </div>
  );
}

function Login({ c }: { c: ClusterInfo }) {
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = new FormData(e.currentTarget);
    setBusy(true);
    setErr(null);
    try {
      await api(`/clusters/${enc(c.id)}/login`, "POST", { username: f.get("username"), password: f.get("password") });
      closeLive(c.id);
      await qc.invalidateQueries();
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className={st.center}>
      <form className={st.login} onSubmit={submit}>
        <div className={st.brand} style={{ padding: 0 }}>
          {LOGO}VayuMQ console
        </div>
        <p className="dim small">
          Log in to <b className="mono">{c.name}</b> ({c.bootstrap}) with your {c.sasl} user. What you can see and change is what the cluster's ACLs allow
          this user.
        </p>
        <label>
          User
          <input name="username" autoComplete="username" autoFocus required />
        </label>
        <label>
          Password
          <input name="password" type="password" autoComplete="current-password" required />
        </label>
        <ErrorNote error={err} />
        <button className="btn go" disabled={busy}>
          {busy ? "Checking with the cluster…" : "Log in"}
        </button>
      </form>
    </div>
  );
}

function Palette({ base, cluster, onClose }: { base: string; cluster: string; onClose: () => void }) {
  const [q, setQ] = useState("");
  const [i, setI] = useState(0);
  const nav = useNavigate();
  const topics = useTopics(cluster);
  const items = useMemo(() => {
    const pages = NAV.flatMap((g) => g[1]).map((n) => ({ label: n.label, kind: "page", to: base + n.to }));
    const ts = (topics.data?.topics ?? []).map((t) => ({ label: t.name, kind: "topic", to: `${base}/topics/${enc(t.name)}` }));
    const ql = q.toLowerCase();
    return [...pages, ...ts].filter((x) => x.label.toLowerCase().includes(ql)).slice(0, 12);
  }, [q, topics.data, base]);
  const go = (to: string) => {
    nav({ to });
    onClose();
  };
  const ref = useRef<HTMLInputElement>(null);
  useEffect(() => ref.current?.focus(), []);
  return (
    <Modal title="Go to" onClose={onClose}>
      <div className={st.pq}>
        <input
          ref={ref}
          value={q}
          placeholder="page or topic"
          onChange={(e) => (setQ(e.target.value), setI(0))}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown") (e.preventDefault(), setI(Math.min(i + 1, items.length - 1)));
            else if (e.key === "ArrowUp") (e.preventDefault(), setI(Math.max(i - 1, 0)));
            else if (e.key === "Enter" && items[i]) go(items[i].to);
          }}
        />
      </div>
      <div className={st.plist}>
        {items.map((x, j) => (
          <a key={x.kind + x.label} className={j === i ? st.psel : ""} onMouseEnter={() => setI(j)} onClick={() => go(x.to)}>
            {x.label}
            <span className="mono dim">{x.kind}</span>
          </a>
        ))}
        {!items.length && <div className="empty">Nothing matches.</div>}
      </div>
    </Modal>
  );
}

function Keys({ onClose }: { onClose: () => void }) {
  const rows: [string, string][] = [
    ...NAV.flatMap((g) => g[1]).map((n) => [`g ${n.key}`, n.label] as [string, string]),
    ["ctrl k", "go to a page or topic"],
    ["/", "focus the filter"],
    ["j / k", "move in a list"],
    ["enter", "open the selected row"],
    ["esc", "close a dialog"],
  ];
  return (
    <Modal title="Keys" onClose={onClose}>
      <table className="t" style={{ margin: "4px 0 8px" }}>
        <tbody>
          {rows.map(([k, v]) => (
            <tr key={k}>
              <td className="mono" style={{ paddingLeft: 16, width: 110 }}>
                {k}
              </td>
              <td>{v}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </Modal>
  );
}

/** j/k to move through `n` rows, enter to open one. */
export function useRowKeys(n: number, open: (i: number) => void) {
  const [sel, setSel] = useState(-1);
  useEffect(() => {
    const k = (e: KeyboardEvent) => {
      if ((e.target as HTMLElement).closest("input, textarea, select, [role=dialog]") || e.ctrlKey || e.metaKey) return;
      if (e.key === "j") setSel((s) => Math.min(s + 1, n - 1));
      else if (e.key === "k") setSel((s) => Math.max(s - 1, 0));
      else if (e.key === "Enter" && sel >= 0) open(sel);
    };
    addEventListener("keydown", k);
    return () => removeEventListener("keydown", k);
  }, [n, sel, open]);
  return [sel, setSel] as const;
}
