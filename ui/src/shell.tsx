// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// The frame around every screen: sidebar, page header, login, settings, keyboard shortcuts and the
// command palette (Ctrl K).

import { useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Link, Outlet, useNavigate, useParams, useRouterState, useSearch } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, ApiError, type ClusterInfo, type Overview, type Session, type TopicRow } from "./api";
import { licenceWarning, useLicence } from "./licence";
import { CompanyLogin } from "./company";
import { drawings } from "./enterprise";
import { closeLive, useLive } from "./live";
import { Icon, type IconName } from "./icons";
import { Notch } from "./notch";
import { useHealth } from "./overview";
import { useDiagnostics } from "./connect";
import { forget, fresh, tune, useNews } from "./news";
import { setTheme, useTheme, type Theme } from "./theme";
import { ErrorNote, Modal, Empty } from "./ui";
import st from "./shell.module.css";

export const useSession = () => useQuery({ queryKey: ["session"], queryFn: () => api<Session>("/session") });
export const useOverview = (c: string) => useQuery({ queryKey: [c, "overview"], queryFn: () => api<Overview>(`/clusters/${enc(c)}/overview`), refetchInterval: 5000 });
/** The broker makes this topic for scheduled messages, so it is not one of theirs. */
export const own = <T extends { name: string; internal: boolean }>(t: T): T => (t.name === "vayu.schedule" ? { ...t, internal: true } : t);
const ownList = (d: { topics: TopicRow[]; total: number }) => ({ ...d, topics: d.topics.map(own) });
export const useTopics = (c: string) => useQuery({ queryKey: [c, "topics"], select: ownList, queryFn: () => api<{ topics: TopicRow[]; total: number }>(`/clusters/${enc(c)}/topics`), refetchInterval: 10000 });

/** The current cluster's settings from the session. On the page of one topic, group or schema that
 *  is not theirs to change, `writes` is off. */
export function useCluster(): ClusterInfo {
  const { cluster, topic, group, subject } = useParams({ strict: false }) as Record<string, string | undefined>;
  const s = useSession();
  const c = s.data!.clusters.find((c) => c.id === cluster)!;
  const name = topic ?? group ?? subject;
  return name && c.writes && c.only.length && !c.only.some((o) => name.startsWith(o)) ? { ...c, writes: false } : c;
}

export const LOGO = (
  <svg viewBox="0 0 128 118" aria-hidden="true">
    <path fill="#FF8700" d="M4 21 C25 8 63 4 94 10 C111 13 122 19 122 26 C122 39 95 47 65 51 C47 54 34 58 29 64 L22 53 C17 44 35 39 61 36 C89 33 111 29 112 24 C113 18 93 15 73 16 C49 17 26 23 13 33 Z M80 50 C99 46 108 50 108 58 C108 70 88 75 71 79 C57 82 48 86 45 91 L38 81 C33 73 47 70 65 67 C82 64 96 60 96 56 C96 53 90 51 80 50 Z M78 81 C90 77 97 79 95 86 C92 96 74 98 62 111 C57 103 62 97 73 91 C81 86 84 83 78 81 Z" />
  </svg>
);

type Nav = { label: string; to: string; key: string; icon: IconName; vayu?: boolean; connect?: boolean; many?: boolean; /** Only admins have it. */ admin?: boolean };
const NAV: Nav[][] = [
  [
    { label: "Overview", to: "", key: "o", icon: "overview" },
    { label: "Topics", to: "/topics", key: "t", icon: "topic" },
    { label: "Messages", to: "/messages", key: "m", icon: "message" },
    { label: "Consumer groups", to: "/groups", key: "c", icon: "group" },
    { label: "Schemas", to: "/schemas", key: "r", icon: "schema" },
    { label: "Connectors", to: "/connectors", key: "n", icon: "connector", connect: true },
    { label: "Scheduled", to: "/scheduled", key: "d", icon: "clock", vayu: true },
  ],
  [
    { label: "Brokers", to: "/brokers", key: "b", icon: "broker" },
    { label: "Move partitions", to: "/moves", key: "p", icon: "move", many: true },
    { label: "Security", to: "/security", key: "s", icon: "security" },
  ],
];

/** Real pages in the Enterprise build, previews here. */
const PAID: Nav[] = [
  { label: "Balancing", to: "/balancing", key: "y", icon: "balance" },
  { label: "Copy a cluster", to: "/copy", key: "x", icon: "copies" },
  { label: "Approvals", to: "/approvals", key: "v", icon: "ok" },
  { label: "AI agents", to: "/agents", key: "g", icon: "agent", admin: true },
  { label: "Private data", to: "/private", key: "h", icon: "hide" },
  { label: "Activity", to: "/activity", key: "a", icon: "activity", admin: true },
  { label: "People", to: "/people", key: "e", icon: "user", admin: true },
  { label: "Alerts", to: "/alerts", key: "w", icon: "bell" },
];

/** Why a button is off. */
export const whyNot = (c: ClusterInfo) =>
  c.only.length ? `You can change names that start with ${c.only.join(" or ")}` : c.role && c.role !== "admin" ? `Your role here is ${c.role}` : "The console runs read-only (start it with --allow-writes)";

/** The menu of this build. */
function useNav(): typeof NAV {
  const enterprise = useSession().data?.enterprise;
  const { id, connect, role } = useCluster();
  const o = useOverview(id).data;
  const vayu = o?.kind === "vayumq", one = o?.brokers === 1;
  return useMemo(() => {
    const nav = NAV.map((items) => items.filter((n) => (!n.connect || connect) && (!n.vayu || vayu) && (!n.many || !one)));
    if (!enterprise) return [...nav, PAID];
    return [...nav, [...PAID.filter((n) => !n.admin || !role || role === "admin"), { label: "Licence", to: "/licence", key: "l", icon: "licence" as const }]];
  }, [enterprise, connect, role, vayu, one]);
}

/** Which nav entry a path belongs to. */
function active(menu: typeof NAV, path: string, base: string): string {
  const rest = path.slice(base.length);
  if (rest.startsWith("/topics")) return "/topics";
  // Without a licence entry in the menu this is the Enterprise page, reached from its own button.
  if (rest.startsWith("/licence")) return "/licence";
  return menu.flat().find((n) => n.to && rest.startsWith(n.to))?.to ?? (rest === "" || rest === "/" ? "" : "none");
}

export function Shell() {
  const { cluster } = useParams({ strict: false }) as { cluster: string };
  const s = useSession();
  if (s.error) return <main className={st.center}><Empty pic="offline" title="The console does not answer" whole><p role="alert">{s.error.message}</p><button className="btn go" onClick={() => s.refetch()}>Try again</button></Empty></main>;
  if (!s.data) return null;
  const c = s.data.clusters.find((x) => x.id === cluster);
  if (!c) return <main className={st.center}><Empty pic="search" title={`There is no cluster called “${cluster}”`} whole><p>It may have been renamed or taken out of the console's settings, or the address is wrong.</p>{s.data.clusters[0] && <Link className="btn go" to="/">Go to {s.data.clusters[0].name}</Link>}</Empty></main>;
  if (c.login && !c.user) return <Login c={c} person={s.data.clusters.find((x) => x.role)?.user} />;
  return <Frame c={c} clusters={s.data.clusters} />;
}

function Frame({ c, clusters }: { c: ClusterInfo; clusters: ClusterInfo[] }) {
  const base = `/c/${enc(c.id)}`;
  const path = useRouterState({ select: (r) => r.location.pathname });
  const menu = useNav();
  const enterprise = useSession().data?.enterprise;
  const licence = useLicence().data;
  const warning = licenceWarning(licence);
  const on = active(menu, decodeURIComponent(path), decodeURIComponent(base));
  const ov = useOverview(c.id);
  tune(c.id, c.user);
  const issues = fresh(useNews(), useHealth(c)?.issues ?? []);
  const live = useLive(c.id);
  const qc = useQueryClient();
  const [palette, setPalette] = useState(false);
  const [settings, setSettings] = useState(false);
  const [switcher, setSwitcher] = useState(false);
  const nav = useNavigate();
  // The Enterprise console without a licence opens on the Licence page once, where the key goes.
  useEffect(() => {
    if (enterprise && licence?.state === "none" && !sessionStorage.getItem("licence-asked") && !path.endsWith("/licence")) {
      sessionStorage.setItem("licence-asked", "1");
      nav({ to: "/c/$cluster/licence", params: { cluster: c.id } });
    }
  }, [enterprise, licence?.state]);
  const [slim, setSlim] = useSlim();
  // With the words hidden, the name of what you point at shows at once beside it.
  const [tip, setTip] = useState<{ text: string; key?: string; x: number; y: number } | null>(null);
  const hint = (el: EventTarget) => {
    const at = (el as HTMLElement).closest<HTMLElement>(slim ? "[data-tip]" : "[data-tip][aria-expanded]");
    const box = at?.getBoundingClientRect();
    setTip(at && box ? { text: at.dataset.tip!, key: at.dataset.key, x: at.closest("aside")!.offsetWidth + 7, y: box.top + box.height / 2 } : null);
  };
  const flip = useRef(() => {});
  flip.current = () => (setTip(null), setSlim(!slim));
  const menuBox = useRef<HTMLElement>(null);
  const main = useRef<HTMLElement>(null);
  // The highlight is one piece that slides to the page you are on.
  useLayoutEffect(() => {
    const box = menuBox.current!;
    const at = box.querySelector<HTMLElement>("[aria-current=page]");
    box.style.setProperty("--y", `${at?.offsetTop ?? 0}px`);
    box.style.setProperty("--h", `${at?.offsetHeight ?? 0}px`);
  });
  useEffect(() => {
    main.current!.scrollTop = 0;
    menuBox.current!.querySelector("[aria-current=page]")?.scrollIntoView({ block: "nearest" });
    if (!matchMedia("(prefers-reduced-motion: reduce)").matches) main.current!.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 200, easing: "ease-out" });
  }, [path]);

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
      if ((e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey && e.key.toLowerCase() === "b") {
        e.preventDefault();
        flip.current();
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
        const n = menu.flat().find((x) => x.key === e.key);
        if (n) nav({ to: base + n.to });
        return;
      }
      if (e.key === "/") {
        const f = document.querySelector<HTMLInputElement>("[data-filter]");
        if (f) {
          e.preventDefault();
          f.focus();
        }
      } else if (e.key === "?") setSettings(true);
    };
    addEventListener("keydown", k);
    return () => removeEventListener("keydown", k);
  }, [base, nav, menu]);

  const logout = async () => {
    await api(`/clusters/${enc(c.id)}/logout`, "POST", {});
    closeLive(c.id);
    forget(c.id, c.user);
    qc.removeQueries({ queryKey: [c.id] });
    qc.invalidateQueries({ queryKey: ["session"] });
  };

  const nodes = ov.data?.brokers;
  const profile = useRef<HTMLDivElement>(null);
  const diagnostics = useDiagnostics(c);
  const rights = [c.role ?? c.sasl, c.writes ? "writes allowed" : "read-only"].filter(Boolean).join(", ");
  const many = clusters.length > 1;
  return (
    <div className={`${st.shell} ${slim ? st.slim : ""}`}>
      <aside className={st.side} onPointerOver={(e) => hint(e.target)} onPointerLeave={() => setTip(null)} onFocus={(e) => e.target.matches(":focus-visible") && hint(e.target)} onBlur={() => setTip(null)}
        // Closed, any empty place in it opens it.
        onClick={(e) => (setTip(null), slim && !(e.target as Element).closest("a, button") && setSlim(false))}>
        <div className={st.top}>
          <Link to={base} className={st.brand} aria-label="VayuMQ console" tabIndex={slim ? -1 : undefined}>
            {LOGO}
            <span>VayuMQ<small>{enterprise ? "Enterprise" : "Community"}</small></span>
          </Link>
          <button className={st.fold} onClick={() => setSlim(!slim)} aria-expanded={!slim} aria-label={slim ? "Open the sidebar" : "Collapse the sidebar"} data-tip={slim ? "Open the sidebar" : "Collapse the sidebar"} data-key="Ctrl B">
            <Icon name="side" />
          </button>
        </div>
        <button className={st.cl} aria-label={`Cluster ${c.name}`} onClick={() => many && setSwitcher(true)} data-tip={many ? `${c.name}, switch cluster` : c.name} title={slim ? undefined : many ? "Switch cluster" : c.bootstrap}>
          <i className={live.connected && !ov.error ? st.dotOn : st.dotOff} />
          <em aria-hidden="true">{c.name.slice(0, 1).toUpperCase()}</em>
          <span>
            <b>{c.name}</b>
            <small>
              {!live.connected && ov.data ? "reconnecting…" : ov.data ? `${ov.data.kind_label}${ov.data.version ? ` ${ov.data.version}` : ""}, ${nodes} ${nodes === 1 ? "broker" : "brokers"}` : ov.error ? "not answering" : "connecting…"}
            </small>
          </span>
          {many && <Icon name="down" />}
        </button>
        <button className={st.find} onClick={() => setPalette(true)} aria-label="Go to a page or topic" data-tip="Go to" data-key="Ctrl K" title={slim ? undefined : "Go to a page or topic"}>
          <Icon name="search" />
          <span>Go to</span>
          <kbd>Ctrl K</kbd>
        </button>
        <nav aria-label="Pages" ref={menuBox}>
          <span className={st.here} />
          {menu.map((items, i) => items.length > 0 && (
            <div key={i} className={st.grp}>
              {items === PAID && <p className={st.paid}>Enterprise</p>}
              {items.map((n) => (
                <Link key={n.to} to={base + n.to} activeOptions={{ exact: !n.to }} className={`${st.nav} ${on === n.to ? st.on : ""}`} aria-current={on === n.to ? "page" : undefined} data-tip={n.label} data-key={`g ${n.key}`} title={slim ? undefined : `${n.label} (g ${n.key})`}>
                  <Icon name={n.icon} />
                  <span>{n.label}</span>
                  {n.to && issues.some((i) => i.to.startsWith(base + n.to)) && <i className={issues.some((i) => i.bad && i.to.startsWith(base + n.to)) ? st.sick : ""} role="img" aria-label="needs attention" />}
                  {items === PAID && <span className={st.lock}><Icon name="lock" /></span>}
                  {n.to === "/licence" && warning && <em className="pill warn">{warning}</em>}
                </Link>
              ))}
            </div>
          ))}
        </nav>
        <button className={st.who} popoverTarget="profile" aria-label="Profile" data-tip={c.user ?? "Profile"}>
          <Face user={c.user} />
          <span>
            <b>{c.user ?? "No login"}</b>
            <small>{rights}</small>
          </span>
          <Icon name="down" />
        </button>
        <div id="profile" popover="auto" ref={profile} className={st.profile}>
          <header>
            <Face user={c.user} />
            <div>
              <p>{c.user ? <>Signed in as <b>{c.user}</b></> : <b>No login</b>}</p>
              <small>{c.user ? rights : "Anyone who can open this page can use it"}</small>
            </div>
          </header>
          <Tones />
          <button onClick={() => (profile.current?.hidePopover(), setSettings(true))}>
            <Icon name="settings" />
            Settings
            <kbd>?</kbd>
          </button>
          <button onClick={() => (profile.current?.hidePopover(), diagnostics())}>
            <Icon name="download" />
            Diagnostics bundle
          </button>
          {c.login && (
            <button onClick={logout}>
              <Icon name="out" />
              Log out
            </button>
          )}
        </div>
      </aside>
      {tip && <span className={st.tip} style={{ left: tip.x, top: tip.y }} aria-hidden="true">{tip.text}{tip.key && <kbd>{tip.key}</kbd>}</span>}
      <Notch onSettings={() => setSettings(true)} />
      <main ref={main} className={st.main} tabIndex={-1}>
        <Outlet />
      </main>
      {palette && <Palette base={base} cluster={c.id} onClose={() => setPalette(false)} />}
      {settings && <Settings onClose={() => setSettings(false)} />}
      {switcher && (
        <Modal title="Switch cluster" onClose={() => setSwitcher(false)}>
          <div className={st.plist}>
            {clusters.map((x) => (
              <Link key={x.id} to="/c/$cluster" params={{ cluster: x.id }} onClick={() => setSwitcher(false)} className={x.id === c.id ? st.psel : ""}>
                {x.name}
                <span className="dim">{x.id === c.id ? "You are here" : x.bootstrap}</span>
              </Link>
            ))}
          </div>
        </Modal>
      )}
    </div>
  );
}

function Face({ user }: { user: string | null }) {
  return <span className={st.face} aria-hidden="true">{user ? user.slice(0, 2).toUpperCase() : <Icon name="user" />}</span>;
}

const SLIM = "vayu-slim";
/** The sidebar as icons only: this browser's choice, or by itself in a narrow window. */
function useSlim(): [boolean, (v: boolean) => void] {
  const [narrow, setNarrow] = useState(() => matchMedia("(max-width: 1100px)").matches);
  const [mine, setMine] = useState<string | null>(() => {
    // Storage can be switched off in the browser.
    try {
      return localStorage.getItem(SLIM);
    } catch {
      return null;
    }
  });
  useEffect(() => {
    const m = matchMedia("(max-width: 1100px)");
    const f = () => setNarrow(m.matches);
    m.addEventListener("change", f);
    return () => m.removeEventListener("change", f);
  }, []);
  const set = (v: boolean) => {
    const keep = v === narrow ? null : v ? "yes" : "no";
    setMine(keep);
    try {
      if (keep) localStorage.setItem(SLIM, keep);
      else localStorage.removeItem(SLIM);
    } catch {}
  };
  return [mine ? mine === "yes" : narrow, set];
}

/** What a page is about, for someone who has never used Kafka. */
const ABOUT: Record<string, string> = {
  topics: "A topic is a named list of messages. Your apps write to it and read from it.",
  messages: "What your apps have sent, newest first.",
  "consumer groups": "A group is one app that reads messages, on one or more machines. Here you see whether it keeps up.",
  schemas: "A schema says which fields a message has, so every app reads it the same way.",
  connectors: "A connector copies data between this cluster and another system, such as a database.",
  brokers: "Brokers are the servers that keep your messages.",
  "move partitions": "A topic is split into partitions, and each one lives on a few brokers. Move them after you add a broker or before you remove one.",
};

/** The top of each screen: a way back when it is one thing out of a list, its name, what it is, then actions. */
export function PathBar({ parts, meta, children }: { parts: (string | [string, string])[]; meta?: ReactNode; children?: ReactNode }) {
  const back = parts.slice(0, -1) as [string, string][];
  const last = parts[parts.length - 1] as string;
  return (
    <header className={st.path}>
      <div>
        {back.length > 0 && (
          <nav aria-label="Back" className={st.back}>
            {back.map(([name, to]) => (
              <Link key={to} to={to}>
                <Icon name="back" />
                {name[0].toUpperCase() + name.slice(1)}
              </Link>
            ))}
          </nav>
        )}
        {/* A page's own name gets a capital; the name of a topic or group stays as it is. */}
        <h1 title={last.length > 60 ? last : undefined}>{back.length ? last : last[0].toUpperCase() + last.slice(1)}</h1>
        {!back.length && ABOUT[last] && <p className={st.meta}>{ABOUT[last]}</p>}
        {meta && <div className={st.meta}>{meta}</div>}
      </div>
      <div className={st.acts}>{children}</div>
    </header>
  );
}

function Login({ c, person }: { c: ClusterInfo; person?: string | null }) {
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
        {drawings.hello ? <img className={st.hello} src={drawings.hello} alt="" /> : <img src="/wind.webp" alt="" />}
        <h1 className={st.brand}>
          <span>VayuMQ console</span>
        </h1>
        <CompanyLogin person={person} cluster={c.name} />
        <p className="dim">
          Log in to <b>{c.name}</b> ({c.bootstrap}) with your {c.sasl} user. What you can see and change is what the cluster's ACLs allow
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
        <button className="btn go" disabled={busy} aria-busy={!!busy}>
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
  const menu = useNav();
  const items = useMemo(() => {
    const pages = menu.flat().map((n) => ({ label: n.label, icon: n.icon, kind: "Page", to: base + n.to }));
    const ts = (topics.data?.topics ?? []).map((t) => ({ label: t.name, icon: "topic" as IconName, kind: "Topic", to: `${base}/topics/${enc(t.name)}` }));
    const ql = q.toLowerCase();
    return [...pages, ...ts].filter((x) => x.label.toLowerCase().includes(ql)).slice(0, 24);
  }, [q, topics.data, base, menu]);
  const go = (to: string) => {
    nav({ to });
    onClose();
  };
  const ref = useRef<HTMLInputElement>(null);
  useEffect(() => ref.current?.focus(), []);
  useEffect(() => void document.getElementById(`goto-${i}`)?.scrollIntoView({ block: "nearest" }), [i]);
  return (
    <Modal title="Go to" onClose={onClose} bare>
      <div className={st.pq}>
        <Icon name="search" />
        <input
          ref={ref}
          value={q}
          placeholder="Page or topic"
          role="combobox"
          aria-label="Page or topic"
          aria-expanded
          aria-controls="goto"
          aria-activedescendant={items[i] && `goto-${i}`}
          onChange={(e) => (setQ(e.target.value), setI(0))}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown") (e.preventDefault(), setI(Math.min(i + 1, items.length - 1)));
            else if (e.key === "ArrowUp") (e.preventDefault(), setI(Math.max(i - 1, 0)));
            else if (e.key === "Enter" && items[i]) go(items[i].to);
          }}
        />
      </div>
      <div className={st.plist} id="goto" role="listbox" aria-label="Pages and topics">
        {items.map((x, j) => (
          <a key={x.kind + x.label} id={`goto-${j}`} role="option" aria-selected={j === i} className={j === i ? st.psel : ""} onMouseEnter={() => setI(j)} onClick={() => go(x.to)}>
            <Icon name={x.icon} />
            <b>{x.label}</b>
            <span className="dim">{x.kind}</span>
          </a>
        ))}
        {!items.length && <div className="empty">Nothing matches.</div>}
      </div>
      <p className={st.keysHint}><kbd>↑</kbd> <kbd>↓</kbd> to choose <kbd>Enter</kbd> to open <kbd>Esc</kbd> to close</p>
    </Modal>
  );
}

const THEMES: [Theme, string, IconName][] = [
  ["light", "Light", "sun"],
  ["dark", "Dark", "moon"],
  ["auto", "Auto", "screen"],
];
/** Light, dark, or whatever this computer uses. */
export function Tones() {
  const theme = useTheme();
  return (
    <div className={st.tones} role="group" aria-label="Appearance">
      {THEMES.map(([k, l, i]) => (
        <button key={k} type="button" aria-pressed={theme === k} title={k === "auto" ? "Same as this computer" : l} onClick={() => setTheme(k)}>
          <Icon name={i} />
          <span>{l}</span>
        </button>
      ))}
    </div>
  );
}

function Settings({ onClose }: { onClose: () => void }) {
  const menu = useNav();
  const version = useSession().data?.version;
  const rows: [string, string][] = [
    ["ctrl k", "Go to a page or topic"],
    ["ctrl b", "Open or close the sidebar"],
    ["/", "Find in this list"],
    ["j  k", "Move in a list"],
    ["enter", "Open the selected row"],
    ["[  ]", "Newer or older messages"],
    ["esc", "Close a dialog"],
    ...menu.flat().map((n) => [`g ${n.key}`, n.label] as [string, string]),
  ];
  return (
    <Modal title="Settings" onClose={onClose}>
      <div className="form">
        <h3>Appearance</h3>
        <Tones />
        <h3>Keys</h3>
        <dl className={st.keys}>
          {rows.map(([k, v]) => (
            <div key={k}>
              <dt>
                {k.split(/ +/).map((x) => (
                  <kbd key={x}>{x}</kbd>
                ))}
              </dt>
              <dd>{v}</dd>
            </div>
          ))}
        </dl>
        {version && <p className="dim small">VayuMQ console {version}</p>}
      </div>
    </Modal>
  );
}

/** One value kept in the URL (`?name=`), so a filtered view can be shared and survives a reload. */
export function useUrl(name: string, initial = ""): [string, (v: string) => void] {
  const search = useSearch({ strict: false }) as Record<string, unknown>;
  const nav = useNavigate();
  const set = (v: string) => nav({ to: ".", search: ((old: Record<string, unknown>) => ({ ...old, [name]: v === initial ? undefined : v })) as never, replace: true });
  return [search[name] == null ? initial : String(search[name]), set];
}

/** j/k to move through `n` rows, enter to open one. */
export function useRowKeys(n: number, open: (i: number) => void, page = 1) {
  const [sel, setSel] = useState(-1);
  useEffect(() => setSel(-1), [page]);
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
