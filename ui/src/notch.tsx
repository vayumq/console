// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// The cutout at the top of every page, shaped like the one in a laptop screen. On the left how
// things are: a light that beats like a heart, and words. In the middle the messages coming in each second, on the
// right light or dark, settings and Enterprise. It is always as wide as its words. Click it
// or pull it down for the rest, push it up to close. It never opens by itself; the result of something you just did shows for a moment.

import { useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore, type PointerEvent } from "react";
import { Link, useRouterState } from "@tanstack/react-router";
import { useQuery } from "@tanstack/react-query";
import { api, enc, type Moving } from "./api";
import { useBrokers, useHealth } from "./overview";
import { LOGO, Tones, useCluster, useOverview, useSession } from "./shell";
import { licenceWarning, useLicence } from "./licence";
import { useLive } from "./live";
import { Icon } from "./icons";
import { setTheme, useDark } from "./theme";
import { ago, plural, short } from "./format";
import { change, clear, fresh, look, own, unseen, useNews } from "./news";
import st from "./notch.module.css";

type Result = { text: string; ok: boolean } | null;
let result: Result = null;
let timer = 0;
const subs = new Set<() => void>();
const put = (r: Result) => {
  result = r;
  subs.forEach((s) => s());
};
const show = (text: string, ok: boolean) => {
  clearTimeout(timer);
  put({ text, ok });
  timer = window.setTimeout(() => put(null), 2500);
};
/** Tell the person what became of what they just did, and to what. */
export function announce(text: string, what?: string) {
  show(text, true);
  change((s) => own(s, what ? `${text}: ${what}` : text, true, Date.now()));
}

const PULL = 48;
const BAR = 46;
const EAR = 11;

/** The whole outline as one line: along the screen's edge, down one side, round, and back up. The curves
 *  tighten and loosen gradually, so nothing bumps where a straight part begins. `x` is from the middle. */
function outline(w: number, h: number) {
  const x = w / 2, y = 0.75, r = Math.min(19 + Math.max(0, h - BAR) * 0.16, 34, h - EAR - y), k = r * 0.28, e = EAR * 0.3;
  return `M${-x - EAR} ${y}C${-x - e} ${y} ${-x} ${y + e} ${-x} ${y + EAR}V${h - r}C${-x} ${h - k} ${-x + k} ${h} ${-x + r} ${h}H${x - r}C${x - k} ${h} ${x} ${h - k} ${x} ${h - r}V${y + EAR}C${x} ${y + e} ${x + e} ${y} ${x + EAR} ${y}`;
}

const still = () => matchMedia("(prefers-reduced-motion: reduce)").matches;

/** Moves the shape like something with weight: it keeps its speed when the goal changes half-way, and
 *  carries on from the hand that let it go. Writes to the page directly, without React in between. */
class Shape {
  w = 0; h = 0; vw = 0; vh = 0;
  goal = { w: 0, h: 0 };
  held = false;
  private raf = 0;
  private at = 0;
  constructor(private box: HTMLElement, private lines: SVGPathElement[], private rest: () => void) {}
  aim(w: number, h: number) {
    this.goal = { w, h };
    if (!this.w || still()) {
      [this.w, this.h, this.vw, this.vh] = [w, h, 0, 0];
      if (!this.held) (this.draw(), this.rest());
    } else if (!this.held && !this.raf) {
      this.at = performance.now();
      this.raf = requestAnimationFrame(this.step);
    }
  }
  hold(w: number, h: number, speed: number) {
    cancelAnimationFrame(this.raf);
    [this.raf, this.held, this.w, this.h, this.vw, this.vh] = [0, true, w, h, 0, speed];
    this.draw();
  }
  letGo() {
    this.held = false;
    this.aim(this.goal.w, this.goal.h);
  }
  stop() {
    cancelAnimationFrame(this.raf);
    this.raf = 0;
  }
  private step = (now: number) => {
    // Small fixed steps: the same movement on every screen, and after a tab was asleep.
    for (let left = Math.min(now - this.at, 64) / 1000; left > 0; left -= 0.002) {
      const t = Math.min(left, 0.002);
      this.vw += ((this.goal.w - this.w) * 340 - this.vw * 27) * t;
      this.vh += ((this.goal.h - this.h) * 340 - this.vh * 29) * t;
      this.w += this.vw * t;
      this.h += this.vh * t;
    }
    this.at = now;
    const done = Math.abs(this.goal.w - this.w) + Math.abs(this.goal.h - this.h) < 0.2 && Math.abs(this.vw) + Math.abs(this.vh) < 4;
    if (done) [this.w, this.h, this.vw, this.vh] = [this.goal.w, this.goal.h, 0, 0];
    this.draw();
    this.raf = done ? 0 : requestAnimationFrame(this.step);
    if (done) this.rest();
  };
  private draw() {
    const h = Math.max(this.h, 30);
    this.box.style.width = `${this.w}px`;
    this.box.style.height = `${h}px`;
    const d = outline(this.w, h);
    this.lines.forEach((l, i) => l.setAttribute("d", i === 1 ? `${d}V-2H${-this.w / 2 - EAR}Z` : d));
  }
}

export function Notch({ onSettings }: { onSettings: () => void }) {
  const c = useCluster();
  const free = useSession().data?.enterprise === false;
  const licence = useLicence().data;
  const ending = licenceWarning(licence) != null;
  // A trial shows its days the whole time, like the trial products people know.
  const trial = licence?.state === "active" && licence.plan === "Trial";
  const o = useOverview(c.id);
  const br = useBrokers(c.id).data?.brokers;
  const live = useLive(c.id);
  const mv = useQuery({ queryKey: [c.id, "moves"], queryFn: () => api<{ moving: Moving[] }>(`/clusters/${enc(c.id)}/moves`), refetchInterval: 10000, enabled: (o.data?.brokers ?? 1) > 1 });
  const done = useSyncExternalStore((s) => (subs.add(s), () => subs.delete(s)), () => result);
  const dark = useDark();
  const path = useRouterState({ select: (s) => s.location.pathname });
  const [open, setOpen] = useState(false);
  const [over, setOver] = useState(false);
  const [shown, setShown] = useState(false); // what is inside stays until the shape has closed over it
  const from = useRef<{ y: number; h: number; last: number; t: number; v: number } | null>(null);
  const pulled = useRef(false);
  const box = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);

  const svg = useRef<SVGSVGElement>(null);
  const left = useRef<HTMLSpanElement>(null);
  const right = useRef<HTMLSpanElement>(null);
  const more = useRef<HTMLDivElement>(null);
  const shape = useRef<Shape | null>(null);
  const now = useRef({ open, over });

  useLayoutEffect(() => {
    shape.current = new Shape(box.current!, [...svg.current!.querySelectorAll("path")], () => !now.current.open && setShown(false));
    addEventListener("resize", aim);
    // Fonts, longer words, a new problem while open: whatever changes size inside, the shape follows.
    const see = new ResizeObserver(aim);
    [left, right].forEach((x) => see.observe(x.current!));
    return () => {
      shape.current?.stop();
      see.disconnect();
      removeEventListener("resize", aim);
    };
  }, []);
  const aim = () => {
    const { open, over } = now.current;
    const wings = 2 * Math.max(left.current!.offsetWidth, right.current!.offsetWidth) + 92 + 52;
    const w = Math.min(Math.max(wings, open ? 500 : 280) + (over && !open ? 10 : 0), innerWidth - 40);
    shape.current?.aim(2 * Math.round(w / 2), open ? BAR + (more.current?.offsetHeight ?? 0) : BAR + (over ? 3 : 0));
  };

  useEffect(() => setOpen(false), [path]);
  useEffect(() => {
    if (!open) return;
    const away = (e: Event) => !box.current?.contains(e.target as Node) && setOpen(false);
    const esc = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return;
      setOpen(false);
      button.current?.focus();
    };
    addEventListener("pointerdown", away);
    addEventListener("keydown", esc);
    return () => {
      removeEventListener("pointerdown", away);
      removeEventListener("keydown", esc);
    };
  }, [open]);

  const fenced = br?.filter((b) => b.fenced).length ?? 0;
  const h = useHealth(c);
  const news = useNews();
  const issues = fresh(news, h?.issues ?? []);
  const n = issues.length;
  const aside = (h?.issues.length ?? 0) - n;
  const waiting = open ? 0 : unseen(news);
  // Every look at the cluster is compared with the one before. A new problem says so here, on any page.
  const at = h?.ready && !o.error ? JSON.stringify(h.issues) : "";
  useEffect(() => {
    if (!at) return;
    let before = 0, after = 0, ok = true;
    change((s) => {
      const t = look(s, JSON.parse(at), Date.now());
      [before, after, ok] = [unseen(s), unseen(t), t.notes[0]?.ok ?? true];
      return t;
    });
    if (after > before && !result) show(ok ? "Problem solved" : "New problem", ok);
  }, [at]);
  useEffect(() => {
    if (open) change((s) => ({ ...s, seen: Date.now() }));
  }, [open, news.notes.length]);
  const moving = mv.data?.moving.length ?? 0;
  const [level, text] = done
    ? [done.ok ? "done" : "bad", done.text]
    : o.error
      ? ["bad", "Not answering"]
      : !h || !live.connected
        ? ["off", "Connecting"]
        : n
          ? [issues.some((i) => i.bad) ? "bad" : "warn", plural(n, "problem")]
          : moving
            ? ["wind", `Moving ${moving}`]
            : aside
              ? ["seen", "No new problems"]
              : ["ok", "All working"];
  const last = live.samples[live.samples.length - 1];

  const down = (e: PointerEvent<HTMLButtonElement>) => {
    if (e.button || !shape.current) return;
    from.current = { y: e.clientY, h: shape.current.h, last: e.clientY, t: e.timeStamp, v: 0 };
    pulled.current = false;
    e.currentTarget.setPointerCapture(e.pointerId);
  };
  const move = (e: PointerEvent) => {
    const f = from.current;
    if (!f) return;
    // Down opens it, up closes it; the other way it only gives a little.
    const d = (e.clientY - f.y) * (open === e.clientY < f.y ? 1 : 0.15);
    if (Math.abs(d) > 4) pulled.current = true;
    if (!pulled.current) return;
    if (e.timeStamp > f.t) f.v = f.v * 0.6 + ((e.clientY - f.last) / (e.timeStamp - f.t)) * 400;
    [f.last, f.t] = [e.clientY, e.timeStamp];
    // Gets heavier the further it goes, and thinner as it stretches.
    const go = open ? d : d < PULL ? d : PULL + (d - PULL) * 0.3;
    shape.current!.hold(shape.current!.goal.w - (open ? 0 : Math.max(0, go) * 0.12), f.h + go, f.v);
  };
  const up = (e: PointerEvent) => {
    const f = from.current;
    from.current = null;
    if (!f || !pulled.current) return;
    const d = e.clientY - f.y;
    if (e.type === "pointerup" && (open ? d < -PULL : d >= PULL)) setOpen(!open);
    shape.current!.letGo();
  };
  const settings = (
    <button className={st.tool} title="Settings" aria-label="Settings" onClick={() => (setOpen(false), onSettings())}>
      <Icon name="settings" />
    </button>
  );
  // The one gold thing: Enterprise for those without it, and the licence when it is about to end.
  const label = free
    ? "Try Enterprise"
    : licence?.state === "none"
      ? "Activate licence"
      : trial
        ? `Trial · ${licence.days_left ? `${licence.days_left} ${licence.days_left === 1 ? "day" : "days"} left` : "last day"}`
        : ending
          ? "Renew licence"
          : null;
  const enterprise = label && (
    <Link to="/c/$cluster/licence" params={{ cluster: c.id }} className={`${st.try} gold`}>
      {label}
    </Link>
  );
  useLayoutEffect(() => {
    now.current = { open, over };
    if (open && !shown) return setShown(true);
    aim();
  });
  useLayoutEffect(() => {
    if (!shown) return;
    const see = new ResizeObserver(aim);
    see.observe(more.current!);
    return () => see.disconnect();
  }, [shown]);
  return (
    <div
      ref={box}
      role="region"
      aria-label="Cluster status"
      className={`${st.notch} ${open ? st.open : ""}`}
      onPointerEnter={(e) => e.pointerType === "mouse" && setOver(true)}
      onPointerLeave={() => setOver(false)}
    >
      <svg ref={svg} className={st.shape} aria-hidden="true">
        <path className={st.glow} />
        <path className={st.fill} />
        <path className={st.line} />
      </svg>
      <button
        ref={button}
        className={st.bar}
        aria-expanded={open}
        aria-label={`Cluster status: ${text}${waiting ? `, ${waiting} new` : ""}`}
        onPointerDown={down}
        onPointerMove={move}
        onPointerUp={up}
        onPointerCancel={up}
        onClick={() => (pulled.current ? (pulled.current = false) : setOpen(!open))}
      />
      <div className={st.face}>
        <span className={st.left}>
          <span ref={left}>
            {LOGO}
            {!done && <i className={`${st.light} ${st[`d-${level}`] ?? ""}`} />}
            <b key={text} className={level === "bad" ? st.failed : ""}>
              {done && <Icon name={done.ok ? "ok" : "warn"} />}
              {text}
            </b>
            {waiting > 0 && !done && <em>{waiting}</em>}
          </span>
        </span>
        <span className={st.rate} title="Messages coming in each second">
          {last && h && live.connected && !o.error && <>{short(last.in[0])} <small>msg/s</small></>}
        </span>
        <span className={st.right}>
          <span ref={right}>
            <button className={st.tool} title={dark ? "Light" : "Dark"} aria-label={dark ? "Switch to light" : "Switch to dark"} onClick={() => setTheme(dark ? "light" : "dark")}>
              <Icon key={String(dark)} name={dark ? "sun" : "moon"} />
            </button>
            {settings}
            {enterprise}
          </span>
        </span>
      </div>
      <span className={st.sr} role="status">{done?.text}</span>
      {shown && (
        <div className={st.clip} inert={!open}>
          <div ref={more} className={st.more}>
            <div className={st.head}>
              <h2>{n ? (n === 1 ? "One problem to look at" : `${n} problems to look at`) : o.error ? "The cluster does not answer" : !h ? "Asking the cluster" : aside ? "No new problems" : "Everything is working"}</h2>
              {(n > 0 || news.notes.length > 0) && <button className={st.clear} onClick={() => change((s) => clear(s, h?.issues ?? [], Date.now()))}>Clear all</button>}
            </div>
            {o.data && !o.error && <p>{o.data.brokers - fenced} of {plural(o.data.brokers, "broker")} working</p>}
            {issues.slice(0, 4).map((i) => (
              <Link key={i.id} to={i.to}>
                <span>{i.text}</span>
                <b>{i.label}</b>
              </Link>
            ))}
            {aside > 0 && (
              <p className={st.by}>
                {plural(aside, "cleared problem")} still there.
                <button onClick={() => change((s) => ({ ...s, cleared: {} }))}>Show again</button>
              </p>
            )}
            {moving > 0 && (
              <Link to="/c/$cluster/moves" params={{ cluster: c.id }}>
                <span>Moving {plural(moving, "partition")} between brokers</span>
                <b>See progress</b>
              </Link>
            )}
            {news.notes.length > 0 && (
              <section>
                <h3>Notifications</h3>
                <ul tabIndex={0} aria-label="Notifications">
                  {news.notes.map((x, k) => (
                    <li key={`${x.at} ${k}`} className={x.ok ? "" : st.failed}>
                      <Icon name={x.ok ? "ok" : "warn"} />
                      <span>{x.text}</span>
                      <time>{ago(x.at)}</time>
                    </li>
                  ))}
                </ul>
              </section>
            )}
            {last && (
              <dl>
                <div><dt>Coming in</dt><dd>{short(last.in[0])} <small>per second</small></dd></div>
                <div><dt>Going out</dt><dd>{short(last.out[0])} <small>per second</small></dd></div>
              </dl>
            )}
            <div className={st.foot}>
              <Tones />
              {settings}
              {enterprise}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
