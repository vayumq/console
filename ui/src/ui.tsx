// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Small shared pieces: charts, JSON view, sortable tables, dialogs, errors.

import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { ApiError } from "./api";
import { Icon, type IconName } from "./icons";

type Line = { values: number[]; color?: string };
/** Lines over the same time and scale, the first one with a soft area below it. */
export function Chart({ lines, height = 54, label }: { lines: Line[]; height?: number; label?: string }) {
  const W = 600;
  const top = Math.max(1e-9, ...lines.flatMap((l) => l.values)) * 1.15;
  const path = (v: number[]) => v.map((y, i) => `${((i / (v.length - 1)) * W).toFixed(1)},${(height - 2 - (Math.max(0, y) / top) * (height - 4)).toFixed(1)}`).join(" ");
  return (
    <svg viewBox={`0 0 ${W} ${height}`} height={height} preserveAspectRatio="none" role={label ? "img" : undefined} aria-label={label} aria-hidden={label ? undefined : true} style={{ display: "block", width: "100%" }}>
      {height > 100 && [0.25, 0.5, 0.75].map((y) => <path key={y} d={`M0 ${height * y}H${W}`} stroke="var(--rule-2)" vectorEffect="non-scaling-stroke" />)}
      {lines.map((l, i) => l.values.length > 1 && (
        <g key={i}>
          {i === 0 && <polygon points={`0,${height} ${path(l.values)} ${W},${height}`} fill={l.color ?? "var(--saffron)"} opacity={0.07} />}
          <polyline points={path(l.values)} fill="none" stroke={l.color ?? "var(--saffron)"} strokeWidth={2.2} strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
        </g>
      ))}
    </svg>
  );
}

/** The small coloured square with an icon in front of a name. */
export const Tile = ({ icon }: { icon: IconName }) => (
  <span className="tile">
    <Icon name={icon} />
  </span>
);

/** Indented JSON, or null when `text` is not JSON. Tokens are kept as written: JSON.parse would
    round numbers above 2^53. */
export function prettyJson(text: string): string | null {
  try {
    JSON.parse(text);
  } catch {
    return null;
  }
  const tokens = text.match(/"(?:\\.|[^"\\])*"|[{}[\],:]|[^\s{}[\],:"]+/g) ?? [];
  let out = "";
  let depth = 0;
  const line = () => "\n" + "  ".repeat(depth);
  tokens.forEach((t, i) => {
    const empty = /[{[]/.test(tokens[i - 1] ?? "") && tokens[i - 1].length === 1;
    if (t === "{" || t === "[") {
      depth++;
      out += t + (/^[}\]]$/.test(tokens[i + 1]) ? "" : line());
    } else if (t === "}" || t === "]") {
      depth--;
      out += (empty ? "" : line()) + t;
    } else out += t === "," ? t + line() : t === ":" ? ": " : t;
  });
  return out;
}

/** Pretty JSON with keys, strings and literals coloured; anything else as plain text. */
export function JsonText({ text }: { text: string }) {
  const parts = useMemo(() => {
    const pretty = prettyJson(text);
    if (pretty == null) return [text];
    const out: ReactNode[] = [];
    const re = /("(?:\\.|[^"\\])*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b/g;
    let at = 0;
    for (let m; (m = re.exec(pretty)); ) {
      out.push(pretty.slice(at, m.index));
      const cls = m[1] ? (m[2] ? "j-k" : "j-s") : m[3] ? "j-n" : "j-l";
      out.push(
        <span key={m.index} className={cls}>
          {m[1] ?? m[0]}
        </span>,
      );
      if (m[2]) out.push(m[2]);
      at = m.index + m[0].length;
    }
    out.push(pretty.slice(at));
    return out;
  }, [text]);
  return <>{parts}</>;
}

/** Sort rows by a column; click the same column again to flip the order. */
export function useSort<T>(rows: T[], initial: keyof T & string, desc = false) {
  const [key, setKey] = useState<keyof T & string>(initial);
  const [down, setDown] = useState(desc);
  const sorted = useMemo(() => {
    const r = [...rows].sort((a, b) => {
      const x = a[key] as unknown, y = b[key] as unknown;
      if (typeof x === "number" || typeof y === "number") return Number(x ?? -1) - Number(y ?? -1);
      return String(x ?? "").localeCompare(String(y ?? ""));
    });
    return down ? r.reverse() : r;
  }, [rows, key, down]);
  const th = (k: keyof T & string, label: string, right = false) => (
    <th className={`sort${right ? " r" : ""}`} aria-sort={k === key ? (down ? "descending" : "ascending") : "none"}>
      <button type="button" onClick={() => (k === key ? setDown(!down) : (setKey(k), setDown(right)))}>
        {label}
        {k === key ? (down ? " ↓" : " ↑") : ""}
      </button>
    </th>
  );
  return { sorted, th, key, down };
}

/** A row of facts at the top of a screen: label above value. */
export function Facts({ rows }: { rows: [label: string, value: ReactNode, title?: string][] }) {
  return (
    <dl className="facts">
      {rows.map(([l, v, title]) => (
        <div key={l} title={title}>
          <dt>{l}</dt>
          <dd>{v}</dd>
        </div>
      ))}
    </dl>
  );
}

export function ErrorNote({ error, retry }: { error: unknown; retry?: () => Promise<unknown> }) {
  const [busy, setBusy] = useState(false);
  if (!error) return null;
  const msg = error instanceof ApiError || error instanceof Error ? error.message : String(error);
  if (!retry) return <div className="note bad">{msg}</div>;
  return (
    <div className="note bad again">
      <span>{msg}</span>
      <button type="button" className="btn sm" disabled={busy} aria-busy={busy} onClick={() => (setBusy(true), retry().finally(() => setBusy(false)))}>
        Try again
      </button>
    </div>
  );
}

/** The shape of what is on its way. It waits a moment before it shows, so a quick answer does not flicker. */
export const Loading = ({ rows = 6, of = "the cluster", bare }: { rows?: number; of?: string; bare?: boolean }) => (
  <div className={bare ? "loading" : "box loading"} role="status" aria-label={`Asking ${of}`}>
    {Array.from({ length: rows }, (_, i) => (
      <div key={i}>
        <i />
        <i />
        <i />
        <i />
      </div>
    ))}
  </div>
);

/** One of the 3D pictures in public/pics. They only repeat what the words beside them say. */
export type PicName = "topic" | "message" | "group" | "schema" | "plug" | "search" | "lock" | "offline" | "clock" | "spread" | "only" | "empty" | "copies";
export const Pic = ({ name }: { name: PicName }) => <img className="pic" src={`/pics/${name}.webp`} alt="" draggable={false} />;

/** Where there is nothing to show yet: what will be here, and how to get it. */
export function Empty({ pic, title, children, bare, whole }: { pic: PicName; title: string; children?: ReactNode; bare?: boolean; /** It is the whole page, so this is its heading. */ whole?: boolean }) {
  return (
    <div className={bare ? "nothing" : "box nothing"}>
      <Pic name={pic} />
      {whole ? <h1>{title}</h1> : <h2>{title}</h2>}
      {children}
    </div>
  );
}

/** Instead of a page, when the thing in the address is not there. */
export const Missing = ({ what, name, children }: { what: string; name: string; children: ReactNode }) => (
  <Empty pic="search" title={`There is no ${what} called “${name}”`}>
    <p>It may have been deleted, or the address is wrong.</p>
    {children}
  </Empty>
);
export const isMissing = (e: unknown) => e instanceof ApiError && e.status === 404;

export function Modal({ title, onClose, children, wide, sheet, bare }: { title: string; onClose: () => void; children: ReactNode; wide?: boolean; /** At the side, for work that needs room. */ sheet?: boolean; /** Without the title bar. */ bare?: boolean }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const d = ref.current!;
    const before = document.activeElement as HTMLElement | null;
    d.showModal();
    // Start in the first field, or on the dialog itself, never on the close button.
    (d.querySelector<HTMLElement>(".modal-b :is(input, select, textarea):not(:disabled)") ?? d).focus();
    return () => {
      d.close();
      before?.focus();
    };
  }, []);
  return (
    <dialog
      ref={ref}
      className={`modal${wide ? " wide" : ""}${sheet ? " sheet" : ""}`}
      role="dialog"
      aria-label={title}
      tabIndex={-1}
      onCancel={(e) => {
        // A file picker inside the dialog sends its own cancel event.
        if (e.target !== e.currentTarget) return;
        e.preventDefault();
        onClose();
      }}
      onMouseDown={(e) => {
        const r = e.currentTarget.getBoundingClientRect();
        const outside = e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
        if (e.target === e.currentTarget && outside) onClose();
      }}
    >
      {!bare && <div className="modal-h">
        <h2>{title}</h2>
        <button type="button" className="btn sm icon" onClick={onClose} aria-label="Dismiss" title="Close (Esc)">
          <Icon name="close" />
        </button>
      </div>}
      <div className="modal-b">{children}</div>
    </dialog>
  );
}

/** Copy text. Browsers offer navigator.clipboard only on https and localhost; a console is often neither. */
async function copyText(text: string) {
  if (navigator.clipboard) return navigator.clipboard.writeText(text);
  const put = (e: ClipboardEvent) => {
    e.clipboardData!.setData("text/plain", text);
    e.preventDefault();
  };
  document.addEventListener("copy", put, { once: true });
  const ok = document.execCommand("copy");
  document.removeEventListener("copy", put);
  if (!ok) throw new Error("the browser refused to copy");
}

export function Copy({ text, label = "Copy", title }: { text: string; label?: string; title?: string }) {
  const [said, setSaid] = useState("");
  const say = (s: string) => {
    setSaid(s);
    setTimeout(() => setSaid(""), 1500);
  };
  return (
    <button type="button" className="btn sm" title={title} onClick={() => copyText(text).then(() => say("Copied"), () => say("Could not copy"))}>
      <Icon name={said === "Copied" ? "ok" : "copy"} />
      <span aria-live="polite">{said || label}</span>
    </button>
  );
}

export function download(name: string, text: string, type: string) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
