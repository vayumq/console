// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Small shared pieces: sparkline, JSON view, sortable tables, dialogs, errors.

import { useEffect, useMemo, useState, type ReactNode } from "react";
import { ApiError } from "./api";

/** A line (and light area) over `values`, scaled to `max` (default: the largest value). */
export function Spark({ values, width = 240, height = 54, max }: { values: number[]; width?: number; height?: number; max?: number }) {
  if (values.length < 2) return <svg width={width} height={height} aria-hidden="true" />;
  const m = max ?? Math.max(1e-9, ...values) * 1.15;
  const pts = values.map((v, i) => `${((i / (values.length - 1)) * width).toFixed(1)},${(height - (Math.max(0, v) / m) * (height - 2) - 1).toFixed(1)}`).join(" ");
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none" aria-hidden="true" style={{ display: "block", width: "100%" }}>
      <polygon points={`0,${height} ${pts} ${width},${height}`} fill="rgba(255,153,51,.10)" />
      <polyline points={pts} fill="none" stroke="#E8590C" strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

/** Pretty JSON with keys, strings and literals coloured; anything else as plain text. */
export function JsonText({ text }: { text: string }) {
  const parts = useMemo(() => {
    let pretty = text;
    try {
      pretty = JSON.stringify(JSON.parse(text), null, 2);
    } catch {
      return [text];
    }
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
    <th className={`sort${right ? " r" : ""}`} onClick={() => (k === key ? setDown(!down) : (setKey(k), setDown(false)))} aria-sort={k === key ? (down ? "descending" : "ascending") : "none"}>
      {label}
      {k === key ? (down ? " ↓" : " ↑") : ""}
    </th>
  );
  return { sorted, th, key, down };
}

export function ErrorNote({ error }: { error: unknown }) {
  if (!error) return null;
  const msg = error instanceof ApiError || error instanceof Error ? error.message : String(error);
  return <div className="note bad">{msg}</div>;
}

export function Modal({ title, onClose, children, wide }: { title: string; onClose: () => void; children: ReactNode; wide?: boolean }) {
  useEffect(() => {
    const k = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    addEventListener("keydown", k);
    return () => removeEventListener("keydown", k);
  }, [onClose]);
  return (
    <div className="modal-back" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className={`modal${wide ? " wide" : ""}`} role="dialog" aria-modal="true" aria-label={title}>
        <div className="modal-h">
          <b>{title}</b>
          <button className="link dim" onClick={onClose}>
            esc
          </button>
        </div>
        {children}
      </div>
    </div>
  );
}

export function download(name: string, text: string, type: string) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
