// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Long lists, a page at a time.

import { useEffect, useRef, useState } from "react";
import { int } from "./format";
import { useUrl } from "./shell";

const SIZES = [25, 50, 100, 250];
const KEY = "vayu-rows";
const saved = () => {
  const n = Number(localStorage.getItem(KEY));
  return SIZES.includes(n) ? n : 50;
};

/** The rows of the current page, and the bar that turns it. The page is in the address, so that coming back from
 *  a row lands where you left. `view` is what decides which rows there are and their order: when it changes, the
 *  list starts from the top again. `name` is for a second list on the same page. */
export function usePage<T>(rows: T[], view: string, name = "page") {
  const [at, setAt] = useUrl(name, "1");
  const [size, setSize] = useState(saved);
  const pages = Math.max(1, Math.ceil(rows.length / size));
  const page = Math.min(Math.max(1, Math.floor(Number(at)) || 1), pages);
  const first = (page - 1) * size;
  const seen = useRef(view);
  const bar = useRef<HTMLElement>(null);
  useEffect(() => {
    if (seen.current === view) return;
    seen.current = view;
    if (at !== "1") setAt("1");
  });
  const turn = (n: number) => {
    setAt(String(n));
    bar.current?.parentElement?.scrollIntoView({ block: "nearest" });
  };
  const resize = (n: number) => {
    localStorage.setItem(KEY, String(n));
    setSize(n);
    setAt(String(Math.floor(first / n) + 1)); // the first row on screen stays on screen
  };
  const pager = rows.length > SIZES[0] && (
    <nav ref={bar} className="pager" aria-label="Pages of this list">
      <span role="status">
        {int(first + 1)} to {int(Math.min(first + size, rows.length))} of {int(rows.length)}
      </span>
      <select aria-label="Rows per page" value={size} onChange={(e) => resize(Number(e.target.value))}>
        {SIZES.map((n) => (
          <option key={n} value={n}>
            {n} per page
          </option>
        ))}
      </select>
      <button type="button" className="btn sm" disabled={page === 1} onClick={() => turn(page - 1)}>
        Previous
      </button>
      <button type="button" className="btn sm" disabled={page === pages} onClick={() => turn(page + 1)}>
        Next
      </button>
    </nav>
  );
  return { shown: rows.slice(first, first + size), pager, page };
}

/** The cluster has more than the server sends in one list. */
export const Capped = ({ shown, total, what }: { shown: number; total: number; what: string }) =>
  total > shown ? (
    <div className="note">
      This cluster has {int(total)} {what}. This list, its search and its counts cover the first {int(shown)}.
    </div>
  ) : null;
