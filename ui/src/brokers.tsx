// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Brokers: the list, and the settings of the one picked in it.

import { useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Broker, type Config } from "./api";
import { announce } from "./notch";
import { PathBar, useCluster, useOverview, useRowKeys } from "./shell";
import { useBrokers } from "./overview";
import { Configs } from "./configs";
import { ErrorNote, Modal, Tile, Loading } from "./ui";
import { bytes, int, plural, uptime } from "./format";
import st from "./brokers.module.css";

export function Brokers() {
  const c = useCluster();
  const b = useBrokers(c.id);
  const ov = useOverview(c.id);
  const rows = [...(b.data?.brokers ?? [])].sort((x, y) => x.id - y.id);
  const [sel, setSel] = useRowKeys(rows.length, () => {});
  const picked = rows[Math.max(sel, 0)];
  const id = picked?.id;
  const resting = rows.find((x) => x.maintenance);
  const [ask, setAsk] = useState<Broker | null>(null);
  const cfg = useQuery({
    queryKey: [c.id, "broker", id],
    queryFn: () => api<{ configs: Config[] }>(`/clusters/${enc(c.id)}/brokers/${id}`),
    enabled: id != null && !picked.fenced,
  });
  const up = new Map((ov.data?.nodes ?? []).map((n) => [n.node_id, n.uptime_s]));
  // Missing from brokers up to 0.8.1, null on a single one.
  const repair = (ov.data?.nodes ?? []).map((n) => n.auto_repair_after_secs).filter((s) => s != null);
  // Only a VayuMQ cluster with an admin port reports these; without one the columns are left out.
  const disks = rows.some((x) => x.disk_total);
  const ups = rows.some((x) => up.get(x.id) != null);
  return (
    <>
      <PathBar parts={["brokers"]} meta={b.data ? `${plural(rows.length, "broker")}, the controller is broker ${b.data.controller}` : ""} />
      <div className="page">
        {b.error ? <ErrorNote error={b.error} retry={b.refetch} /> : !b.data && <Loading />}
        {resting && <Resting b={resting} />}
        {rows.length > 0 && (
          <div className="box scroll" tabIndex={0}>
            <table className="t">
              <thead>
                <tr>
                  <th>broker</th>
                  <th>state</th>
                  <th className="r" title="Partitions this broker leads: it takes their reads and writes">
                    leaders
                  </th>
                  <th className="r" title="Copies (replicas) of partitions on this broker">
                    copies
                  </th>
                  <th className="r">stored</th>
                  {disks && <th>disk used</th>}
                  {ups && <th className="r">running for</th>}
                </tr>
              </thead>
              <tbody>
                {rows.map((x, i) => (
                  <tr key={x.id} className={`click ${x.id === id ? "sel" : ""}`} onClick={() => setSel(i)}>
                    <td className="trunc">
                      <div className="name">
                        <Tile icon="broker" />
                        <div>
                          <button className={st.pick} aria-pressed={x.id === id} title="Show the settings of this broker">
                            Broker {x.id}
                          </button>
                          <small>
                            {x.host ? `${x.host}:${x.port}` : "no answer"}
                            {x.rack && `, rack ${x.rack}`}
                          </small>
                        </div>
                      </div>
                    </td>
                    <td className={st.states}>
                      <span className={`pill ${x.fenced ? "bad" : "ok"}`}>{x.fenced ? "off" : "serving"}</span>
                      {x.maintenance && <span className="pill warn">out for a restart</span>}
                      {x.stores_only && (
                        <span className="pill" title="It holds data like any other broker, but never becomes the controller. It can stop without affecting that vote.">
                          stores data only
                        </span>
                      )}
                      {x.controller && <span className="pill">controller</span>}
                    </td>
                    <td className="n">{int(x.leaders)}</td>
                    <td className="n">{int(x.replicas)}</td>
                    <td className="n">
                      <b>{bytes(x.bytes)}</b>
                    </td>
                    {disks && <td className={st.disk}>
                      {x.disk_total && x.disk_usable != null ? (
                        <>
                          {bytes(x.disk_usable)} free of {bytes(x.disk_total)}
                          <span className="meter">
                            <i style={{ width: `${(1 - x.disk_usable / x.disk_total) * 100}%` }} />
                          </span>
                        </>
                      ) : (
                        <span className="dim">not reported</span>
                      )}
                    </td>}
                    {ups && <td className="n">{uptime(up.get(x.id))}</td>}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {repair.length > 0 && rows.length > 1 && (
          <p className="dim">
            {repair.every((s) => s === 0)
              ? "Self-repair is off. When a broker stays off, its copies are not made again on the others. Start the brokers with --auto-repair-after-secs to turn it on."
              : repair.some((s) => s !== repair[0])
                ? "Self-repair is not set the same on every broker, so it depends on which one is the controller. Give all of them the same --auto-repair-after-secs."
                : `Self-repair is on. When a broker stays off for ${uptime(repair[0])}, its copies are made again on the other brokers.`}
          </p>
        )}
        {b.data?.apis && (
          <details className="dim">
            <summary>{plural(b.data.apis.length, "Kafka API")} in use</summary>
            <p className={st.apis}>{b.data.apis.join(", ")}</p>
          </details>
        )}
        {picked && (
          <div className={st.head}>
            <h2 className={st.title}>Settings of broker {id}</h2>
            {/* null: this cluster has no maintenance mode. */}
            {picked.maintenance === false && rows.length > 1 && c.writes && c.manages && (
              <button className="btn" disabled={!!resting || !!picked.fenced} title={resting ? `Broker ${resting.id} is out already. One at a time.` : ""} onClick={() => setAsk(picked)}>
                Restart safely
              </button>
            )}
          </div>
        )}
        {ask && <Rest b={ask} onClose={() => setAsk(null)} />}
        {cfg.error ? <ErrorNote error={cfg.error} retry={cfg.refetch} /> : picked?.fenced ? <p className="dim">They show again once the broker answers.</p> : cfg.data ? <Configs configs={cfg.data.configs} edit={null} queryKey={[c.id, "broker", id]} /> : id != null && <Loading of="the broker" />}
      </div>
    </>
  );
}

function useMaintenance() {
  const c = useCluster();
  const qc = useQueryClient();
  return async (id: number, on: boolean) => {
    await api(`/clusters/${enc(c.id)}/brokers/${id}/maintenance`, "POST", { on });
    announce(on ? "Moving work away" : "Back at work", `Broker ${id}`);
    await qc.invalidateQueries({ queryKey: [c.id] });
  };
}

function Rest({ b, onClose }: { b: Broker; onClose: () => void }) {
  const set = useMaintenance();
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const go = async () => {
    setBusy(true);
    setErr(null);
    try {
      await set(b.id, true);
      onClose();
    } catch (x) {
      setErr(x);
      setBusy(false);
    }
  };
  return (
    <Modal title={`Restart broker ${b.id} safely`} onClose={onClose}>
      <div className="form">
        <p>The other brokers take over its work first, so apps keep running while it restarts. The console does not restart it for you.</p>
        <ol className={st.steps}>
          <li>Broker {b.id} hands {plural(b.leaders, "partition")} to the others.</li>
          <li>When this page says it is safe, restart it.</li>
          <li>Come back here and give it work again.</li>
        </ol>
        <ErrorNote error={err} />
        <div className="row">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button type="button" className="btn go" disabled={busy} onClick={go}>
            Move its work away
          </button>
        </div>
      </div>
    </Modal>
  );
}

/** Shown on top until the broker works again, also to people who may not change it. */
function Resting({ b }: { b: Broker }) {
  const c = useCluster();
  const set = useMaintenance();
  const [err, setErr] = useState<unknown>(null);
  const [title, text] = b.fenced
    ? [`Broker ${b.id} is off`, "The others do its work. When it is running again, give it work here."]
    : b.leaders
      ? [`Broker ${b.id} is handing over its work`, `${plural(b.leaders, "partition")} left. Do not restart it yet.`]
      : [`Broker ${b.id} can be restarted now`, "The others do its work. When it is back, give it work here."];
  return (
    <section className={`box ${st.rest}`} role="status">
      <div>
        <h2>{title}</h2>
        <p>{text}</p>
        <ErrorNote error={err} />
      </div>
      {c.writes && c.manages && (
        <button className="btn" onClick={() => (setErr(null), set(b.id, false).catch(setErr))}>
          Give it work again
        </button>
      )}
    </section>
  );
}
