// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Brokers: the list, and one broker's configs.

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api, enc, type Config } from "./api";
import { PathBar, useCluster, useOverview } from "./shell";
import { useBrokers } from "./overview";
import { Configs } from "./topic";
import { ErrorNote } from "./ui";
import { bytes, int, uptime } from "./format";

export function Brokers() {
  const c = useCluster();
  const b = useBrokers(c.id);
  const ov = useOverview(c.id);
  const [sel, setSel] = useState<number | null>(null);
  const id = sel ?? b.data?.brokers[0]?.id;
  const cfg = useQuery({
    queryKey: [c.id, "broker", id],
    queryFn: () => api<{ configs: Config[] }>(`/clusters/${enc(c.id)}/brokers/${id}`),
    enabled: id != null,
  });
  const up = new Map((ov.data?.nodes ?? []).map((n) => [n.node_id, n.uptime_s]));
  return (
    <>
      <PathBar parts={["brokers"]} meta={b.data ? `${b.data.brokers.length} · controller ${b.data.controller}` : ""} />
      <div style={{ padding: "18px 20px 0" }}>
        <ErrorNote error={b.error} />
        <table className="t">
          <thead>
            <tr>
              <th>id</th>
              <th>address</th>
              <th>rack</th>
              <th className="r">leaders</th>
              <th className="r">replicas</th>
              <th className="r">stored</th>
              <th className="r">disk free</th>
              <th className="r">disk size</th>
              <th className="r">up</th>
              <th>state</th>
            </tr>
          </thead>
          <tbody>
            {(b.data?.brokers ?? []).map((x) => (
              <tr key={x.id} className={`click ${x.id === id ? "sel" : ""}`} onClick={() => setSel(x.id)}>
                <td className="mono">{x.id}</td>
                <td className="mono small">
                  {x.host}:{x.port}
                </td>
                <td className="dim">{x.rack ?? "–"}</td>
                <td className="n">{int(x.leaders)}</td>
                <td className="n">{int(x.replicas)}</td>
                <td className="n">{bytes(x.bytes)}</td>
                <td className="n">{bytes(x.disk_usable)}</td>
                <td className="n">{bytes(x.disk_total)}</td>
                <td className="n">{uptime(up.get(x.id))}</td>
                <td className={x.fenced ? "bad" : "dim"}>{[x.controller && "controller", x.fenced ? "fenced" : "serving", x.maintenance && "maintenance"].filter(Boolean).join(" · ")}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {b.data?.apis && (
          <p className="small dim" style={{ marginTop: 12 }}>
            Kafka APIs this console uses on the cluster: <span className="mono">{b.data.apis.join(" · ")}</span>
          </p>
        )}
        <div className="lbl" style={{ marginTop: 22 }}>
          broker {id} configs
        </div>
      </div>
      {cfg.error ? <div style={{ padding: 20 }}><ErrorNote error={cfg.error} /></div> : cfg.data && <Configs configs={cfg.data.configs} edit={null} queryKey={[c.id, "broker", id]} />}
    </>
  );
}
