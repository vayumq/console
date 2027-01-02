// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Overview actions: client config snippets for this cluster, and a diagnostics bundle (JSON).

import { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { api, enc, type ClusterInfo } from "./api";
import { useLive } from "./live";
import { Copy, Facts, Modal, download } from "./ui";

/** Snippets for the common clients; the password is never filled in. */
function snippets(c: ClusterInfo, topic: string): [string, string][] {
  const user = (!c.role && c.user) || "USER";
  const proto = `${c.sasl ? "SASL_" : ""}${c.tls ? "SSL" : "PLAINTEXT"}`;
  const scram = c.sasl?.startsWith("SCRAM");
  const jaas = c.sasl ? `${scram ? "org.apache.kafka.common.security.scram.ScramLoginModule" : "org.apache.kafka.common.security.plain.PlainLoginModule"} required username="${user}" password="PASSWORD";` : "";
  const props = [`bootstrap.servers=${c.bootstrap}`, `security.protocol=${proto}`, ...(c.sasl ? [`sasl.mechanism=${c.sasl}`, `sasl.jaas.config=${jaas}`] : []), ...(c.tls ? ["# ssl.truststore.location=/path/to/truststore.jks  (if the CA is private)"] : [])].join("\n");
  const py = [
    "import os",
    "from confluent_kafka import Consumer, Producer",
    "",
    "conf = {",
    `    "bootstrap.servers": "${c.bootstrap}",`,
    `    "security.protocol": "${proto}",`,
    ...(c.sasl ? [`    "sasl.mechanism": "${c.sasl}",`, `    "sasl.username": "${user}",`, `    "sasl.password": os.environ["KAFKA_PASSWORD"],`] : []),
    ...(c.tls ? [`    # "ssl.ca.location": "ca.pem",`] : []),
    "}",
    "",
    "p = Producer(conf)",
    `p.produce("${topic}", "hello")`,
    "p.flush()  # waits until the brokers have it",
    "",
    'c = Consumer({**conf, "group.id": "my-app", "auto.offset.reset": "earliest"})',
    `c.subscribe(["${topic}"])`,
    "m = c.poll(10)",
    "print(m.value() if m else None)",
    "c.close()",
  ].join("\n");
  const go = [
    `opts := []kgo.Opt{kgo.SeedBrokers(${c.bootstrap.split(",").map((b) => `"${b}"`).join(", ")})}`,
    ...(c.tls ? ["opts = append(opts, kgo.DialTLSConfig(&tls.Config{}))"] : []),
    ...(c.sasl
      ? [scram ? `opts = append(opts, kgo.SASL(scram.Auth{User: "${user}", Pass: os.Getenv("KAFKA_PASSWORD")}.As${c.sasl === "SCRAM-SHA-512" ? "Sha512" : "Sha256"}Mechanism()))` : `opts = append(opts, kgo.SASL(plain.Auth{User: "${user}", Pass: os.Getenv("KAFKA_PASSWORD")}.AsMechanism()))`]
      : []),
    "cl, err := kgo.NewClient(opts...)",
    "if err != nil { panic(err) }",
    `err = cl.ProduceSync(context.Background(), &kgo.Record{Topic: "${topic}", Value: []byte("hello")}).FirstErr()`,
  ].join("\n");
  const kcat = `kcat -b ${c.bootstrap} -X security.protocol=${proto}${c.sasl ? ` -X sasl.mechanisms=${c.sasl} -X sasl.username=${user} -X sasl.password="$KAFKA_PASSWORD"` : ""} -L`;
  const vayu = `${c.sasl ? `VAYU_PASSWORD=... ` : ""}vayu topic list -b ${c.bootstrap}${c.tls ? " --tls --ca ca.pem" : ""}${c.sasl ? ` --sasl-mechanism ${c.sasl} --username ${user}` : ""}`;
  return [["Java", props], ["Python (confluent-kafka)", py], ["Go (franz-go)", go], ["kcat", kcat], ["vayu CLI", vayu]];
}

/** What to do with each snippet, in the order of snippets(). */
const HOW = ["Save as client.properties and load it in your producer or consumer.", "Sends one message and reads one. First: pip install confluent-kafka", "Sends one message. First: go get github.com/twmb/franz-go", "Lists the brokers and topics, a quick way to see if you can connect.", "Lists the topics from a terminal."];

export function Connect({ c, topic = "orders", onClose }: { c: ClusterInfo; topic?: string; onClose: () => void }) {
  const all = snippets(c, topic);
  const [i, setI] = useState(0);
  return (
    <Modal title={`Connect to ${c.name}`} onClose={onClose} wide sheet>
      <div className="form">
        <p>Any Kafka library works with this cluster. Pick your language and copy the lines into your app: it needs only the address below{c.sasl ? " and a user" : ""}.</p>
        <Facts
          rows={[
            ["Address (bootstrap servers)", <span style={{ overflowWrap: "anywhere" }}>{c.bootstrap.replaceAll(",", ", ")}</span>],
            ["Login", c.sasl ?? "None"],
            ["Encryption", c.tls ? "TLS" : "None"],
          ]}
        />
        <div className="tools">
          {all.map(([k], j) => (
            <button key={k} type="button" className={`chip asis ${j === i ? "on" : ""}`} onClick={() => setI(j)} aria-pressed={j === i}>
              {k}
            </button>
          ))}
        </div>
        <div className="tools">
          <span className="dim">{HOW[i]}</span>
          <span className="end">
            <Copy key={i} text={all[i][1]} />
          </span>
        </div>
        <pre className="pre">{all[i][1]}</pre>
        {c.sasl && <p className="dim">The password is never shown here: fill it in from your secret store.</p>}
      </div>
    </Modal>
  );
}

/** One JSON file with what the console sees: overview, brokers, topics, groups, recent traffic (and in
 *  Enterprise, ACLs, quotas and the brokers' admin ports). */
export function useDiagnostics(c: ClusterInfo) {
  const qc = useQueryClient();
  const live = useLive(c.id);
  return async () => {
    const get = (p: string) => api(`/clusters/${enc(c.id)}${p}`).catch((e: Error) => ({ error: e.message }));
    const [overview, brokers, topics, groups, more] = await Promise.all(["/overview", "/brokers", "/topics", "/groups", "/debug-bundle"].map(get));
    const session = qc.getQueryData(["session"]) as { version?: string } | undefined;
    const bundle = {
      made: new Date().toISOString(),
      console: session?.version,
      cluster: { name: c.name, bootstrap: c.bootstrap, tls: c.tls, sasl: c.sasl, user: c.user, writes: c.writes },
      overview,
      brokers,
      topics,
      groups,
      live: live.samples.slice(-120),
      // The Enterprise console adds ACLs, quotas and every broker's admin port; Community has no such route.
      ...(more && !(more as { error?: string }).error ? { enterprise: more } : {}),
    };
    download(`vayu-diagnostics-${c.id}-${new Date().toISOString().slice(0, 19).replace(/:/g, "")}.json`, JSON.stringify(bundle, null, 2), "application/json");
  };
}
