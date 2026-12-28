// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Write one message: key and value as plain text, or as JSON the server encodes with a schema.

import { announce } from "./notch";
import { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api, enc, type Bytesish, type Rec } from "./api";
import { useCluster } from "./shell";
import { int } from "./format";
import { ErrorNote, JsonText, Modal, prettyJson } from "./ui";
import st from "./topic.module.css";

/** Schema types by their names in a decoded message. */
export const KIND = { avro: "Avro", json: "JSON Schema", protobuf: "Protobuf" };

const headerText = (h: Rec["headers"]) => h.map(([k, v]) => `${k}: ${v?.text ?? ""}`).join("\n");
const parseHeaders = (text: string) =>
  text
    .split("\n")
    .filter((l) => l.trim())
    .map((l) => {
      const i = l.indexOf(":");
      return i < 0 ? [l.trim(), ""] : [l.slice(0, i).trim(), l.slice(i + 1).trim()];
    });

/** Why this message can't be sent again as it was, or null. */
export function cannotResend(r: Rec): string | null {
  const parts: Bytesish[] = [r.key, r.value, ...r.headers.map((h) => h[1])];
  if (parts.some((b) => b?.masked)) return "A masking rule hides part of this message, so it can't be sent as it was.";
  if (parts.some((b) => b?.decode_error)) return "This message could not be decoded, so it can't be sent as it was.";
  if (parts.some((b) => b && !b.decoded && b.cut)) return "This message is too long to load whole, so it can't be sent as it was.";
  if (parts.some((b) => b && !b.decoded && b.text == null)) return "This message holds binary data, which can't be written as text here.";
  if (JSON.stringify(parseHeaders(headerText(r.headers))) !== JSON.stringify(r.headers.map(([k, v]) => [k, v?.text]))) return "This message has headers that can't be written as text here.";
  return null;
}

/** One side of the message. Schema: `id` names it, `message` the Protobuf message. */
type Part = { mode: "text" | "schema" | "none"; text: string; subject?: string; version?: number; id?: number; message?: string };

function first(b: Bytesish | undefined): Part {
  if (b === undefined) return { mode: "text", text: "" };
  if (b === null) return { mode: "none", text: "" };
  if (b.decoded) return { mode: "schema", text: prettyJson(b.decoded.text) ?? b.decoded.text, id: b.decoded.schema_id, message: b.decoded.message ?? undefined };
  return { mode: "text", text: b.text ?? "" };
}

const ready = (p: Part) => p.mode !== "schema" || p.id != null;

export function Produce({ topic, partitions, init, onClose }: { topic: string; partitions: number; init: Partial<Rec>; onClose: () => void }) {
  const c = useCluster();
  const qc = useQueryClient();
  const [err, setErr] = useState<unknown>(null);
  const [done, setDone] = useState<string | null>(null);
  const [when, setWhen] = useState("now");
  const [key, setKey] = useState<Part>(first(init.key));
  const [value, setValue] = useState<Part>(first(init.value));
  const [busy, setBusy] = useState(false);
  const submit = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setErr(null);
    setDone(null);
    const f = Object.fromEntries(new FormData(e.currentTarget)) as Record<string, string>;
    const body: Record<string, unknown> = {
      key: key.mode === "none" ? "" : key.text,
      value: value.text,
      headers: parseHeaders(f.headers),
      partition: f.partition === "" ? null : Number(f.partition),
    };
    if (value.mode === "none") body.tombstone = true;
    if (key.mode === "schema") body.key_schema = { id: key.id, message: key.message };
    if (value.mode === "schema") body.value_schema = { id: value.id, message: value.message };
    if (when === "after") body.deliver_after_ms = Math.round(Number(f.after) * 1000);
    if (when === "at") body.deliver_at = new Date(f.at).toISOString();
    setBusy(true);
    try {
      const r = await api<{ partition: number; offset: number; scheduled: boolean; topic: string }>(`/clusters/${enc(c.id)}/topics/${enc(topic)}/produce`, "POST", body);
      announce(r.scheduled ? "Message scheduled" : "Message sent", topic);
      setDone(r.scheduled ? `Scheduled. Until it is due it is held in ${r.topic}, partition ${r.partition}, offset ${int(r.offset)}.` : `Sent. It is in partition ${r.partition} at offset ${int(r.offset)}.`);
      for (const k of ["messages", "topic"]) qc.invalidateQueries({ queryKey: [c.id, k, topic] });
    } catch (x) {
      setErr(x);
    }
    setBusy(false);
  };
  return (
    <Modal title={`Send a message to ${topic}`} onClose={onClose} wide sheet>
      <form className={st.send} onSubmit={submit}>
        <div className="form">
        <PartEditor name="Value" topic={topic} fresh={init.value === undefined} p={value} set={setValue} />
        <PartEditor name="Key" topic={topic} fresh={init.key === undefined} p={key} set={setKey} />
        <label>
          Headers, one name: value per line
          <textarea name="headers" defaultValue={headerText(init.headers ?? [])} style={{ minHeight: 44, height: 44 }} placeholder="source: checkout" />
        </label>
        <div className={st.third}>
          <label>
            Partition
            <select name="partition" defaultValue={init.partition ?? ""}>
              <option value="">Chosen by the key</option>
              {Array.from({ length: partitions }, (_, i) => (
                <option key={i}>{i}</option>
              ))}
            </select>
          </label>
          <label>
            Deliver
            <select value={when} onChange={(e) => setWhen(e.target.value)}>
              <option value="now">Now</option>
              <option value="after">After a delay (VayuMQ only)</option>
              <option value="at">At a time (VayuMQ only)</option>
            </select>
          </label>
          {when === "after" && (
            <label>
              Delay in seconds
              <input name="after" type="number" min={1} defaultValue={60} />
            </label>
          )}
          {when === "at" && (
            <label>
              Time
              <input name="at" type="datetime-local" required />
            </label>
          )}
        </div>
        </div>
        <div className="form">
        <ErrorNote error={err} />
        {done && (
          <div className="note" role="status">
            {done}
          </div>
        )}
        <div className="row">
          <span className="dim small">Sent as {c.user ?? "the console's own user"}</span>
          <button type="button" className="btn" onClick={onClose}>
            Close
          </button>
          <button className="btn go" disabled={busy || !ready(key) || !ready(value)} aria-busy={!!busy}>
            Send
          </button>
        </div>
        </div>
      </form>
    </Modal>
  );
}

type Version = { id: number; version: number; schema: string; schemaType?: string };

/** `fresh`: nothing was filled in, so the topic's own schema is chosen when there is one. */
function PartEditor({ name, topic, fresh, p, set }: { name: "Key" | "Value"; topic: string; fresh: boolean; p: Part; set: React.Dispatch<React.SetStateAction<Part>> }) {
  const c = useCluster();
  const reg = `/clusters/${enc(c.id)}/registry`;
  const own = `${topic}-${name.toLowerCase()}`;
  const on = p.mode === "schema";
  const shown = name === "Value" ? "Message" : "Key";
  const [touched, setTouched] = useState(false);
  const subjects = useQuery({ queryKey: [c.id, "produce", "subjects"], queryFn: () => api<string[]>(`${reg}/subjects`), enabled: c.registry });
  // A message sent again names its schema by id only: find the subject it came from.
  const used = useQuery({
    queryKey: [c.id, "produce", "used", p.id],
    queryFn: () => api<{ subject: string; version: number }[]>(`${reg}/schemas/ids/${p.id}/versions`),
    enabled: on && p.id != null && !p.subject,
  });
  const versions = useQuery({ queryKey: [c.id, "produce", "versions", p.subject], queryFn: () => api<number[]>(`${reg}/subjects/${enc(p.subject!)}/versions`), enabled: on && !!p.subject });
  const v = useQuery({
    queryKey: [c.id, "produce", "version", p.subject, p.version],
    queryFn: () => api<Version>(`${reg}/subjects/${enc(p.subject!)}/versions/${p.version}`),
    enabled: on && !!p.subject && p.version != null,
  });
  const proto = v.data?.schemaType === "PROTOBUF" || (!p.subject && !!p.message);
  const messages = useQuery({ queryKey: [c.id, "produce", "messages", p.id], queryFn: () => api<{ messages: string[] }>(`/clusters/${enc(c.id)}/schemas/${p.id}/messages`), enabled: on && proto && p.id != null });

  useEffect(() => {
    if (fresh && !touched && !p.text && p.mode === "text" && subjects.data?.includes(own)) set((o) => ({ ...o, mode: "schema", subject: own }));
  }, [fresh, touched, p.text, p.mode, subjects.data, own, set]);
  useEffect(() => {
    const u = used.data?.find((x) => x.subject === own) ?? used.data?.[0];
    if (u) set((o) => (o.subject ? o : { ...o, subject: u.subject, version: u.version }));
  }, [used.data, own, set]);
  useEffect(() => {
    if (versions.data?.length) set((o) => (o.version != null ? o : { ...o, version: Math.max(...versions.data) }));
  }, [versions.data, p.subject, set]);
  useEffect(() => {
    if (v.data) set((o) => (o.version === v.data.version && o.id !== v.data.id ? { ...o, id: v.data.id, message: undefined } : o));
  }, [v.data, set]);
  useEffect(() => {
    if (messages.data?.messages.length) set((o) => (o.message ? o : { ...o, message: messages.data.messages[0] }));
  }, [messages.data, p.id, set]);

  const kind = v.data ? KIND[(v.data.schemaType ?? "avro").toLowerCase() as keyof typeof KIND] : null;
  const choose = (x: Partial<Part>) => (setTouched(true), set((o) => ({ ...o, ...x })));
  const forget = { version: undefined, id: undefined, message: undefined };
  return (
    <fieldset className={st.part}>
      {p.mode !== "none" && (
        <label>
          <span>
            {shown}
            {on && <span className="dim">{` as JSON${kind ? `, sent as ${kind}` : ""}`}</span>}
          </span>
          {name === "Key" && !on ? (
            <input value={p.text} aria-label="Key" onChange={(e) => choose({ text: e.target.value })} placeholder="No key" aria-describedby="hint-k" />
          ) : (
            <textarea value={p.text} aria-label={shown} onChange={(e) => choose({ text: e.target.value })} autoFocus={name === "Value"} spellCheck={false} style={{ minHeight: name === "Key" ? 44 : 96, height: name === "Key" ? 44 : undefined }} />
          )}
          {name === "Key" && <span id="hint-k" className="dim small">You can leave it empty. Messages with the same key, for example a customer number, stay in order.</span>}
        </label>
      )}
      <div className={st.third}>
        <label>
          {shown} format
          <select value={p.mode} onChange={(e) => choose({ mode: e.target.value as Part["mode"], ...(e.target.value === "schema" && !p.subject && p.id == null && subjects.data?.includes(own) ? { subject: own } : {}) })}>
            <option value="text">Plain text</option>
            {(c.registry || on) && <option value="schema">With a schema</option>}
            <option value="none">{name === "Key" ? "No key" : "Null (delete marker)"}</option>
          </select>
        </label>
        {on && (
          <>
            <label>
              {shown} schema
              <select value={p.subject ?? ""} onChange={(e) => choose({ subject: e.target.value || undefined, ...forget })}>
                {!p.subject && <option value="">{p.id != null ? `schema ${p.id}` : "Choose a subject"}</option>}
                {p.subject && !subjects.data?.includes(p.subject) && <option>{p.subject}</option>}
                {subjects.data?.map((x) => (
                  <option key={x}>{x}</option>
                ))}
              </select>
            </label>
            {p.subject && (
              <label>
                {shown} version
                <select value={p.version ?? ""} onChange={(e) => choose({ ...forget, version: Number(e.target.value) })}>
                  {[...(versions.data ?? (p.version != null ? [p.version] : []))].reverse().map((x) => (
                    <option key={x}>{x}</option>
                  ))}
                </select>
              </label>
            )}
          </>
        )}
      </div>
      {on && proto && (
        <label>
          {shown} type
          <select value={p.message ?? ""} onChange={(e) => choose({ message: e.target.value })}>
            {(messages.data?.messages ?? (p.message ? [p.message] : [])).map((x) => (
              <option key={x}>{x}</option>
            ))}
          </select>
        </label>
      )}
      {on && <ErrorNote error={subjects.error ?? versions.error ?? v.error ?? messages.error} />}
      {on && v.data && (
        <details className="small">
          <summary>Show the schema</summary>
          <pre className={`pre ${st.schema}`} tabIndex={0}>
            <JsonText text={v.data.schema} />
          </pre>
        </details>
      )}
    </fieldset>
  );
}
