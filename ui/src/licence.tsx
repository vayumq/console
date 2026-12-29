// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// The licence of an Enterprise build. The Community console has no /api/licence and needs none.

import { useState, type DragEvent } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { api } from "./api";
import { drawings } from "./enterprise";
import { PathBar, useOverview, useCluster, useSession } from "./shell";
import type { IconName } from "./icons";
import { ErrorNote, Facts, Tile, Pic } from "./ui";
import st from "./licence.module.css";

export type Licence = {
  state: "none" | "active" | "ended" | "invalid";
  company?: string;
  plan?: string;
  brokers?: number;
  expires?: string;
  days_left?: number;
  problem?: string;
  file: string;
};

export const useLicence = () => {
  const on = useSession().data?.enterprise === true;
  return useQuery({ queryKey: ["licence"], queryFn: () => api<Licence>("/licence"), enabled: on, refetchInterval: 60_000 });
};

const day = (iso: string) => new Date(iso).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" });
const days = (n: number) => (n === 0 ? "less than a day" : n === 1 ? "1 day" : `${n} days`);

/** What the Enterprise build adds today. Only list what is there. */
const COVERS: [IconName, string, string][] = [
  ["balance", "Balancing", "Shares traffic and storage evenly between your brokers, when you say so or by itself at night."],
  ["copies", "Copy a cluster", "Brings another Kafka cluster here with its topics and groups, and helps you switch over."],
  ["hide", "Private data", "Hides emails, card numbers and other personal data in messages, except for the people you choose."],
  ["ok", "Approvals", "Risky changes wait until a second person says yes."],
  ["agent", "AI agents", "Each agent gets its own key, limits and an off switch. You see what it did, and its changes can wait for your yes."],
  ["user", "Company login", "People sign in with their work account from Okta, Microsoft, Google or another OpenID Connect service."],
  ["group", "People", "Viewer, editor or admin for each cluster. A team can be limited to its own topics."],
  ["activity", "Activity", "Who changed what, and when. You can check that nobody edited the record, and send it to your log system."],
  ["bell", "Alerts", "A message in Slack or by email when a broker stops, a disk fills up or a consumer falls behind."],
];

const Covers = () => (
  <ul className={st.covers}>
    {COVERS.map(([icon, title, text]) => (
      <li key={title}>
        <Tile icon={icon} />
        <div>
          <b>{title}</b>
          <p>{text}</p>
        </div>
      </li>
    ))}
  </ul>
);

const Steps = ({ steps }: { steps: [string, string][] }) => (
  <ol className={st.steps}>
    {steps.map(([title, text]) => (
      <li key={title}>
        <b>{title}</b>
        <p>{text}</p>
      </li>
    ))}
  </ol>
);

/** The short warning beside the menu entry: nothing while all is well. */
export function licenceWarning(l?: Licence) {
  if (l?.state === "ended") return "ended";
  if (l?.state === "invalid") return "problem";
  if (l?.state === "active" && l.days_left! <= 14) return l.days_left ? `${l.days_left} d left` : "last day";
  return null;
}

export function LicencePage() {
  const s = useSession();
  const l = useLicence();
  if (s.data && !s.data.enterprise)
    return (
      <>
        <PathBar parts={["VayuMQ Enterprise"]} meta="You are using the free console. It has no limits, and it needs no licence.">
          <a className="btn" href="mailto:hello@vayumq.com?subject=VayuMQ%20Enterprise">Write to us</a>
          <a className="btn go" href="https://vayumq.com/enterprise/" target="_blank" rel="noopener noreferrer">Get Enterprise</a>
        </PathBar>
        <div className="page">
          <section className={`box ${st.offer}`}>
            <Pic name="lock" />
            <div>
              <h2>How to get it</h2>
              <Steps
                steps={[
                  ["Get a licence", "Ask for one on vayumq.com. It is a short text with your company’s name in it."],
                  ["Start the Enterprise console", "It takes the place of this one, with the same settings. Your brokers keep running."],
                  ["Paste the licence", "On this page, in the new console. The extra pages switch on at once."],
                ]}
              />
            </div>
          </section>
          <section className="box">
            <div className="h">
              <h2>What Enterprise adds</h2>
            </div>
            <div className={st.wide}>
              <Covers />
            </div>
          </section>
        </div>
      </>
    );
  return (
    <>
      <PathBar parts={["licence"]} meta="What this console may use, and until when" />
      <div className="page">
        <ErrorNote error={l.error} />
        {l.data ? <Current l={l.data} /> : !l.error && <div className="box empty">Reading the licence…</div>}
      </div>
    </>
  );
}

function Current({ l }: { l: Licence }) {
  const c = useCluster();
  const running = useOverview(c.id).data?.brokers;
  const [replacing, setReplacing] = useState(false);
  // One licence serves every cluster, so an admin of any of them may add it. The server checks the same.
  const may = useSession().data!.clusters.some((x) => (x.user || !x.login) && (!x.role || x.role === "admin"));
  const known = l.state === "active" || l.state === "ended";
  const over = known && running !== undefined && running > l.brokers!;
  const soon = l.state === "active" && l.days_left! <= 14;
  const adding = may && (!known || replacing);
  return (
    <div className={st.cols}>
      <div className={st.stack}>
        {known && (
          <section className={st.card}>
            <div className={st.top}>
              <h2>{l.company}</h2>
              <span className={`pill ${l.state === "ended" ? "bad" : soon ? "warn" : "ok"}`}>{l.state === "ended" ? "Ended" : soon ? "Ends soon" : "Active"}</span>
            </div>
            <p>
              {l.state === "ended"
                ? `Your licence ended on ${day(l.expires!)}. Enterprise features are off. Your brokers, topics and messages carry on as before.`
                : l.plan === "Temporary"
                  ? `Enterprise, ${days(l.days_left!)} left on this first licence. The one for the whole year comes to your portal.`
                  : `Enterprise${l.plan === "Trial" ? " trial" : ""}, ${days(l.days_left!)} left.`}
            </p>
            <Facts
              rows={[
                [l.state === "ended" ? "Ended on" : "Valid until", day(l.expires!)],
                ["Brokers allowed", l.brokers],
                ...(running !== undefined ? [[`Running in ${c.name}`, running] as [string, number]] : []),
              ]}
            />
          </section>
        )}
        {soon && (
          <p className="note warn">
            After {day(l.expires!)} the Enterprise features switch off. Your brokers, topics and messages carry on. To go on, add your next licence before then. You find it in your VayuMQ portal.
          </p>
        )}
        {over && <p className="note warn">This cluster has more brokers than your licence allows. Nothing stops working. Write to hello@vayumq.com to add brokers.</p>}
        <section className="box">
          {known ? (
            <div className="h">
              <h2>{replacing ? "Replace licence" : "Your licence file"}</h2>
              {may && !replacing && (
                <button className={`btn sm ${l.state === "ended" ? "go" : ""}`} onClick={() => setReplacing(true)}>
                  {l.state === "ended" ? "Add a new licence" : "Replace licence"}
                </button>
              )}
            </div>
          ) : (
            <header className={`${st.head} ${drawings.help ? st.helped : ""}`}>
              {drawings.help && <img src={drawings.help} alt="" />}
              <h2>{l.state === "none" ? "Add your licence" : "This licence can’t be used"}</h2>
              {l.state === "none" ? (
                <>
                  <p>The Enterprise pages need one. Everything else works without it.</p>
                  <Steps
                    steps={[
                      ["Sign in to your VayuMQ portal", "The place where you started your trial or paid."],
                      ["Open Licence and press Copy licence", "You can also download it as a file, or make a short key to type."],
                      ["Paste it below", "The Enterprise pages switch on at once. No restart."],
                    ]}
                  />
                </>
              ) : (
                <p className="note bad">
                  {l.problem} Look at <b>{l.file}</b>, or add another licence below.
                </p>
              )}
            </header>
          )}
          {adding && <Add done={() => setReplacing(false)} cancel={replacing ? () => setReplacing(false) : undefined} />}
          <p className={st.file}>
            {!may && "Only an admin can add a licence. "}The licence is checked on this machine and is never sent anywhere. It is kept in <b>{l.file}</b>.
          </p>
        </section>
      </div>
      <section className="box">
        <div className="h">
          <h2>What it covers</h2>
          <span className={`pill ${l.state === "active" ? "ok" : ""}`}>{l.state === "active" ? "On" : "Off"}</span>
        </div>
        <Covers />
      </section>
    </div>
  );
}

function Add({ done, cancel }: { done: () => void; cancel?: () => void }) {
  const qc = useQueryClient();
  const [text, setText] = useState("");
  const [err, setErr] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const read = async (f?: File) => {
    if (!f) return;
    setErr(null);
    if (f.size > 8192) return setErr("That file is too big to be a licence.");
    setText((await f.text()).trim());
  };
  const save = async () => {
    setBusy(true);
    setErr(null);
    try {
      qc.setQueryData(["licence"], await api<Licence>("/licence", "POST", { licence: text }));
      done();
    } catch (e) {
      setErr(e);
    }
    setBusy(false);
  };
  return (
    <form
      className={`form ${st.add}`}
      onSubmit={(e) => (e.preventDefault(), save())}
      onDragOver={(e) => e.preventDefault()}
      onDrop={(e: DragEvent) => (e.preventDefault(), read(e.dataTransfer.files[0]))}
    >
      <label>
        Licence
        <textarea value={text} onChange={(e) => setText(e.target.value)} spellCheck={false} placeholder="Paste the licence or its short key (VAYU-…), or drop the vayumq.licence file" />
      </label>
      <ErrorNote error={err} />
      <div className="row">
        {cancel && (
          <button type="button" className="btn" onClick={cancel}>
            Cancel
          </button>
        )}
        <label className={`btn ${st.pick}`}>
          Choose file
          <input type="file" onChange={(e) => read(e.target.files?.[0])} />
        </label>
        <button className="btn go" disabled={busy || !text.trim()} aria-busy={!!busy}>
          Add licence
        </button>
      </div>
    </form>
  );
}
