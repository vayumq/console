// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// What the pages of VayuMQ Enterprise look like, for people who use the free console. The pages
// themselves are not in this repository: the Enterprise build has them in place of this file.

import { Link } from "@tanstack/react-router";
import { PathBar, useCluster } from "./shell";
import { useDark } from "./theme";
import st from "./enterprise.module.css";

function Preview({ name, title, line, points }: { name: string; title: string; line: string; points: string[] }) {
  const c = useCluster();
  const dark = useDark();
  return (
    <>
      <PathBar parts={[title]} meta={line}>
        <Link className="btn gold" to="/c/$cluster/licence" params={{ cluster: c.id }}>
          Try Enterprise
        </Link>
      </PathBar>
      <div className="page">
        <ul className={st.points}>
          {points.map((p) => (
            <li key={p}>{p}</li>
          ))}
        </ul>
        <figure className={`box ${st.shot}`}>
          <img src={`/previews/${name}-${dark ? "dark" : "light"}.webp`} width={1150} height={636} alt={`The ${title} page in VayuMQ Enterprise, with example data`} />
        </figure>
        <p className="dim">This is a picture with example data. The page is part of VayuMQ Enterprise.</p>
      </div>
    </>
  );
}

export const Activity = () => (
  <Preview
    name="activity"
    title="Activity"
    line="See who changed what, and when"
    points={["Every change with the name of the person who made it", "What was refused or went wrong, and why", "Search it, or download it for an audit"]}
  />
);

export const Balancing = () => (
  <Preview
    name="balancing"
    title="Balancing"
    line="Share the work evenly between brokers"
    points={["Finds the broker that is too busy or too full", "Shows the few changes that help most before you start", "Or does it by itself at night, at a speed you choose"]}
  />
);

export const Copy = () => (
  <Preview
    name="copy"
    title="Copy a cluster"
    line="Bring another Kafka cluster here, and switch over"
    points={["Topics keep their names, and groups keep their place", "See how far behind the copy is", "Step by step, until your apps run here"]}
  />
);

export const Approvals = () => (
  <Preview
    name="approvals"
    title="Approvals"
    line="Risky changes wait for a second person"
    points={["Choose what needs a second yes, such as deleting a topic", "The other admin sees exactly what will be done", "A yes counts once, for one day, for that request only"]}
  />
);

export const Agents = () => (
  <Preview
    name="agents"
    title="AI agents"
    line="Let AI agents work with this cluster, and stay in control"
    points={["See what each agent read and changed", "Its changes wait until you say yes", "Limits for each agent, and a switch that stops it at once"]}
  />
);

export const Private = () => (
  <Preview
    name="private"
    title="Private data"
    line="Hide personal data in messages"
    points={["Email addresses, card numbers, phone numbers or any field", "Hidden before it leaves the server, also in search and exports", "Only the people you choose still see it"]}
  />
);

export const People = () => (
  <Preview
    name="people"
    title="People"
    line="Decide who can see and change this cluster"
    points={["Give one person or a whole group a role", "Take access away, and it counts at once", "People sign in with their company account"]}
  />
);

export const Alerts = () => (
  <Preview
    name="alerts"
    title="Alerts"
    line="Get a message when something is wrong"
    points={["A broker stops, a disk fills up, a consumer falls behind", "Sent to Slack, another chat or by email", "One message when it starts, one when it is over"]}
  />
);

/** Pictures for the login and the licence page. The Enterprise build brings its own. */
export const drawings: { hello?: string; help?: string } = {};
