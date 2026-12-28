// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors
// Routes. Every screen lives under /c/{cluster}; / goes to the first cluster.

import { Empty } from "./ui";
import { StrictMode, useState } from "react";
import { createRoot } from "react-dom/client";
import { Link, createRootRoute, createRoute, createRouter, Navigate, Outlet, RouterProvider } from "@tanstack/react-router";
import { QueryClient, QueryClientProvider, useQuery } from "@tanstack/react-query";
import "@fontsource-variable/ibm-plex-sans/wght.css";
import "@fontsource/ibm-plex-mono/400.css";
import "@fontsource/ibm-plex-mono/500.css";
import "@fontsource/ibm-plex-mono/600.css";
import "./base.css";
import "./theme";
import { api, ApiError, type Session } from "./api";
import { Shell } from "./shell";
import { takeReturnPath } from "./company";
import { Overview } from "./overview";
import { Topics } from "./topics";
import { MessagesPage, Topic } from "./topic";
import { Brokers } from "./brokers";
import { Moves } from "./moves";
import { Group, Groups } from "./groups";
import { Schemas, Subject } from "./schemas";
import { Connector, ConnectorNew, Connectors } from "./connectors";
import { Security } from "./security";
import { Principal } from "./principal";
import { GiveAccess } from "./grant";
import { Scheduled } from "./scheduled";
import { LicencePage } from "./licence";
// The Enterprise build puts its own pages in place of this file.
import { Activity, Agents, Alerts, Approvals, Balancing, Copy, People, Private } from "./enterprise";

const root = createRootRoute({ component: Outlet });

function Home() {
  const s = useQuery({ queryKey: ["session"], queryFn: () => api<Session>("/session") });
  const back = useState(takeReturnPath)[0];
  if (back) return <Navigate to={back} replace />;
  const first = s.data?.clusters.find((c) => c.user) ?? s.data?.clusters[0];
  if (first) return <Navigate to="/c/$cluster" params={{ cluster: first.id }} />;
  return s.error ? <main className="page" style={{ paddingTop: 72 }}><Empty pic="offline" title="The console does not answer" whole><p role="alert">{(s.error as Error).message}</p><button className="btn go" onClick={() => s.refetch()}>Try again</button></Empty></main> : null;
}

const str = (v: unknown) => (v == null || v === "" ? undefined : String(v));

const home = createRoute({ getParentRoute: () => root, path: "/", component: Home });
const cluster = createRoute({ getParentRoute: () => root, path: "/c/$cluster", component: Shell });
const overview = createRoute({ getParentRoute: () => cluster, path: "/", component: Overview });
const brokers = createRoute({ getParentRoute: () => cluster, path: "/brokers", component: Brokers });
export type MovesSearch = { mode?: string; brokers?: string; broker?: string; copies?: string; q?: string; internal?: string; sel?: string; page?: string; moving?: string };
const movesSearch = (s: Record<string, unknown>): MovesSearch => ({ mode: str(s.mode), brokers: str(s.brokers), broker: str(s.broker), copies: str(s.copies), q: str(s.q), internal: str(s.internal), sel: str(s.sel), page: str(s.page), moving: str(s.moving) });
const moves = createRoute({ getParentRoute: () => cluster, path: "/moves", component: Moves, validateSearch: movesSearch });
const groups = createRoute({ getParentRoute: () => cluster, path: "/groups", component: Groups });
const group = createRoute({ getParentRoute: () => cluster, path: "/groups/$group", component: Group });
const schemas = createRoute({ getParentRoute: () => cluster, path: "/schemas", component: Schemas });
const subject = createRoute({ getParentRoute: () => cluster, path: "/schemas/$subject", component: Subject });
const connectors = createRoute({ getParentRoute: () => cluster, path: "/connectors", component: Connectors, validateSearch: (s: Record<string, unknown>): { q?: string } => ({ q: str(s.q) }) });
const connectorNew = createRoute({ getParentRoute: () => cluster, path: "/connectors/$connect", component: ConnectorNew, validateSearch: (s: Record<string, unknown>): { class?: string } => ({ class: str(s.class) }) });
const connector = createRoute({ getParentRoute: () => cluster, path: "/connectors/$connect/$connector", component: Connector, validateSearch: (s: Record<string, unknown>): { tab?: string; edit?: true } => ({ tab: str(s.tab), edit: s.edit ? true : undefined }) });
const scheduled = createRoute({ getParentRoute: () => cluster, path: "/scheduled", component: Scheduled });
const licence = createRoute({ getParentRoute: () => cluster, path: "/licence", component: LicencePage });
const activity = createRoute({ getParentRoute: () => cluster, path: "/activity", component: Activity });
const balancing = createRoute({ getParentRoute: () => cluster, path: "/balancing", component: Balancing });
const approvals = createRoute({ getParentRoute: () => cluster, path: "/approvals", component: Approvals });
const agents = createRoute({ getParentRoute: () => cluster, path: "/agents", component: Agents });
const hidden = createRoute({ getParentRoute: () => cluster, path: "/private", component: Private });
const copy = createRoute({ getParentRoute: () => cluster, path: "/copy", component: Copy });
const people = createRoute({ getParentRoute: () => cluster, path: "/people", component: People });
const alerts = createRoute({ getParentRoute: () => cluster, path: "/alerts", component: Alerts });
const topics = createRoute({ getParentRoute: () => cluster, path: "/topics", component: Topics });

export type SecuritySearch = { tab?: string; q?: string; type?: string; perm?: string; page?: string };
export type MsgSearch = { tab?: string; from?: string; at?: string; partition?: string; where?: string; in?: string; limit?: number; before?: string; after?: string; cols?: string; cfg?: string; changed?: boolean; page?: string };
const msgSearch = (s: Record<string, unknown>): MsgSearch => ({
  tab: str(s.tab),
  from: str(s.from),
  at: str(s.at),
  partition: str(s.partition),
  where: str(s.where),
  in: str(s.in),
  limit: s.limit ? Number(s.limit) : undefined,
  before: str(s.before),
  after: str(s.after),
  cols: str(s.cols),
  cfg: str(s.cfg),
  page: str(s.page),
  changed: s.changed ? true : undefined,
});
const security = createRoute({
  getParentRoute: () => cluster,
  path: "/security",
  component: Security,
  validateSearch: (s: Record<string, unknown>): SecuritySearch => ({ tab: str(s.tab), q: str(s.q), type: str(s.type), perm: str(s.perm), page: str(s.page) }),
});
const principal = createRoute({ getParentRoute: () => cluster, path: "/security/principals/$principal", component: Principal });
const giveAccess = createRoute({ getParentRoute: () => cluster, path: "/security/give-access", component: GiveAccess, validateSearch: (s: Record<string, unknown>): { user?: string } => ({ user: str(s.user) }) });
const topic = createRoute({ getParentRoute: () => cluster, path: "/topics/$topic", component: Topic, validateSearch: msgSearch });
const messages = createRoute({ getParentRoute: () => cluster, path: "/messages", component: MessagesPage, validateSearch: (s: Record<string, unknown>) => ({ ...msgSearch(s), topic: str(s.topic) }) });

const router = createRouter({
  routeTree: root.addChildren([home, cluster.addChildren([overview, brokers, moves, topics, topic, messages, groups, group, schemas, subject, connectors, connectorNew, connector, security, principal, giveAccess, scheduled, licence, balancing, copy, approvals, agents, hidden, activity, people, alerts])]),
  // A mistake in one page must not take the menu away with it.
  defaultErrorComponent: ({ error, reset }) => (
    <div className="page" style={{ paddingTop: 72 }}>
      <Empty pic="offline" title="This page stopped working">
        <p>Nothing in your cluster was changed by this. If it happens again, tell us what this says: {error instanceof Error ? error.message : String(error)}</p>
        <button className="btn go" onClick={reset}>
          Try again
        </button>
      </Empty>
    </div>
  ),
  defaultNotFoundComponent: () => (
    <div className="page" style={{ paddingTop: 72 }}>
      <Empty pic="search" title="No such page" whole>
        <p>The address is wrong, or the page has moved.</p>
        <Link className="btn go" to="/">
          Go to the overview
        </Link>
      </Empty>
    </div>
  ),
});

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}

const qc = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 2000,
      refetchOnWindowFocus: false,
      retry: (n, e) => !(e instanceof ApiError && e.status < 500) && n < 1,
    },
  },
});

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={qc}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
);
