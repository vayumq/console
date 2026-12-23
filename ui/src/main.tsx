// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
// Routes. Every screen lives under /c/{cluster}; / goes to the first cluster.

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { createRootRoute, createRoute, createRouter, Navigate, Outlet, RouterProvider } from "@tanstack/react-router";
import { QueryClient, QueryClientProvider, useQuery } from "@tanstack/react-query";
import "@fontsource/ibm-plex-sans/latin-400.css";
import "@fontsource/ibm-plex-sans/latin-500.css";
import "@fontsource/ibm-plex-sans/latin-600.css";
import "@fontsource/dm-mono/latin-400.css";
import "@fontsource/dm-mono/latin-500.css";
import "./base.css";
import { api, ApiError, type Session } from "./api";
import { Shell } from "./shell";
import { Overview } from "./overview";
import { Topics } from "./topics";
import { MessagesPage, Topic } from "./topic";
import { Brokers } from "./brokers";
import { Group, Groups } from "./groups";
import { Schemas, Subject } from "./schemas";
import { Security } from "./security";
import { Scheduled } from "./scheduled";

const root = createRootRoute({ component: Outlet });

function Home() {
  const s = useQuery({ queryKey: ["session"], queryFn: () => api<Session>("/session") });
  if (s.data?.clusters.length) return <Navigate to="/c/$cluster" params={{ cluster: s.data.clusters[0].id }} />;
  return s.error ? <p style={{ padding: 24 }}>{(s.error as Error).message}</p> : null;
}

const home = createRoute({ getParentRoute: () => root, path: "/", component: Home });
const cluster = createRoute({ getParentRoute: () => root, path: "/c/$cluster", component: Shell });
const overview = createRoute({ getParentRoute: () => cluster, path: "/", component: Overview });
const brokers = createRoute({ getParentRoute: () => cluster, path: "/brokers", component: Brokers });
const groups = createRoute({ getParentRoute: () => cluster, path: "/groups", component: Groups });
const group = createRoute({ getParentRoute: () => cluster, path: "/groups/$group", component: Group });
const schemas = createRoute({ getParentRoute: () => cluster, path: "/schemas", component: Schemas });
const subject = createRoute({ getParentRoute: () => cluster, path: "/schemas/$subject", component: Subject });
const security = createRoute({ getParentRoute: () => cluster, path: "/security", component: Security });
const scheduled = createRoute({ getParentRoute: () => cluster, path: "/scheduled", component: Scheduled });
const topics = createRoute({ getParentRoute: () => cluster, path: "/topics", component: Topics });

export type MsgSearch = { tab?: string; from?: string; at?: string; partition?: string; where?: string; in?: string; limit?: number };
const str = (v: unknown) => (v == null || v === "" ? undefined : String(v));
const msgSearch = (s: Record<string, unknown>): MsgSearch => ({
  tab: str(s.tab),
  from: str(s.from),
  at: str(s.at),
  partition: str(s.partition),
  where: str(s.where),
  in: str(s.in),
  limit: s.limit ? Number(s.limit) : undefined,
});
const topic = createRoute({ getParentRoute: () => cluster, path: "/topics/$topic", component: Topic, validateSearch: msgSearch });
const messages = createRoute({ getParentRoute: () => cluster, path: "/messages", component: MessagesPage, validateSearch: (s: Record<string, unknown>) => ({ ...msgSearch(s), topic: str(s.topic) }) });

const router = createRouter({
  routeTree: root.addChildren([home, cluster.addChildren([overview, brokers, topics, topic, messages, groups, group, schemas, subject, security, scheduled])]),
  defaultNotFoundComponent: () => <p style={{ padding: 24 }}>No such page.</p>,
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
