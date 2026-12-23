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

const root = createRootRoute({ component: Outlet });

function Home() {
  const s = useQuery({ queryKey: ["session"], queryFn: () => api<Session>("/session") });
  if (s.data?.clusters.length) return <Navigate to="/c/$cluster" params={{ cluster: s.data.clusters[0].id }} />;
  return s.error ? <p style={{ padding: 24 }}>{(s.error as Error).message}</p> : null;
}

const home = createRoute({ getParentRoute: () => root, path: "/", component: Home });
const cluster = createRoute({ getParentRoute: () => root, path: "/c/$cluster", component: Shell });
const overview = createRoute({ getParentRoute: () => cluster, path: "/", component: Overview });

const router = createRouter({
  routeTree: root.addChildren([home, cluster.addChildren([overview])]),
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
