// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// `npm run dev` serves the UI on :49173 and sends /api to a console on :49080.
export default defineConfig({
  plugins: [react()],
  server: { port: 49173, proxy: { "/api": "http://127.0.0.1:49080" } },
  build: { assetsInlineLimit: 0, chunkSizeWarningLimit: 600 },
});
