import solid from "@solidjs/vite-plugin";
import { defineConfig } from "vite";

const env = (globalThis as { process?: { env?: Record<string, string | undefined> } })
  .process?.env;

export default defineConfig({
  plugins: [solid()],
  // UI SDK's Solid notes: one shared copy of the core in development.
  optimizeDeps: { exclude: ["@ui-sdk/core"] },
  server: {
    proxy: {
      "/api": { target: env?.REG_META_SERVER_URL ?? "http://127.0.0.1:8001", changeOrigin: true },
    },
  },
});
