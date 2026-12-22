import solid from "@solidjs/vite-plugin";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const env = (
  globalThis as { process?: { env?: Record<string, string | undefined> } }
).process?.env;

/** The trial app (TRIAL.md): its own root beside the React app in `src/`, whose
 * framework-free modules, tokens and CSS Modules it imports. */
export default defineConfig({
  root: new URL(".", import.meta.url).pathname,
  publicDir: "../public",
  plugins: [
    solid({
      exclude: [/\.react\.tsx$/, /\/src\//],
      // Recording every memo run took seconds on a group of 66 lanes.
      performanceTracks: false,
    }),
    react({ include: [/\.react\.tsx$/] }),
  ],
  // UI SDK's Solid notes: the app and the parts share one copy of the core.
  optimizeDeps: { exclude: ["@ui-sdk/core"] },
  server: {
    fs: { allow: ["..", "../../.."] },
    proxy: {
      "/api": {
        target: env?.REG_META_SERVER_URL ?? "http://127.0.0.1:8001",
        changeOrigin: true,
      },
    },
  },
});
