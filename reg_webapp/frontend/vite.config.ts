import optimizeLocales from "@react-aria/optimize-locales-plugin";
import react from "@vitejs/plugin-react";
// defineConfig from vitest/config (not vite): it natively types the `test` block.
// Vitest 4 dropped the module augmentation that let a `/// <reference types="vitest/config" />`
// add `test` to vite's own UserConfig, so import the vitest-aware defineConfig directly.
import { type HtmlTagDescriptor, loadEnv, type Plugin } from "vite";
import { defineConfig } from "vitest/config";

// vite.config.ts runs under Node; read the env via globalThis so we don't pull a
// @types/node dep for one lookup. REG_META_SERVER_URL repoints the dev /api proxy at
// the Rust server (`reg-meta serve`) so concurrent instances (parallel worktrees /
// PR lanes) can each target their own port — see
// .agents/skills/run-reg-webapp "Parallel instances".
const runtimeProcess = (
  globalThis as {
    process?: { env?: Record<string, string | undefined> };
  }
).process;
const rustServerUrl =
  runtimeProcess?.env?.REG_META_SERVER_URL ?? "http://127.0.0.1:8001";

/** VITE_SITE=regkit builds regkit.se (src/lib/site.ts): any other value is a
 * typo that would quietly build a steward's app, so the build refuses it. Read
 * as the client reads it (the shell's env over the `.env` files), so the
 * check and the head plugin see the bundle's value. */
function isRegkit(mode: string): boolean {
  const site = loadEnv(mode, ".", "VITE_").VITE_SITE ?? "";
  if (site !== "" && site !== "regkit") {
    throw new Error(
      `VITE_SITE must be "regkit" or unset, not ${JSON.stringify(site)}`,
    );
  }
  return site === "regkit";
}

const SITE_TITLE = "Register Research Toolkit · regkit";
const SITE_LEAD = "Tools for agent-assisted work on Swedish microdata.";

/** regkit.se's page head: what a link card or a crawler that runs no script
 * reads (the description, Open Graph and Twitter card tags naming
 * public/og.png), and a line for a browser without JavaScript. The steward
 * builds share index.html and get none of it: their links must not show
 * regkit's card. The build also writes the shell as 404.html, which the edge
 * serves with status 404 for a path that is not the app's
 * (reg_webapp/DESIGN.md → "Deployment"). */
function regkitSite(): Plugin {
  const meta = (attrs: Record<string, string>): HtmlTagDescriptor => ({
    tag: "meta",
    attrs,
    injectTo: "head",
  });
  return {
    name: "regkit-site",
    transformIndexHtml(html) {
      const title = "<title>Data browser</title>";
      if (!html.includes(title)) {
        throw new Error(`regkit-site: index.html has no ${title} to replace`);
      }
      return {
        html: html.replace(title, `<title>${SITE_TITLE}</title>`),
        tags: [
          meta({ name: "description", content: SITE_LEAD }),
          meta({ property: "og:type", content: "website" }),
          meta({ property: "og:site_name", content: "regkit" }),
          meta({ property: "og:title", content: "Register Research Toolkit" }),
          meta({ property: "og:description", content: SITE_LEAD }),
          meta({ property: "og:image", content: "https://regkit.se/og.png" }),
          meta({ property: "og:image:width", content: "1200" }),
          meta({ property: "og:image:height", content: "630" }),
          meta({ property: "og:image:alt", content: "regkit" }),
          meta({ name: "twitter:card", content: "summary_large_image" }),
          {
            tag: "noscript",
            children: `${SITE_LEAD} The catalog needs JavaScript; the source is at <a href="https://github.com/adamaltmejd/registry-research-toolkit">github.com/adamaltmejd/registry-research-toolkit</a>.`,
            injectTo: "body-prepend",
          },
        ],
      };
    },
    generateBundle: {
      // After Vite's own HTML plugin has written index.html into the bundle.
      order: "post",
      handler(_options, bundle) {
        const shell = bundle["index.html"];
        if (shell?.type !== "asset") {
          this.error(
            "regkit-site: no index.html in the bundle to copy to 404.html",
          );
        }
        this.emitFile({
          type: "asset",
          fileName: "404.html",
          source: shell.source,
        });
      },
    },
  };
}

export default defineConfig(({ mode }) => ({
  plugins: [
    react(),
    // React Aria ships its strings for ~35 locales; keep the UI language and the
    // data's. `enforce: "pre"` runs it before Vite's own transforms (a CJS plugin,
    // so the Vite flavour is `.vite`).
    {
      ...optimizeLocales.vite({ locales: ["en-US", "sv-SE"] }),
      enforce: "pre",
    },
    ...(isRegkit(mode) ? [regkitSite()] : []),
  ],
  server: {
    // Dev proxy: the Rust server answers every /api route.
    proxy: {
      "/api": {
        target: rustServerUrl,
        changeOrigin: true,
      },
    },
    // Unit tests read cross-package oracles, which Vite refuses outside the
    // allowed roots (default: this package): the server fold's corpus
    // (reg_core.test.ts), reg-core's structural corpus (reg_core.test.ts,
    // validation.test.ts), the server's unsupported-version case, the period
    // grammar corpora and the interval algebra's golden cases
    // (reg_core.test.ts). Allow those directories, not the whole repo. A
    // single-file entry does not work here: Vite compares it against the id
    // with its `?raw` query attached.
    fs: {
      allow: [
        ".",
        "../../conformance/cases/folds",
        "../../conformance/cases/api/validate-unsupported-schema-version",
        "../../conformance/cases/grammar",
        "../../crates/reg-core/tests/project",
        "../../crates/reg-core/tests/interval",
      ],
    },
  },
  // Pure-logic tests (`*.test.ts`) in jsdom. Component behavior is exercised by
  // the `flows` user journeys (reg_webapp/dev/journeys.sh), not here.
  test: {
    environment: "jsdom",
    include: [
      "src/lib/router.test.ts",
      "src/lib/platform.test.ts",
      "src/lib/catalog_period.test.ts",
      "src/lib/period.test.ts",
      "src/lib/inline_markdown.test.ts",
      "src/lib/reg_core.test.ts",
    ],
    setupFiles: ["./src/test-setup.unit.ts"],
  },
}));
