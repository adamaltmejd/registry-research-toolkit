// Edge router: origin paths pass through to the incoming hostname's zone
// origin (the matching Fly app running `reg-meta serve`), everything else is
// static assets. A steward's config answers any other path with the SPA
// (`single-page-application` fallback); the global config (wrangler.jsonc) serves
// the SPA's shell at APP_SHELL for the SPA's own paths and, as its 404 page with a
// 404 status, for the rest.
//
// `fetch(request)` on the same zone is a subrequest to the DNS origin — it does
// NOT re-enter this worker, and it runs through Cloudflare's cache, so the
// origin's ETag/Cache-Control contract governs API
// caching exactly as a classic proxied origin (#220).

import { type FeedbackMail, type MailBinding, takeFeedback } from "./feedback";
import { sitePassword } from "./site_password";
import { recordPick, recordRequest, type UsageDataset } from "./usage";

interface Env {
  ASSETS: Fetcher;
  // Workers Analytics Engine dataset for usage statistics (./usage.ts); absent in
  // a local run without the binding, which then records nothing.
  USAGE?: UsageDataset;
  // The deployment's steward, the first column of every usage data point.
  STEWARD?: string;
  DEPLOY_VERSION?: string;
  // Secret (`wrangler secret put EDGE_TOKEN`), equal to the origin's
  // REG_META_EDGE_TOKEN: it proves a request came through this worker, so the
  // origin rate-limits `/mcp` by the request's CF-Connecting-IP. Without it the
  // worker refuses every forward: the origin would put every edge client in the
  // Fly proxy's one bucket.
  EDGE_TOKEN?: string;
  // `password` (the steward's wrangler config) puts every path behind SITE_PASSWORD;
  // anything else serves the site openly (or behind Cloudflare Access, in front).
  ACCESS?: string;
  // Secret, uploaded by steward-deploy.yml from the steward's Actions secret.
  SITE_PASSWORD?: string;
  // The SPA's page among the assets, on a deployment that answers unknown paths with
  // a 404 page (the global config): a navigation to an SPA path gets it with a 200.
  APP_SHELL?: string;
  // The feedback mail (./feedback.ts), global config only: the `send_email` binding,
  // the sender on the zone, and the destination (a secret). Without all three the
  // note header is dropped.
  FEEDBACK_MAIL?: MailBinding;
  FEEDBACK_FROM?: string;
  FEEDBACK_TO?: string;
}

// LOCKSTEP: must match assets.run_worker_first in every steward repository's wrangler
// config (same set, glob syntax there; `true` on a steward behind a password) and in
// wrangler.jsonc: the paths `reg-meta serve` answers. `/mcp` is MCP_PATH: a POST
// (never a navigation) reaches the worker even without run_worker_first.
const ORIGIN_PATHS = [/^\/api(\/|$)/, /^\/openapi\.json$/];
const MCP_PATH = /^\/mcp$/;
// The SPA's pick beacon (./usage.ts), answered here.
const EVENT_PATH = /^\/api\/event$/;
// The web form's report (./feedback.ts): forwarded only from the SPA's own page.
const FEEDBACK_PATH = /^\/api\/feedback$/;
// Hashed static assets (assets.run_worker_first has `/assets/*` too): a miss is a
// 404, not the SPA fallback, which frontend/public/_headers would stamp immutable
// for a year under the asset's URL (#1454). A hashed asset is never HTML, so an
// HTML answer from the assets binding is the fallback.
const ASSETS_PATH = /^\/assets\//;
// The SPA's own pages (frontend/src/lib/router.ts) where APP_SHELL is set. LOCKSTEP
// with wrangler.jsonc's run_worker_first.
const SPA_PATHS = /^\/(catalog(\/|$)|project\/?$)/;

// Cache-generation versioning (#318): the zone cache key is the full URL
// including the query string, so stamping the per-deploy DEPLOY_VERSION onto
// API/OpenAPI origin-bound URLs makes pre-deploy cache entries unreachable when
// a new worker version goes live — no purge credentials needed, and the 24h
// edge TTL still bounds origin traffic within a deploy generation. (cf.cacheKey
// would be the purpose-built mechanism, but it's Enterprise-only.) The origin
// tolerates the extra param: `reg-meta serve` drops it before validating the
// query and before deriving the ETag. POSTs get the param too (harmless —
// they're never cached); branching on method isn't worth the asymmetry.
const VERSION_PARAM = "__edge_v";

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    if (!env.DEPLOY_VERSION) {
      return new Response("Edge misconfigured: DEPLOY_VERSION is not set", {
        status: 503,
        headers: { "cache-control": "no-store" },
      });
    }
    if (env.ACCESS === "password") {
      if (!env.SITE_PASSWORD) {
        return new Response("Edge misconfigured: SITE_PASSWORD is not set", {
          status: 503,
          headers: { "cache-control": "no-store" },
        });
      }
      const gated = await sitePassword(request, env.SITE_PASSWORD);
      if (gated instanceof Response) return gated;
      return privateCache(await route(gated, env, ctx));
    }
    return route(request, env, ctx);
  },
} satisfies ExportedHandler<Env>;

async function route(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  const url = new URL(request.url);
  const steward = env.STEWARD ?? "unknown";
  if (EVENT_PATH.test(url.pathname)) {
    return recordPick(env.USAGE, steward, request);
  }
  // Another site's page cannot send a report in a reader's name: the origin also
  // takes only JSON, which a cross-site form cannot send without asking first.
  if (FEEDBACK_PATH.test(url.pathname) && request.headers.get("sec-fetch-site") !== "same-origin") {
    return new Response("Reports are taken only from this site's pages", {
      status: 403,
      headers: { "cache-control": "no-store" },
    });
  }
  const api = ORIGIN_PATHS.some((re) => re.test(url.pathname));
  if (api || MCP_PATH.test(url.pathname)) {
    if (!env.EDGE_TOKEN) {
      return new Response("Edge misconfigured: EDGE_TOKEN is not set", {
        status: 503,
        headers: { "cache-control": "no-store" },
      });
    }
    if (api) url.searchParams.set(VERSION_PARAM, env.DEPLOY_VERSION!);
    const forwarded = api ? new Request(url, request) : new Request(request);
    forwarded.headers.set("x-edge-token", env.EDGE_TOKEN);
    const started = Date.now();
    const response = await fetch(forwarded);
    const recorded = recordRequest(env.USAGE, steward, request, url, response, started);
    return takeFeedback(recorded, request, feedbackMail(env), (p) => ctx.waitUntil(p));
  }
  if (env.APP_SHELL && SPA_PATHS.test(url.pathname)) {
    return env.ASSETS.fetch(new Request(new URL(env.APP_SHELL, url), request));
  }
  const response = await env.ASSETS.fetch(request);
  if (
    ASSETS_PATH.test(url.pathname) &&
    response.headers.get("content-type")?.startsWith("text/html")
  ) {
    return notFound();
  }
  return response;
}

function feedbackMail(env: Env): FeedbackMail | null {
  // Trimmed: a secret pasted with a trailing newline is not a valid address.
  const from = env.FEEDBACK_FROM?.trim();
  const to = env.FEEDBACK_TO?.trim();
  if (!env.FEEDBACK_MAIL || !from || !to) return null;
  return { binding: env.FEEDBACK_MAIL, from, to };
}

// Behind the password an answer is for signed-in clients only: `public` becomes `private`,
// so a shared cache between the browser and the edge (a corporate proxy) cannot replay
// it to anyone else. The zone cache has already answered or stored it by then, inside
// `fetch` (/api/*), and the assets binding is no cache.
function privateCache(response: Response): Response {
  const cacheControl = response.headers.get("cache-control");
  if (!cacheControl?.includes("public")) return response;
  const copy = new Response(response.body, response);
  copy.headers.set("cache-control", cacheControl.replace(/\bpublic\b/, "private"));
  return copy;
}

function notFound(): Response {
  return new Response("Not found", { status: 404, headers: { "cache-control": "no-store" } });
}
