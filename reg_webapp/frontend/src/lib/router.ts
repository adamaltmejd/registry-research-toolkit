/**
 * A tiny hand-rolled, path-based client router (no routing-library dep). URLs
 * mirror the API: `/catalog/scb/lisa` (register),
 * `/catalog/scb/lisa/kon` (variable), `/catalog/class/<slug>`. Navigation is
 * `history.pushState`; back/forward is `popstate`; internal `<a>` clicks are
 * intercepted so they don't full-reload.
 *
 * A cold load of a deep link (`/catalog/...`) is the edge's job: a steward's edge
 * worker serves `index.html` for any path that is not an asset or the API
 * (`single-page-application` fallback, reg_webapp/DESIGN.md → Steward repositories);
 * regkit.se's serves it for the app's own paths and as the 404 page for the rest
 * (reg_webapp/DESIGN.md → "Deployment"). The Vite dev server does the same
 * (`appType: 'spa'`), so `bun run dev` deep-links work.
 */

import { listeners } from "./listeners";

/** The parsed current route. `home` is `/` (the start page, #675);
 * `catalog-node` carries the FQID path after `/catalog/`; `project` is the
 * authoring surface; `not-found` is anything else. `/catalog` itself
 * is no page: it is `home`, and the router rewrites the address to `/`
 * (maintainer 2026-11-11, #2403). */
export type Route =
  | { name: "home" }
  | { name: "catalog-node"; fqidPath: string }
  | { name: "project" }
  | { name: "not-found"; path: string };

/** `decodeURIComponent` that returns `null` on a malformed percent-sequence
 * instead of throwing a `URIError`. Load-bearing: `parseRoute` runs at module
 * import (the `Router` singleton's field initializer), so an unguarded throw
 * on a cold deep-link to e.g. `/catalog/%` would escape module evaluation and
 * white-screen the whole SPA rather than render a not-found page. */
function safeDecode(segment: string): string | null {
  try {
    return decodeURIComponent(segment);
  } catch {
    return null;
  }
}

/** The data browser's old root page, retired (maintainer 2026-11-11, #2403):
 * the browse columns stand beside every page, so it showed nothing of its own. */
const CATALOG_ROOT = "/catalog";

/** `/catalog`, with or without trailing slashes, becomes the start page in place:
 * no reload and no new history entry, its query and hash dropped. A cold load
 * reaches it through the edge's SPA fallback, a link through `navigate`. */
function redirectCatalogRoot(): void {
  const { pathname } = window.location;
  if (pathname.replace(/\/+$/, "") === CATALOG_ROOT) {
    window.history.replaceState(window.history.state, "", "/");
  }
}

/** Parse a pathname into a route. Trailing slashes are tolerated; a malformed
 * percent-encoded segment routes to not-found (never throws). */
export function parseRoute(pathname: string): Route {
  const path = pathname.replace(/\/+$/, "") || "/";
  if (path === "/" || path === CATALOG_ROOT) {
    return { name: "home" };
  }
  if (path === "/project") {
    return { name: "project" };
  }
  if (path.startsWith("/catalog/")) {
    // Decode each segment (the router stores the human FQID; the api layer
    // re-encodes per segment when fetching). A malformed percent-sequence
    // (`null`) or an empty segment (a `//` in the path, an invalid FQID) routes
    // to not-found rather than fetching a mangled FQID.
    const segments = path.slice("/catalog/".length).split("/").map(safeDecode);
    if (segments.includes(null) || segments.includes("")) {
      return { name: "not-found", path };
    }
    const segs = segments as string[];
    return { name: "catalog-node", fqidPath: segs.join("/") };
  }
  return { name: "not-found", path };
}

const newEntry = () => Math.random().toString(36).slice(2);

/** The current history entry's id, kept in its state; an entry without one (a
 * load, a native `#hash` link) is given one. */
function entryId(): string {
  const id: unknown = window.history.state?.entry;
  if (typeof id === "string") return id;
  const fresh = newEntry();
  window.history.replaceState({ entry: fresh }, "");
  return fresh;
}

/** The current location as a vanilla store, read with `createRoute`
 * (`reactive.ts`). A module-level singleton: one router per SPA. */
class Router {
  /** `route` moves only when the PATHNAME does, so a query or hash navigation
   * keeps the route OBJECT, not just an equal one: a structurally equal
   * replacement would invalidate every route-derived prop. */
  #pathname = (redirectCatalogRoot(), window.location.pathname);
  #route: Route = parseRoute(this.#pathname);
  #entry = entryId();
  #popped = false;
  #changes = listeners();

  constructor() {
    window.addEventListener("popstate", () => {
      this.#popped = true;
      this.syncLocation();
    });
  }

  /** This visit's id: the same after Back or Forward to it, new after a
   * `navigate`, so a view can keep what it showed per visit. */
  get entry(): string {
    return this.#entry;
  }

  /** Whether the location shown was reached by Back or Forward, not by
   * `navigate`: a view may then show what it showed there before. */
  get popped(): boolean {
    return this.#popped;
  }

  get route(): Route {
    return this.#route;
  }

  /** Register a change listener; returns its removal. */
  subscribe = this.#changes.subscribe;

  /** Re-sync off `window.location` (from the popstate handler and from
   * `navigate` after its push) and notify if the pathname moved. */
  private syncLocation(): void {
    redirectCatalogRoot();
    this.#entry = entryId();
    const { pathname } = window.location;
    if (pathname === this.#pathname) {
      return;
    }
    this.#pathname = pathname;
    this.#route = parseRoute(pathname);
    this.#changes.notify();
  }

  /** Navigate to `url` (path + optional `?query`/`#hash`) via pushState (no
   * reload). A no-op when already at the full `url`. An arrow property,
   * so it can be handed on unbound. `replace` swaps the
   * current entry instead, for a control that commits on every step (a slider
   * key press) and must not leave one Back entry per step. A push to another
   * page opens it at the top, as a page load would, unless a `#hash` names
   * where to land; Back keeps the browser's own scroll restoration. */
  navigate = (url: string, { replace = false } = {}): void => {
    const current =
      window.location.pathname + window.location.search + window.location.hash;
    if (url === current) {
      return;
    }
    const target = new URL(url, window.location.href);
    const newPage =
      !replace &&
      target.pathname !== window.location.pathname &&
      target.hash === "";
    if (replace) window.history.replaceState(window.history.state, "", url);
    else window.history.pushState({ entry: newEntry() }, "", url);
    this.#popped = false;
    this.syncLocation();
    if (newPage) window.scrollTo(0, 0);
  };
}

export const router = new Router();

/**
 * `<a>`-click interception. Internal left-clicks (no modifier, same-origin, no
 * `target`) pushState-navigate; everything else (external links, new-tab
 * modifiers, `download`) falls through to the browser. Keyboard activation of an
 * `<a>` dispatches a native `click`, so it's intercepted too.
 *
 * App.tsx listens on the document, so a link anywhere, including one in a portalled
 * dialog, routes.
 */
export function onNavClick(event: MouseEvent): void {
  // Respect modifier-clicks / non-primary buttons (open-in-new-tab etc.).
  if (
    event.defaultPrevented ||
    event.button !== 0 ||
    event.metaKey ||
    event.ctrlKey ||
    event.shiftKey ||
    event.altKey
  ) {
    return;
  }
  // `event.target` is an `EventTarget` and can be a non-Element; only an Element
  // has `.closest` (calling it on a Text node / null would throw).
  const target = event.target;
  if (!(target instanceof Element)) {
    return;
  }
  // `closest("a")` also matches an SVG `<a>` (SVGAElement), which lacks the
  // HTMLHyperlinkElementUtils URL fields (`origin`/`pathname`/…) read below;
  // narrow to HTMLAnchorElement so those reads are sound (and skip SVG anchors).
  const anchor = target.closest("a");
  if (!(anchor instanceof HTMLAnchorElement)) {
    return;
  }
  const href = anchor.getAttribute("href");
  // Only intercept internal, same-tab, non-download links.
  if (
    href === null ||
    anchor.target ||
    anchor.hasAttribute("download") ||
    anchor.origin !== window.location.origin ||
    !href.startsWith("/")
  ) {
    return;
  }
  // Only intercept paths the SPA router OWNS (root + `/catalog/...`). A
  // same-origin link to a SERVER route (`/api/...`, `/openapi.json`)
  // or any other path must fall through to the browser — pushState-routing it
  // would render the SPA not-found instead of hitting the server.
  if (parseRoute(anchor.pathname).name === "not-found") {
    return;
  }
  event.preventDefault();
  // Preserve query + hash rather than silently dropping them.
  router.navigate(anchor.pathname + anchor.search + anchor.hash);
}
