import { useEffect, useRef, useState } from "react";
import { I18nProvider, RouterProvider } from "react-aria-components";
import { flushSync } from "react-dom";
import styles from "./App.module.css";
import {
  brandName,
  type Context,
  getContext,
  type OrderCheck,
  stewardConfig,
} from "./lib/api";
import { BrowseTree } from "./lib/BrowseTree";
import { CatalogNodeView } from "./lib/CatalogNodeView";
import {
  registerOfPath,
  routeBreadcrumbs,
  trailAncestors,
  unqualifiedCatalogPath,
} from "./lib/catalog";
import { ancestorNameRead, isTablePathRead } from "./lib/catalog_names";
import { Home } from "./lib/Home";
import { ProjectEditor } from "./lib/ProjectEditor";
import { projectStore } from "./lib/project_store";
import { ReportProblem } from "./lib/ReportProblem";
import { onNavClick, type Route, router } from "./lib/router";
import { SiteFooter } from "./lib/SiteFooter";
import { REGKIT_SITE } from "./lib/site";
import { TopBar } from "./lib/TopBar";
import { Breadcrumbs } from "./lib/ui/Breadcrumbs";
import { focusBrowseColumn } from "./lib/ui/column_keys";
import { StatusRow } from "./lib/ui/StatusRow";
import { useAsyncResource } from "./lib/use_async_resource";
import { useProjectCheck } from "./lib/use_project";
import { useRoute } from "./lib/use_router";
import { useCatalogRead } from "./lib/use_store_read";
import { VariableList } from "./lib/VariableList";

const useHref = (href: string) => href;

/** The register column's id: the narrow register browser's button controls it. */
const REGISTER_BROWSER = "register-browser";

export function App() {
  const context = useAsyncResource("context", getContext);
  const config = stewardConfig(context.data);
  const brand = brandName(context.data);
  const logo = config
    ? `data:image/svg+xml,${encodeURIComponent(config.logo)}`
    : null;
  useEffect(() => {
    // No name while the context is missing: never the toolkit's on a steward
    // site. regkit.se's title is in its index.html.
    if (!REGKIT_SITE) document.title = brand ?? "Data browser";
    if (logo === null) return;
    // The shell links the toolkit's mark; a steward site shows its own logo instead,
    // and no touch icon (the toolkit's PNG, and iOS takes no SVG there).
    const icon =
      document.head.querySelector<HTMLLinkElement>('link[rel="icon"]');
    const touch = document.head.querySelector('link[rel="apple-touch-icon"]');
    const toolkitIcon = icon?.href;
    if (icon) icon.href = logo;
    touch?.remove();
    return () => {
      if (icon && toolkitIcon) icon.href = toolkitIcon;
      if (touch) document.head.append(touch);
    };
  }, [brand, logo]);
  const route = useRoute();
  // A file that did not open is /project's to report: leaving the page drops
  // it. On the route, not /project's unmount, which StrictMode replays.
  useEffect(() => {
    if (route.name !== "project") projectStore.setOpenError(null);
  }, [route.name]);
  // "Report a problem" is in one place per page, where the server takes
  // reports: the row at the page's foot, or on a page without one (the start
  // page) regkit.se's footer (maintainer rulings 2026-12-17).
  const catalogVersion = context.data?.feedback
    ? context.data.catalog_version
    : null;
  const reportRow = catalogVersion !== null && route.name !== "home";
  const validation = useProjectCheck(context.data?.catalog ?? null);
  const registerFqid =
    route.name === "catalog-node" ? registerOfPath(route.fqidPath) : null;
  // A provider's own page lists all its registers' variables.
  const providerFqid =
    route.name === "catalog-node" &&
    !route.fqidPath.includes("/") &&
    route.fqidPath !== "class"
      ? route.fqidPath
      : null;
  const classPath =
    route.name === "catalog-node" &&
    (route.fqidPath === "class" || route.fqidPath.startsWith("class/"))
      ? route.fqidPath
      : null;
  // A table address renders its register's page (#2316): its trail ends at the
  // provider, as the register's own does.
  const tablePage = useCatalogRead(
    isTablePathRead,
    route.name === "catalog-node" ? route.fqidPath : null,
  );
  const [providerRef = null, registerRef = null] = trailAncestors(route);
  const provider = useCatalogRead(ancestorNameRead, providerRef);
  const register = useCatalogRead(ancestorNameRead, registerRef);
  const names = new Map<string, string>();
  if (providerRef && provider.value) names.set(providerRef, provider.value);
  if (registerRef && register.value && !tablePage)
    names.set(registerRef, register.value);
  const breadcrumbs = routeBreadcrumbs(route, names);

  // Below the narrow breakpoint the register column is a browser the top
  // bar's button shows in place of the page (#2403); above it CSS ignores
  // this. It is open on the page it was opened on, and on each page the
  // arrows open as they pass its rows; any other navigation (a link, the
  // history, a search result) closes it, as do a press on a row and Escape.
  const routeKey = route.name === "catalog-node" ? route.fqidPath : route.name;
  const [openAt, setOpenAt] = useState<string | null>(null);
  // Left behind by any other navigation (the history; a link, below), so the
  // history never reopens it.
  if (openAt !== null && openAt !== routeKey) setOpenAt(null);
  const browserOpen = openAt === routeKey;
  const browserButton = useRef<HTMLButtonElement>(null);
  /** Below the breakpoint, where the button is drawn. */
  const narrow = () => browserButton.current?.offsetParent != null;
  /** Close the browser, focus returning to its button. Above the breakpoint
   * the column is the page's own: focus stays in it. */
  const closeBrowser = () => {
    setOpenAt(null);
    if (narrow()) browserButton.current?.focus();
  };
  const toggleBrowser = () => {
    if (browserOpen) return closeBrowser();
    // Drawn first, so focus can move into it, onto the open page's row.
    flushSync(() => setOpenAt(routeKey));
    focusBrowseColumn("registers");
  };
  /** The arrows open a row's page behind the open browser: it stays open
   * there. */
  const browseTo = (key: string) => {
    if (browserOpen && narrow()) setOpenAt(key);
  };

  useEffect(() => {
    document.addEventListener("click", onNavClick);
    // A link pressed anywhere but in the browser closes it, also one to the
    // page already open, whose URL does not change.
    const onLinkClick = (event: MouseEvent) => {
      const target = event.target;
      if (
        target instanceof Element &&
        target.closest("a[href]") &&
        !target.closest(`#${REGISTER_BROWSER}`)
      ) {
        setOpenAt(null);
      }
    };
    document.addEventListener("click", onLinkClick);
    return () => {
      document.removeEventListener("click", onNavClick);
      document.removeEventListener("click", onLinkClick);
    };
  }, []);

  return (
    <RouterProvider navigate={router.navigate} useHref={useHref}>
      <I18nProvider locale="en-US">
        <div className={styles.app}>
          <TopBar
            context={context.data}
            validation={validation}
            browser={{
              open: browserOpen,
              controls: REGISTER_BROWSER,
              onToggle: toggleBrowser,
              onSearchChoose: () => setOpenAt(null),
            }}
            browserButtonRef={browserButton}
          />
          {context.error && (
            <StatusRow
              tone="error"
              live="alert"
              className={styles.contextError}
            >
              The deployment details did not load ({context.error}). Reload the
              page to try again.
            </StatusRow>
          )}
          {/* The home page has no register to list, so no variables column;
            regkit.se's start page draws no column at all. */}
          <div
            className={styles.body}
            data-browser-open={browserOpen || undefined}
            data-page={
              route.name === "home"
                ? REGKIT_SITE
                  ? "start"
                  : "home"
                : undefined
            }
          >
            <BrowseTree
              id={REGISTER_BROWSER}
              className={styles.browse}
              onBrowse={browseTo}
              onChoose={closeBrowser}
              onEscape={closeBrowser}
            />
            {/* One instance on every route: opening a variable from a
              provider's list keeps focus in the column as it re-roots. */}
            <VariableList
              registerFqid={registerFqid}
              providerFqid={providerFqid}
              classPath={classPath}
              selectedFqid={
                route.name === "catalog-node" &&
                unqualifiedCatalogPath(route.fqidPath).split("/").length > 2
                  ? route.fqidPath
                  : null
              }
              className={styles.list}
            />
            <main className={styles.detail}>
              <Breadcrumbs
                items={breadcrumbs}
                busy={provider.loading || register.loading}
                className={styles.crumbs}
              />
              <div className={styles.routed}>
                {route.name === "project" ? (
                  <ProjectEditor
                    context={context.data}
                    validation={validation}
                  />
                ) : (
                  <RoutedView
                    route={route}
                    context={context.data}
                    validation={validation.data}
                  />
                )}
              </div>
              {reportRow && <ReportProblem catalogVersion={catalogVersion} />}
            </main>
          </div>
          {REGKIT_SITE && (
            <SiteFooter reportVersion={reportRow ? null : catalogVersion} />
          )}
        </div>
      </I18nProvider>
    </RouterProvider>
  );
}

// Remaining entity and project pages return in W3–W5.
function RoutedView({
  route,
  context,
  validation,
}: {
  route: Exclude<Route, { name: "project" }>;
  context: Context | null;
  validation: OrderCheck | null;
}) {
  switch (route.name) {
    case "home":
      return (
        <Home config={stewardConfig(context)} brand={brandName(context)} />
      );
    case "catalog-node":
      return (
        <CatalogNodeView
          key={route.fqidPath}
          fqidPath={route.fqidPath}
          context={context}
          validation={validation}
        />
      );
    case "not-found":
      return <NotFound path={route.path} />;
  }
}

function NotFound({ path }: { path: string }) {
  return (
    <article>
      <h1 className={styles.notFoundTitle}>Not found</h1>
      <p>
        No page at <code>{path}</code>.
      </p>
      <p>
        <a href="/">Back to the start page</a>
      </p>
    </article>
  );
}
