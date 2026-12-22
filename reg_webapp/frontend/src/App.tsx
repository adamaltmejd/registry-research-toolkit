import {
  createEffect,
  createMemo,
  createSignal,
  flush,
  Match,
  onSettled,
  Show,
  Switch,
} from "solid-js";
import styles from "./App.module.css";
import { brandName, getContext, stewardConfig } from "./lib/api";
import { BrowseTree } from "./lib/BrowseTree";
import { CatalogNodeView } from "./lib/CatalogNodeView";
import {
  registerOfPath,
  routeBreadcrumbs,
  trailAncestors,
  unqualifiedCatalogPath,
} from "./lib/catalog";
import {
  ancestorNameRead,
  CLASSIFICATIONS,
  isTablePathRead,
} from "./lib/catalog_names";
import { Home } from "./lib/Home";
import { ProjectEditor } from "./lib/ProjectEditor";
import { createProjectCheck } from "./lib/project_check";
import { projectStore } from "./lib/project_store";
import { ReportProblem } from "./lib/ReportProblem";
import { createCatalogRead, createResource, createRoute } from "./lib/reactive";
import { onNavClick } from "./lib/router";
import { SiteFooter } from "./lib/SiteFooter";
import { REGKIT_SITE } from "./lib/site";
import { svgHref, TopBar } from "./lib/TopBar";
import { Boundary } from "./lib/ui/Boundary";
import { Breadcrumbs } from "./lib/ui/Breadcrumbs";
import { focusBrowseColumn } from "./lib/ui/column_keys";
import { StatusRow } from "./lib/ui/StatusRow";
import { VariableList } from "./lib/VariableList";

/** The provider column's id: the narrow register browser's button controls it. */
const REGISTER_BROWSER = "register-browser";

export function App() {
  const context = createResource(
    () => "context",
    () => getContext(),
  );
  const config = () => stewardConfig(context().data);
  const brand = () => brandName(context().data);
  createEffect(brand, (name) => {
    // No name while the context is missing: never the toolkit's on a steward
    // site. regkit.se's title is in its index.html.
    if (!REGKIT_SITE) document.title = name ?? "Data browser";
  });
  createEffect(
    () => config()?.logo,
    (logo) => {
      if (logo === undefined) return;
      // The shell links the toolkit's mark; a steward site shows its own logo
      // instead, and no touch icon (the toolkit's PNG, and iOS takes no SVG there).
      const icon =
        document.head.querySelector<HTMLLinkElement>('link[rel="icon"]');
      if (icon) icon.href = svgHref(logo);
      document.head.querySelector('link[rel="apple-touch-icon"]')?.remove();
    },
  );

  const route = createRoute();
  const path = createMemo(() => {
    const at = route();
    return at.name === "catalog-node" ? at.fqidPath : null;
  });
  const notFound = () => {
    const at = route();
    return at.name === "not-found" ? at.path : null;
  };
  const isClass = () =>
    path() === CLASSIFICATIONS || !!path()?.startsWith(`${CLASSIFICATIONS}/`);
  const registerFqid = () => {
    const at = path();
    return at === null ? null : registerOfPath(at);
  };
  // A file that did not open is /project's to report: leaving the page drops it.
  createEffect(
    () => route().name,
    (name) => {
      if (name !== "project") projectStore.setOpenError(null);
    },
  );
  // "Report a problem" is in one place per page, where the server takes
  // reports: the row at the page's foot, or on a page without one (the start
  // page) regkit.se's footer (maintainer rulings 2026-12-17).
  const reportVersion = () => {
    const { data } = context();
    return data?.feedback ? data.catalog_version : null;
  };
  const onHome = () => route().name === "home";
  const validation = createProjectCheck(() => context().data?.catalog ?? null);

  // A table address renders its register's page (#2316): its trail ends at the
  // provider, as the register's own does.
  const tablePage = createCatalogRead(() => isTablePathRead(path()));
  const trail = createCatalogRead(() =>
    trailAncestors(route()).map((ref) => ({
      ref,
      name: ancestorNameRead(ref),
    })),
  );
  const breadcrumbs = createMemo(() =>
    routeBreadcrumbs(
      route(),
      new Map(
        trail().flatMap(({ ref, name }, depth) =>
          name.value && !(depth === 1 && tablePage())
            ? [[ref, name.value] as const]
            : [],
        ),
      ),
    ),
  );

  // Below the narrow breakpoint the provider column is a browser the top
  // bar's button shows in place of the page (#2403); above it CSS ignores
  // this. It is open on the page it was opened on, and on each page the
  // arrows open as they pass its rows; any other navigation (a link, the
  // history, a search result) closes it, as do a press on a row and Escape.
  const routeKey = () => path() ?? route().name;
  const [openAt, setOpenAt] = createSignal<string | null>(null);
  const browserOpen = () => openAt() === routeKey();
  // Left behind by any other navigation, so the history never reopens it.
  createEffect(routeKey, (key) => {
    setOpenAt((at) => (at === key ? at : null));
  });
  let browserButton: HTMLButtonElement | undefined;
  /** Below the breakpoint, where the button is drawn. */
  const narrow = () => browserButton?.offsetParent != null;
  /** Close the browser, focus returning to its button. Above the breakpoint
   * the column is the page's own: focus stays in it. */
  const closeBrowser = () => {
    setOpenAt(null);
    if (narrow()) browserButton?.focus();
  };

  onSettled(() => {
    const onClick = (event: MouseEvent) => {
      onNavClick(event);
      // A link pressed anywhere but in the browser closes it, also one to the
      // page already open, whose URL does not change.
      if (
        event.target instanceof Element &&
        event.target.closest("a[href]") &&
        !event.target.closest(`#${REGISTER_BROWSER}`)
      )
        setOpenAt(null);
    };
    document.addEventListener("click", onClick);
    return () => document.removeEventListener("click", onClick);
  });

  return (
    <div class={styles.app}>
      <Boundary what="The top bar">
        <TopBar
          context={context().data}
          validation={validation()}
          browser={{
            open: browserOpen(),
            controls: REGISTER_BROWSER,
            ref: (button) => {
              browserButton = button;
            },
            onSearchChoose: () => setOpenAt(null),
            onToggle: () => {
              if (browserOpen()) return closeBrowser();
              setOpenAt(routeKey());
              // Drawn first, so focus can move into it, onto the open page's row.
              flush();
              focusBrowseColumn("registers");
            },
          }}
        />
      </Boundary>
      <Show when={context().error}>
        <StatusRow tone="error" live="alert" class={styles.contextError}>
          {`The deployment details did not load (${context().error}). Reload the page to try again.`}
        </StatusRow>
      </Show>
      {/* The home page has no register to list, so no variables column;
          regkit.se's start page draws no column at all. */}
      <div
        class={styles.body}
        data-browser-open={browserOpen() ? "" : undefined}
        data-page={onHome() ? (REGKIT_SITE ? "start" : "home") : undefined}
      >
        <Boundary what="The provider list" class={styles.browse}>
          <BrowseTree
            id={REGISTER_BROWSER}
            class={styles.browse}
            onBrowse={(key) => {
              // The arrows open a row's page behind the open browser: it stays
              // open there.
              if (browserOpen() && narrow()) setOpenAt(key);
            }}
            onChoose={closeBrowser}
            onEscape={closeBrowser}
          />
        </Boundary>
        {/* One instance on every route: opening a variable from a
            provider's list keeps focus in the column as it re-roots. */}
        <Boundary what="The variable list" class={styles.list}>
          <VariableList
            registerFqid={registerFqid()}
            // A provider's own page lists all its registers' variables.
            providerFqid={!isClass() && !path()?.includes("/") ? path() : null}
            classPath={isClass() ? path() : null}
            selectedFqid={
              unqualifiedCatalogPath(path() ?? "").split("/").length > 2
                ? path()
                : null
            }
            class={styles.list}
          />
        </Boundary>
        <main class={styles.detail}>
          <Boundary what="The breadcrumbs" class={styles.crumbs}>
            <Breadcrumbs
              items={breadcrumbs()}
              busy={trail().some(({ name }) => name.loading)}
              class={styles.crumbs}
            />
          </Boundary>
          <div class={styles.routed}>
            {/* Another page starts afresh, after a failed one too. */}
            <Show when={routeKey()} keyed>
              <Boundary what="This page">
                <Switch>
                  <Match when={onHome()}>
                    <Home config={config()} brand={brand()} />
                  </Match>
                  <Match when={route().name === "project"}>
                    <ProjectEditor
                      context={context().data}
                      validation={validation()}
                    />
                  </Match>
                  <Match when={path()}>
                    {(at) => (
                      <CatalogNodeView
                        fqidPath={at()}
                        context={context().data}
                        validation={validation().data}
                      />
                    )}
                  </Match>
                  <Match when={notFound()}>
                    {(at) => <NotFound path={at()} />}
                  </Match>
                </Switch>
              </Boundary>
            </Show>
          </div>
          <Show when={onHome() ? null : reportVersion()}>
            {(version) => (
              <Boundary what="Report a problem">
                <ReportProblem catalogVersion={version()} />
              </Boundary>
            )}
          </Show>
        </main>
      </div>
      <Show when={REGKIT_SITE}>
        <Boundary what="The footer">
          <SiteFooter reportVersion={onHome() ? reportVersion() : null} />
        </Boundary>
      </Show>
    </div>
  );
}

function NotFound(props: { path: string }) {
  return (
    <article>
      <h1 class={styles.notFoundTitle}>Not found</h1>
      <p>
        No page at <code>{props.path}</code>.
      </p>
      <p>
        <a href="/">Back to the start page</a>
      </p>
    </article>
  );
}
