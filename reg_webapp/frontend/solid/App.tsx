import type { JSX } from "@solidjs/web";
import {
  createEffect,
  createMemo,
  createSignal,
  flush,
  onSettled,
  Show,
} from "solid-js";
import styles from "../src/App.module.css";
import {
  brandName,
  type Context,
  getContext,
  getSegments,
  type SetShow,
  type VariableShow,
} from "../src/lib/api";
import nodeStyles from "../src/lib/CatalogNodeView.module.css";
import { registerOfPath, unqualifiedCatalogPath } from "../src/lib/catalog";
import {
  loadRegister,
  registerSubjectNames,
  sharedShow,
} from "../src/lib/catalog_names";
import { groupLanes } from "../src/lib/group_lanes";
import { onNavClick } from "../src/lib/router";
import { laneBreaks, placeBreaks } from "../src/lib/series_breaks";
import { focusBrowseColumn } from "../src/lib/ui/column_keys";
import variableStyles from "../src/lib/VariableView.module.css";
import { BrowseTree } from "./lib/BrowseTree";
import type { CoverageSubject } from "./lib/coverage_model";
import { createResource, createRoute } from "./lib/reactive";
import { TopBar } from "./lib/TopBar";
import { Boundary } from "./lib/ui/Boundary";
import { StatusRow } from "./lib/ui/StatusRow";
import { VariableCoverage } from "./lib/VariableCoverage";
import { VariableList } from "./lib/VariableList";

/** The register column's id: the narrow register browser's button controls it. */
const REGISTER_BROWSER = "register-browser";

/** The trial's shell: the real top bar, browse columns and coverage drawing. The
 * other parts of a page are stage 2's. */
export function App() {
  const context = createResource(
    () => "context",
    () => getContext(),
  );
  const route = createRoute();
  const path = createMemo(() => {
    const at = route();
    return at.name === "catalog-node" ? at.fqidPath : null;
  });
  const isClass = () => path() === "class" || !!path()?.startsWith("class/");
  const registerFqid = () => {
    const at = path();
    return at === null ? null : registerOfPath(at);
  };
  createEffect(
    () => brandName(context().data),
    (brand) => {
      document.title = brand ?? "Data browser";
    },
  );

  // Below the narrow breakpoint the register column is a browser the top bar's
  // button shows in place of the page; above it CSS ignores this. Any navigation
  // but the arrows passing its own rows closes it.
  const routeKey = () => path() ?? route().name;
  const [openAt, setOpenAt] = createSignal<string | null>(null);
  const browserOpen = () => openAt() === routeKey();
  let browserButton: HTMLButtonElement | undefined;
  const narrow = () => browserButton?.offsetParent != null;
  const closeBrowser = () => {
    setOpenAt(null);
    if (narrow()) browserButton?.focus();
  };

  onSettled(() => {
    const onClick = (event: MouseEvent) => {
      onNavClick(event);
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
              // Drawn first, so focus can move into it.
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
      <div
        class={styles.body}
        data-browser-open={browserOpen() ? "" : undefined}
        data-page={route().name === "home" ? "home" : undefined}
      >
        <Boundary what="The register list" class={styles.browse}>
          <BrowseTree
            id={REGISTER_BROWSER}
            class={styles.browse}
            onBrowse={(key) => {
              if (browserOpen() && narrow()) setOpenAt(key);
            }}
            onChoose={closeBrowser}
            onEscape={closeBrowser}
          />
        </Boundary>
        <Boundary what="The variable list" class={styles.list}>
          <VariableList
            registerFqid={registerFqid()}
            // A provider's own page lists all its registers' variables.
            providerFqid={
              path() !== null && !isClass() && !path()?.includes("/")
                ? path()
                : null
            }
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
          <div class={styles.routed}>
            <Boundary what="This page">
              <Show when={path()} keyed fallback={<Later />}>
                {(at) => <CatalogPage path={at} context={context().data} />}
              </Show>
            </Boundary>
          </div>
        </main>
      </div>
    </div>
  );
}

const Later = () => (
  <p class={nodeStyles.note}>
    This page is not part of the trial's first stage.
  </p>
);

/** A variable's or a group's page: its title and its coverage drawing. */
function CatalogPage(props: { path: string; context: Context | null }) {
  const node = createResource(
    () => props.path,
    (signal, path) => sharedShow(path, signal),
  );
  const shown = () => {
    const { data } = node();
    return data?.kind === "variable" || data?.kind === "set" ? data : null;
  };
  // A grouped variable's address shows its group's page, at its lane.
  const groupRef = () => {
    const at = shown();
    return at?.kind === "variable" ? (at.sets?.[0]?.fqid ?? null) : null;
  };
  const group = createResource(groupRef, (signal, ref) =>
    sharedShow(ref, signal),
  );
  const page = (): VariableShow | SetShow | null => {
    if (groupRef() === null) return shown();
    const { data } = group();
    return data?.kind === "set" ? data : null;
  };
  return (
    <Show
      when={!node().loading && !group().loading}
      fallback={
        <p class={nodeStyles.note} aria-busy="true">
          Loading…
        </p>
      }
    >
      <Show
        when={!node().error && !group().error}
        fallback={
          <StatusRow tone="error" live="alert">
            {`This page did not load (${node().error ?? group().error}). Reload the page to try again.`}
          </StatusRow>
        }
      >
        <Show when={page()} fallback={<Later />}>
          {(at) => (
            <Coverage
              node={at()}
              context={props.context}
              focus={groupRef() === null ? null : props.path}
            />
          )}
        </Show>
      </Show>
    </Show>
  );
}

// simplify: a longer description is cut to two lines with "More"; measure the
// overflow instead if short texts start to hide behind it.
const LONG = 90;

/** A group member's description where it differs from the group's, in its lane's
 * name column. */
function MemberDescription(props: { description: string }) {
  const [open, setOpen] = createSignal(false);
  const long = () => props.description.length > LONG;
  return (
    <>
      <p
        class={variableStyles.memberDescription}
        data-open={open() || !long() ? "" : undefined}
      >
        {props.description}
      </p>
      <Show when={long()}>
        <button
          type="button"
          class={["link", variableStyles.more]}
          aria-expanded={open() ? "true" : "false"}
          onClick={() => setOpen((current) => !current)}
        >
          {open() ? "Less" : "More"}
        </button>
      </Show>
    </>
  );
}

function Coverage(props: {
  node: VariableShow | SetShow;
  context: Context | null;
  focus: string | null;
}) {
  const register = createResource(
    () => props.node.register,
    (signal, ref) => loadRegister(ref, signal),
  );
  const segments = createResource(
    () => (props.node.kind === "variable" ? props.node.fqid : null),
    (signal, ref) => getSegments(ref, { signal }),
  );
  const subjects = createMemo((): CoverageSubject<JSX.Element>[] => {
    const { node } = props;
    if (node.kind === "variable")
      return [
        {
          fqid: node.fqid,
          name: node.name,
          segments: segments().data ?? [],
        },
      ];
    return groupLanes(node).lanes.map(({ member, title, sub }) => ({
      fqid: member.fqid,
      name: member.name,
      segments: member.segments,
      lane: {
        name: title,
        sub,
        wrap: true,
        detail: member.description ? (
          <MemberDescription description={member.description} />
        ) : undefined,
      },
    }));
  });
  const breaks = createMemo(() => {
    const { node } = props;
    return laneBreaks(
      node.kind === "variable"
        ? placeBreaks(null, node.series_breaks)
        : groupLanes(node).lanes.flatMap(({ member, title }) =>
            placeBreaks(title, member.series_breaks),
          ),
    );
  });
  const failure = () => register().error ?? segments().error;
  return (
    <article class={nodeStyles.page}>
      <h1 class={styles.notFoundTitle}>{props.node.name}</h1>
      <Show
        when={!register().loading && !segments().loading}
        fallback={
          <p class={nodeStyles.note} aria-busy="true">
            Loading the years…
          </p>
        }
      >
        <Show
          when={failure() === null}
          fallback={
            <StatusRow tone="error" live="alert">
              {`The years did not load (${failure()}). Reload the page to try again.`}
            </StatusRow>
          }
        >
          <VariableCoverage
            subjects={subjects()}
            label={
              props.node.kind === "set" ? "Group members" : "Variable columns"
            }
            register={props.node.register}
            group={props.node.kind === "set" ? props.node.fqid : null}
            names={registerSubjectNames(register().data)}
            context={props.context}
            tables={register().data?.tables ?? null}
            validation={null}
            focus={props.focus}
            breaks={breaks()}
          />
        </Show>
      </Show>
    </article>
  );
}
