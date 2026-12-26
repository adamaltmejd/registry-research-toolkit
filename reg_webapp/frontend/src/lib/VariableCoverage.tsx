import type { JSX } from "@solidjs/web";
import {
  type Accessor,
  createEffect,
  createMemo,
  createSignal,
  createUniqueId,
  For,
  Show,
} from "solid-js";
import {
  bindingSources,
  type FileOf,
  type TablePeriodMetadata,
} from "./add_columns";
import {
  type Context,
  type Coverage,
  errMessage,
  type OrderCheck,
  reportPicks,
} from "./api";
import { count, registerOf } from "./catalog";
import {
  graphRead,
  groupGraphReads,
  type Read,
  registerRead,
  retrySharedDaysRead,
  sharedDaysReads,
} from "./catalog_names";
import { type CoverageSubject, coverageModel } from "./coverage_model";
import { LaneGraph } from "./LaneGraph";
import type { LaneBreak } from "./lane_model";
import { PeriodThumbs } from "./PeriodThumbs";
import { sameYearWindow, yearWindowLabel } from "./period";
import { quiet } from "./project_check";
import type { ProjectData, ProjectStudyWindow } from "./project_data";
import { projectStore } from "./project_store";
import {
  createCatalogRead,
  createProject,
  createReloadReset,
  createResource,
  distinct,
} from "./reactive";
import { orderRefusals, type Probe } from "./refusals";
import { yearSpan } from "./study_window";
import addBarStyles from "./ui/AddBar.module.css";
import { Button, buttonClass } from "./ui/Button";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import styles from "./VariableCoverage.module.css";
import type { ValidationIssue } from "./validation";

const failed = (reads: Record<string, Read<unknown>>) =>
  Object.values(reads).some((read) => !read.loading && read.value === null);
const readAll = <T,>(refs: readonly string[], read: (ref: string) => Read<T>) =>
  Object.fromEntries(refs.map((ref) => [ref, read(ref)]));

/** The one-hop succession of the page's variables: their graphs, and the names
 * of other registers they reach. A group's one read answers for every member. */
export function createSuccession(
  fqids: Accessor<readonly string[]>,
  register: Accessor<string>,
  group: Accessor<string | null>,
) {
  const graphs = createCatalogRead(() => {
    const ref = group();
    return ref ? groupGraphReads(ref, fqids()) : readAll(fqids(), graphRead);
  });
  const registers = createCatalogRead(() =>
    readAll(
      distinct(
        Object.values(graphs()).flatMap((read) =>
          (read.value?.nodes ?? [])
            .map((node) => registerOf(node.fqid))
            .filter((ref) => ref !== register()),
        ),
      ),
      registerRead,
    ),
  );
  return createMemo(() => ({
    graphs: Object.values(graphs()).flatMap((read) =>
      read.value ? [read.value] : [],
    ),
    registerNames: new Map(
      // Empty while it loads.
      Object.entries(registers()).flatMap(([ref, read]) =>
        read.value || read.loading
          ? [[ref, read.value?.name ?? ""] as const]
          : [],
      ),
    ),
    loading: Object.values(graphs()).some((read) => read.loading),
    error: failed(graphs())
      ? "Replacements did not load."
      : failed(registers())
        ? "Register names did not load."
        : null,
  }));
}

/** The page's columns on one axis, with the add flow over them: one subject on a
 * variable page, every member on a group page. */
export function VariableCoverage(props: {
  subjects: readonly CoverageSubject[];
  /** The drawing's accessible name. */
  label: string;
  /** The subjects are a group's members. */
  group: boolean;
  succession: ReturnType<ReturnType<typeof createSuccession>>;
  names: ReadonlyMap<string, string>;
  context: Context | null;
  tables: readonly TablePeriodMetadata[] | null;
  /** What the register's tables deliver. */
  coverage: Coverage["tables"];
  validation: OrderCheck | null;
  fileOf: FileOf;
  focus?: string | null;
  breaks?: readonly LaneBreak[];
  /** The page's own reads: until they land there is nothing to draw. */
  loading: boolean;
  failed: string | null;
  onRetry: () => void;
  /** The rest of the page: the actions of a staged change stick under it. */
  children: JSX.Element;
}) {
  let region!: HTMLDivElement;
  let timeline: HTMLDivElement | undefined;
  const project = createProject();
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(new Set());
  const [period, setPeriod] = createSignal<ProjectStudyWindow | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [done, setDone] = createSignal<"added" | "removed" | null>(null);
  // A column staged to add is staged to remove once another tab has added it.
  createReloadReset(() => {
    setSelected(new Set<string>());
    setPeriod(null);
    setError(null);
    setDone(null);
  });
  // A bound table is read whole for the days its releases share: there a source
  // takes only the releases it names, releaseless rows included. A table with
  // parallel files is read before a press, which names a file's releases.
  const sharedDays = createCatalogRead(() =>
    sharedDaysReads(
      distinct(
        props.subjects.flatMap((subject) =>
          subject.segments.flatMap((segment) =>
            props.fileOf(segment) ||
            bindingSources(project().draft, subject.fqid, segment.table)
              .length > 0
              ? [segment.table]
              : [],
          ),
        ),
      ),
    ),
  );
  const unreadable = () =>
    Object.entries(sharedDays()).flatMap(([table, read]) =>
      !read.loading && read.value === null ? [table] : [],
    );
  /** The last answer of what the order refuses, kept while the next is asked,
   * so a moving thumb does not flash the columns back. A signal, since the
   * model that reads it also says what to ask next. */
  const [refused, setRefused] = createSignal<
    ReadonlyMap<string, ValidationIssue[]>
  >(new Map());
  const model = createMemo(() =>
    coverageModel({
      subjects: props.subjects,
      names: props.names,
      context: props.context,
      tables: props.tables,
      validation: props.validation,
      successions: props.succession.graphs,
      coverage: props.coverage,
      sharedDays: new Map(
        Object.entries(sharedDays()).flatMap(([table, read]) =>
          read.value ? [[table, read.value] as const] : [],
        ),
      ),
      unreadable: new Set(unreadable()),
      draft: project().draft,
      allowAdd: props.context !== null,
      selected: selected(),
      period: period(),
      fileOf: props.fileOf,
      refused: refused(),
    }),
  );
  const [attempt, setAttempt] = createSignal(0);
  /** The first question is asked at once: until its answer a refused column
   * looks like any other. */
  let answered = false;
  const check = createResource(
    () => {
      const { draft } = project();
      if (!model().live || !draft || !props.tables || props.loading)
        return null;
      const probes = model().probes(draft);
      return probes.length ? JSON.stringify([draft, probes, attempt()]) : null;
    },
    async (signal, key) => {
      if (answered) await quiet(signal);
      const [draft, probes] = JSON.parse(key) as [ProjectData, Probe[]];
      return orderRefusals(draft, probes, signal);
    },
  );
  createEffect(
    () => ({ ...check(), fqids: props.subjects.map((each) => each.fqid) }),
    ({ loading, data, fqids }) => {
      if (loading) return;
      setRefused(data ?? new Map());
      if (!data) return;
      answered = true;
      // A staged add the order refuses is dropped, as one with no years left is.
      const picks = new Set(
        fqids.flatMap((fqid) =>
          [...data.keys()].flatMap((key) =>
            key.startsWith(`${fqid} `) ? [key.slice(fqid.length + 1)] : [],
          ),
        ),
      );
      setSelected(
        (previous) => new Set([...previous].filter((pick) => !picks.has(pick))),
      );
    },
  );

  const setAddWindow = (next: ProjectStudyWindow | null) => {
    setSelected(model().keepStaged(next));
    setPeriod(next);
  };
  const toggle = (id: string) => {
    setSelected((previous) => model().toggle(previous, id));
    setDone(null);
    setError(null);
  };
  /** Commit one half of the staged change. The bar's buttons go after it, so
   * focus moves to the drawing. */
  const commit = (outcome: "added" | "removed") => {
    const current = projectStore.draft;
    const { addKeys, removeKeys } = model();
    const keys = outcome === "added" ? addKeys : removeKeys;
    if (!current || keys.length === 0) return;
    try {
      if (outcome === "added") {
        const { project: next, picks } = model().added(current);
        projectStore.updateField({
          sources: next.sources,
          panels: next.panels,
        });
        reportPicks(picks);
      } else {
        // A source that goes takes its panel memberships with it.
        const { sources, panels } = model().removed(current);
        projectStore.updateField({ sources, panels });
      }
      setSelected(
        (previous) =>
          new Set([...previous].filter((key) => !keys.includes(key))),
      );
      setError(null);
      setDone(outcome);
      timeline?.focus();
    } catch (cause) {
      setError(
        `Not ${outcome === "added" ? "added to" : "removed from"} the project. ${errMessage(cause)}`,
      );
    }
  };

  /** The columns just added have two classification versions at once. */
  const ambiguous = () =>
    done() === "added" &&
    !!props.validation?.issues.some(
      (issue) =>
        issue.code === "classification_version_ambiguous" &&
        props.subjects.some((subject) => subject.fqid === issue.variable),
    );
  const drawing = () => (
    // Without the deployment's years there is no axis to draw on.
    <Show when={props.context}>
      <Show
        when={!model().empty}
        fallback={
          <p class={styles.hint}>
            {`No years recorded for this ${props.group ? "group" : "variable"}.`}
          </p>
        }
      >
        <div
          ref={(node) => {
            timeline = node;
          }}
          tabindex={-1}
          class={styles.timeline}
        >
          <span class="visually-hidden">
            {model().delivered ? `Years ${model().delivered}.` : ""}
            {model().live
              ? ` Years to add ${yearWindowLabel(model().active)}.`
              : ""}
            {model().live && model().outside.length > 0
              ? ` No delivery in ${model().outside.map(yearWindowLabel).join(", ")}.`
              : ""}
          </span>
          <LaneGraph
            label={props.label}
            lanes={model().lanes}
            spans={model().spans}
            axis={model().axis}
            window={yearSpan(model().study)}
            addWindow={
              model().live && (model().differs || !model().study)
                ? yearSpan(model().active)
                : null
            }
            coverage={{
              covered: model().available,
              years: model().years,
              outside: model().outside,
              // A variable page heads its drawing with the variable: its lanes
              // are its tables.
              caption:
                props.subjects.length === 1 && !props.subjects[0].lane
                  ? props.subjects[0].name
                  : undefined,
            }}
            above={
              <Show when={model().live && model().differs}>
                <button
                  type="button"
                  class={[buttonClass("ghost"), styles.clearPeriod]}
                  style={{
                    "--period-center":
                      (model().active.from +
                        model().active.to +
                        1 -
                        2 * model().axis[0]) /
                      (2 * (model().axis[1] + 1 - model().axis[0])),
                  }}
                  onClick={() => {
                    setAddWindow(null);
                    timeline?.focus();
                  }}
                >
                  Clear period
                </button>
              </Show>
            }
            overlay={
              <Show when={model().live ? model().available : null}>
                {(available) => (
                  <PeriodThumbs
                    axis={model().axis}
                    selection={model().active}
                    bounds={available()}
                    label="Years to add"
                    onMove={setAddWindow}
                    onRest={(next) =>
                      setAddWindow(
                        sameYearWindow(next, model().seed) ? null : next,
                      )
                    }
                  />
                )}
              </Show>
            }
            disabled={!props.tables}
            hint={
              props.subjects.some((subject) =>
                subject.segments.some((segment) => props.fileOf(segment)),
              )
                ? "Click a column to add or remove it."
                : undefined
            }
            focus={props.focus}
            breaks={props.breaks}
            below={(lane) => (
              <For each={model().reasons.get(lane)}>
                {(reason) => <p class={styles.refused}>{reason}</p>}
              </For>
            )}
            onToggle={props.context === null ? undefined : toggle}
          />
          <Show when={check().error}>
            {(reason) => (
              <StatusRow
                tone="warn"
                live="status"
                action={
                  <Button
                    variant="ghost"
                    onPress={() => {
                      setAttempt((n) => n + 1);
                      timeline?.focus();
                    }}
                  >
                    Retry
                  </Button>
                }
              >
                {`Could not check which columns can be ordered. ${reason()}`}
              </StatusRow>
            )}
          </Show>
          <Show when={unreadable().length > 0}>
            <StatusRow
              tone="error"
              live="alert"
              action={
                <Button
                  variant="ghost"
                  onPress={() => {
                    for (const table of unreadable())
                      retrySharedDaysRead(table);
                    timeline?.focus();
                  }}
                >
                  Retry
                </Button>
              }
            >
              {`The deliveries of ${unreadable()
                .map((table) => props.names.get(table) ?? "a table")
                .join(
                  " and ",
                )} did not load, so nothing can be added or removed there. Retry, or reload the page.`}
            </StatusRow>
          </Show>
          <Show when={props.succession.error}>
            {(reason) => (
              <StatusRow tone="error" live="alert">
                {`${reason()} Reload the page to try again.`}
              </StatusRow>
            )}
          </Show>
          {/* A rejected project is a recovery copy: fixing or replacing it is the
              project page's, behind its confirmation, never a one-click create. */}
          <Show when={project().raw !== null && project().draft === null}>
            <p class={styles.create}>
              {"Fix the project on the "}
              <a class="link" href="/project">
                project page
              </a>
              {" to add columns."}
            </p>
          </Show>
        </div>
      </Show>
    </Show>
  );
  return (
    <>
      <div
        ref={region}
        tabindex={-1}
        class={styles.region}
        aria-busy={
          props.loading || props.succession.loading ? "true" : undefined
        }
      >
        {/* A group orders its members by their relations: not before these
            are read. */}
        <Show
          when={!props.loading && !(props.group && props.succession.loading)}
          fallback={<Skeleton count={2} />}
        >
          <Show when={props.failed} fallback={drawing()}>
            <StatusRow
              tone="error"
              live="alert"
              action={
                <Button
                  variant="ghost"
                  onPress={() => {
                    props.onRetry();
                    region.focus();
                  }}
                >
                  Retry
                </Button>
              }
            >
              {props.failed}
            </StatusRow>
          </Show>
        </Show>
      </div>
      {props.children}
      <Show when={props.context}>
        <StatusRow
          tone={error() ? "error" : ambiguous() ? "info" : done() ? "ok" : null}
          live="status"
        >
          {error() ??
            (done() === "removed"
              ? "Removed from project."
              : "Added to project.")}
          <Show when={ambiguous() && !error()}>
            {
              " More than one classification version applies at the same time, shown on the "
            }
            <a class="link" href="/project">
              project page
            </a>
            .
          </Show>
        </StatusRow>
      </Show>
      <Show when={model().addKeys.length > 0 || model().removeKeys.length > 0}>
        <AddBar
          adds={model().adds}
          addsDeliveries={model().addsDeliveries}
          addNote={model().fileNote}
          removes={model().removeKeys.length > 0}
          removesDeliveries={model().removesDeliveries}
          held={model().held}
          checking={check().loading}
          note={model().removalNote}
          onAdd={() => commit("added")}
          onRemove={() => commit("removed")}
        />
      </Show>
    </>
  );
}

/** The deliveries a button counts: "delivery", "2 deliveries". */
const deliveries = (count: number) =>
  count === 1 ? "delivery" : `${count} deliveries`;

/** The pane's actions while a change is staged. */
function AddBar(props: {
  /** The variables staged to add. */
  adds: number;
  /** The deliveries staged for variables the project has. */
  addsDeliveries: number;
  /** What else an add takes, said before the press. */
  addNote: string | null;
  removes: boolean;
  /** The deliveries a removal takes where every variable stays; 0 where one
   * goes. */
  removesDeliveries: number;
  /** Deliveries of the staged change are still unread: no press yet. */
  held: boolean;
  /** The order's refusals are still being asked: no add yet. */
  checking: boolean;
  /** What else a removal takes, said before the press. */
  note: string | null;
  onAdd: () => void;
  onRemove: () => void;
}) {
  const noteId = createUniqueId();
  const addNoteId = createUniqueId();
  return (
    <div class={addBarStyles.addBar}>
      <Show when={props.addNote || props.note}>
        <div class={addBarStyles.notes}>
          <Show when={props.addNote}>
            <p id={addNoteId} class={addBarStyles.note}>
              {props.addNote}
            </p>
          </Show>
          <Show when={props.note}>
            <p id={noteId} class={addBarStyles.note}>
              {props.note}
            </p>
          </Show>
        </div>
      </Show>
      <div class={addBarStyles.actions}>
        <Show when={props.removes}>
          <Button
            variant="danger"
            inert={props.held}
            aria-describedby={props.note ? noteId : undefined}
            onPress={() => props.onRemove()}
          >
            {props.removesDeliveries === 0
              ? "Remove from project"
              : `Remove ${deliveries(props.removesDeliveries)} from project`}
          </Button>
        </Show>
        <Show when={props.adds > 0 || props.addsDeliveries > 0}>
          <Button
            variant="primary"
            inert={props.held || props.checking}
            aria-describedby={props.addNote ? addNoteId : undefined}
            onPress={() => props.onAdd()}
          >
            {props.adds > 0
              ? `Add ${count(props.adds, "variable")} to project`
              : `Add ${deliveries(props.addsDeliveries)} to project`}
          </Button>
        </Show>
      </div>
    </div>
  );
}
