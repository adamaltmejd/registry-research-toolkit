import {
  type Accessor,
  createMemo,
  createSignal,
  createUniqueId,
  Show,
} from "solid-js";
import type { JSX } from "@solidjs/web";
import {
  bindingSources,
  type TablePeriodMetadata,
  type VariableColumn,
  variableColumns,
} from "../../src/lib/add_columns";
import {
  type Context,
  errMessage,
  type OrderCheck,
  reportPicks,
} from "../../src/lib/api";
import {
  graphRead,
  groupGraphReads,
  type Read,
  registerRead,
  registerSubjectNames,
  segmentsRead,
  sharedDaysReads,
} from "../../src/lib/catalog_names";
import type { LaneBreak } from "../../src/lib/lane_model";
import { sameYearWindow, yearWindowLabel } from "../../src/lib/period";
import type { ProjectStudyWindow } from "../../src/lib/project_data";
import { projectStore } from "../../src/lib/project_store";
import addBarStyles from "../../src/lib/ui/AddBar.module.css";
import styles from "../../src/lib/VariableCoverage.module.css";
import {
  type CoverageSubject,
  type CoverageInput,
  coverageModel,
} from "./coverage_model";
import { LaneGraph } from "./LaneGraph";
import { PeriodThumbs } from "./PeriodThumbs";
import { createCatalogRead, createProject, distinct } from "./reactive";
import { Button } from "./ui/Button";
import { StatusRow } from "./ui/StatusRow";

const failed = (reads: Record<string, Read<unknown>>) =>
  Object.values(reads).some((read) => !read.loading && read.value === null);
const readAll = <T,>(refs: readonly string[], read: (ref: string) => Read<T>) =>
  Object.fromEntries(refs.map((ref) => [ref, read(ref)]));

/** The one-hop succession of the page's variables: their graphs, the columns
 * of the neighbours outside them, and the names of the neighbours' other
 * registers. A group's one read answers for every member. */
function createSuccession(
  fqids: Accessor<readonly string[]>,
  register: Accessor<string>,
  group: Accessor<string | null>,
) {
  const graphs = createCatalogRead(() => {
    const ref = group();
    return ref ? groupGraphReads(ref, fqids()) : readAll(fqids(), graphRead);
  });
  const neighbours = createCatalogRead(() => {
    const own = new Set(fqids());
    return readAll(
      distinct(
        Object.values(graphs()).flatMap((read) =>
          (read.value?.nodes ?? [])
            .filter(
              (entry) => entry.kind === "variable" && !own.has(entry.fqid),
            )
            .map((entry) => entry.fqid),
        ),
      ),
      segmentsRead,
    );
  });
  const registers = createCatalogRead(() =>
    readAll(
      distinct(
        Object.keys(neighbours())
          .map((fqid) => fqid.split("/").slice(0, 2).join("/"))
          .filter((ref) => ref !== register()),
      ),
      registerRead,
    ),
  );
  return createMemo(() => ({
    graphs: Object.values(graphs()).flatMap((read) =>
      read.value ? [read.value] : [],
    ),
    columns: new Map<string, readonly VariableColumn[]>(
      Object.entries(neighbours()).map(([fqid, read]) => [
        fqid,
        variableColumns(read.value ?? []),
      ]),
    ),
    names: Object.values(registers()).flatMap((read) => [
      ...registerSubjectNames(read.value),
    ]),
    tables: Object.values(registers()).flatMap(
      (read): readonly TablePeriodMetadata[] => read.value?.tables ?? [],
    ),
    error: failed(graphs())
      ? "Succession relations did not load."
      : failed(neighbours())
        ? "Neighbour columns did not load."
        : failed(registers())
          ? "Neighbour register names did not load."
          : null,
  }));
}

/** The page's columns and their read-only succession neighbours on one axis, with
 * the add flow over them: one subject on a variable page, every member on a group
 * page. */
export function VariableCoverage(props: {
  subjects: readonly CoverageSubject<JSX.Element>[];
  /** The drawing's accessible name. */
  label: string;
  register: string;
  /** The group's own ref on its page, else null. */
  group: string | null;
  names: ReadonlyMap<string, string>;
  context: Context | null;
  tables: readonly TablePeriodMetadata[] | null;
  validation: OrderCheck | null;
  focus?: string | null;
  breaks?: readonly LaneBreak[];
}) {
  let timeline: HTMLDivElement | undefined;
  const project = createProject();
  const succession = createSuccession(
    () => props.subjects.map((subject) => subject.fqid),
    () => props.register,
    () => props.group,
  );
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(new Set());
  const [period, setPeriod] = createSignal<ProjectStudyWindow | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [done, setDone] = createSignal<"added" | "removed" | null>(null);
  // A bound table is read whole for the days its releases share: there a source
  // takes only the releases it names, releaseless rows included.
  const sharedDays = createCatalogRead(() =>
    sharedDaysReads(
      distinct(
        props.subjects.flatMap((subject) =>
          subject.segments.flatMap((segment) =>
            bindingSources(project().draft, subject.fqid, segment.table)
              .length > 0
              ? [segment.table]
              : [],
          ),
        ),
      ),
    ),
  );
  const model = createMemo(() =>
    coverageModel({
      subjects: props.subjects,
      names: new Map([...props.names, ...succession().names]),
      context: props.context,
      tables: props.tables,
      validation: props.validation,
      successions: succession().graphs,
      neighbourColumns: succession().columns,
      neighbourTables: succession().tables,
      sharedDays: new Map(
        Object.entries(sharedDays()).map(([table, read]) => [
          table,
          read.value ?? [],
        ]),
      ),
      draft: project().draft,
      allowAdd: props.context !== null,
      selected: selected(),
      period: period(),
    } satisfies CoverageInput<JSX.Element>),
  );

  const setAddWindow = (next: ProjectStudyWindow | null) => {
    setSelected(model().keepStaged(next));
    setPeriod(next);
  };
  const toggle = (id: string) => {
    const lane = model().laneOf(id);
    if (!lane) return;
    setSelected((previous) => {
      const next = new Set(previous);
      if (!next.delete(lane)) next.add(lane);
      return next;
    });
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
        projectStore.updateField("sources", next.sources);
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

  return (
    <>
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
          {/* Its row is kept while it is hidden, so nothing moves when it
              shows; hidden, it is neither a tab stop nor read. */}
          <Show when={model().live}>
            <div
              class={styles.header}
              style={{ visibility: model().differs ? undefined : "hidden" }}
            >
              <Button
                variant="ghost"
                onPress={() => {
                  setAddWindow(null);
                  timeline?.focus();
                }}
              >
                Clear period
              </Button>
            </div>
          </Show>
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
            edges={model().edges}
            axis={model().axis}
            window={years(model().study)}
            addWindow={
              model().live && (model().differs || !model().study)
                ? years(model().active)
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
            focus={props.focus}
            breaks={props.breaks}
            onToggle={props.context === null ? undefined : toggle}
          />
          <Show when={succession().error}>
            {(reason) => (
              <StatusRow tone="error" live="alert">
                {`${reason()} Reload the page to try again.`}
              </StatusRow>
            )}
          </Show>
        </div>
      </Show>
      <StatusRow tone={error() ? "error" : done() ? "ok" : null} live="status">
        {error() ??
          (done() === "removed"
            ? "Removed from project."
            : "Added to project.")}
      </StatusRow>
      <Show when={model().adds > 0 || model().removeKeys.length > 0}>
        <AddBar
          adds={model().adds}
          removes={model().removeKeys.length > 0}
          note={model().removalNote}
          onAdd={() => commit("added")}
          onRemove={() => commit("removed")}
        />
      </Show>
    </>
  );
}

const years = (window: ProjectStudyWindow | null): [number, number] | null =>
  window ? [window.from, window.to] : null;

/** The pane's actions while a change is staged. */
function AddBar(props: {
  /** The variables staged to add. */
  adds: number;
  removes: boolean;
  /** What else a removal takes, said before the press. */
  note: string | null;
  onAdd: () => void;
  onRemove: () => void;
}) {
  const noteId = createUniqueId();
  return (
    <div class={addBarStyles.addBar}>
      <Show when={props.note}>
        <p id={noteId} class={addBarStyles.note}>
          {props.note}
        </p>
      </Show>
      <Show when={props.removes}>
        <Button
          variant="danger"
          aria-describedby={props.note ? noteId : undefined}
          onPress={() => props.onRemove()}
        >
          Remove from project
        </Button>
      </Show>
      <Show when={props.adds > 0}>
        <Button variant="primary" onPress={() => props.onAdd()}>
          {`Add ${props.adds} ${props.adds === 1 ? "variable" : "variables"} to project`}
        </Button>
      </Show>
    </div>
  );
}
