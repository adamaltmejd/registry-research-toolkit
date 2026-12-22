import { createMemo, createSignal, For, flush, Show } from "solid-js";
import { type CatalogSegment, errMessage, type TableShow } from "./api";
import { catalogHref } from "./catalog";
import { CardFindings } from "./Finding";
import { focusAfterRemoval } from "./focus_after_removal";
import { LaneGraph, LaneList } from "./LaneGraph";
import { ManualColumnList } from "./ManualSource";
import { manualColumns } from "./manual_items";
import { PeriodThumbs } from "./PeriodThumbs";
import { sameYearWindow, uncoveredYears } from "./period";
import type {
  ProjectCatalogSource,
  ProjectData,
  ProjectStudyWindow,
} from "./project_data";
import styles from "./SourceCard.module.css";
import { type Removal, SourceRemoval } from "./SourceRemoval";
import {
  commitSourceEdit,
  pinClassification,
  removeBinding,
  removeSource,
  setSourcePeriod,
  setSourceReleases,
} from "./source_edits";
import {
  type SourceColumn,
  type SourceTable,
  sourceModel,
} from "./source_model";
import { Button } from "./ui/Button";
import { EntityPill } from "./ui/EntityPill";
import { Panel } from "./ui/Panel";
import { Select } from "./ui/Select";
import { NameSkeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import type { ValidationIssue } from "./validation";

/** A source of a catalog table. A source entered by hand has its own card
 * (`ManualSourceCard`); the columns entered by hand in this one are plain rows
 * under the lanes, which read nothing from the catalog. */
export function SourceCard(props: {
  draft: ProjectData;
  source: ProjectCatalogSource;
  sourceIndex: number;
  issues: readonly ValidationIssue[];
  raw: string | null;
  names: ReadonlyMap<string, string>;
  segments: ReadonlyMap<string, readonly CatalogSegment[]>;
  /** The days two of the table's releases share (its `show`); none
   * elsewhere. */
  sharedDays: NonNullable<TableShow["shared_release_days"]>;
  /** The read of those days failed: the choice cannot be offered. */
  sharedDaysError: boolean;
  onRetrySharedDays: () => void;
  table: SourceTable | undefined;
  axis: [number, number];
  bounds: [number, number];
  loading: boolean;
  /** The table's years did not load. */
  failed: boolean;
  /** Another table of the project has the same register heading: the
   * heading then names this table too (maintainer ruling, #2221). */
  sharedHeading: boolean;
  onRemoved: () => void;
}) {
  let heading: HTMLSpanElement | undefined;
  // The card is headed by its register and names its table in every label,
  // as the page's findings do: the source's own name is the file's join key.
  const register = () =>
    props.names.get(props.source.table.split("/").slice(0, 2).join("/"));
  const tableName = () =>
    props.names.get(props.source.table) ?? props.source.name;
  // While the card's reads are in flight a missing name is a placeholder, not
  // the join key it would otherwise flash.
  const naming = () => props.loading && !props.names.has(props.source.table);
  const TableNameLoading = () => <NameSkeleton label="Loading table name" />;
  const [error, setError] = createSignal<string | null>(null);
  const [removing, setRemoving] = createSignal<Removal | null>(null);
  const [dragging, setDragging] = createSignal<ProjectStudyWindow | null>(null);
  const sourcePath = () => `/sources/${props.sourceIndex}`;
  const model = createMemo(() =>
    sourceModel({
      source: props.source,
      sourcePath: sourcePath(),
      issues: props.issues,
      names: props.names,
      segments: props.segments,
      sharedDays: props.sharedDays,
      table: props.table,
      axis: props.axis,
      bounds: props.bounds,
      loading: props.loading,
      failed: props.failed,
      dragging: dragging(),
    }),
  );
  const manual = createMemo(() => manualColumns(props.source.bindings));

  function edit(candidate: ProjectData): boolean {
    try {
      commitSourceEdit(candidate);
      setError(null);
      return true;
    } catch (cause) {
      setError(`The table was not changed. ${errMessage(cause)}`);
      return false;
    }
  }

  const RemoveColumn = (own: { lane: string }) => (
    <Show when={model().columns.get(own.lane)}>
      {(column) => (
        <Button
          variant="ghost"
          // Named by the variable, as the lane is.
          aria-label={`Remove ${column().name} from ${tableName()}`}
          onPress={() =>
            setRemoving({
              binding: column().bindingIndex,
              label: column().name,
            })
          }
        >
          Remove
        </Button>
      )}
    </Show>
  );
  const BelowColumn = (own: { lane: string }) => (
    <Show when={model().columns.get(own.lane)}>
      {(column) => (
        <div class={styles.below}>
          <Show when={!model().graph}>
            <div class={styles.columns}>
              <For each={column().spellings} keyed={(spelling) => spelling.id}>
                {(spelling) => (
                  <EntityPill
                    entity="column"
                    name={spelling().name}
                    state={spelling().taken ? "in" : "out"}
                  />
                )}
              </For>
            </div>
          </Show>
          <Show when={column().pin}>
            {(pin) => (
              <div
                class={styles.controls}
                aria-busy={props.loading ? "true" : undefined}
              >
                {/* The names come from the card's own rows, so until they land a
                pinned version has none: a placeholder, not a failure. */}
                <Show
                  when={!props.loading}
                  fallback={
                    <NameSkeleton label="Loading classification names" />
                  }
                >
                  <Classification
                    pin={pin()}
                    aria-label={`Classification for ${column().name} in ${tableName()}`}
                    names={props.names}
                    onPin={(ref) => {
                      const changed = edit(
                        pinClassification(
                          props.draft,
                          props.sourceIndex,
                          column().bindingIndex,
                          ref,
                        ),
                      );
                      // Clearing the pin can remove this select with its finding.
                      if (changed && ref === null)
                        focusAfterRemoval([() => heading]);
                    }}
                  />
                </Show>
              </div>
            )}
          </Show>
          <CardFindings
            class={styles.plainList}
            issues={column().findings}
            raw={props.raw}
            omitPlace={["variable", "table", "period"]}
          />
        </div>
      )}
    </Show>
  );

  return (
    <Panel
      headingLevel={3}
      title={
        <span
          ref={(node) => {
            heading = node;
          }}
          tabindex={-1}
          class={styles.heading}
          aria-busy={naming() ? "true" : undefined}
        >
          <Show
            when={register()}
            fallback={
              <Show when={naming()} fallback={tableName()}>
                <TableNameLoading />
              </Show>
            }
          >
            {register()}
            {/* The table's pill (#2399), only where two tables of one register
                would share the heading (#2221). */}
            <Show when={props.sharedHeading}>
              <EntityPill entity="table" name={tableName()} />
            </Show>
          </Show>
        </span>
      }
      action={
        <Button
          variant="ghost"
          aria-label={naming() ? "Remove table" : `Remove table ${tableName()}`}
          onPress={() => setRemoving({ binding: null, label: tableName() })}
        >
          Remove table
        </Button>
      }
    >
      <CardFindings
        class={`${styles.plainList} ${styles.sourceFindings}`}
        issues={model().findings}
        raw={props.raw}
        omitPlace={["table", "period"]}
      />
      <p class={styles.meta}>
        <Show when={!naming()} fallback={<TableNameLoading />}>
          <EntityPill
            entity="table"
            name={tableName()}
            href={catalogHref(props.source.table)}
          />
        </Show>
        <Show when={model().periodYears}>
          <span>
            {"Years: "}
            <code>{model().periodYears}</code>
          </span>
        </Show>
      </p>
      <Show when={props.sharedDaysError}>
        <StatusRow
          tone="error"
          action={
            <Button onPress={() => props.onRetrySharedDays()}>Retry</Button>
          }
        >
          The table's deliveries did not load, so they cannot be chosen here.
          Retry, or reload the page.
        </StatusRow>
      </Show>
      <Show when={!props.loading && model().releases.options.length > 0}>
        <div class={styles.releases}>
          <div class={styles.controls}>
            <Select
              multiple
              label={
                model().releases.years
                  ? `Deliveries for ${model().releases.years}`
                  : "Deliveries"
              }
              placeholder="Choose deliveries"
              value={model().releases.named}
              options={model().releases.options}
              onChange={(names) =>
                edit(
                  setSourceReleases(
                    props.draft,
                    props.sourceIndex,
                    model()
                      .releases.options.map(({ id }) => id)
                      .filter((id) => names.includes(id)),
                  ),
                )
              }
            />
          </div>
          <Show when={model().releases.years}>
            <p class={styles.note}>
              Each delivery you choose is ordered for these years.
            </p>
          </Show>
        </div>
      </Show>
      <Show when={props.loading}>
        <div aria-busy="true">
          <StatusRow tone="info">Loading years…</StatusRow>
        </div>
      </Show>
      <Show when={props.failed}>
        <StatusRow tone="error">
          The years did not load. Reload the page to try again, or check the
          catalog for columns that are no longer available.
        </StatusRow>
      </Show>
      <Show
        when={model().graph}
        fallback={
          <Show when={!props.loading}>
            <LaneList
              label={`Columns of ${tableName()}`}
              lanes={model().lanes}
              action={(lane) => <RemoveColumn lane={lane} />}
              below={(lane) => <BelowColumn lane={lane} />}
            />
          </Show>
        }
      >
        <LaneGraph
          label={`Columns of ${tableName()}`}
          lanes={model().lanes}
          spans={model().spans}
          edges={[]}
          axis={props.axis}
          window={years(model().selection)}
          coverage={{
            covered: model().covered,
            years: null,
            outside: outside(model()),
          }}
          overlay={
            <Show when={model().thumbBounds && model().selection}>
              {(selection) => (
                <PeriodThumbs
                  axis={props.axis}
                  selection={selection()}
                  bounds={model().thumbBounds ?? selection()}
                  label={`Years for ${tableName()}`}
                  onMove={setDragging}
                  onRest={(next) => {
                    const { hull } = model();
                    if (!hull || !sameYearWindow(next, hull))
                      edit(
                        setSourcePeriod(props.draft, props.sourceIndex, next),
                      );
                    setDragging(null);
                  }}
                />
              )}
            </Show>
          }
          action={(lane) => <RemoveColumn lane={lane} />}
          below={(lane) => <BelowColumn lane={lane} />}
        />
      </Show>
      <Show when={manual().length > 0}>
        <ManualColumnList
          label={tableName()}
          columns={manual()}
          labelled
          findings={(index) => {
            const path = `${sourcePath()}/bindings/${index}`;
            return props.issues.filter(
              (issue) =>
                issue.path === path || issue.path.startsWith(`${path}/`),
            );
          }}
          raw={props.raw}
          onRemove={(index, name) =>
            setRemoving({ binding: index, label: name })
          }
        />
      </Show>
      <Show when={model().dragReplaces}>
        <p class={styles.note}>{model().dragReplaces}</p>
      </Show>
      <Show when={error()}>
        <StatusRow tone="error" live="alert">
          {error()}
        </StatusRow>
      </Show>
      <SourceRemoval
        removing={removing()}
        draft={props.draft}
        source={props.source}
        table={naming() ? null : tableName()}
        lastColumn={
          // A catalog source keeps one catalog column at least, so its last one
          // takes the columns entered by hand with the table.
          manual().length > 0
            ? "This is the table's last catalog column. Removing it also removes the table from this project, with its columns entered by hand."
            : "This is the table's last column. Removing it also removes the table from this project."
        }
        onCancel={() => setRemoving(null)}
        onRemove={({ binding }, removesSource) => {
          const { draft, sourceIndex, onRemoved } = props;
          setRemoving(null);
          flush();
          const removed = edit(
            binding === null
              ? removeSource(draft, sourceIndex)
              : removeBinding(draft, sourceIndex, binding),
          );
          if (!removed) return;
          if (removesSource) onRemoved();
          else focusAfterRemoval([() => heading]);
        }}
      />
    </Panel>
  );
}

const years = (window: ProjectStudyWindow | null): [number, number] | null =>
  window ? [window.from, window.to] : null;

const outside = ({
  selection,
  covered,
}: Pick<ReturnType<typeof sourceModel>, "selection" | "covered">) =>
  selection ? uncoveredYears(selection, covered) : [];

/** Pins a column to one version of its classification. */
function Classification(props: {
  pin: NonNullable<SourceColumn["pin"]>;
  "aria-label": string;
  names: ReadonlyMap<string, string>;
  onPin: (ref: string | null) => void;
}) {
  return (
    <Select
      label="Classification"
      aria-label={props["aria-label"]}
      value={props.pin.classification ?? ""}
      options={[
        { id: "", name: "Not pinned" },
        ...props.pin.options.map(({ ref, delivered }) => ({
          id: ref,
          // `catalogNames` names a version from the rows already
          // read, or by its id, never with a `show` per version.
          name: `${props.names.get(ref) ?? ref}${delivered ? "" : " (not delivered in this period)"}`,
        })),
      ]}
      onChange={(ref) => props.onPin(ref || null)}
    />
  );
}
