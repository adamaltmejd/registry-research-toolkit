import { createMemo, createSignal, flush, Show } from "solid-js";
import { errMessage } from "./api";
import { sourcePeriodLabel } from "./catalog_period";
import { CardFindings } from "./Finding";
import { focusAfterRemoval } from "./focus_after_removal";
import { LaneList } from "./LaneGraph";
import type { LaneModel } from "./lane_model";
import styles from "./ManualSource.module.css";
import { codeCount, MANUAL_LABEL, manualColumns } from "./manual_items";
import type {
  ProjectData,
  ProjectManualBinding,
  ProjectManualSource,
} from "./project_data";
import sourceStyles from "./SourceCard.module.css";
import { type Removal, SourceRemoval } from "./SourceRemoval";
import { commitSourceEdit, removeBinding, removeSource } from "./source_edits";
import { Button } from "./ui/Button";
import { Panel } from "./ui/Panel";
import { StatusRow } from "./ui/StatusRow";
import { TypePill } from "./ui/TypePill";
import type { ValidationIssue } from "./validation";

/** Each column as a plain row: its name, its stated type and its code count,
 * then the check's findings at its binding, where the check's jump links land.
 * Nothing is read from the catalog, so there is no lane and no coverage. */
export function ManualColumnList(props: {
  label: string;
  columns: readonly { binding: ProjectManualBinding; index: number }[];
  /** Each row says it was entered by hand: where catalog columns sit beside it. */
  labelled: boolean;
  onRemove: (index: number, name: string) => void;
  /** The findings located at the column's binding (a catalog source's card). */
  findings?: (index: number) => ValidationIssue[];
  raw?: string | null;
}) {
  const id = (index: number) => `manual:${index}`;
  const lanes = createMemo((): LaneModel[] =>
    props.columns.map(({ binding, index }) => ({
      id: id(index),
      name: binding.manual.column,
      sub: props.labelled ? { text: MANUAL_LABEL } : null,
      action: true,
      below: true,
    })),
  );
  const columnOf = (lane: string) =>
    props.columns.find(({ index }) => id(index) === lane);
  return (
    <LaneList
      label={`Columns of ${props.label}, entered by hand`}
      lanes={lanes()}
      action={(lane) => (
        <Show when={columnOf(lane)}>
          {(column) => (
            <Button
              variant="ghost"
              aria-label={`Remove ${column().binding.manual.column} from ${props.label}`}
              onPress={() =>
                props.onRemove(column().index, column().binding.manual.column)
              }
            >
              Remove
            </Button>
          )}
        </Show>
      )}
      below={(lane) => (
        <Show when={columnOf(lane)}>
          {(column) => (
            <>
              <div class={styles.facts}>
                <TypePill type={column().binding.manual.type} />
                <Show when={codeCount(column().binding)}>
                  {(codes) => <span>{codes()}</span>}
                </Show>
              </div>
              <CardFindings
                class={styles.plainList}
                issues={props.findings?.(column().index) ?? []}
                raw={props.raw ?? null}
                omitPlace={["table", "period"]}
              />
            </>
          )}
        </Show>
      )}
    />
  );
}

/** A source the catalog does not document: a plain card with its provider and
 * register as the researcher wrote them, its years, and its columns. Remove
 * only; nothing here is read from or linked to the catalog. */
export function ManualSourceCard(props: {
  draft: ProjectData;
  source: ProjectManualSource;
  sourceIndex: number;
  issues: readonly ValidationIssue[];
  raw: string | null;
  onRemoved: () => void;
}) {
  let heading: HTMLSpanElement | undefined;
  const [error, setError] = createSignal<string | null>(null);
  const [removing, setRemoving] = createSignal<Removal | null>(null);
  const title = () =>
    `${props.source.manual.provider}: ${props.source.manual.register}`;
  const years = () => sourcePeriodLabel(props.source.period);
  // The card's own label says what `manual_item` would say.
  const findings = createMemo(() => {
    const path = `/sources/${props.sourceIndex}`;
    return props.issues.filter(
      (issue) =>
        issue.code !== "manual_item" &&
        (issue.path === path || issue.path.startsWith(`${path}/`)),
    );
  });
  return (
    <Panel
      headingLevel={3}
      title={
        <span
          ref={(node) => {
            heading = node;
          }}
          tabindex={-1}
          class={sourceStyles.heading}
        >
          {title()}
        </span>
      }
      action={
        <Button
          variant="ghost"
          aria-label={`Remove table ${title()}`}
          onPress={() => setRemoving({ binding: null, label: title() })}
        >
          Remove table
        </Button>
      }
    >
      <p class={sourceStyles.meta}>
        <span>{MANUAL_LABEL}</span>
        <span>
          {"Years: "}
          <Show when={years()} fallback="not tied to years">
            <code>{years()}</code>
          </Show>
        </span>
      </p>
      <CardFindings
        class={styles.plainList}
        issues={findings()}
        raw={props.raw}
        omitPlace={["table", "period"]}
      />
      <ManualColumnList
        label={title()}
        columns={manualColumns(props.source.bindings)}
        labelled={false}
        onRemove={(index, name) => setRemoving({ binding: index, label: name })}
      />
      <Show when={error()}>
        <StatusRow tone="error" live="alert">
          {error()}
        </StatusRow>
      </Show>
      <SourceRemoval
        removing={removing()}
        draft={props.draft}
        source={props.source}
        table={title()}
        lastColumn="This is the table's last column. Removing it also removes the table from this project."
        onCancel={() => setRemoving(null)}
        onRemove={({ binding }, removesSource) => {
          const { draft, sourceIndex, onRemoved } = props;
          setRemoving(null);
          flush();
          try {
            commitSourceEdit(
              binding === null
                ? removeSource(draft, sourceIndex)
                : removeBinding(draft, sourceIndex, binding),
            );
            setError(null);
            if (removesSource) onRemoved();
            else focusAfterRemoval([() => heading]);
          } catch (cause) {
            setError(`The table was not changed. ${errMessage(cause)}`);
          }
        }}
      />
    </Panel>
  );
}
