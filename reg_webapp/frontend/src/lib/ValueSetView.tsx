import { createMemo, For, Show } from "solid-js";
import type { CatalogSegment, ValueSetRef } from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogHref, SMALL_VALUE_SET } from "./catalog";
import { catalogPeriodRuns } from "./catalog_period";
import { Disclosure } from "./ui/Disclosure";
import { EntityPill } from "./ui/EntityPill";
import { Panel } from "./ui/Panel";
import { ValueSetCodes } from "./ValueSetCodes";
import valueStyles from "./ValueSetView.module.css";

/** Where a value set is used: one column of one table, over its periods. */
interface Use {
  table: string;
  column: string;
  periods: CatalogSegment["period"][];
}
interface Entry {
  valueSet: ValueSetRef;
  uses: Use[];
}

/** One entry per distinct hash, in the API's order. */
function valueSets(segments: readonly CatalogSegment[]): Entry[] {
  const sets = new Map<string, Entry>();
  for (const { value_set: valueSet, table, column, period } of segments) {
    if (!valueSet) continue;
    const entry = sets.get(valueSet.hash) ?? { valueSet, uses: [] };
    sets.set(valueSet.hash, entry);
    // A group's members can share a table: the column tells them apart.
    const use = entry.uses.find(
      (seen) => seen.table === table && seen.column === column,
    );
    if (use) use.periods.push(period);
    else entry.uses.push({ table, column, periods: [period] });
  }
  return [...sets.values()];
}

/** The value sets of a variable's or a group's columns (DESIGN.md → Detail
 * pane), each naming the tables and columns that use it. A set of at most
 * `SMALL_VALUE_SET` codes opens at once; a larger one reads its codes when
 * opened (#2320). */
export function ValueSetView(props: {
  segments: readonly CatalogSegment[];
  names: ReadonlyMap<string, string>;
}) {
  const sets = createMemo(() => valueSets(props.segments));
  return (
    <Show when={sets().length > 0}>
      <Panel title={<span class={valueStyles.panelTitle}>Value sets</span>}>
        <For each={sets()} keyed={(entry) => entry.valueSet.hash}>
          {(entry) => <ValueSetEntry {...entry()} names={props.names} />}
        </For>
      </Panel>
    </Show>
  );
}

function ValueSetEntry(props: Entry & { names: ReadonlyMap<string, string> }) {
  const firstName = () => props.valueSet.names[0] ?? "Unnamed value set";
  const more = () =>
    props.valueSet.names.length > 1
      ? ` and ${props.valueSet.names.length - 1} more`
      : "";
  const tableName = (table: string) =>
    props.names.get(table) ?? "Table name unavailable";
  const coverage = () =>
    props.uses
      .map(({ table, column, periods }) =>
        [tableName(table), column, catalogPeriodRuns(periods)]
          .filter(Boolean)
          .join(" "),
      )
      .join("; ");
  return (
    <Disclosure
      class={styles.disclosure}
      headingClass={[styles.disclosureHeading, valueStyles.heading]}
      buttonClass={[styles.disclosureButton, valueStyles.trigger]}
      aria-label={`${firstName()}${more()}; ${coverage()}`}
      defaultOpen={props.valueSet.n_items <= SMALL_VALUE_SET}
      label={
        <>
          <span class={valueStyles.firstName}>{firstName()}</span>
          <Show when={more()}>
            <span class={valueStyles.more}>{more()}</span>
          </Show>
        </>
      }
      beside={
        <ul class={[styles.plainList, valueStyles.coverage]}>
          <For each={props.uses} keyed={false}>
            {(use) => (
              <li>
                <EntityPill
                  entity="table"
                  name={tableName(use().table)}
                  href={catalogHref(use().table)}
                />
                <EntityPill entity="column" name={use().column} />
                {/* Outside the pill, which never wraps: a long run of school
                    years wraps on a phone. */}
                <Show when={catalogPeriodRuns(use().periods)}>
                  {(years) => <TableYears years={years()} />}
                </Show>
              </li>
            )}
          </For>
        </ul>
      }
    >
      {(opened) => (
        <div class={valueStyles.codes}>
          <ul class={[styles.plainList, valueStyles.names]}>
            <For each={props.valueSet.names}>{(name) => <li>{name}</li>}</For>
          </ul>
          <Show when={opened()}>
            <ValueSetCodes
              subject={{ value_set: props.valueSet.hash }}
              valueSet={props.valueSet}
            />
          </Show>
        </div>
      )}
    </Disclosure>
  );
}

/** Wraps between runs, never inside one ("1991–1992"). */
function TableYears(props: { years: string }) {
  return (
    <code class={valueStyles.years}>
      <For each={props.years.split(", ")} keyed={false}>
        {(run, i) => (
          <>
            {i > 0 ? ", " : ""}
            <span class={valueStyles.run}>{run()}</span>
          </>
        )}
      </For>
    </code>
  );
}
