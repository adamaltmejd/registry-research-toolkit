import type { JSX } from "@solidjs/web";
import { createMemo, For, Show } from "solid-js";
import type { LogicalOrder } from "./api";
import { catalogHref } from "./catalog";
import { catalogNameRead, catalogTablePeriods } from "./catalog_names";
import styles from "./DeliverySummary.module.css";
import { type DeliveryColumn, deliveryTables } from "./delivery_model";
import { MANUAL_LABEL } from "./manual_items";
import { createCatalogNames, createCatalogRead, distinct } from "./reactive";
import { EntityPill } from "./ui/EntityPill";
import { NameSkeleton } from "./ui/Skeleton";
import { type ColumnType, TypePill } from "./ui/TypePill";

/** What the order would deliver (the logical order, maintainer ruling Q1,
 * 2026-11-04): per table its columns and years, the years a column does not
 * have, and the row identifier. The order file itself is "Generate order", below
 * it, where the steward has an extract runner. */
export function DeliverySummary(props: {
  order: LogicalOrder;
  /** A newer check is in flight: this order is the previous one. */
  busy: boolean;
}) {
  const refs = createMemo(() =>
    distinct([
      ...props.order.entries.flatMap((entry) => [entry.table, entry.variable]),
      ...props.order.manual.flatMap((item) => (item.table ? [item.table] : [])),
      ...props.order.clips.map((clip) => clip.variable),
      ...props.order.row_keys.flatMap((key) =>
        key.columns.map((column) => column.variable),
      ),
    ]),
  );
  const catalog = createCatalogNames(refs);
  // The order names every row; those stand in where the site has no page to
  // read a name from (#2220).
  const names = createMemo(
    () =>
      new Map<string, string>([
        ...props.order.entries.flatMap((entry) => [
          [entry.table, entry.table_name] as const,
          [entry.variable, entry.variable_name] as const,
        ]),
        ...props.order.clips.map(
          (clip) => [clip.variable, clip.variable_name] as const,
        ),
        ...props.order.row_keys.flatMap((key) =>
          key.columns.map(
            (column) => [column.variable, column.variable_name] as const,
          ),
        ),
        ...catalog(),
      ]),
  );
  // A name still loading is a placeholder, not a link; only a settled miss
  // says the name is unavailable.
  const pending = createCatalogRead(() =>
    refs().filter((ref) => catalogNameRead(ref).loading),
  );
  const loadingName = (ref: string) =>
    pending().includes(ref) && !names().has(ref);
  const busyName = (ref: string | null) =>
    ref !== null && loadingName(ref) ? "true" : undefined;
  const tablePeriods = createCatalogRead(() =>
    catalogTablePeriods(
      distinct([
        ...props.order.entries.map((entry) => entry.table),
        ...props.order.manual.flatMap((item) =>
          item.table ? [item.table] : [],
        ),
      ]),
    ),
  );
  const tables = createMemo(() => deliveryTables(props.order, tablePeriods()));

  const VariableName = (own: { fqid: string }) => (
    <Show
      when={!loadingName(own.fqid)}
      fallback={<NameSkeleton label="Loading variable name" />}
    >
      {names().get(own.fqid) ?? "Variable name unavailable"}
    </Show>
  );
  /** A catalog column under its delivered spelling, linked to its variable. */
  const Column = (own: { column: DeliveryColumn }) => (
    <li class={styles.column} aria-busy={busyName(own.column.variable)}>
      <EntityPill
        entity="column"
        name={own.column.spelling}
        years={own.column.years}
      />
      <Show
        when={!loadingName(own.column.variable)}
        fallback={
          <span class={styles.pendingLink}>
            <VariableName fqid={own.column.variable} />
          </span>
        }
      >
        <a class="link" href={catalogHref(own.column.variable)}>
          <VariableName fqid={own.column.variable} />
        </a>
      </Show>
    </li>
  );
  return (
    <section
      aria-labelledby="delivery-heading"
      aria-busy={props.busy ? "true" : undefined}
      class={styles.summary}
    >
      <h2 id="delivery-heading" class={styles.heading}>
        What will be delivered
      </h2>
      <For
        each={tables()}
        keyed={(table) => table.key}
        fallback={<p class={styles.note}>No columns yet.</p>}
      >
        {(table) => {
          const id = () => `delivery-${encodeURIComponent(table().key)}`;
          return (
            <section aria-labelledby={id()} class={styles.table}>
              <h3
                id={id()}
                class={styles.tableHeading}
                aria-busy={busyName(table().table)}
              >
                {/* As on the table's card: the file's join key stands in
                    only where the catalog has no name. A source entered by
                    hand has no catalog page: its provider and register, as
                    written. */}
                <Show when={table().table} fallback={table().byHand}>
                  {(fqid) => (
                    <Show
                      when={!loadingName(fqid())}
                      fallback={<NameSkeleton label="Loading table name" />}
                    >
                      <a class="link" href={catalogHref(fqid())}>
                        {names().get(fqid()) ?? table().source}
                      </a>
                    </Show>
                  )}
                </Show>{" "}
                <span class={styles.years}>{table().years}</span>
              </h3>
              <ul class={styles.columns} aria-label="Columns">
                <For each={table().columns} keyed={(column) => column.key}>
                  {(column) => <Column column={column()} />}
                </For>
                <For each={table().manual} keyed={(item) => item.key}>
                  {(item) => (
                    <li class={styles.column}>
                      <EntityPill
                        entity="column"
                        name={item().column}
                        years={item().years}
                      />
                      <TypePill type={item().type as ColumnType} />
                      <span class={styles.note}>{MANUAL_LABEL}</span>
                    </li>
                  )}
                </For>
              </ul>
              <Fact label="Years not available" rows={table().clips}>
                {(clip) => (
                  <li aria-busy={busyName(clip().variable)}>
                    <VariableName fqid={clip().variable} />{" "}
                    <span class={styles.years}>{clip().years}</span>
                  </li>
                )}
              </Fact>
              <Fact label="Delivered as" rows={table().delivered}>
                {(name) => <NamedYears {...name()} />}
              </Fact>
              <Fact label="Deliveries" rows={table().releases}>
                {(name) => <NamedYears {...name()} />}
              </Fact>
              <Fact label="Row identifier" rows={table().rowKeys}>
                {(column) => <Column column={column()} />}
              </Fact>
            </section>
          );
        }}
      </For>
    </section>
  );
}

/** A labelled list under a table's columns; nothing without rows. */
function Fact<Row extends { key: string }>(props: {
  label: string;
  rows: readonly Row[];
  children: (row: () => Row) => JSX.Element;
}) {
  return (
    <Show when={props.rows.length > 0}>
      <div class={styles.fact}>
        <span class="micro-label">{props.label}</span>
        <ul class={styles.plainList}>
          <For each={props.rows} keyed={(row) => row.key}>
            {props.children}
          </For>
        </ul>
      </div>
    </Show>
  );
}

const NamedYears = (props: { name: string; years: string | null }) => (
  <li>
    {props.name} <span class={styles.years}>{props.years}</span>
  </li>
);
