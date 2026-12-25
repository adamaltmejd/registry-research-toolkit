import type { CatalogPeriod, LogicalOrder } from "./api";
import { catalogPeriodRuns, inTableGrain, periodsLess } from "./catalog_period";

type Entry = LogicalOrder["entries"][number];
type ManualItem = LogicalOrder["manual"][number];

export interface DeliveryColumn {
  key: string;
  spelling: string;
  variable: string;
  /** Its own years, only where they differ from the table's. */
  years?: string;
}

interface Named {
  key: string;
  name: string;
  years: string | null;
}

/** One table of the delivery. */
export interface DeliveryTable {
  key: string;
  source: string;
  /** The catalog table; null for a source entered by hand. */
  table: string | null;
  /** Such a source's provider and register, as written. */
  byHand: string;
  years: string | null;
  columns: DeliveryColumn[];
  /** The columns entered by hand. */
  manual: { key: string; column: string; type: string; years?: string }[];
  /** The years a column was asked for and does not have. */
  clips: { key: string; variable: string; years: string | null }[];
  delivered: Named[];
  releases: Named[];
  rowKeys: DeliveryColumn[];
}

/** Rows gathered under a key, each keeping its first row and every period. */
function gather<Row>(
  rows: readonly Row[],
  keyOf: (row: Row) => string,
  periodOf: (row: Row) => CatalogPeriod,
): { key: string; row: Row; periods: CatalogPeriod[] }[] {
  const seen = new Map<
    string,
    { key: string; row: Row; periods: CatalogPeriod[] }
  >();
  for (const row of rows) {
    const key = keyOf(row);
    const entry = seen.get(key);
    if (entry) entry.periods.push(periodOf(row));
    else seen.set(key, { key, row, periods: [periodOf(row)] });
  }
  return [...seen.values()];
}

/** The logical order table by table, as the summary lists it. */
export function deliveryTables(order: LogicalOrder): DeliveryTable[] {
  // A source entered by hand has no table: it is its own group, and the
  // columns entered by hand in a catalog table join that table's group.
  const groups = new Map<
    string,
    {
      source: string;
      table: string | null;
      entries: Entry[];
      manual: ManualItem[];
    }
  >();
  const groupOf = (source: string, table: string | null) => {
    const key = JSON.stringify([source, table]);
    let group = groups.get(key);
    if (!group) {
      group = { source, table, entries: [], manual: [] };
      groups.set(key, group);
    }
    return group;
  };
  for (const entry of order.entries)
    groupOf(entry.source, entry.table).entries.push(entry);
  for (const item of order.manual)
    groupOf(item.source, item.table).manual.push(item);
  // A clip is per project table, not per catalog table: it goes under the
  // first group of its project table.
  const firstOfSource = new Map<string, string>();
  for (const [key, group] of groups)
    if (!firstOfSource.has(group.source)) firstOfSource.set(group.source, key);

  const schoolTable = (table: string) =>
    order.school_year_tables.includes(table);
  // The server judges a source's gaps in school years only when every table
  // serving it is a school-year one; its clips read the same way.
  const schoolSource = (source: string) =>
    [...order.entries, ...order.row_keys]
      .filter((row) => row.source === source)
      .every((row) => schoolTable(row.table));

  return [...groups].map(([key, group]) => {
    const { source, table, entries, manual } = group;
    // Every period here is cut to the study years; it reads in the
    // table's grain, as delivered (#2416).
    const yearsOf = (
      periods: readonly CatalogPeriod[],
      school = table !== null && schoolTable(table),
    ) => catalogPeriodRuns(inTableGrain(periods, school));
    // A group with no catalog column states the years the project asks
    // for, as written (the order does not cut them).
    const years = yearsOf(
      entries.length > 0
        ? entries.map((entry) => entry.period)
        : manual.flatMap((item) => item.period),
    );
    const ownYears = (periods: readonly CatalogPeriod[]) => {
      const own = yearsOf(periods);
      return own === years ? undefined : (own ?? undefined);
    };
    const named = (rows: readonly Entry[], nameOf: (row: Entry) => string) =>
      gather(rows, nameOf, (row) => row.period).map((entry) => ({
        key: entry.key,
        name: entry.key,
        years: yearsOf(entry.periods),
      }));
    return {
      key,
      source,
      table,
      byHand: `${manual[0]?.provider_name}: ${manual[0]?.register_name}`,
      years,
      // A table can serve one column over several stretches: one row per
      // column, with all its years. A column whose name changes between
      // stretches keeps a row per name.
      columns: gather(
        entries,
        (entry) =>
          JSON.stringify([entry.binding, entry.variable, entry.spelling]),
        (entry) => entry.period,
      ).map(({ key, row, periods }) => ({
        key,
        spelling: row.spelling,
        variable: row.variable,
        years: ownYears(periods),
      })),
      manual: manual.map((item) => ({
        key: String(item.binding),
        column: item.column,
        type: item.type,
        years: ownYears(item.period),
      })),
      clips: order.clips.flatMap((clip) => {
        if (firstOfSource.get(clip.source) !== key) return [];
        const missing = periodsLess(clip.requested, clip.ordered);
        return missing.length > 0
          ? [
              {
                key: JSON.stringify(clip),
                variable: clip.variable,
                years: yearsOf(missing, schoolSource(clip.source)),
              },
            ]
          : [];
      }),
      // A table the catalog merged from several of the provider's tables
      // is delivered under the provider's name for each stretch of years.
      delivered: entries.some(
        (entry) => entry.delivered_table !== entry.table_name,
      )
        ? named(entries, (entry) => entry.delivered_table)
        : [],
      // Years two of the table's releases share come once per release the
      // project names (crates/DESIGN.md, "Concurrent releases").
      releases: named(
        entries.filter((entry) => entry.release !== null),
        (entry) => entry.release ?? "",
      ),
      // A table's row identifier can change over time: each column keeps
      // the periods it identifies a row in.
      rowKeys: gather(
        order.row_keys
          .filter(
            (rowKey) => rowKey.source === source && rowKey.table === table,
          )
          .flatMap((rowKey) =>
            rowKey.columns.map((column) => ({
              ...column,
              period: rowKey.period,
            })),
          ),
        (column) => JSON.stringify([column.spelling, column.variable]),
        (column) => column.period,
      ).map(({ key, row, periods }) => ({
        key,
        spelling: row.spelling,
        variable: row.variable,
        years: ownYears(periods),
      })),
    };
  });
}
