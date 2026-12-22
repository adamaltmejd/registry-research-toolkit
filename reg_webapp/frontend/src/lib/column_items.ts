import type { RegisterShow } from "./api";
import { catalogHref, svCollator } from "./catalog";
import { catalogPeriodLabel } from "./catalog_period";

export interface ColumnItem {
  /** Unique across the list: a FQID, or `group:<key>`. */
  id: string;
  name: string;
  /** The option's accessible name where `name` alone does not tell rows
   * apart (two variables of one name); the visible text stays `name`. */
  label?: string;
  href: string;
  /** Columns of this item in the open project; 0 shows no mark. */
  inProject: number;
  /** Opens a page outside the list's root (a variable on a provider's page,
   * under its register): on click or Enter only, never as the arrow keys pass,
   * so walking the list does not re-root it under the reader. */
  leaves?: boolean;
}

/** A run of items under a register's header (a provider's page). A flat list
 * is one section with no label. */
export interface ColumnSection {
  id: string;
  label: string | null;
  /** A heading before the first register in a distinct catalog group. */
  groupLabel?: string;
  items: readonly ColumnItem[];
}

// What the column reads of a variable: a provider's `show` carries no more.
export type VariableRef = Pick<
  RegisterShow["variables"][number],
  "fqid" | "name" | "period"
>;

export function sortedVariables(
  node: { variables: readonly VariableRef[] } | null,
): VariableRef[] {
  return [...(node?.variables ?? [])].sort((a, b) =>
    svCollator.compare(a.name, b.name),
  );
}

/** Names only, except where two variables of one register share a name: then
 * the years tell them apart, on screen and in the accessible name. */
export function variableItems(
  variables: readonly VariableRef[],
  rows: readonly VariableRef[],
  leaves = false,
): ColumnItem[] {
  const nameCounts = new Map<string, number>();
  for (const variable of variables) {
    nameCounts.set(variable.name, (nameCounts.get(variable.name) ?? 0) + 1);
  }
  return rows.map((row) => ({
    id: row.fqid,
    name: row.name,
    label:
      (nameCounts.get(row.name) ?? 0) > 1
        ? [row.name, catalogPeriodLabel(row.period)].filter(Boolean).join(", ")
        : undefined,
    href: catalogHref(row.fqid),
    inProject: 0,
    leaves,
  }));
}

/** A register's rows with each concept group folded to one row (#303) that opens
 * the group's page, at the place of its first member in `items`: under its own
 * name in the name order, or at its best-ranked member while filtering. The row
 * reads as the group's name, filtering or not: to a reader a group is a bigger
 * variable (maintainer 2026-10-22, #2398). */
export function foldGroups(
  items: readonly ColumnItem[],
  setOf: ReadonlyMap<string, RegisterShow["sets"][number]>,
  filtering: boolean,
): ColumnItem[] {
  const folded = new Set<string>();
  const rows = items.flatMap((item) => {
    const set = setOf.get(item.id);
    if (!set) return [item];
    if (folded.has(set.fqid)) return [];
    folded.add(set.fqid);
    return [
      {
        ...item,
        id: set.fqid,
        name: set.name,
        label: undefined,
        href: catalogHref(set.fqid),
      },
    ];
  });
  return filtering
    ? rows
    : rows.sort((a, b) => svCollator.compare(a.name, b.name));
}
