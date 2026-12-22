import type { CatalogPeriod, ListRow, RegisterShow } from "./api";
import {
  catalogHref,
  leafSlug,
  matchesFilter,
  rankFilter,
  svCollator,
} from "./catalog";
import { catalogPeriodLabel } from "./catalog_period";

export interface ColumnItem {
  /** Unique across the list: a FQID. */
  id: string;
  name: string;
  /** The option's accessible name where `name` alone does not tell rows
   * apart (two variables of one name); the visible text stays `name`. */
  label?: string;
  /** As `BrowseRow.matched`. */
  matched?: string;
  href: string;
}

interface Named {
  fqid: string;
  name: string;
}

/** One row of a register's variable list: a variable, or a group of them as one
 * row (maintainer 2026-11-18 and 2026-12-22, #2555). The server's `sets` say
 * which variables make a group, and its `rows` answer folds by them. */
export interface BrowseRow<V extends Named = Named> extends Named {
  /** A variable's years, where another row of the register has its name. */
  period?: CatalogPeriod;
  /** A group's variables; absent on a variable's own row. */
  members?: readonly V[];
  /** On a group a filter keeps only for one of its variables: that one's name. */
  matched?: string;
}

/** By name in Swedish collation; rows of one name stay in their order. */
function byName<R extends Named>(rows: R[]): R[] {
  return rows.sort((a, b) => svCollator.compare(a.name, b.name));
}

type Variable = RegisterShow["variables"][number];

/** A register page's variables as list rows: each group one row under its own
 * name, which opens the group's page. */
export function foldRows(
  variables: readonly Variable[],
  sets: RegisterShow["sets"],
): BrowseRow<Variable>[] {
  const setOf = new Map(
    sets.flatMap((set) =>
      (set.members ?? []).map((member) => [member, set] as const),
    ),
  );
  const groups = new Map<string, Variable[]>();
  const rows: BrowseRow<Variable>[] = [];
  for (const variable of variables) {
    const set = setOf.get(variable.fqid);
    if (!set) {
      const { fqid, name, period } = variable;
      rows.push({ fqid, name, period });
      continue;
    }
    const held = groups.get(set.fqid);
    if (held) held.push(variable);
    else {
      const members = [variable];
      groups.set(set.fqid, members);
      rows.push({ fqid: set.fqid, name: set.name, members });
    }
  }
  const named = new Map<string, number>();
  for (const row of rows) named.set(row.name, (named.get(row.name) ?? 0) + 1);
  for (const row of rows) if (named.get(row.name) === 1) row.period = undefined;
  return byName(rows);
}

/** A register's `rows` answer as list rows. */
export function serverRows(
  register: string,
  rows: readonly ListRow[],
): BrowseRow[] {
  return byName(
    rows.map(({ slug, name, period, members }) =>
      members
        ? {
            fqid: `set/${register}/${slug}`,
            name,
            members: members.map((member) => ({
              fqid: `${register}/${member.slug}`,
              name: member.name,
            })),
          }
        : { fqid: `${register}/${slug}`, name, period },
    ),
  );
}

/** The rows a filter keeps, best first (`rankFilter`): by name and slug, a group
 * by its variables' too. A group kept only for a variable says which, and comes
 * after every row whose own name matches (#2398). */
export function matchRows<R extends BrowseRow>(rows: R[], needle: string): R[] {
  if (needle.trim() === "") return rows;
  const ranked = rankFilter(rows, needle, (row) => [
    row.name,
    leafSlug(row.fqid),
    ...(row.members ?? []).flatMap((m) => [m.name, leafSlug(m.fqid)]),
  ]);
  const own: R[] = [];
  const through: R[] = [];
  for (const row of ranked) {
    // A name match is named first: only a name can be marked.
    const member = matchesFilter(needle, row.name)
      ? undefined
      : (row.members?.find((m) => matchesFilter(needle, m.name)) ??
        row.members?.find((m) => matchesFilter(needle, leafSlug(m.fqid))));
    if (member) through.push({ ...row, matched: member.name });
    else own.push(row);
  }
  return [...own, ...through];
}

export function columnItem(row: BrowseRow): ColumnItem {
  return {
    id: row.fqid,
    name: row.name,
    label: row.period
      ? [row.name, catalogPeriodLabel(row.period)].filter(Boolean).join(", ")
      : undefined,
    matched: row.matched,
    href: catalogHref(row.fqid),
  };
}
