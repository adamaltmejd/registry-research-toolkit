import type { ClassFamilyRef, RootChild } from "./api";
import { catalogHref, registerOfPath, sortedRegisters } from "./catalog";
import { CLASSIFICATIONS, CLASSIFICATIONS_LABEL } from "./catalog_names";
import type { Route } from "./router";

/** One row: a provider at level 1, a register under it; or, below the
 * providers, the one "Classifications" row, which never expands: the
 * classifications are listed in the next column, as a register's variables
 * are (maintainer review of the classification pages, 2026-11-05, point 2). */
export interface BrowseNode {
  id: string;
  name: string;
  href: string;
  children: BrowseNode[];
  /** Drawn under a rule that sets it apart from the rows above. */
  separated?: boolean;
}

const COLLAPSED_KEY = "reg_webapp:browse_collapsed";

/** The groups this user collapsed, remembered across visits. Collapsed rather
 * than expanded, so a provider new to the catalog arrives open. Best-effort: an
 * unreadable store (private mode) starts with every group open. */
export function readCollapsed(): Set<string> {
  try {
    const stored: unknown = JSON.parse(
      localStorage.getItem(COLLAPSED_KEY) ?? "[]",
    );
    return new Set(
      Array.isArray(stored)
        ? stored.filter((v): v is string => typeof v === "string")
        : [],
    );
  } catch {
    return new Set();
  }
}

export function writeCollapsed(collapsed: Set<string>): void {
  try {
    localStorage.setItem(COLLAPSED_KEY, JSON.stringify([...collapsed]));
  } catch {
    // Not fatal: the collapse state lasts this session only.
  }
}

export interface CurrentRow {
  key: string;
  /** The page open is the row's own page, not one under it. */
  exact: boolean;
}

/** The row the current page belongs to, by key (the row's FQID): a variable,
 * group or table page lives under its register, every classification page
 * under the one "Classifications" row. */
export function currentRow(route: Route): CurrentRow | null {
  switch (route.name) {
    case "catalog-node": {
      const segments = route.fqidPath.split("/");
      const key =
        segments[0] === CLASSIFICATIONS
          ? CLASSIFICATIONS
          : (registerOfPath(route.fqidPath) ?? segments[0]);
      return { key, exact: key === route.fqidPath };
    }
    default:
      return null;
  }
}

export function browseNodes(
  root: RootChild[],
  families: ClassFamilyRef[],
): BrowseNode[] {
  const providers = root.map((child) => ({
    id: child.fqid,
    name: child.name ?? child.fqid,
    href: catalogHref(child.fqid),
    children: sortedRegisters(child.registers).map((register) => ({
      id: register.fqid,
      name: register.name ?? register.fqid,
      href: catalogHref(register.fqid),
      children: [],
    })),
  }));
  if (families.length === 0) return providers;
  // One row after the providers, under the list's section rule (maintainer
  // review of the classification pages, 2026-11-05, point 1); the
  // classifications themselves are the next column's items.
  const classifications: BrowseNode = {
    id: CLASSIFICATIONS,
    name: CLASSIFICATIONS_LABEL,
    href: catalogHref(CLASSIFICATIONS),
    separated: true,
    children: [],
  };
  return [...providers, classifications];
}
