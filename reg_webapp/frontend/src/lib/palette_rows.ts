import type { SearchHit, SearchPage, SearchType } from "./api";
import { catalogHref } from "./catalog";

/** One palette row: where it goes and how it reads. */
export interface PaletteRow {
  id: string;
  label: string;
  /** An action's context, in the text face. */
  detail: string | null;
  href: string;
  type: "register" | "variable" | null;
}

/** What the palette offers besides the catalog: places in the app. Ranked with
 * the browse filter's own `rankFilter`, never the list's own. */
export const ACTIONS: readonly PaletteRow[] = [
  {
    id: "action:project",
    label: "Go to the project",
    detail: "Study years, tables and columns",
    href: "/project",
    type: null,
  },
  {
    id: "action:home",
    label: "Go to the start page",
    detail: null,
    href: "/",
    type: null,
  },
];

/** The arms the palette asks, in the order it lists them. Classifications
 * are reached through their variables (Operator 2026-11-04). */
export const ARMS = [
  "register",
  "variable",
] as const satisfies readonly SearchType[];
export const ARM_HEADERS: Record<(typeof ARMS)[number], string> = {
  register: "Registers",
  variable: "Variables",
};
export const ARM_LIMIT = 4;
export const DEBOUNCE_MS = 150;

/** A search hit as a palette row: a name, and for a variable its register. */
function hitRow(hit: SearchHit): Omit<PaletteRow, "id"> | null {
  switch (hit.type) {
    case "register":
      return {
        label: hit.name,
        detail: null,
        href: catalogHref(hit.fqid),
        type: "register",
      };
    case "variable":
      return {
        label: hit.name,
        detail: hit.register_name,
        href: catalogHref(hit.fqid),
        type: "variable",
      };
    default:
      return null;
  }
}

/** One arm's rows: the catalog's hits, then the steward's own, each in the
 * server's order (never re-ranked together), once per place. */
export function hitRows(page: SearchPage): PaletteRow[] {
  const seen = new Set<string>();
  const rows: PaletteRow[] = [];
  for (const hit of [...page.items, ...(page.steward?.items ?? [])]) {
    const row = hitRow(hit);
    if (!row || seen.has(row.href)) continue;
    seen.add(row.href);
    rows.push({ ...row, id: `${hit.type}:${row.href}` });
  }
  return rows;
}
