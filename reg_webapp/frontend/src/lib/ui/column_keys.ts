/**
 * Arrow keys across the browse columns (DESIGN.md → Layout): → on a register row
 * moves to the variables column, ← in the variables column moves back to the
 * register. Within a column the library owns the keys; the columns find each other by
 * `data-browse-column`, since they are siblings in the shell with no shared
 * view state.
 *
 * Focus lands on the column's selected row. Failing that, the register column
 * focuses the collapsed group that holds the selected register
 * (`data-holds-current`), then its first row (the narrow register browser
 * opened on a page with no row of its own, #2403); the variables column its
 * first row. Focusing a row element moves the collection's focused key
 * with it (its focus handler), so the arrows continue from there; it does not
 * select, so the page stays put. Returns false when there is no such column,
 * or it is not drawn (the variables column below the narrow breakpoint, the
 * closed register browser), so the caller lets the key through.
 */
export function focusBrowseColumn(column: "registers" | "variables"): boolean {
  const root = document.querySelector<HTMLElement>(
    `[data-browse-column="${column}"]`,
  );
  if (!root || root.offsetParent === null) return false;
  const row =
    root.querySelector<HTMLElement>(
      '[role="option"][data-selected], [role="row"][data-selected], [role="row"][aria-current], [role="treeitem"][aria-current]',
    ) ??
    (column === "registers"
      ? (root.querySelector<HTMLElement>("[data-holds-current]") ??
        root.querySelector<HTMLElement>('[role="row"], [role="treeitem"]'))
      : root.querySelector<HTMLElement>('[role="option"], [role="row"]'));
  if (!row) return false;
  row.focus();
  return true;
}
