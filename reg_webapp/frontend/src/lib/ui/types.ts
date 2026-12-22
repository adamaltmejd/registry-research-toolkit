// Shared TS types for the visual primitives in `ui/`.

/** A `StatusRow` tone, always paired with its glyph, never hue alone (DESIGN.md → Colors). */
export type StatusTone = "error" | "warn" | "info" | "ok";

/** A `Button` visual variant. `primary` is the single accent-filled CTA per
 *  view; `default`/`ghost` are the quiet chrome; `danger` is destructive. */
export type ButtonVariant = "primary" | "default" | "ghost" | "danger";

/** A `Breadcrumbs` item: an ancestor page, by name. */
export interface BreadcrumbItem {
  label: string;
  href: string;
}

/** A column pill's state: outlined, in the project, or outside the years to
 * add. */
export type ColumnState = "default" | "in" | "out";
