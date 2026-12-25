import type { Context } from "./api";
import { catalogLastDate } from "./catalog_period";
import type { ProjectStudyWindow } from "./project_data";

// The study window's bounds (#611 → Period model): the viewed catalog's first and
// last year (`/api/context` `period_span`: a steward's held periods, the global
// catalog's delivered windows), so the slider never shows decades of empty track.
// A missing start falls back to 1960, a missing end to the reader's current year.
const FALLBACK_WINDOW_FLOOR_YEAR = 1960;

export interface WindowBounds {
  min: number;
  /** The span's last year. An open span, the global catalog's normal case, and no
   * context yet take the reader's current year. */
  max: number;
  /** The catalog's own span, which a stale window is clamped into. */
  enforced: boolean;
}

export function windowBounds(context: Context | null): WindowBounds {
  const span = context?.period_span ?? null;
  const end = span ? catalogLastDate(span) : null;
  return {
    min: span?.start
      ? Number(span.start.slice(0, 4))
      : FALLBACK_WINDOW_FLOOR_YEAR,
    max: end ? Number(end.slice(0, 4)) : new Date().getFullYear(),
    enforced: span !== null,
  };
}

/** `windowBounds` as a drawing's year span. */
export function boundsSpan(context: Context | null): [number, number] {
  const { min, max } = windowBounds(context);
  return [min, max];
}

/** The first year of a new project's study window (DESIGN.md → Time). */
const DEFAULT_WINDOW_FROM_YEAR = 2015;

/** A new project's study window: 2015 to the catalog's last year, or the
 * whole span when the catalog ends before 2015. */
export function defaultStudyWindow(bounds: WindowBounds): ProjectStudyWindow {
  return bounds.max < DEFAULT_WINDOW_FROM_YEAR
    ? { from: bounds.min, to: bounds.max }
    : { from: Math.max(bounds.min, DEFAULT_WINDOW_FROM_YEAR), to: bounds.max };
}
