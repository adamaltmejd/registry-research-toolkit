/**
 * The active "project window" runtime layer — a MODULE-SINGLETON plain-TS store
 * (the router's shape: one instance per SPA, getters plus `subscribe`). It is the
 * SINGLE read/write path for the active study window (`{from, to}` int years, or `null` = no window → full history);
 * the header year slider and (later, #615) each page's period picker go through
 * it rather than touching the project store or `localStorage` directly.
 *
 * PRECEDENCE (see #611 → Period model). Two backing stores, one source of truth:
 *  - When a project draft is ACTIVE, the window IS `draft.window`. Reading
 *    returns it; setting MUTATES the draft (via `projectStore.updateField`,
 *    which marks it dirty → the store's existing debounced autosave persists it).
 *    The window is durable/exportable BECAUSE it rides on `project_data.json`.
 *  - When there is NO draft (browsing without a project), the window falls back
 *    to `localStorage` so the slider still works and survives a reload.
 *
 * The draft ALWAYS wins while it exists: a draft with no `window` reads as `null`
 * (its own absence), NOT the localStorage value — the active project's state is
 * authoritative, and localStorage is purely the no-project fallback. We do NOT
 * mirror writes into localStorage while a draft is active (the draft is the
 * durable copy; mirroring would resurrect a stale value the next time the store
 * is pristine).
 */

import { type Context, errMessage } from "./api";
import { clampYearWindow } from "./period";
import { type ProjectStudyWindow, safeStudyWindow } from "./project_data";
import { projectStore } from "./project_store";
import { defaultStudyWindow, windowBounds } from "./window_bounds";

/** The localStorage key for the no-draft fallback window. Namespaced so it
 * doesn't collide with any future SPA-local key. */
const STORAGE_KEY = "reg_webapp:project_window";

/** Parse a stored window JSON blob into a `{from, to}` int pair, or `null` when
 * absent / malformed / not two finite integers with `to >= from`. Never throws:
 * a corrupt value (hand-edited storage, an older shape) reads as "no window"
 * rather than white-screening a module-init read. */
function parseStored(raw: string | null): ProjectStudyWindow | null {
  if (raw === null) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (parsed === null || typeof parsed !== "object") {
    return null;
  }
  const { from, to } = parsed as { from?: unknown; to?: unknown };
  if (
    !Number.isInteger(from) ||
    !Number.isInteger(to) ||
    (to as number) < (from as number)
  ) {
    return null;
  }
  return { from: from as number, to: to as number };
}

/** Read the no-draft fallback window off `localStorage` (null on any failure —
 * a privacy-mode `localStorage` getter can throw). */
function readStored(): ProjectStudyWindow | null {
  try {
    return parseStored(localStorage.getItem(STORAGE_KEY));
  } catch {
    return null;
  }
}

class WindowStore {
  /** The localStorage fallback. Seeded once from storage at module init;
   * thereafter this field IS the live fallback value (we write storage AND this
   * together, and notify). */
  #fallback: ProjectStudyWindow | null = readStored();
  #listeners = new Set<() => void>();

  /** Register a change listener (a fallback write, or any project-store change,
   * which is where the draft's window moves); returns its removal. An arrow
   * property, so it can be handed to `useSyncExternalStore` unbound. */
  subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    const unsubscribe = projectStore.subscribe(listener);
    return () => {
      this.#listeners.delete(listener);
      unsubscribe();
    };
  };

  /** The active window: the draft's `window` when a draft exists (its absence,
   * or a malformed value from an opened spec, reads as `null`), else the
   * localStorage fallback. Identity-stable between changes (`safeStudyWindow`
   * returns the draft's own object), so it is a valid external-store snapshot. */
  get value(): ProjectStudyWindow | null {
    return projectStore.draft != null
      ? safeStudyWindow(projectStore.draft.window)
      : this.#fallback;
  }

  /** The browse-time (no-draft) fallback window, IGNORING any active draft.
   * `value` collapses to `null` once a windowless draft exists, so the
   * draft-creation path (#629 item 3) reads the fallback HERE to seed a fresh
   * draft's `window` — keeping `localStorage` reachable only through this store
   * (never reached into directly from project_store). */
  get fallback(): ProjectStudyWindow | null {
    return this.#fallback;
  }

  /** Set (or clear, with `null`) the active window through the single write
   * path. With a draft active it mutates `draft.window` (→ dirty → autosave);
   * with no draft it writes the localStorage fallback. */
  set(next: ProjectStudyWindow | null): void {
    if (projectStore.draft != null) {
      // Mutate the draft. `updateField("window", undefined)` omits the key
      // (additive — an unset window serializes as absent), matching the optional
      // `ProjectStudyWindow` shape; a value writes it. Reuses the store's dirty +
      // debounced-autosave path — no separate persistence here.
      projectStore.updateField("window", next ?? undefined);
      return;
    }
    this.#fallback = next;
    for (const listener of this.#listeners) listener();
    try {
      if (next === null) {
        localStorage.removeItem(STORAGE_KEY);
      } else {
        localStorage.setItem(STORAGE_KEY, JSON.stringify(next));
      }
    } catch {
      // A failed write (privacy mode / quota) leaves the in-memory `#fallback`
      // as the session's source of truth — the slider still works, it just
      // doesn't survive a reload. Not fatal.
    }
  }

  /** Clamp a stale active window into deployment bounds. This deliberately uses
   * the normal write path so an active draft's exported `project_data.json` and
   * the no-draft localStorage fallback cannot keep an out-of-steward span. */
  clampTo(min: number, max: number): void {
    const current = this.value;
    if (current === null) {
      return;
    }
    const from = Math.min(Math.max(current.from, min), max);
    const to = Math.min(Math.max(current.to, min), max);
    const next = { from: Math.min(from, to), to: Math.max(from, to) };
    if (next.from === current.from && next.to === current.to) {
      return;
    }
    this.set(next);
  }
}

export const windowStore = new WindowStore();

/** Start a new project over the catalog's current study window (the top bar's,
 * the project page's and the variable page's "Create a project"). */
export function createProject(context: Context): void {
  const bounds = windowBounds(context);
  projectStore.newProject({
    regkit_version: context.regkit_version,
    catalog: context.catalog,
    window: clampYearWindow(
      windowStore.value ?? defaultStudyWindow(bounds),
      bounds.min,
      bounds.max,
    ),
  });
}

/** Open a project_data.json the reader chose (the project page's "Open
 * project_data.json…" and the top bar's "Open a project…"). A saved window
 * outside this deployment's catalog span is clamped into it at open, so the
 * exported project never keeps decades the catalog cannot hold (#1037). A
 * project drafted on another catalog is left as it is: its span is not this
 * one's, and the check reports the mismatch. A file the browser cannot read
 * opens nothing; /project shows why. */
export async function openProjectFile(
  file: File,
  context: Context | null,
): Promise<void> {
  projectStore.setOpenError(null);
  let text: string;
  try {
    text = await file.text();
  } catch (error) {
    // The browser's message may end in its own full stop.
    const reason = errMessage(error).replace(/\.+$/, "");
    projectStore.setOpenError(
      `Could not read the file: ${reason}. Choose it again.`,
    );
    return;
  }
  projectStore.open(text);
  const bounds = windowBounds(context);
  if (
    bounds.enforced &&
    projectStore.draft &&
    projectStore.draft.catalog === context?.catalog
  )
    windowStore.clampTo(bounds.min, bounds.max);
}
