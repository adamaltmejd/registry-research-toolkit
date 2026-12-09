import { useState, useSyncExternalStore } from "react";
import { checkProjectOrder, type OrderCheck } from "./api";
import {
  isCatalogBinding,
  isCatalogSource,
  type ProjectData,
} from "./project_data";
import { type ProjectSnapshot, projectStore } from "./project_store";
import { type AsyncResource, useAsyncResource } from "./use_async_resource";

export function useProject(): ProjectSnapshot {
  return useSyncExternalStore(projectStore.subscribe, projectStore.getSnapshot);
}

export interface ProjectCheck extends AsyncResource<OrderCheck> {
  /** Run the check again after a refused request; edits re-run it anyway. */
  retry: () => void;
  /** While a check is in flight, the last answer, so /project keeps
   * its verdict, findings and delivery on screen instead of a skeleton on every
   * keystroke. Findings and the order are located by index
   * (`/sources/0/bindings/1`), so it is `null` once a table or column was added,
   * removed or moved since: those indices would point at the wrong card. */
  previous: Pick<AsyncResource<OrderCheck>, "data" | "error"> | null;
}

/** Where each finding's index points: the tables and their columns, in order.
 * A column entered by hand has no id, so the whole of it is the key. */
const layoutOf = (draft: ProjectData) =>
  JSON.stringify(
    draft.sources.map((source) => [
      source.name,
      isCatalogSource(source) ? source.table : source.manual,
      source.bindings.map((binding) =>
        isCatalogBinding(binding) ? binding.variable : binding.manual,
      ),
    ]),
  );

/** The project's one catalog check, shared by the page and the banner across
 * route changes: `order`, 350 ms after the last edit WASM accepted. */
export function useProjectCheck(served: string | null): ProjectCheck {
  const { draft, raw } = useProject();
  const [attempt, setAttempt] = useState(0);
  const resource = useAsyncResource(
    // A draft with no tables is "Empty": the catalog would refuse to order it.
    // One drafted on another catalog is still checked, so the page names that.
    draft &&
      (draft.sources.length > 0 ||
        (served !== null && draft.catalog !== served))
      ? `${raw}:${attempt}`
      : null,
    async (signal) => {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, 350);
        signal.addEventListener(
          "abort",
          () => {
            clearTimeout(timer);
            reject(signal.reason);
          },
          { once: true },
        );
      });
      if (!draft) throw new Error("Open a project before checking it");
      return checkProjectOrder(draft, { signal });
    },
  );
  const layout = draft ? layoutOf(draft) : null;
  const [last, setLast] = useState<{
    layout: string;
    data: OrderCheck | null;
    error: string | null;
  } | null>(null);
  // Remember each settled check during render (state derived from the previous
  // render, so no effect); the guard stops after one update per result.
  if (
    layout !== null &&
    !resource.loading &&
    (resource.data !== last?.data || resource.error !== last?.error)
  )
    setLast({ layout, data: resource.data, error: resource.error });
  // Only an answer is kept: after a check that did not run, Retry shows the
  // Skeleton, not the same error row as if nothing happened.
  const previous =
    resource.loading && last?.data && last.layout === layout
      ? { data: last.data, error: null }
      : null;
  return {
    ...resource,
    previous,
    retry: () => setAttempt((value) => value + 1),
  };
}

/** The findings the project page's Database select answers. */
export const DATABASE_CODES: readonly string[] = [
  "database_required",
  "database_unknown",
];

export type Verdict =
  | "checking"
  | "empty"
  | "ready"
  | "warnings"
  | "problems"
  | "blocked"
  | "database"
  | "unchecked";

/** One verdict for the banner and /project, in the same words. A file that
 * fails the structure check has problems; a draft the catalog refuses to order
 * has problems too (it stays downloadable, maintainer 2026-12-09), unless its only problem is the database not yet
 * chosen where the page offers the Database select (`select`; a choice to make,
 * not an error, #2345); a check that did not run (rate limit, network) says so,
 * and /project explains it with Retry. */
export function projectVerdict(
  { draft }: ProjectSnapshot,
  check: Pick<ProjectCheck, "loading" | "data" | "error">,
  select: boolean,
): Verdict {
  if (!draft) return "problems";
  // An empty draft is checked only when it names another catalog (useProjectCheck);
  // a check of it that did not run says so, with Retry.
  if (
    draft.sources.length === 0 &&
    !check.loading &&
    !check.data &&
    !check.error
  )
    return "empty";
  if (check.loading) return "checking";
  if (check.error || !check.data) return "unchecked";
  if (check.data.order === null) {
    const errors = check.data.issues.filter((issue) => issue.level === "error");
    return select &&
      errors.length > 0 &&
      errors.every((issue) => DATABASE_CODES.includes(issue.code))
      ? "database"
      : "blocked";
  }
  return check.data.issues.some((issue) => issue.level === "warning")
    ? "warnings"
    : "ready";
}

// A ready project has no verdict words: neither the box nor /project shows one
// (#2417).
export const VERDICT_WORDS: Record<Exclude<Verdict, "ready">, string> = {
  checking: "Checking",
  empty: "Empty",
  warnings: "Has warnings",
  problems: "Has problems",
  blocked: "Has problems",
  database: "Choose a database",
  unchecked: "Check did not run",
};
