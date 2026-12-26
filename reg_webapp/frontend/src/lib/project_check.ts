import { type Accessor, createMemo, createSignal } from "solid-js";
import { checkProjectOrder, type OrderCheck } from "./api";
import {
  isCatalogBinding,
  isCatalogSource,
  type ProjectData,
} from "./project_data";
import { type ProjectSnapshot, projectStore } from "./project_store";
import { createProject, createResource, type Resource } from "./reactive";

export interface ProjectCheck extends Resource<OrderCheck> {
  /** Run the check again after a refused request; edits re-run it anyway. */
  readonly retry: () => void;
  /** While a check is in flight, the last answer, so /project keeps
   * its verdict, findings and delivery on screen instead of a skeleton on every
   * keystroke. Findings and the order are located by index
   * (`/sources/0/bindings/1`), so it is `null` once a table or column was added,
   * removed or moved since: those indices would point at the wrong card. */
  readonly previous: OrderCheck | null;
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

/** The wait after an edit before asking the server: resolves unless a newer
 * question aborts `signal` first. */
export const quiet = (signal: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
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

/** The project's one catalog check, shared by the page and the banner across
 * route changes: `order`, 350 ms after the last edit WASM accepted. */
export function createProjectCheck(
  served: Accessor<string | null>,
): Accessor<ProjectCheck> {
  const project = createProject();
  const [attempt, setAttempt] = createSignal(0);
  const resource = createResource(
    () => {
      const { draft, raw } = project();
      // A draft with no tables is "Empty": the catalog would refuse to order it.
      // One drafted on another catalog is still checked, so the page names that.
      return draft &&
        (draft.sources.length > 0 ||
          (served() !== null && draft.catalog !== served()))
        ? `${raw}:${attempt()}`
        : null;
    },
    async (signal) => {
      // The draft the key names, before the wait lets another in.
      const { draft } = projectStore.getSnapshot();
      await quiet(signal);
      if (!draft) throw new Error("Open a project before checking it");
      return checkProjectOrder(draft, { signal });
    },
  );
  const layout = createMemo(() => {
    const { draft } = project();
    return draft && layoutOf(draft);
  });
  // The last settled check. Only an answer is kept: after a check that did not
  // run, Retry shows the Skeleton, not the same error row as if nothing happened.
  const last = createMemo<{ layout: string; data: OrderCheck | null } | null>(
    (kept) => {
      const at = layout();
      const { loading, data } = resource();
      return at === null || loading ? (kept ?? null) : { layout: at, data };
    },
  );
  const retry = () => setAttempt((n) => n + 1);
  return createMemo(() => ({
    ...resource(),
    previous:
      resource().loading && last()?.layout === layout()
        ? (last()?.data ?? null)
        : null,
    retry,
  }));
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
  // An empty draft is checked only when it names another catalog (createProjectCheck);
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
