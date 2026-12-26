/** Which of the picker's adds the order would refuse. The picker asks the server
 * with what each press would write, so there is one rule, the server's
 * (maintainer ruling, 2026-12-25). */
import { validateProject } from "./api";
import type { ProjectCatalogSource, ProjectData } from "./project_data";
import type { ValidationIssue } from "./validation";

/** One add the picker offers: the sources it would write, each with the added
 * variable alone. */
export interface Probe {
  /** The add, in the project as it stands: an answer is good while it matches. */
  key: string;
  /** The key a press stages. */
  pick: string;
  sources: ProjectCatalogSource[];
}

/** Refusals the server makes of one source by itself. Any other may come from
 * another probe: a steward server judges the sources that share a file
 * together. A wrong entry greys a column the order accepts, so add a code only
 * once every place that emits it is checked. */
const OF_ONE_SOURCE: ReadonlySet<string> = new Set([
  // The catalog check, run source by source (`check_source`, `outside_window`).
  "source_outside_window",
  "outside_availability",
  "ambiguous_window",
  // The holdings stage, from one binding's own placements (`materialize.rs`:
  // `gaps`, `clip`, `not_in_database`).
  "mapping_missing",
  "column_window_unavailable",
  "not_in_database",
]);

/** The picker's share of the write limit (`limit.rs`: 200 POSTs an address, one
 * back a second), which the reader's own check, order and `materialize` draw on
 * too: at most `SHARE` requests at once and one back every `EARN_MS`, so that
 * browsing leaves them the rest. Kept in localStorage: reloads and tabs spend
 * one share. */
const SHARE = 40;
const EARN_MS = 2000;
const SHARE_KEY = "reg_webapp:picker_requests";

/** Take one request from the share; false when it is spent. */
function spend(): boolean {
  const now = Date.now();
  const [saved, at] = JSON.parse(
    localStorage.getItem(SHARE_KEY) ?? "[0, 0]",
  ) as [number, number];
  const left = Math.min(SHARE, saved + Math.max(0, now - at) / EARN_MS);
  if (left < 1) return false;
  localStorage.setItem(SHARE_KEY, JSON.stringify([left - 1, now]));
  return true;
}

export interface Refusals {
  /** The findings that refuse each probe, by its key. */
  refused: Map<string, ValidationIssue[]>;
  /** The share ran out, so some probes were not answered. */
  unchecked: boolean;
}

/** The findings that refuse each probe, by its key: none that the order would not
 * give the probe alone. All probes are asked as one project, and one is asked
 * again alone only where the others could have caused its refusal. A steward
 * server checks its files only once the catalog check passes, so the refused are
 * dropped and the rest asked again. A shared release is no refusal: the table's
 * card names the releases after the add. */
export async function orderRefusals(
  project: ProjectData,
  probes: readonly Probe[],
  signal: AbortSignal,
): Promise<Refusals> {
  /** Each asked probe's errors, by key; null when the share is spent. */
  const ask = async (asked: readonly Probe[], signal: AbortSignal) => {
    if (!spend()) return null;
    const sources = asked.flatMap(({ key, sources }) =>
      sources.map((source) => ({ key, source })),
    );
    const { issues } = await validateProject(
      {
        ...project,
        sources: sources.map(({ source }, i) => ({
          ...source,
          name: `probe_${i + 1}`,
        })),
      },
      { signal },
    );
    const errors = new Map<string, ValidationIssue[]>();
    for (const issue of issues) {
      const at = /^\/sources\/(\d+)(\/|$)/.exec(issue.path);
      if (issue.level !== "error" || !at) continue;
      const { key } = sources[Number(at[1])];
      errors.set(key, [...(errors.get(key) ?? []), issue]);
    }
    return errors;
  };
  const refusing = (issues: readonly ValidationIssue[]) =>
    issues.filter((issue) => issue.code !== "release_ambiguous");
  const refused = new Map<string, ValidationIssue[]>();
  let left = probes;
  let unchecked = false;
  while (left.length > 0) {
    const errors = await ask(left, signal);
    if (!errors) return { refused, unchecked: true };
    if (errors.size === 0) break;
    const together = left.length > 1;
    // One request refused (the write limit) ends the question: the others
    // would only spend more of the limit.
    const failed = new AbortController();
    const either = AbortSignal.any([signal, failed.signal]);
    await Promise.all(
      left.map(async (probe) => {
        let issues = errors.get(probe.key);
        if (!issues) return;
        if (
          together &&
          refusing(issues).some((issue) => !OF_ONE_SOURCE.has(issue.code))
        ) {
          const alone = await ask([probe], either);
          if (!alone) {
            unchecked = true;
            return;
          }
          issues = alone.get(probe.key) ?? [];
        }
        const found = refusing(issues);
        if (found.length > 0) refused.set(probe.key, found);
      }),
    ).catch((error: unknown) => {
      failed.abort();
      throw error;
    });
    left = left.filter((probe) => !errors.has(probe.key));
  }
  return { refused, unchecked };
}
