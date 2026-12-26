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

/** Refusals the catalog check makes of one source by itself. Any other may come
 * from another probe: a steward server judges the sources that share a file
 * together. */
const OF_ONE_SOURCE: ReadonlySet<string> = new Set([
  "source_outside_window",
  "outside_availability",
  "ambiguous_window",
]);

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
): Promise<Map<string, ValidationIssue[]>> {
  /** Each asked probe's errors, by key. */
  const ask = async (asked: readonly Probe[]) => {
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
  while (left.length > 0) {
    const errors = await ask(left);
    if (errors.size === 0) break;
    const together = left.length > 1;
    await Promise.all(
      left.map(async (probe) => {
        let issues = errors.get(probe.key);
        if (!issues) return;
        if (
          together &&
          refusing(issues).some((issue) => !OF_ONE_SOURCE.has(issue.code))
        )
          issues = (await ask([probe])).get(probe.key) ?? [];
        const found = refusing(issues);
        if (found.length > 0) refused.set(probe.key, found);
      }),
    );
    left = left.filter((probe) => !errors.has(probe.key));
  }
  return refused;
}
