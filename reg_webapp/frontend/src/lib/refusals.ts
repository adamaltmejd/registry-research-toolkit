/** Which of the picker's adds the order would refuse. The picker asks the server
 * with what each press would write, so there is one rule, the server's
 * (maintainer ruling, 2026-12-25). */
import { checkProjectOrder } from "./api";
import type { ProjectCatalogSource, ProjectData } from "./project_data";
import type { ValidationIssue } from "./validation";

/** One add the picker offers: the sources it would write, each with the added
 * variable alone. */
export interface Probe {
  key: string;
  sources: ProjectCatalogSource[];
}

/** The findings that refuse each probe, by its key. All probes are one project.
 * A steward server checks its files only once the catalog check passes, so the
 * refused sources are dropped and the rest asked again. A shared release is no
 * refusal: the table's card names the releases after the add. */
export async function orderRefusals(
  draft: ProjectData,
  probes: readonly Probe[],
  signal: AbortSignal,
): Promise<Map<string, ValidationIssue[]>> {
  const { panels: _, ...project } = draft;
  const refused = new Map<string, ValidationIssue[]>();
  let left = probes.flatMap(({ key, sources }) =>
    sources.map((source) => ({ key, source })),
  );
  while (left.length > 0) {
    const { order, issues } = await checkProjectOrder(
      {
        ...project,
        sources: left.map(({ source }, i) => ({
          ...source,
          name: `probe_${i + 1}`,
        })),
      },
      { signal },
    );
    const failed = new Set<number>();
    for (const issue of issues) {
      const at = /^\/sources\/(\d+)(\/|$)/.exec(issue.path);
      if (issue.level !== "error" || !at) continue;
      const index = Number(at[1]);
      failed.add(index);
      if (issue.code === "release_ambiguous") continue;
      const { key } = left[index];
      refused.set(key, [...(refused.get(key) ?? []), issue]);
    }
    if (order || failed.size === 0) break;
    left = left.filter((_, index) => !failed.has(index));
  }
  return refused;
}
