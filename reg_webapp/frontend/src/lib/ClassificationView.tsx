import { createMemo, createSignal, Show } from "solid-js";
import type { ClassFamilyShow, Context } from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogPeriodLabel } from "./catalog_period";
import { LaneGraph } from "./LaneGraph";
import type { LaneModel, LaneSpanModel } from "./lane_model";
import { dataAxis } from "./period";
import { createProject } from "./reactive";
import { columnDateRuns, datedYearRuns, studyWindow } from "./study_window";
import { Definitions } from "./ui/Definitions";
import { Panel } from "./ui/Panel";
import { ValueSetCodes } from "./ValueSetCodes";
import { windowBounds } from "./window_bounds";

type Version = ClassFamilyShow["versions"][number];

/** The first year a dated version is in force. */
const startYear = (version: Version): number | null =>
  version.period.start ? Number(version.period.start.slice(0, 4)) : null;

/** A classification's page (DESIGN.md → Detail pane): its versions as lanes
 * on the year axis, then one version's codes. A version's address renders this page with that version
 * picked (`focus`). */
export function ClassificationView(props: {
  node: ClassFamilyShow;
  focus: string | null;
  context: Context | null;
}) {
  const project = createProject();
  const study = createMemo(() => studyWindow(project().draft));
  const versions = createMemo(() => laneOrder(props.node.versions));
  // The axis reaches every version's start, past the catalog's years where a
  // version starts outside them (ICD-11, ICD-8 on a later-starting steward), so
  // every version has a span to pick (maintainer ruling, 2026-11-05).
  const bounds = createMemo((): readonly [number, number] => {
    const { min, max } = windowBounds(props.context);
    const starts = versions().flatMap((version) => startYear(version) ?? []);
    return [Math.min(min, ...starts), Math.max(max, ...starts)];
  });
  // Only the reader's own pick is state; until they pick, the address or the
  // latest version by start (the API's order) decides, passing over a version
  // that starts after the catalog's last year (ICD-11).
  const [chosen, setChosen] = createSignal<string | null>(null);
  const picked = createMemo(() => {
    const { max } = windowBounds(props.context);
    const all = props.node.versions;
    return (
      chosen() ??
      props.focus ??
      (
        all.findLast((version) => (startYear(version) ?? max) <= max) ??
        all.at(-1)
      )?.fqid ??
      null
    );
  });
  const version = createMemo(
    () => versions().find(({ fqid }) => fqid === picked()) ?? null,
  );
  const axis = createMemo(() =>
    dataAxis(
      datedYearRuns(versions(), bounds()).flatMap((run) => [run.from, run.to]),
      study(),
      bounds(),
    ),
  );
  // One lane per part, named by it; a classification without parts is one
  // lane under its own name (the approved plan). Succession reads as order
  // along a lane, with no arrows (#2323).
  const laneOf = (at: Version) => at.part ?? props.node.name;
  const lanes = createMemo((): LaneModel[] =>
    [...new Set(versions().map(laneOf))].map((lane) => ({
      id: lane,
      name: lane,
      wrap: true,
    })),
  );
  const spans = createMemo((): LaneSpanModel[] =>
    versions().flatMap((at) =>
      // A dated open end stops at the catalog's last year, not at a later
      // version's start that stretched the axis: ICD-10 does not run into
      // ICD-11's 2027. An undated version (ATC) spans the axis and ends at its
      // end, never past it (DESIGN.md → Time, year-independent spans).
      columnDateRuns(
        [at],
        [
          bounds()[0],
          at.period.end
            ? bounds()[1]
            : at.period.start
              ? Math.max(windowBounds(props.context).max, startYear(at) ?? 0)
              : axis()[1],
        ],
        axis()[0],
      ).map((run) => ({
        id: at.fqid,
        lane: laneOf(at),
        // No column name: the version is named in the tooltip, in the UI face.
        name: "",
        label: versionName(at),
        from: run.from,
        to: run.to,
        // An undated version (ATC) is an empty box: no years to draw.
        years: catalogPeriodLabel(at.period) ?? "",
        state: "default",
        // Pressing a version picks it: the graph is the picker at every width.
        selectable: true,
        isSelected: at.fqid === picked(),
        accessibleName: versionName(at),
      })),
    ),
  );
  const window = (): [number, number] | null => {
    const years = study();
    return years ? [years.from, years.to] : null;
  };
  return (
    <article class={styles.page}>
      <Definitions
        title={props.node.name}
        definitions={[
          ...(props.node.publisher
            ? [{ term: "Publisher", value: props.node.publisher }]
            : []),
          ...(props.node.description
            ? [{ term: "Description", value: props.node.description }]
            : []),
        ]}
      />
      {/* Unframed and unheaded, as the variable and group pages draw theirs
          (maintainer ruling, 2026-11-05). */}
      <LaneGraph
        label="Versions"
        lanes={lanes()}
        spans={spans()}
        edges={[]}
        axis={axis()}
        window={window()}
        focusSpan={props.focus}
        hint="Click a version to see its codes."
        single
        onToggle={setChosen}
      />
      {/* Another version's codes are another list. */}
      <Show when={version()} keyed>
        {(at) => (
          <Panel title={`Codes in ${at.name}`}>
            <ValueSetCodes
              subject={{ classification: at.fqid }}
              valueSet={at.value_set}
            />
          </Panel>
        )}
      </Show>
    </article>
  );
}

/** The versions part by part, each part where its first version starts, and
 * by start within a part: the lanes' order and the version picker's. */
function laneOrder(versions: readonly Version[]): Version[] {
  const parts = [...new Set(versions.map((version) => version.part ?? ""))];
  return parts.flatMap((part) =>
    versions.filter((version) => (version.part ?? "") === part),
  );
}

/** A version as the picker names it: its name, then its years unless the
 * name already states them ("Utbildningsnivå 2020", not "…2020, From 2020"). */
function versionName(version: Version): string {
  const years = catalogPeriodLabel(version.period);
  if (years === null) return version.name;
  const stated = years.match(/\d{4}/g) ?? [];
  return stated.length > 0 &&
    stated.every((year) => version.name.includes(year))
    ? version.name
    : `${version.name}, ${years}`;
}
