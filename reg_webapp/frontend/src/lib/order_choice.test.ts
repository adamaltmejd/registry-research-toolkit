import { describe, expect, it } from "vitest";
import type { TablePeriodMetadata } from "./add_columns";
import type { CatalogSegment } from "./api";
import { type CoverageInput, coverageModel } from "./coverage_model";
import type { ProjectData } from "./project_data";
import { sourcePeriodYears } from "./reg_core";

// DESIGN.md → Time: a press on a parallel file's row orders that file and the
// years to add, and nothing else (#3061). The order is the sources' periods and
// `releases`, so each case presses rows and reads the sources written.

const TABLE = "scb/r/t";
const VARIABLE = "scb/r/kon";

type Release = [file: "A" | "B", from: number, to: number];
type Source = [from: number, to: number, releases: string[], variable?: string];

const name = ([file, from, to]: Release) => `${file} ${from}-${to}`;

const days = (from: number, to: number) => ({
  start: `${from}-01-01`,
  end: `${to + 1}-01-01`,
});

/** The days releases of the two files share, per run of years sharing the same. */
function shared(releases: readonly Release[]) {
  return releases
    .filter(([file]) => file === "A")
    .flatMap((a) =>
      releases
        .filter(
          ([file, from, to]) => file === "B" && from <= a[2] && to >= a[1],
        )
        .map((b) => ({
          period: days(Math.max(a[1], b[1]), Math.min(a[2], b[2])),
          releases: [name(a), name(b)],
        })),
    );
}

/** The project's sources after pressing `file`'s row and adding, or removing
 * where the press stages a removal. */
function press(
  file: "A" | "B",
  releases: readonly Release[],
  window: [number, number],
  sources: readonly Source[] = [],
) {
  const draft = {
    window: { from: window[0], to: window[1] },
    sources: sources.map(([from, to, named, variable = VARIABLE], index) => ({
      name: `s${index}`,
      table: TABLE,
      period: { from, to },
      releases: named,
      bindings: [{ variable, follow_successor: false }],
    })),
  };
  const input = {
    subjects: [
      {
        fqid: VARIABLE,
        name: "Kön",
        segments: releases.map(
          (release) =>
            ({
              table: TABLE,
              table_name: "T",
              column: "Kon",
              release: name(release),
              period: days(release[1], release[2]),
            }) as CatalogSegment,
        ),
      },
    ],
    names: new Map(),
    context: null,
    tables: [
      {
        fqid: TABLE,
        timeless: false,
        period: days(2000, 2012),
      } as TablePeriodMetadata,
    ],
    validation: null,
    successions: [],
    neighbourColumns: new Map(),
    neighbourTables: [],
    coverage: [],
    sharedDays: new Map([[TABLE, shared(releases)]]),
    draft: {
      schema_version: "10.1.0",
      regkit_version: "0.0.0-dev",
      catalog: "global",
      name: "Order",
      extract_format: "parquet",
      ...draft,
    } as ProjectData,
    allowAdd: true,
    selected: new Set<string>(),
    period: null,
    fileOf: (segment) => segment.release?.split(" ")[0] ?? "",
  } satisfies CoverageInput;
  const model = coverageModel(input);
  const row = model.spans.find((span) => "file" in span && span.file === file);
  const selected = model.toggle(input.selected, row?.id ?? "");
  const staged = coverageModel({ ...input, selected });
  const project = staged.removeKeys.length
    ? staged.removed(input.draft)
    : staged.added(input.draft).project;
  return project.sources.map((source) => ({
    years: sourcePeriodYears(source.period),
    releases: "releases" in source ? source.releases : undefined,
    variables: source.bindings.map((binding) =>
      "variable" in binding ? binding.variable : undefined,
    ),
  }));
}

describe("a press on a parallel file's row", () => {
  // Fails if the years are read off every file of the table: the order would
  // then serve B's own years, 2006–2008, which nobody pressed.
  it("takes no year from a file that was not pressed", () => {
    expect(
      press(
        "A",
        [
          ["A", 2000, 2005],
          ["B", 2003, 2008],
        ],
        [2000, 2008],
      ),
    ).toEqual([
      {
        years: [[2000, 2005]],
        releases: ["A 2000-2005"],
        variables: [VARIABLE],
      },
    ]);
  });

  // Fails if a source in the project takes the new file over its whole period:
  // A, one release for every year, would be ordered for 2005–2009 too.
  it("names the file inside the years to add, splitting a source", () => {
    expect(
      press(
        "A",
        [
          ["A", 2000, 2009],
          ["B", 2000, 2009],
        ],
        [2000, 2004],
        [[2000, 2009, ["B 2000-2009"]]],
      ),
    ).toEqual([
      {
        years: [[2000, 2004]],
        releases: ["B 2000-2009", "A 2000-2009"],
        variables: [VARIABLE],
      },
      {
        years: [[2005, 2009]],
        releases: ["B 2000-2009"],
        variables: [VARIABLE],
      },
    ]);
  });

  // Fails if one source of a split table is widened to all the years to add:
  // 2005–2009 would be ordered twice.
  it("orders no year twice when the table is in two sources", () => {
    const named = ["A 2000-2009"];
    expect(
      press(
        "B",
        [
          ["A", 2000, 2009],
          ["B", 2003, 2012],
        ],
        [2003, 2012],
        [
          [2000, 2004, named],
          [2005, 2009, named],
        ],
      ),
    ).toEqual([
      {
        years: [
          [2000, 2004],
          [2010, 2012],
        ],
        releases: ["A 2000-2009", "B 2003-2012"],
        variables: [VARIABLE],
      },
      {
        years: [[2005, 2009]],
        releases: ["A 2000-2009", "B 2003-2012"],
        variables: [VARIABLE],
      },
    ]);
  });

  // Fails if a new variable is taken in every source over its years: 2005–2009
  // would be ordered from A twice.
  it("takes a new variable in sources that share no year", () => {
    const named = ["A 2000-2009"];
    expect(
      press(
        "A",
        [
          ["A", 2000, 2009],
          ["B", 2000, 2009],
        ],
        [2000, 2009],
        [
          [2000, 2009, named, "scb/r/w"],
          [2005, 2009, named, "scb/r/z"],
        ],
      ).map(({ years, variables }) => ({ years, variables })),
    ).toEqual([
      { years: [[2000, 2009]], variables: ["scb/r/w", VARIABLE] },
      { years: [[2005, 2009]], variables: ["scb/r/z"] },
    ]);
  });

  // Fails if only the names go: the order would keep A's own 2000–2002, and
  // the second source would be left with no file for years two files share.
  it("removes the years only the removed file supplies", () => {
    expect(
      press(
        "A",
        [
          ["A", 2000, 2009],
          ["B", 2003, 2004],
        ],
        [2000, 2009],
        [
          [2000, 2004, ["A 2000-2009", "B 2003-2004"]],
          [2005, 2009, ["A 2000-2009"]],
        ],
      ),
    ).toEqual([
      {
        years: [[2003, 2004]],
        releases: ["B 2003-2004"],
        variables: [VARIABLE],
      },
    ]);
  });
});
