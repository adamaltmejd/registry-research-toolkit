import { type ColumnType, type SpanType, sharedGlyph } from "./column_type";
import type { LaneRow, LaneSegment, LaneSpanGeometryInput } from "./lane_graph";
import type { ProjectStudyWindow } from "./project_data";
import { axisPosition } from "./study_window";
import type { ColumnState } from "./ui/types";

/** One lane as data. The view draws the parts it flags (`action`, `below`), so
 * they keep their nodes while the model is made anew. */
export interface LaneModel {
  id: string;
  name: string;
  /** A sensitive member of a group that has others too: the marker by its name. */
  sensitive?: boolean;
  /** The line under the name: what tells this lane from its neighbours. */
  sub?: { text: string; mono?: boolean } | null;
  /** A second line: which databases have a one-table group member. */
  note?: string;
  /** The variable's own page; the name links there. */
  href?: string | null;
  /** A table or file row's delivered years, beside its pill where the lanes stack
   * (variant C, #2408). */
  years?: string;
  /** A group member's heading row (no track), or a table's row, its name
   * drawn as the table pill (#2399); a plain lane when absent. */
  row?: LaneRow;
  /** A row under another lane's heading row: a group member's table. */
  nested?: boolean;
  /** A group member's description under its name and line, where it differs
   * from the group's. The lane grows to hold it. */
  description?: string;
  /** The name and its line wrap and the lane grows to hold them, as with a
   * `description`: a long name rather than an ellipsis (a classification's
   * lanes, named by its parts or its own long name). */
  wrap?: boolean;
  /** What this group member replaces among the others, a visible line each
   * with the source's note. */
  relations?: { sentence: string; note: string | null }[];
  /** In one block with the member above: no divider between them. */
  joined?: boolean;
  /** A control beside the name that acts on this lane alone (the /project
   * source timeline's per-column remove). */
  action?: boolean;
  /** Set directly under the lane's spans, across the whole lane: a /project
   * column's findings (#1906). The lane grows to hold it. */
  below?: boolean;
}

/** A part of a span: one column's run, drawn in its own state, and marked
 * when the staged change takes it in or out. */
export interface LaneSpanSegment extends LaneSegment {
  state?: ColumnState;
  staged?: boolean;
  /** The types its bar draws; none where the bar keeps the column glyph. */
  types?: ColumnType[];
}

export interface LaneSpanModel extends LaneSpanGeometryInput {
  segments?: LaneSpanSegment[];
  /** "2015–2019", "2020–", or "year-independent". */
  years: string;
  /** A span over several columns: each one's name and years, for its
   * tooltip, in place of `name` and `years`. */
  columns?: { name: string; years: string }[];
  /** The types its bars draw, each with its years, for the tooltip. */
  types?: SpanType[];
  state: ColumnState;
  /** A pending change to the project, shown until committed: the "+" of an
   * add, the "−" of a removal (#2408). */
  staged?: "add" | "remove" | null;
  /** In the project through a source the study window has moved off. */
  blocked?: boolean;
  /** A checkbox when true; a mark to read otherwise. */
  selectable: boolean;
  isSelected?: boolean;
  /** Starts with the column name, then the variable, the years and the
   * state. */
  accessibleName: string;
  /** What a span with no column name stands for (a classification
   * version), its tooltip in the UI face in place of its years: the caller
   * adds the years where the label lacks them. */
  label?: string;
}

/** The variable page's coverage row (DESIGN.md → Time → Timeline), drawn
 * between the axis and the lanes. */

export interface LaneCoverage {
  /** The coverage edges, open ends resolved; null when unknown. */
  covered: ProjectStudyWindow | null;
  /** The delivered years, or null to draw coverage as one bar. */
  years: readonly number[] | null;
  /** The band's years outside coverage, in `info-bg` on this row. */
  outside: readonly ProjectStudyWindow[];
  /** What the row is the coverage of, in place of "Years": the variable on
   * its own page, which heads the drawing. Stacked, it sits over the drawing. */
  caption?: string;
}

/** A dated series break: its first day (ISO) and what it says, in words. */
export interface LaneBreak {
  day: string;
  label: string;
}

/** How strong a part's state is where parts lie over one another. */
export const STATE_RANK: Record<ColumnState, number> = {
  out: 0,
  default: 1,
  in: 2,
};

/** A span's parts as the runs it draws. Parts lie over one another where a year
 * file and its term files hold one column: each stretch of days is drawn once,
 * as the strongest part over it (by state, then staged), with the types of
 * every part of its name there. Abutting parts that share a name, state,
 * staging and type glyph are then one: a column delivered in a file a year
 * (SCB's yearly releases) is one run, so its name sits once across the run,
 * not cut in every year, and splits only where the glyph changes. */
export function joinParts(span: LaneSpanModel): LaneSpanModel {
  const { segments } = span;
  if (!segments || segments.length < 2) return span;
  const strength = (part: LaneSpanSegment) =>
    STATE_RANK[part.state ?? "out"] * 2 + Number(!!part.staged);
  const cuts = [
    ...new Set(segments.flatMap((part) => [part.from, part.to])),
  ].sort((a, b) => a - b);
  const parts: LaneSpanSegment[] = [];
  cuts.slice(1).forEach((to, i) => {
    const from = cuts[i];
    const over = segments.filter((part) => part.from <= from && part.to >= to);
    const [top] = [...over].sort((a, b) => strength(b) - strength(a));
    if (!top) return;
    const types = [
      ...new Set(
        over.flatMap((part) =>
          (part.name ?? span.name) === (top.name ?? span.name)
            ? (part.types ?? [])
            : [],
        ),
      ),
    ];
    const last = parts.at(-1);
    if (
      last &&
      from - last.to < 1e-6 &&
      (last.name ?? span.name) === (top.name ?? span.name) &&
      last.state === top.state &&
      last.staged === top.staged &&
      sharedGlyph(last.types ?? []) === sharedGlyph(types)
    ) {
      parts[parts.length - 1] = {
        ...last,
        to,
        types: [...new Set([...(last.types ?? []), ...types])],
      };
    } else {
      parts.push({ ...top, from, to, types });
    }
  });
  return { ...span, segments: parts };
}

/** The breaks on the axis, one mark per day with every label it has. */
export function breakMarks(
  breaks: readonly LaneBreak[],
  axis: [number, number],
): { day: string; at: number; labels: string[] }[] {
  const byDay = new Map<string, string[]>();
  for (const b of breaks) {
    const at = axisPosition(b.day);
    if (at < axis[0] || at >= axis[1] + 1) continue;
    byDay.set(b.day, [...(byDay.get(b.day) ?? []), b.label]);
  }
  return [...byDay].sort().map(([day, labels]) => ({
    day,
    at: axisPosition(day),
    labels,
  }));
}
