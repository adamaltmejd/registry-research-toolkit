/**
 * The geometry of a `LaneGraph` (DESIGN.md → Time): lanes stacked down the
 * page, spans placed on one shared year axis, edges between span ends. Pure:
 * the component measures its width and draws what this returns, so the same
 * input at the same width always lays out the same way.
 *
 * A span keeps its true years. Its name sits inside it, cut with an ellipsis
 * where the span is too narrow. A one-year box may name itself in free space
 * immediately to its right.
 * Spans of one lane that would collide move to a further row of that lane.
 */

export interface LaneSegment {
  /** The column name this part was delivered under; null repeats the span's. */
  name: string | null;
  /** Where the part starts and ends on the axis, in years, half-open: a
   * calendar year Y is `[Y, Y + 1)`, a school year from 1 July about
   * `[Y + 0.5, Y + 1.5)` (#2408). */
  from: number;
  to: number;
}

export interface LaneSpanGeometryInput {
  id: string;
  lane: string;
  /** The column name, the text set on the span. */
  name: string;
  /** Half-open axis positions, as a segment's. */
  from: number;
  to: number;
  /** Disjoint parts of the span: the columns of one variable in one table,
   * each named, or the deliveries of an interrupted series. One part spanning
   * `from`..`to` when absent. */
  segments?: LaneSegment[];
}

/** A succession between two lanes; a rename inside one lane is shown by the
 * spans sharing that lane, with no mark (maintainer, 2026-11-17). */
interface LaneEdgeInput {
  id: string;
  from: string;
  to: string;
  /** The year the succession takes effect: where the arrow is drawn when the
   * two spans overlap. Unknown, the arrow drops where they start to overlap. */
  year?: number | null;
}

/** A lane's row: the default lane, a group member's heading row with no
 * track, a table's row headed by its table pill (#2399), or under it one of the
 * table's parallel files, headed by its name. */
export type LaneRow = "lane" | "heading" | "table" | "file";

interface LaneGeometryInput {
  lanes: readonly { id: string; row?: LaneRow }[];
  spans: readonly LaneSpanGeometryInput[];
  edges: readonly LaneEdgeInput[];
  /** Inclusive first and last year of the axis. */
  axis: [number, number];
  window: [number, number] | null;
  /** The graph's measured width in px. */
  width: number;
  /** Reserve the Timeline's coverage row between the axis and the lanes (the
   * variable page). */
  coverageRow?: boolean;
  /** Measured px under a lane's spans for what the page sets there (a
   * column's findings on /project, #1906), by lane id. */
  below?: ReadonlyMap<string, number>;
  /** Measured px of a lane's name block, by lane id: where it holds more
   * than a name and its line (a group member's facts and description) the
   * lane grows to hold it, and stacked, the spans start under it. */
  nameHeights?: ReadonlyMap<string, number>;
  /** The primary pointer is a finger: a graph whose spans would be under 24 px
   * beside the names stacks at any width, to take the 24 px floor. */
  touch?: boolean;
  /** A lane carries an action beside its name (the /project source card's
   * Remove): the gutter keeps its full width, so name and action fit. */
  actions?: boolean;
}

interface PlacedSegment {
  name: string | null;
  /** The name set inside this part, or "" where the part is too narrow for
   * three letters and the ellipsis. */
  label: string;
  /** The label is wider than the part, so the pill cuts it. */
  cut: boolean;
  /** The column glyph is drawn: with a label, or in a bare bar wide enough
   * to hold it, so the bar still reads as a column. */
  glyph: boolean;
  /** Relative to the span's own left edge. */
  x: number;
  width: number;
  /** A one-year box's name, only when it fits in free track to its right. */
  beside?: string;
}

export interface PlacedSpan {
  id: string;
  x: number;
  y: number;
  width: number;
  segments: PlacedSegment[];
}

interface PlacedLane {
  id: string;
  y: number;
  height: number;
}

export interface LaneGeometry {
  /** True when the lane names sit above their spans instead of beside them. */
  stacked: boolean;
  /** The names' gutter beside the track; 0 when stacked. */
  nameWidth: number;
  /** Where the track begins and how wide it is. */
  trackX: number;
  trackWidth: number;
  /** A year's place across the graph, in px. */
  x: (year: number) => number;
  height: number;
  axisY: number;
  /** The coverage row's top, when one is reserved. */
  coverageY: number | null;
  lanes: PlacedLane[];
  spans: Map<string, PlacedSpan>;
  /** Each label is centred on `x`, where its year starts. `label` is set on
   * the one label that stands for both window bounds when they are too close
   * to label apart, centred between them. */
  ticks: {
    year: number;
    x: number;
    inWindow: boolean;
    label?: string;
  }[];
  /** Drawn from a span's end to the next one's start. */
  edges: {
    id: string;
    from: string;
    to: string;
    d: string;
  }[];
}

// The lane metrics: a 58 px lane (`--lane-height`) holding one 24 px span, and
// a further 32 px for each further row. A variable or group page's rows are
// shorter (#2399): a 28 px heading row with no track
// (`--lane-heading-height`) and a 36 px table row (`--lane-row-height`). The
// span's slot keeps the 24 px target; the pill inside it is 21 px.
const ROW_BASE: Record<LaneRow, number> = {
  lane: 58,
  heading: 28,
  table: 36,
  file: 36,
};
// Stacked, the track starts this far in, past a table row's guide line, and
// a table row keeps this gap under its spans (variant C, #2408).
const STACKED_INSET = 16;
const STACKED_TABLE_GAP = 8;
export const SPAN_HEIGHT = 24;
const ROW_STEP = 32;
const AXIS_HEIGHT = 28;
// The Timeline's plot: a 12 px coverage bar centred in a 40 px row.
export const COVERAGE_HEIGHT = 40;
// Beside the track the names take a gutter that narrows with the graph, so the
// 493 px timeline of a pane at the breakpoint keeps a 350 px track (#2407,
// maintainer decisions 2026-11-11): 27 % of the width between 120 and 230 px,
// then a 2 % gap between 8 and 16 px.
const NAME_WIDTH = [120, 0.27, 230] as const;
const NAME_GAP = [8, 0.02, 16] as const;
// Under this track the names stack over their spans: a graph under about
// 450 px. Margin below the 478 px a 961 px window with a classic scrollbar
// leaves, so the browse columns never stand beside a stacked graph.
const MIN_TRACK = 320;
// A gutter that holds a lane's name and its action (Remove) does not narrow,
// and stacks under the track it always had.
const ACTION_NAME_WIDTH = [230, 0, 230] as const;
const ACTION_NAME_GAP = [16, 0, 16] as const;
const ACTION_MIN_TRACK = 360;
// Stacked, the room a two-line lane name keeps until it is measured.
const STACKED_NAME_HEIGHT = 54;
// Stacked, the least room between a measured name and its spans.
const NAME_SPAN_GAP = 4;
// IBM Plex Mono advances 0.6 em; the `column` type is 12 px. Set in mono, a
// name's width follows from its length without measuring the DOM.
const COLUMN_CHAR = 7.2;
// The column pill around the name: 6 px padding and a 1 px border each side,
// then its 12 px glyph and the 4 px gap after it.
const LABEL_PAD = 14 + 12 + 4;
// A bare bar holds the glyph alone from its padding, border and glyph.
const GLYPH_WIDTH = 14 + 12;
const PACK_GAP = 6;
const MIN_SPAN = 6;
// Under a finger, a graph whose shortest span would be under WCAG 2.2's 24 px
// target beside the names stacks, so its track takes the whole width (#2310).
// The track never grows past the graph: a span too narrow for its name is a
// bare bar.
const MIN_TARGET = 24;

/** The room a span's text needs: a column name with its glyph, or a
 * nameless span's years. */
export function labelWidth(text: string): number {
  return text.length * COLUMN_CHAR + LABEL_PAD;
}

/** Tick years at a step that keeps labels about 48 px apart. */
function tickYears(axis: [number, number], pxPerYear: number): number[] {
  const step = [1, 2, 5, 10, 20, 50].find((s) => s * pxPerYear >= 48) ?? 100;
  const years: number[] = [];
  for (let y = Math.ceil(axis[0] / step) * step; y <= axis[1]; y += step) {
    years.push(y);
  }
  return years;
}

export function laneGeometry(input: LaneGeometryInput): LaneGeometry {
  const [first, last] = input.axis;
  const axisYears = Math.max(last + 1 - first, 1);
  // Keyed on the dates alone, never on which spans are pickable, so the
  // layout holds while an add window moves. Spans are drawn at their dates
  // (#2408), so a term is half a year; floored at a month.
  const shortest = Math.min(
    ...input.spans.map((span) =>
      Math.max(
        Math.min(span.to, last + 1) - Math.max(span.from, first),
        1 / 12,
      ),
    ),
  );
  const fluid = ([min, share, max]: readonly [number, number, number]) =>
    Math.min(Math.max(input.width * share, min), max);
  const [nameSpec, gapSpec, minTrack] = input.actions
    ? [ACTION_NAME_WIDTH, ACTION_NAME_GAP, ACTION_MIN_TRACK]
    : [NAME_WIDTH, NAME_GAP, MIN_TRACK];
  const nameGap = fluid(gapSpec);
  const besideTrack = input.width - fluid(nameSpec) - nameGap;
  // Under a finger, a graph whose shortest span would be under 24 px beside
  // the names stacks, as on a phone.
  const stacked =
    besideTrack < minTrack ||
    (!!input.touch && (besideTrack / axisYears) * shortest < MIN_TARGET);
  const nameWidth = stacked ? 0 : fluid(nameSpec);
  const trackX = stacked ? STACKED_INSET : nameWidth + nameGap;
  const pxPerYear = Math.max(input.width - trackX, 1) / axisYears;
  const trackWidth = pxPerYear * axisYears;
  const x = (year: number) => trackX + (year - first) * pxPerYear;

  // Place each span on the track, then pack each lane's spans into rows.
  const placed = new Map<string, PlacedSpan>();
  const rowsOf = new Map<string, number>();
  const rowOf = new Map<string, number>();
  for (const lane of input.lanes) {
    const spans = input.spans
      .filter((s) => s.lane === lane.id)
      .sort((a, b) => a.from - b.from || a.to - b.to);
    const rowEnds: number[] = [];
    for (const span of spans) {
      const left = x(span.from);
      const width = Math.max(x(span.to) - left, MIN_SPAN);
      const segments: PlacedSegment[] = (
        span.segments ?? [{ name: null, from: span.from, to: span.to }]
      ).map((segment) => {
        const segLeft = x(segment.from) - left;
        return {
          name: segment.name,
          label: "",
          cut: false,
          glyph: false,
          x: segLeft,
          width: Math.max(x(segment.to) - left - segLeft, MIN_SPAN),
          beside:
            segment.to - segment.from === 1
              ? (segment.name ?? span.name)
              : undefined,
        };
      });
      // Every part carries its column name: the parts of one name are the
      // pills a gap or a state change splits (maintainer,
      // #2661, 2026-11-25). The pill cuts a name too wide for its part with
      // an ellipsis, and its tooltip gives the whole (maintainer finding,
      // IFAU, 2026-11-17).
      for (const segment of segments) {
        const name = segment.name ?? span.name;
        segment.cut = !!name && labelWidth(name) > segment.width;
        // Where not even three letters fit before the ellipsis, a bare bar: a
        // stub such as "a…" says nothing.
        segment.label =
          segment.cut && segment.width < labelWidth("xxx…") ? "" : name;
        if (segment.label) segment.beside = undefined;
        segment.glyph =
          !!(segment.name ?? span.name) &&
          (segment.label !== "" || segment.width >= GLYPH_WIDTH);
      }
      // A span with no name (a classification version, named in its tooltip)
      // may touch its neighbour: a yearly series stays on one row.
      const packGap = span.name ? PACK_GAP : 0;
      let row = rowEnds.findIndex((rowEnd) => rowEnd + packGap <= left);
      if (row < 0) {
        row = rowEnds.length;
        rowEnds.push(left + width);
      } else {
        rowEnds[row] = left + width;
      }
      rowOf.set(span.id, row);
      placed.set(span.id, { id: span.id, x: left, y: 0, width, segments });
    }
    // A lane with no spans (a group member's heading row) keeps no span row.
    rowsOf.set(lane.id, rowEnds.length);
  }

  // Stack the lanes and give each span its row's height.
  const lanes: PlacedLane[] = [];
  const laneTop = new Map<string, number>();
  const coverageY = input.coverageRow ? AXIS_HEIGHT : null;
  let y = AXIS_HEIGHT + (input.coverageRow ? COVERAGE_HEIGHT : 0);
  // Stacked, the spans start under the lane's name block; beside it, they
  // keep the lane's top and the lane grows to the taller of the two.
  const spanTop = new Map<string, number>();
  for (const lane of input.lanes) {
    const rows = rowsOf.get(lane.id) ?? 0;
    const name = input.nameHeights?.get(lane.id) ?? 0;
    const base = ROW_BASE[lane.row ?? "lane"];
    // Stacked, the spans start right under the measured name.
    const top = stacked
      ? name > 0
        ? name + NAME_SPAN_GAP
        : STACKED_NAME_HEIGHT
      : (base - SPAN_HEIGHT) / 2;
    const height =
      (stacked
        ? top +
          rows * ROW_STEP +
          (lane.row === "table" || lane.row === "file" ? STACKED_TABLE_GAP : 2)
        : Math.max(base + (Math.max(rows, 1) - 1) * ROW_STEP, name)) +
      (input.below?.get(lane.id) ?? 0);
    lanes.push({ id: lane.id, y, height });
    laneTop.set(lane.id, y);
    spanTop.set(lane.id, top);
    y += height;
  }
  for (const span of input.spans) {
    const at = placed.get(span.id);
    if (!at) continue;
    at.y =
      (laneTop.get(span.lane) ?? 0) +
      (spanTop.get(span.lane) ?? 0) +
      (rowOf.get(span.id) ?? 0) * ROW_STEP;
  }

  const boxes = [...placed.values()].flatMap((at) =>
    at.segments.map((segment) => ({
      segment,
      x: at.x + segment.x,
      y: at.y,
    })),
  );
  for (const box of boxes) {
    const name = box.segment.beside;
    if (!name) continue;
    // simplify: O(n^2) neighbour scan; index rows above a few thousand spans.
    const end = Math.min(
      input.width,
      ...boxes
        .filter((other) => other.y === box.y && other.x > box.x)
        .map((other) => other.x - PACK_GAP),
    );
    if (box.x + box.segment.width + PACK_GAP + labelWidth(name) > end)
      box.segment.beside = undefined;
    else box.segment.cut = false;
  }

  const inWindow = (year: number) =>
    input.window !== null &&
    (year === input.window[0] || year === input.window[1]);
  // The window's own bounds are labelled where there is room; a regular tick
  // that would crowd one gives way.
  const bounds = input.window
    ? [input.window[0], input.window[1]].filter(
        (year) => year >= first && year <= last,
      )
    : [];
  // Bounds too close to label apart read as one span, so the two years never
  // run together ("20182020").
  const [lo, hi] = bounds;
  const joined =
    lo !== undefined && hi !== undefined && lo !== hi && x(hi) - x(lo) < 36;
  const boundTicks: LaneGeometry["ticks"] = joined
    ? [
        {
          year: lo,
          x: (x(lo) + x(hi)) / 2,
          inWindow: true,
          label: `${lo}–${hi}`,
        },
      ]
    : [...new Set(bounds)].map((year) => ({
        year,
        x: x(year),
        inWindow: inWindow(year),
      }));
  // Every label marks where its year starts, the first and last year's too,
  // which are always labelled (maintainer 2026-11-05 and 2026-12-22), in the
  // window's colour where the year is a bound. A window label that would touch
  // an end's goes (the window's band still marks it), a joined one that holds
  // an end's year too.
  type Tick = LaneGeometry["ticks"][number];
  const touch = (one: Tick, other: Tick, gap = 4) => {
    // About 7 px per mono character.
    const half = (tick: Tick) => (tick.label ?? String(tick.year)).length * 3.5;
    return Math.abs(one.x - other.x) < half(one) + half(other) + gap;
  };
  const endTicks: Tick[] = [first, last].map((year) => ({
    year,
    x: x(year),
    inWindow: inWindow(year),
  }));
  const shownBounds = boundTicks.filter((bound) =>
    endTicks.every((end) => !touch(end, bound)),
  );
  // A regular year gives way to every labelled bound and end.
  const fixed = [...endTicks, ...shownBounds];
  const ticks = [
    ...tickYears(input.axis, pxPerYear)
      .filter((year) => year !== first && year !== last)
      .map((year) => ({ year, x: x(year), inWindow: false }))
      .filter((tick) => fixed.every((other) => !touch(tick, other, 8))),
    ...fixed,
  ].sort((a, b) => a.x - b.x);

  const curve = (x1: number, y1: number, x2: number, y2: number) => {
    const bend = Math.max(Math.abs(x2 - x1) / 2, 24);
    return `M${x1},${y1} C${x1 + bend},${y1} ${x2 - bend},${y2} ${x2},${y2}`;
  };
  const edges: LaneGeometry["edges"] = input.edges.flatMap((edge) => {
    const from = placed.get(edge.from);
    const to = placed.get(edge.to);
    if (!from || !to) return [];
    const fromEnd = from.x + from.width;
    if (to.x < fromEnd - 1) {
      // The successor starts before its predecessor ends (overlapping
      // deliveries): a forward curve would loop back, so drop straight from
      // the predecessor to the successor, at the year the succession takes
      // effect (#1901), else where the overlap begins.
      const lo = Math.max(from.x, to.x);
      const hi = Math.min(fromEnd, to.x + to.width);
      const at =
        edge.year != null ? x(edge.year) : Math.min(lo + 12, (lo + hi) / 2);
      // Kept on both spans, so the line never hangs in empty track.
      const drop =
        hi - lo > 4 ? Math.min(Math.max(at, lo + 2), hi - 2) : (lo + hi) / 2;
      const down = to.y > from.y;
      const y1 = down ? from.y + SPAN_HEIGHT : from.y;
      const y2 = down ? to.y : to.y + SPAN_HEIGHT;
      return [{ ...edge, d: `M${drop},${y1} L${drop},${y2}` }];
    }
    return [
      {
        ...edge,
        d: curve(
          fromEnd,
          from.y + SPAN_HEIGHT / 2,
          to.x,
          to.y + SPAN_HEIGHT / 2,
        ),
      },
    ];
  });
  return {
    stacked,
    nameWidth,
    trackX,
    trackWidth,
    x,
    height: y,
    axisY: AXIS_HEIGHT,
    coverageY,
    lanes,
    spans: placed,
    ticks,
    edges,
  };
}
