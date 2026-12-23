import type { JSX } from "@solidjs/web";
import { sourceOf } from "@ui-sdk/core";
import { Checkbox } from "@ui-sdk/solid/checkbox";
import { Radio, RadioGroup } from "@ui-sdk/solid/radio";
import { Tooltip, TooltipContent, TooltipTrigger } from "@ui-sdk/solid/tooltip";
import {
  type Accessor,
  createEffect,
  createMemo,
  createSignal,
  createUniqueId,
  For,
  onSettled,
  Show,
  untrack,
} from "solid-js";
import findingStyles from "./Finding.module.css";
import styles from "./LaneGraph.module.css";
import {
  COVERAGE_HEIGHT,
  type LaneGeometry,
  labelWidth,
  laneGeometry,
  type PlacedSpan,
  SPAN_HEIGHT,
} from "./lane_graph";
import {
  breakMarks,
  joinParts,
  type LaneBreak,
  type LaneCoverage,
  type LaneEdgeModel,
  type LaneModel,
  type LaneSpanModel,
} from "./lane_model";
import { coverageMarks } from "./period";
import type { ProjectStudyWindow } from "./project_data";
import { EntityPill } from "./ui/EntityPill";

type Axis = [number, number];

interface Props {
  label: string;
  lanes: LaneModel[];
  spans: LaneSpanModel[];
  edges: LaneEdgeModel[];
  /** Inclusive first and last year. */
  axis: Axis;
  /** The study window, drawn as the band; null draws none. */
  window: Axis | null;
  /** An add window that differs from `window`, drawn as the stronger band. */
  addWindow?: Axis | null;
  coverage?: LaneCoverage;
  /** Laid over the coverage row's track (the period slider), on `axis`. */
  overlay?: JSX.Element;
  /** A floating action above the drawing, aligned to the track. */
  above?: JSX.Element;
  disabled?: boolean;
  onToggle?: (spanId: string) => void;
  /** The lane whose name takes focus once it is first drawn, when nothing else
   * holds focus. */
  focus?: string | null;
  /** The selectable span that takes focus the same way. */
  focusSpan?: string | null;
  /** Under the graph while any span is selectable; null for none. */
  hint?: string | null;
  /** One span is picked at a time: the spans are one radio group, a single tab
   * stop with arrow keys between them. */
  single?: boolean;
  /** The provider's dated series breaks, a marker each on the axis. */
  breaks?: readonly LaneBreak[];
  /** Draws a lane's `action`, by its id. */
  action?: (lane: string) => JSX.Element;
  /** Draws a lane's `below`, by its id. */
  below?: (lane: string) => JSX.Element;
}

const SHADE_PAD = 8;

/** Whether the primary pointer is a finger. */
function createCoarsePointer(): Accessor<boolean> {
  const query = window.matchMedia("(pointer: coarse)");
  const [coarse, setCoarse] = createSignal(query.matches);
  onSettled(() => {
    const onChange = () => setCoarse(query.matches);
    query.addEventListener("change", onChange);
    return () => query.removeEventListener("change", onChange);
  });
  return coarse;
}

/** Measured heights by lane id, and the callback a measured block reports to;
 * zero gives the room back. */
function createHeights() {
  // A block reports zero as it is disposed, inside its owner.
  const [heights, setHeights] = createSignal<ReadonlyMap<string, number>>(
    new Map(),
    { ownedWrite: true },
  );
  const onHeight = (id: string, height: number) =>
    setHeights((current) => {
      if ((current.get(id) ?? 0) === height) return current;
      const next = new Map(current);
      if (height > 0) next.set(id, height);
      else next.delete(id);
      return next;
    });
  return [heights, onHeight] as const;
}

/** Report `element`'s border-box height while `on` says so. */
function createHeightObserver(
  element: () => HTMLElement,
  on: () => boolean,
  report: (height: number) => void,
): void {
  const active = createMemo(on);
  createEffect(active, (measuring) => {
    if (!measuring) return;
    const observer = new ResizeObserver(([entry]) =>
      report(Math.ceil(entry.borderBoxSize[0]?.blockSize ?? 0)),
    );
    observer.observe(element());
    return () => {
      observer.disconnect();
      // Outside tracking: `report` names its lane by the props.
      untrack(() => report(0));
    };
  });
}

/**
 * Lanes over time (DESIGN.md → Time → LaneGraph): one lane per variable, each
 * column a span on one shared axis. The marks are one decorative SVG; the lanes and
 * spans are HTML over it, so every span is a real checkbox in reading order, named
 * with its column, variable and years.
 */
export function LaneGraph(props: Props) {
  let graph!: HTMLDivElement;
  const [width, setWidth] = createSignal(0);
  // The span under the pointer or the focus, whose succession edges stand out.
  const [active, setActive] = createSignal<string | null>(null);
  const [below, onBelowHeight] = createHeights();
  const [nameHeights, onNameHeight] = createHeights();
  const touch = createCoarsePointer();
  onSettled(() => {
    const observer = new ResizeObserver(([entry]) =>
      setWidth(Math.floor(entry.contentRect.width)),
    );
    observer.observe(graph);
    return () => observer.disconnect();
  });

  const spans = createMemo(() => props.spans.map(joinParts));
  const laneById = createMemo(
    () => new Map(props.lanes.map((lane) => [lane.id, lane])),
  );
  const geometry = createMemo(() =>
    width() === 0
      ? null
      : laneGeometry({
          lanes: props.lanes,
          spans: spans(),
          edges: props.edges,
          axis: props.axis,
          window: props.addWindow ?? props.window,
          width: width(),
          coverageRow: props.coverage !== undefined,
          below: below(),
          nameHeights: nameHeights(),
          touch: touch(),
          actions: props.lanes.some((lane) => lane.action),
        }),
  );
  const spansByLane = createMemo(() => {
    const byLane = new Map<string, LaneSpanModel[]>();
    for (const span of spans())
      byLane.set(span.lane, [...(byLane.get(span.lane) ?? []), span]);
    return byLane;
  });
  const pickable = () =>
    !!props.onToggle && props.spans.some((span) => span.selectable);
  const breaks = createMemo(() => breakMarks(props.breaks ?? [], props.axis));
  const at = (g: LaneGeometry, year: number) =>
    g.trackX +
    ((year - props.axis[0]) / (props.axis[1] + 1 - props.axis[0])) *
      g.trackWidth;

  const lanes = (g: Accessor<LaneGeometry>) => (
    <ol
      class={styles.lanes}
      aria-label={props.single ? undefined : props.label}
    >
      <For each={g().lanes} keyed={(lane) => lane.id}>
        {(placed) => (
          <Show when={laneById().get(placed().id)}>
            {(lane) => (
              <li
                class={styles.lane}
                data-row={lane().row}
                style={{
                  top: `${placed().y}px`,
                  height: `${placed().height}px`,
                  width: `${width()}px`,
                  "--lane-guide": `${placed().height}px`,
                }}
              >
                <LaneName
                  lane={lane()}
                  width={g().stacked ? width() : g().nameWidth}
                  // Stacked, every lane's spans start under its measured name;
                  // beside the track only a name that wraps grows the lane.
                  measured={
                    lane().row === "table" ||
                    !!lane().description ||
                    !!lane().wrap ||
                    !!g().stacked
                  }
                  onHeight={(height) => onNameHeight(placed().id, height)}
                  focus={placed().id === props.focus}
                  top={placed().y}
                  action={props.action}
                />
                <ul class={styles.spans}>
                  <For
                    each={spansByLane().get(placed().id) ?? []}
                    keyed={(span) => span.id}
                  >
                    {(span) => (
                      <Show when={g().spans.get(span().id)}>
                        {(place) => (
                          <li
                            class={styles.slot}
                            style={{
                              left: `${place().x}px`,
                              top: `${place().y - placed().y}px`,
                              width: `${place().width}px`,
                              height: `${SPAN_HEIGHT}px`,
                            }}
                          >
                            <Span
                              span={span()}
                              at={place()}
                              disabled={!!props.disabled}
                              onToggle={props.onToggle}
                              onActive={setActive}
                              focus={span().id === props.focusSpan}
                              single={!!props.single}
                            />
                            <Show when={place().beside}>
                              {(name) => (
                                <span class={styles.beside} aria-hidden="true">
                                  {name()}
                                </span>
                              )}
                            </Show>
                          </li>
                        )}
                      </Show>
                    )}
                  </For>
                </ul>
                <Show when={lane().below}>
                  <LaneBelow
                    top={placed().height - (below().get(placed().id) ?? 0)}
                    onHeight={(height) => onBelowHeight(placed().id, height)}
                  >
                    {props.below?.(placed().id)}
                  </LaneBelow>
                </Show>
              </li>
            )}
          </Show>
        )}
      </For>
    </ol>
  );

  return (
    <div class={styles.frame}>
      <Show when={geometry()}>
        {(g) => (
          <Show when={props.above}>
            {(above) => (
              <div
                class={styles.above}
                style={{
                  left: `${g().trackX}px`,
                  width: `${g().trackWidth}px`,
                }}
              >
                {above()}
              </div>
            )}
          </Show>
        )}
      </Show>
      <Show when={geometry()?.stacked && props.coverage?.caption}>
        <p class={styles.stackedCaption} aria-hidden="true">
          {props.coverage?.caption}
        </p>
      </Show>
      <div
        ref={graph}
        class={styles.graph}
        data-stacked={geometry()?.stacked ? "" : undefined}
      >
        <Show when={geometry()}>
          {(g) => (
            <>
              {/* The lanes are placed absolutely: this holds their height. */}
              <div aria-hidden="true" style={{ height: `${g().height}px` }} />
              <Marks
                geometry={g()}
                lanes={props.lanes}
                axis={props.axis}
                window={props.window}
                addWindow={props.addWindow ?? null}
                coverage={props.coverage}
                width={width()}
                active={active()}
                breaks={breaks().map((mark) => mark.at)}
              />
              <For each={breaks()} keyed={(mark) => mark.day}>
                {(mark) => (
                  <BreakMark
                    labels={mark().labels}
                    left={at(g(), mark().at)}
                    top={g().axisY}
                  />
                )}
              </For>
              {/* Two conditions: a read of the overlay with the geometry would build
                  the slider again on every step. */}
              <Show when={g().coverageY !== null}>
                <Show when={props.overlay}>
                  {(overlay) => (
                    <div
                      class={styles.overlay}
                      style={{
                        left: `${g().trackX}px`,
                        top: `${g().coverageY}px`,
                        width: `${g().trackWidth}px`,
                        height: `${COVERAGE_HEIGHT}px`,
                      }}
                    >
                      {overlay()}
                    </div>
                  )}
                </Show>
              </Show>
              <Show when={!g().stacked && g().coverageY !== null}>
                <span
                  class={styles.coverageCaption}
                  style={{
                    top: `${g().coverageY}px`,
                    height: `${COVERAGE_HEIGHT}px`,
                    width: `${g().nameWidth}px`,
                  }}
                  aria-hidden="true"
                >
                  <Show when={props.coverage?.caption} fallback="Years">
                    <span class={styles.named} title={props.coverage?.caption}>
                      {props.coverage?.caption}
                    </span>
                  </Show>
                </span>
              </Show>
              <Show when={props.single} fallback={lanes(g)}>
                <RadioGroup
                  aria-label={props.label}
                  value={spans().find((span) => span.isSelected)?.id ?? null}
                  disabled={props.disabled}
                  onValueChange={(id) => {
                    if (id !== null) props.onToggle?.(id);
                  }}
                >
                  {lanes(g)}
                </RadioGroup>
              </Show>
            </>
          )}
        </Show>
      </div>
      <Show when={props.hint !== null && pickable()}>
        <p class={styles.hint}>
          {props.hint ?? "Click a column to add or remove its variable."}
        </p>
      </Show>
    </div>
  );
}

function Marks(props: {
  geometry: LaneGeometry;
  lanes: LaneModel[];
  axis: Axis;
  window: Axis | null;
  addWindow: Axis | null;
  coverage: LaneCoverage | undefined;
  width: number;
  active: string | null;
  /** The series breaks' places on the axis, in years. */
  breaks: readonly number[];
}) {
  const marker = `${createUniqueId()}-arrow`;
  // A break's line ends at the last lane, not past it.
  const lanesEnd = () =>
    Math.max(
      props.geometry.axisY,
      ...props.geometry.lanes.map((lane) => lane.y + lane.height),
    );
  const x = (year: number) =>
    props.geometry.trackX +
    ((year - props.axis[0]) / (props.axis[1] + 1 - props.axis[0])) *
      props.geometry.trackWidth;
  const run = (r: ProjectStudyWindow) => ({
    x: x(r.from),
    width: x(r.to + 1) - x(r.from),
  });
  /** A window's shade: its part on the axis, 8 px past its bounds, or null when
   * wholly off it. */
  const shade = (w: Axis | null) => {
    if (!w || w[1] < props.axis[0] || w[0] > props.axis[1]) return null;
    const r = run({
      from: Math.max(w[0], props.axis[0]),
      to: Math.min(w[1], props.axis[1]),
    });
    const from = Math.max(r.x - SHADE_PAD, 0);
    return {
      x: from,
      width: Math.min(r.x + r.width + SHADE_PAD, props.width) - from,
    };
  };
  const marks = createMemo(() => {
    const { coverage, geometry } = props;
    return coverage && geometry.coverageY !== null
      ? {
          ...coverageMarks(coverage.covered, coverage.years),
          outside: coverage.outside,
          y: geometry.coverageY,
        }
      : null;
  });
  /** A divider between variables only, never between a variable's tables or
   * files: a heading row's above it, a plain lane's above and, unless its files
   * follow, below. */
  const rules = createMemo(() => {
    const rowOf = (id: string | undefined) =>
      props.lanes.find((lane) => lane.id === id)?.row ?? "lane";
    return props.geometry.lanes.flatMap((lane, index, lanes) => {
      const row = rowOf(lane.id);
      if (row === "table" || row === "file") return [];
      return row === "heading" || rowOf(lanes[index + 1]?.id) === "file"
        ? [lane.y]
        : [lane.y, lane.y + lane.height];
    });
  });
  const band = (w: () => Axis | null, name: string) => (
    <Show when={shade(w())}>
      {(r) => (
        <rect
          class={name}
          x={r().x}
          y={props.geometry.axisY}
          width={r().width}
          height={props.geometry.height - props.geometry.axisY}
        />
      )}
    </Show>
  );
  const rule = (y: () => number) => (
    <line class={styles.rule} x1={0} x2={props.width} y1={y()} y2={y()} />
  );
  return (
    <svg
      class={styles.marks}
      width={props.width}
      height={props.geometry.height}
      aria-hidden="true"
    >
      <defs>
        <marker
          id={marker}
          viewBox="0 0 8 8"
          refX="7"
          refY="4"
          markerWidth="6"
          markerHeight="6"
          orient="auto"
        >
          <path d="M0,0 L8,4 L0,8 z" class={styles.arrowhead} />
        </marker>
      </defs>
      {band(() => props.window, styles.band)}
      {band(() => props.addWindow, styles.addBand)}
      <Show when={marks()}>
        {(m) => (
          <g>
            {/* Where the band leaves coverage, its wash gives way to info-bg on
                this row; the lanes below keep the band whole. */}
            <For each={m().outside} keyed={false}>
              {(r) => (
                <rect
                  class={styles.uncovered}
                  y={m().y}
                  height={COVERAGE_HEIGHT}
                  x={run(r()).x}
                  width={run(r()).width}
                />
              )}
            </For>
            <For each={m().delivered} keyed={false}>
              {(r) => (
                <rect
                  class={styles.coverage}
                  y={m().y + 14}
                  height={12}
                  rx={1}
                  x={run(r()).x}
                  width={Math.max(run(r()).width, 2)}
                />
              )}
            </For>
            <For each={m().ticks} keyed={false}>
              {(year) => (
                <line
                  class={styles.edition}
                  x1={x(year())}
                  x2={x(year())}
                  y1={m().y + 14}
                  y2={m().y + 26}
                />
              )}
            </For>
            {rule(() => m().y + COVERAGE_HEIGHT)}
          </g>
        )}
      </Show>
      <For each={rules()} keyed={false}>
        {(y) => rule(() => y())}
      </For>
      <line
        class={styles.axis}
        x1={0}
        x2={props.width}
        y1={props.geometry.axisY}
        y2={props.geometry.axisY}
      />
      <For each={props.geometry.ticks} keyed={false}>
        {(tick) => (
          <text
            class={tick().inWindow ? styles.tickWindow : styles.tick}
            x={tick().x}
            y={props.geometry.axisY - 10}
            text-anchor="middle"
          >
            {tick().label ?? tick().year}
          </text>
        )}
      </For>
      <For each={props.breaks} keyed={false}>
        {(year) => (
          <line
            class={styles.breakLine}
            x1={x(year())}
            x2={x(year())}
            y1={props.geometry.axisY}
            y2={lanesEnd()}
          />
        )}
      </For>
      <For each={props.geometry.edges} keyed={(edge) => edge.id}>
        {(edge) => (
          <path
            class={[
              styles.edge,
              {
                [styles.edgeActive]:
                  props.active !== null &&
                  (edge().from === props.active || edge().to === props.active),
              },
            ]}
            d={edge().d}
            marker-end={`url(#${marker})`}
          />
        )}
      </For>
    </svg>
  );
}

/** The tooltip's box, shared by the breaks and the spans. */
function Tip(props: { side?: "top" | "bottom"; children: JSX.Element }) {
  return (
    <TooltipContent
      side={props.side ?? "top"}
      sideOffset={6}
      class={(state) => [
        findingStyles.tooltip,
        state.open ? "motion-rise-in" : "motion-rise-out",
      ]}
    >
      {props.children}
    </TooltipContent>
  );
}

/** A series break's marker on the axis: its text on hover and focus, and as its
 * accessible name. A tab stop, so a keyboard reaches the text. */
function BreakMark(props: {
  labels: readonly string[];
  left: number;
  top: number;
}) {
  return (
    <Tooltip delay={0} closeDelay={0}>
      <TooltipTrigger
        aria-label={props.labels.join(" ")}
        class={styles.breakMark}
        style={{ left: `${props.left}px`, top: `${props.top}px` }}
      />
      <Tip>
        <For each={props.labels} keyed={false}>
          {(label) => <span>{label()}</span>}
        </For>
      </Tip>
    </Tooltip>
  );
}

/** The lanes as a plain list, where there are no years to draw: each lane's name,
 * its action and what it holds below. */
export function LaneList(
  props: Pick<Props, "label" | "action" | "below"> & {
    lanes: readonly LaneModel[];
  },
) {
  return (
    <ol class={styles.laneList} aria-label={props.label}>
      <For each={props.lanes} keyed={(lane) => lane.id}>
        {(lane) => (
          <li>
            <LaneName lane={lane()} action={props.action} />
            <Show when={lane().below}>
              <div class={styles.listBelow}>{props.below?.(lane().id)}</div>
            </Show>
          </li>
        )}
      </For>
    </ol>
  );
}

/** A lane's `below` block, reporting its height so the lane grows to hold it. */
function LaneBelow(props: {
  top: number;
  onHeight: (height: number) => void;
  children: JSX.Element;
}) {
  let element!: HTMLDivElement;
  createHeightObserver(
    () => element,
    () => true,
    (height) => props.onHeight(height),
  );
  return (
    <div ref={element} class={styles.below} style={{ top: `${props.top}px` }}>
      {props.children}
    </div>
  );
}

function LaneName(props: {
  lane: LaneModel;
  /** The name column's; as wide as it can be when absent. */
  width?: number;
  measured?: boolean;
  onHeight?: (height: number) => void;
  action?: (lane: string) => JSX.Element;
  focus?: boolean;
  /** The lane's place in the drawing, which moves while the lanes above measure
   * their names. */
  top?: number;
}) {
  let element!: HTMLElement;
  createHeightObserver(
    () => element,
    () => !!props.measured,
    (height) => props.onHeight?.(height),
  );
  const setElement = (node: HTMLElement) => {
    element = node;
  };
  const width = () =>
    props.width === undefined ? undefined : { width: `${props.width}px` };
  // The action is a sibling of the text block, not inside it: the block's
  // `overflow: hidden` (the ellipsis) would clip the action's focus ring.
  return (
    <Show
      when={props.lane.action}
      fallback={
        <LaneText
          ref={setElement}
          lane={props.lane}
          style={width()}
          focus={props.focus}
          top={props.top}
        />
      }
    >
      <div ref={setElement} class={styles.nameRow} style={width()}>
        <LaneText lane={props.lane} />
        <span class={styles.action}>{props.action?.(props.lane.id)}</span>
      </div>
    </Show>
  );
}

function LaneText(props: {
  ref?: (element: HTMLElement) => void;
  lane: LaneModel;
  style?: JSX.CSSProperties;
  focus?: boolean;
  top?: number;
}) {
  const subId = createUniqueId();
  let name: HTMLElement | undefined;
  createFocusOnce(
    () => name,
    () => !!props.focus,
    () => props.top ?? 0,
  );
  return (
    <div
      ref={(node) => props.ref?.(node)}
      class={[
        styles.name,
        {
          [styles.detailed]: !!props.lane.description || !!props.lane.wrap,
          [styles.nested]: !!props.lane.nested,
        },
      ]}
      data-row={props.lane.row}
      style={props.style}
    >
      <Show
        when={props.lane.row === "table" || props.lane.row === "file"}
        fallback={
          <Show
            when={props.lane.href}
            fallback={
              <span
                ref={(node) => {
                  name = node;
                }}
                class={styles.nameText}
                title={props.lane.name}
                // The focus target of a member's address, said in words.
                tabindex={props.focus ? -1 : undefined}
                aria-current={props.focus ? "true" : undefined}
              >
                {props.lane.name}
              </span>
            }
          >
            {(href) => (
              <a
                class={["link", styles.nameText]}
                href={href()}
                // The line under the name tells lanes of one name apart.
                aria-describedby={props.lane.sub ? subId : undefined}
                title={props.lane.name}
              >
                {props.lane.name}
              </a>
            )}
          </Show>
        }
      >
        <span class={styles.tableHead}>
          <Show
            when={props.lane.row === "table"}
            fallback={<span class={styles.fileName}>{props.lane.name}</span>}
          >
            <EntityPill entity="table" name={props.lane.name} />
          </Show>
          <Show when={props.lane.years}>
            {(years) => (
              <span class={styles.laneYears} aria-hidden="true">
                <For each={years().split(", ")} keyed={false}>
                  {(run, i) => (
                    <>
                      {i > 0 ? ", " : ""}
                      <span class={styles.run}>{run()}</span>
                    </>
                  )}
                </For>
              </span>
            )}
          </Show>
        </span>
      </Show>
      <Show when={props.lane.sub}>
        {(sub) => (
          <span
            id={subId}
            class={[styles.sub, { [styles.mono]: !!sub().mono }]}
            title={sub().text}
          >
            {sub().text}
          </span>
        )}
      </Show>
      <Show when={props.lane.note}>
        {(note) => <span class={styles.sub}>{note()}</span>}
      </Show>
      <Show when={props.lane.undelivered?.length}>
        <span class={styles.undelivered}>
          <For each={props.lane.undelivered}>
            {(column) => (
              <EntityPill entity="column" name={column} state="out" />
            )}
          </For>
          <span class={styles.sub}>never delivered</span>
        </span>
      </Show>
      <Show when={props.lane.description}>
        {(text) => <Description text={text()} />}
      </Show>
      <Show when={props.lane.relations?.length}>
        <span class="visually-hidden">
          {`${props.lane.relations?.join(". ")}.`}
        </span>
      </Show>
    </div>
  );
}

// simplify: a longer description is cut to two lines with "More"; measure the
// overflow instead if short texts start to hide behind it.
const LONG = 90;

function Description(props: { text: string }) {
  const [open, setOpen] = createSignal(false);
  const long = () => props.text.length > LONG;
  return (
    <>
      <p
        class={styles.description}
        data-open={open() || !long() ? "" : undefined}
      >
        {props.text}
      </p>
      <Show when={long()}>
        <button
          type="button"
          class={["link", styles.more]}
          aria-expanded={open() ? "true" : "false"}
          onClick={() => setOpen((current) => !current)}
        >
          {open() ? "Less" : "More"}
        </button>
      </Show>
    </>
  );
}

/** Focus a node once, when it is first drawn, and keep it in view while the lanes
 * above grow to their measured names, until focus or the reader moves on. Only when
 * nothing holds focus (a fresh load or a deep link). */
function createFocusOnce(
  node: () => HTMLElement | undefined,
  wanted: () => boolean,
  top: () => number,
  focusing: (on: boolean) => void = () => {},
): void {
  let focused: HTMLElement | null = null;
  const want = createMemo(wanted);
  createEffect(want, (on) => {
    const element = node();
    if (!on || !element) return;
    const holder = document.activeElement;
    if (holder && holder !== document.body) return;
    focused = element;
    focusing(true);
    element.focus({
      preventScroll: true,
      focusVisible: sourceOf() === "keyboard",
    });
    focusing(false);
    const release = () => {
      focused = null;
    };
    const events = ["wheel", "touchmove", "keydown", "pointerdown"] as const;
    for (const event of events)
      window.addEventListener(event, release, { once: true, passive: true });
    return () => {
      for (const event of events) window.removeEventListener(event, release);
    };
  });
  const place = createMemo(top);
  createEffect(place, () => {
    if (!focused || document.activeElement !== focused) return;
    // Only a lane out of view scrolls: centring one already in view pushed the
    // page's head half under the sticky top bar.
    const bar =
      Number.parseFloat(
        getComputedStyle(document.documentElement).getPropertyValue(
          "--top-bar-height",
        ),
      ) || 0;
    const { top: y, bottom } = focused.getBoundingClientRect();
    if (y < bar || bottom > window.innerHeight)
      focused.scrollIntoView({ block: "center" });
  });
}

function Span(props: {
  span: LaneSpanModel;
  at: PlacedSpan;
  disabled: boolean;
  onToggle?: (id: string) => void;
  onActive: (id: string | null) => void;
  focus: boolean;
  single: boolean;
}) {
  let face!: HTMLElement;
  // Set while the page moves focus here itself (a version address): that focus
  // opens no tooltip, which would cover the lane's name.
  let quiet = false;
  createFocusOnce(
    () => face,
    () => props.focus,
    () => props.at.y,
    (on) => {
      quiet = on;
    },
  );
  const [wanted, setWanted] = createSignal(false);
  // The part under the pointer, by index: hovering a part opens only its own
  // name's tooltip; null under focus, which gives every cut name.
  const [hovered, setHovered] = createSignal<number | null>(null);
  // A span with no column name (a classification version) carries its years
  // where they fit; a column span shows its name only.
  const showYears = () =>
    !props.span.name &&
    props.at.segments.length === 1 &&
    labelWidth(props.span.years) <= props.at.width;
  // The tooltip opens only where the span's own text is cut off: a column name
  // the pill cuts, with the years the span never shows.
  const tip = createMemo(() => {
    const { span, at } = props;
    const i = hovered();
    const under = i === null ? undefined : at.segments[i];
    const cut = new Set(
      at.segments.flatMap((segment) =>
        segment.cut ? [segment.name ?? span.name] : [],
      ),
    );
    const cuttable = span.name
      ? cut.size > 0
      : (!!span.label || !!span.years) && !showYears();
    return {
      cuttable,
      shown: span.name && under ? under.cut : cuttable,
      lines: (span.columns ?? [{ name: span.name, years: span.years }]).filter(
        (column) =>
          under
            ? column.name === (under.name ?? span.name)
            : cut.has(column.name),
      ),
    };
  });
  const body = () => (
    <>
      <For each={props.at.segments} keyed={false}>
        {(segment, i) => (
          <span
            class={styles.segment}
            data-staged={
              props.span.staged && (props.span.segments?.[i]?.staged ?? true)
                ? props.span.staged
                : undefined
            }
            style={{
              left: `${segment().x}px`,
              width: `${segment().width}px`,
            }}
            onPointerEnter={() => setHovered(i)}
            onPointerLeave={() => setHovered(null)}
          >
            {/* The column pill stretched over its years: the name only, since
                the axis gives the years. */}
            <EntityPill
              entity="column"
              name={segment().label}
              years={showYears() ? props.span.years : undefined}
              state={props.span.segments?.[i]?.state ?? props.span.state}
              glyph={segment().glyph}
              class={styles.face}
              cutTitle={false}
            />
          </span>
        )}
      </For>
      <Show when={props.span.staged || props.span.blocked}>
        <span class={styles.glyph} aria-hidden="true">
          {props.span.staged === "add"
            ? "+"
            : props.span.staged === "remove"
              ? "−"
              : "✕"}
        </span>
      </Show>
    </>
  );
  /** What every face carries, over the trigger's own attributes. */
  const faceProps = (trigger: Record<string, unknown>) => ({
    ...trigger,
    ref: [
      trigger.ref as (node: HTMLElement) => void,
      (node: HTMLElement) => {
        face = node;
      },
    ],
    "aria-label": props.span.accessibleName,
    "data-state": props.span.state,
    "data-staged": props.span.staged ?? undefined,
    "data-blocked": props.span.blocked ? "" : undefined,
  });
  const activity = {
    onPointerEnter: () => props.onActive(props.span.id),
    onPointerLeave: () => props.onActive(null),
    onFocusIn: () => props.onActive(props.span.id),
    onFocusOut: () => props.onActive(null),
  };
  return (
    <Tooltip
      type="description"
      delay={0}
      closeDelay={0}
      open={wanted() && tip().shown}
      onOpenChange={(open, details) => {
        if (open && quiet) details.cancel();
        else setWanted(open);
      }}
    >
      <TooltipTrigger
        {...activity}
        render={(trigger) => (
          <Show
            when={props.span.selectable && props.onToggle}
            fallback={
              // A tab stop only where it cuts a name, so a keyboard reaches that
              // name's tooltip; a whole name has nothing to add.
              <span
                {...faceProps(trigger)}
                // An <img> cannot hold the drawing.
                // oxlint-disable-next-line jsx-a11y/prefer-tag-over-role
                role="img"
                class={styles.span}
                // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex
                tabindex={tip().cuttable ? 0 : undefined}
              >
                {body()}
              </span>
            }
          >
            <Show
              when={props.single}
              fallback={
                <Checkbox
                  {...faceProps(trigger)}
                  class={[styles.span, styles.pick]}
                  checked={props.span.isSelected ?? false}
                  disabled={props.disabled}
                  onCheckedChange={() => props.onToggle?.(props.span.id)}
                >
                  {body()}
                </Checkbox>
              }
            >
              <Radio
                {...faceProps(trigger)}
                class={[styles.span, styles.pick]}
                value={props.span.id}
              >
                {body()}
              </Radio>
            </Show>
          </Show>
        )}
      />
      <Tip side={props.single ? "bottom" : "top"}>
        <span>
          <Show
            when={props.span.name}
            fallback={props.span.label ?? props.span.years}
          >
            <For each={tip().lines} keyed={false}>
              {(column) => (
                <span class={styles.tipLine}>
                  <code>{column().name}</code>
                  {column().years ? `, ${column().years}` : ""}
                </span>
              )}
            </For>
          </Show>
        </span>
      </Tip>
    </Tooltip>
  );
}
