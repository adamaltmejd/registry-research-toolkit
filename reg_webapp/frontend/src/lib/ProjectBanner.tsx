import { Popover, PopoverContent, PopoverTrigger } from "@ui-sdk/solid/popover";
import {
  Slider,
  SliderControl,
  SliderIndicator,
  SliderThumb,
  SliderTrack,
  SliderValue,
} from "@ui-sdk/solid/slider";
import { createSignal, For, Show } from "solid-js";
import type { Context } from "./api";
import { stewardDatabases } from "./databases";
import styles from "./ProjectBanner.module.css";
import { clampYearWindow } from "./period";
import {
  type ProjectCheck,
  projectVerdict,
  VERDICT_WORDS,
  type Verdict,
} from "./project_check";
import type { ProjectStudyWindow } from "./project_data";
import { projectStore } from "./project_store";
import { createProject, createRoute } from "./reactive";
import { router } from "./router";
import { strings } from "./strings";
import { Button, buttonClass } from "./ui/Button";
import { FileButton } from "./ui/FileButton";
import band from "./ui/WindowBand.module.css";
import { openProjectFile, createProject as startProject } from "./window";
import { type WindowBounds, windowBounds } from "./window_bounds";

type ShownVerdict = Exclude<Verdict, "ready">;

// A ready project shows no verdict in the box (#2417); /project still says it.
const GLYPHS: Record<ShownVerdict, string> = {
  checking: "",
  empty: "",
  warnings: "▲",
  problems: "✕",
  blocked: "✕",
  database: "",
  unchecked: "",
};

/** Verdicts that /project explains (with findings, or with Retry for a check
 * that did not run): the banner links to them. */
const EXPLAINED: ReadonlySet<Verdict> = new Set([
  "warnings",
  "problems",
  "blocked",
  "database",
  "unchecked",
]);

/** The top bar's project controls (DESIGN.md → components.project-banner).
 * With no project, "Create a project" and "Open a project…"; with one, a
 * single line: its name (to /project), the unsaved mark, its size, the
 * check's verdict, and its study years, whose slider opens in a popover. */
export function ProjectBanner(props: {
  context: Context | null;
  validation: ProjectCheck;
}) {
  const project = createProject();
  return (
    <Show
      when={project().raw !== null}
      fallback={<NoProject context={props.context} />}
    >
      <OpenProject context={props.context} validation={props.validation} />
    </Show>
  );
}

function NoProject(props: { context: Context | null }) {
  const route = createRoute();
  // /project offers its own "Create a project" and "Open project_data.json…":
  // the controls stay, hidden, so the top bar keeps its height there.
  const hidden = () => route().name === "project";
  // Without the context the catalog's year bounds are unknown, so neither
  // control acts (#1037).
  const inert = () => !props.context || hidden();
  return (
    <div
      class={styles.empty}
      data-hidden={hidden() ? "" : undefined}
      aria-hidden={hidden() ? "true" : undefined}
    >
      <Button
        inert={inert()}
        onPress={() => {
          if (!props.context) return;
          startProject(props.context);
          router.navigate("/project");
        }}
      >
        Create a project
      </Button>
      <FileButton
        inert={inert()}
        onFile={(file) =>
          // /project shows the opened project, or why the file did not open.
          void openProjectFile(file, props.context).then(() =>
            router.navigate("/project"),
          )
        }
      >
        Open a project…
      </FileButton>
    </div>
  );
}

function OpenProject(props: {
  context: Context | null;
  validation: ProjectCheck;
}) {
  const project = createProject();
  const draft = () => project().draft;
  const verdict = () =>
    projectVerdict(
      project(),
      props.validation,
      stewardDatabases(props.context) !== null,
    );
  /** The verdict where it has words. */
  const shown = (): ShownVerdict | null => {
    const at = verdict();
    return at === "ready" ? null : at;
  };
  const Words = (own: { verdict: ShownVerdict }) => (
    <>
      <span aria-hidden="true">
        {GLYPHS[own.verdict] && `${GLYPHS[own.verdict]} `}
      </span>
      {VERDICT_WORDS[own.verdict]}
    </>
  );
  const Count = (own: { count: number; word: string }) => (
    <>
      <span class={styles.counts}>{own.count}</span>
      {` ${own.word}${own.count === 1 ? "" : "s"}`}
    </>
  );
  return (
    <section class={styles.banner} aria-label="Project">
      <a class={styles.name} href="/project">
        <span class={styles.nameText}>
          {draft()
            ? draft()?.name.trim() || "Unnamed project"
            : "Review project_data.json"}
        </span>
      </a>
      <Show when={project().dirty}>
        <span class={styles.unsaved}>unsaved</span>
      </Show>
      <Show when={draft()}>
        {(current) => (
          <span class={styles.meta}>
            <Count count={current().sources.length} word="table" />
            {", "}
            <Count
              count={current().sources.reduce(
                (total, source) => total + source.bindings.length,
                0,
              )}
              word="column"
            />
          </span>
        )}
      </Show>
      <span class={styles.status} data-status={verdict()}>
        <For each={Object.keys(GLYPHS) as ShownVerdict[]}>
          {(value) => (
            <span class={styles.sizer} aria-hidden="true">
              {`${GLYPHS[value]} ${VERDICT_WORDS[value]}`}
            </span>
          )}
        </For>
        <Show when={shown()}>
          {(at) => (
            <Show
              when={EXPLAINED.has(at())}
              fallback={
                <span class={styles.verdict}>
                  <Words verdict={at()} />
                </span>
              }
            >
              <a
                class={["link", styles.verdict]}
                href="/project#project-checks"
                onClick={() => {
                  requestAnimationFrame(() =>
                    document.getElementById("project-checks")?.focus(),
                  );
                }}
              >
                <Words verdict={at()} />
              </a>
            </Show>
          )}
        </Show>
      </span>
      <Show when={props.context}>
        {(context) => (
          <Show when={draft()}>
            {(current) => (
              <Popover modal="trap-focus">
                <PopoverTrigger class={buttonClass("ghost")}>
                  <span
                    class={styles.years}
                    data-set={current().window ? "" : undefined}
                  >
                    <span class={styles.yearsWords}>Study years</span>{" "}
                    <span
                      class={current().window ? styles.readout : styles.unset}
                    >
                      {yearsText(current().window ?? null)}
                    </span>
                  </span>
                </PopoverTrigger>
                <PopoverContent
                  initialFocus="content"
                  aria-label="Study years"
                  side="bottom"
                  align="end"
                  sideOffset={8}
                  class={(state) => [
                    styles.popover,
                    state.open ? "motion-rise-in" : "motion-rise-out",
                  ]}
                >
                  <StudyWindow
                    active={current().window ?? null}
                    bounds={windowBounds(context())}
                    foreign={current().catalog !== context().catalog}
                  />
                </PopoverContent>
              </Popover>
            )}
          </Show>
        )}
      </Show>
    </section>
  );
}

const yearsText = (window: ProjectStudyWindow | null) =>
  window ? `${window.from}–${window.to}` : "Not set";

function StudyWindow(props: {
  active: ProjectStudyWindow | null;
  bounds: WindowBounds;
  /** The project is for another catalog: its years are shown as stored and
   * cannot be changed here, since this catalog's span would clamp them. */
  foreign: boolean;
}) {
  let track!: HTMLDivElement;
  const [dragging, setDragging] = createSignal<ProjectStudyWindow | null>(null);
  const set = () => dragging() ?? props.active;
  const value = (): ProjectStudyWindow =>
    set() ?? { from: props.bounds.min, to: props.bounds.max };
  // Another catalog's years may fall outside this one's span: widen the scale
  // so the thumbs sit on them rather than on this span's ends.
  const min = () =>
    props.foreign ? Math.min(props.bounds.min, value().from) : props.bounds.min;
  const max = () =>
    props.foreign ? Math.max(props.bounds.max, value().to) : props.bounds.max;
  const clearable = () => props.active !== null && !props.foreign;
  return (
    <Slider
      class={styles.window}
      aria-label="Study years"
      value={[value().from, value().to]}
      min={min()}
      // A disabled one-year catalog still needs a non-zero drawing scale.
      max={Math.max(max(), min() + 1)}
      disabled={props.foreign || props.bounds.min === props.bounds.max}
      format={{ useGrouping: false }}
      onValueChange={([from, to]) => setDragging({ from, to })}
      onValueCommit={([from, to]) => {
        const { min, max } = props.bounds;
        setDragging(null);
        projectStore.updateField(
          "window",
          clampYearWindow({ from, to }, min, max),
        );
      }}
    >
      <div class={styles.windowHead}>
        <span class="micro-label" aria-hidden="true">
          Study years
        </span>
        <SliderValue class={set() ? styles.readout : styles.unset}>
          {yearsText(set())}
        </SliderValue>
        {/* Hidden, not removed, while there is nothing to clear: the banner
            keeps the button's height and does not grow when it appears. */}
        <span class={styles.clear} data-hidden={clearable() ? undefined : ""}>
          <Button
            variant="ghost"
            inert={!clearable()}
            onPress={() => {
              setDragging(null);
              projectStore.updateField("window", undefined);
              track.querySelector("input")?.focus();
            }}
          >
            Clear
          </Button>
        </span>
      </div>
      <SliderControl>
        <SliderTrack ref={track} class={styles.track}>
          <Show when={set()}>
            <SliderIndicator class={[band.band, styles.fill]} />
          </Show>
          <SliderThumb
            index={0}
            aria-label={`${strings().fromYear} Study years`}
            class={[band.thumb, styles.thumb]}
          />
          <SliderThumb
            index={1}
            aria-label={`${strings().toYear} Study years`}
            class={[band.thumb, styles.thumb]}
          />
        </SliderTrack>
      </SliderControl>
    </Slider>
  );
}
