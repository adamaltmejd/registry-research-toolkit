import {
  Slider,
  SliderControl,
  SliderThumb,
  SliderTrack,
} from "@ui-sdk/solid/slider";
import styles from "./PeriodThumbs.module.css";
import type { ProjectStudyWindow } from "./project_data";
import { strings } from "./strings";

type Years = ProjectStudyWindow;

/**
 * The window band's thumbs (DESIGN.md → Time): a two-thumb slider laid over a
 * coverage row, on the drawing's axis.
 */
export function PeriodThumbs(props: {
  /** The drawing's axis, inclusive years: the track the thumbs move on. */
  axis: [number, number];
  selection: Years;
  /** The one legal span for a moved thumb: the subject's availability. */
  bounds: Years;
  /** Names the slider group, and each thumb after its own name. */
  label: string;
  disabled?: boolean;
  /** Each move, live. */
  onMove: (at: Years) => void;
  /** The thumbs came to rest. */
  onRest: (at: Years) => void;
}) {
  /** Only the thumb that moved is clamped into the bounds, and never past the
   * other end, so a selection seeded outside them does not drag its other end. */
  function moved([from, to]: number[]): Years {
    const { selection, bounds } = props;
    const clamp = (y: number) => Math.min(bounds.to, Math.max(bounds.from, y));
    return {
      from: from === selection.from ? from : Math.min(clamp(from), to),
      to: to === selection.to ? to : Math.max(clamp(to), from),
    };
  }
  const years = () => props.axis[1] - props.axis[0];
  const share = (n: number) => (years() > 0 ? n / years() : 0);
  // Inset by half a year cell each side, each thumb sits on its year's centre.
  const inset = () => `${(0.5 / (years() + 1)) * 100}%`;
  return (
    <Slider
      class={styles.slider}
      aria-label={props.label}
      min={props.axis[0]}
      max={props.axis[1]}
      value={[props.selection.from, props.selection.to]}
      largeStep={Math.max(1, Math.round(years() / 10))}
      format={{ useGrouping: false }}
      disabled={props.disabled}
      style={{
        left: inset(),
        right: inset(),
        "--thumb-span": share(props.selection.to - props.selection.from),
        "--thumb-before": share(props.selection.from - props.axis[0] + 0.5),
        "--thumb-after": share(props.axis[1] - props.selection.to + 0.5),
      }}
      onValueChange={(next) => props.onMove(moved(next))}
      onValueCommit={(next) => props.onRest(moved(next))}
    >
      <SliderControl class={styles.track}>
        <SliderTrack class={styles.track}>
          <SliderThumb
            index={0}
            aria-label={`${strings().fromYear} ${props.label}`}
            class={[styles.thumb, styles.from]}
          />
          <SliderThumb
            index={1}
            aria-label={`${strings().toYear} ${props.label}`}
            class={[styles.thumb, styles.to]}
          />
        </SliderTrack>
      </SliderControl>
    </Slider>
  );
}
