import { COLUMN_TYPES, type ColumnType, type TypeGlyph } from "../column_type";
import { Pill } from "./Pill";

const number = () => <path d="M4 1 3 11M9 1 8 11M1 4h10M1 8h10" />;
const other = () => <circle cx="6" cy="6" r="4.5" />;

/** Decorative: the word beside the glyph carries the type, or in a timeline's
 * bar its tooltip and accessible name. Drawn on a 12 px box in the pill's
 * ink. */
const GLYPHS: Record<TypeGlyph, typeof number> = {
  number,
  // Lines of text.
  text: () => <path d="M1 2.5h10M1 6h10M1 9.5h6" />,
  date: () => (
    <>
      <rect x="1" y="2" width="10" height="9" rx="1" />
      <path d="M1 5h10M4 1v2M8 1v2" />
    </>
  ),
  // A clock: a point in time on the day as well.
  datetime: () => (
    <>
      <circle cx="6" cy="6" r="4.5" />
      <path d="M6 3.5V6l2 1.5" />
    </>
  ),
  // A tick.
  boolean: () => <path d="M1.5 6.5 4.5 9.5 10.5 2.5" />,
  geometry: () => <path d="M6 1.5 11 10.5H1z" />,
  other,
  // A key: the column picks out one unit.
  identifier: () => (
    <>
      <circle cx="4" cy="6" r="2.5" />
      <path d="M6.5 6h4.5M9.5 6v2" />
    </>
  ),
};

/** A type's glyph on the pill's 14 px box, centred. */
export const typeGlyph = (glyph: TypeGlyph) => () => (
  <g transform="translate(1 1)">{GLYPHS[glyph]()}</g>
);

/**
 * A column's type (DESIGN.md → Components → Pill): its glyph and the word. An
 * identifier takes its own hue, every other type one shared hue (maintainer
 * ruling 2026-11-10, quoted in PR #2391). Never for a node's kind (that is
 * `TypeTag`) or for status.
 */
export function TypePill(props: { type: ColumnType }) {
  return (
    <Pill
      tone={props.type === "identifier" ? "id" : "type"}
      glyph={typeGlyph(COLUMN_TYPES[props.type].glyph)()}
      kind
    >
      {COLUMN_TYPES[props.type].word}
    </Pill>
  );
}
