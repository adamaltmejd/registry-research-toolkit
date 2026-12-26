import type { JSX } from "@solidjs/web";
import { ENTITY_GLYPHS } from "./entity_glyphs";
import { Pill } from "./Pill";
import type { ColumnState } from "./types";

/** Each entity's hue and glyph: a variable shares the column's glyph. */
const ENTITIES = {
  register: { tone: "reg", glyph: ENTITY_GLYPHS.register },
  table: { tone: "table", glyph: ENTITY_GLYPHS.table },
  variable: { tone: "var", glyph: ENTITY_GLYPHS.column },
  column: { tone: "column", glyph: ENTITY_GLYPHS.column },
  database: { tone: "database", glyph: ENTITY_GLYPHS.database },
} as const;

export type Entity = keyof typeof ENTITIES;

/** A catalog entity by name (DESIGN.md → Components → Pill). */
export function EntityPill(props: {
  entity: Entity;
  /** Empty for a lane span too narrow to hold it. */
  name: JSX.Element;
  /** Already formatted ("2015–2019", "2020–"). */
  years?: string;
  href?: string;
  state?: ColumnState;
  class?: string;
  cutTitle?: boolean;
  /** False for a lane span too narrow for the glyph. */
  glyph?: boolean;
  /** In place of the entity's glyph: a column's type, in a timeline's bar. */
  icon?: () => JSX.Element;
}) {
  return (
    <Pill
      tone={ENTITIES[props.entity].tone}
      glyph={
        props.glyph === false
          ? undefined
          : (props.icon ?? ENTITIES[props.entity].glyph)()
      }
      years={props.years}
      href={props.href}
      state={props.state}
      class={props.class}
      cutTitle={props.cutTitle}
    >
      {props.name}
    </Pill>
  );
}
