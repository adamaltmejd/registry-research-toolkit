import type { ReactNode } from "react";
import { ENTITY_GLYPHS } from "./entity_glyphs";
import { Pill, type PillTone } from "./Pill";
import type { ColumnState } from "./types";

/** Each entity's hue and glyph: a variable and a variable group share both. */
const ENTITIES = {
  register: { tone: "reg", glyph: ENTITY_GLYPHS.register },
  table: { tone: "table", glyph: ENTITY_GLYPHS.table },
  variable: { tone: "var", glyph: ENTITY_GLYPHS.column },
  group: { tone: "var", glyph: ENTITY_GLYPHS.column },
  column: { tone: "column", glyph: ENTITY_GLYPHS.column },
  database: { tone: "database", glyph: ENTITY_GLYPHS.database },
} as const satisfies Record<string, { tone: PillTone; glyph: unknown }>;

export type Entity = keyof typeof ENTITIES;

/**
 * A catalog entity by name (DESIGN.md → Components → Pill): a table pill in
 * a lane, a register's table filter, a project card and a value set; a column
 * pill wherever a column name is shown; a register's or variable's in a
 * search row; a register's table and variable counts on its provider's
 * page; a table's database on its register's table rows. The same size everywhere; only the hue and glyph differ.
 */
export function EntityPill({
  entity,
  name,
  href,
  years,
  state,
  className,
  cutTitle,
  glyph: withGlyph = true,
}: {
  entity: Entity;
  /** Empty for a lane span too narrow to hold it; a count's number with its
   * word (a provider's register row). */
  name: ReactNode;
  href?: string;
  /** Already formatted ("2015–2019", "2020–"). */
  years?: string;
  /** A column's: in the project, or outside the years to add. */
  state?: ColumnState;
  /** Stretches the pill into a lane span (LaneGraph); never restyles it. */
  className?: string;
  /** False where the caller's own tooltip gives a cut name (a lane span). */
  cutTitle?: boolean;
  /** False for a lane span's bar too narrow for the glyph, or a nameless
   * span (a classification version). */
  glyph?: boolean;
}) {
  const { tone, glyph } = ENTITIES[entity];
  return (
    <Pill
      tone={tone}
      glyph={withGlyph ? glyph : undefined}
      href={href}
      years={years}
      state={state}
      className={className}
      cutTitle={cutTitle}
    >
      {name}
    </Pill>
  );
}
