/** A column's catalog type, as the page says it and as a timeline's bar draws
 * it. */

import type { CatalogSegment } from "./api";
import { segmentYears } from "./catalog_period";
import type { ProjectColumnType } from "./project_data";

/** The names a project binding's optional `type` override uses too, the one
 * type list of the site (#2071). */
export type ColumnType = ProjectColumnType;

/** Types that share a glyph are drawn alike: a bar splits only between them. */
export type TypeGlyph =
  | "number"
  | "text"
  | "date"
  | "datetime"
  | "boolean"
  | "geometry"
  | "other"
  | "identifier";

export const COLUMN_TYPES: Record<
  ColumnType,
  { word: string; glyph: TypeGlyph }
> = {
  integer: { word: "Whole number", glyph: "number" },
  decimal: { word: "Decimal number", glyph: "number" },
  text: { word: "Text", glyph: "text" },
  date: { word: "Date", glyph: "date" },
  datetime: { word: "Date and time", glyph: "datetime" },
  boolean: { word: "Yes or no", glyph: "boolean" },
  geometry: { word: "Geometry", glyph: "geometry" },
  uuid: { word: "UUID", glyph: "other" },
  binary: { word: "Binary", glyph: "other" },
  identifier: { word: "Identifier", glyph: "identifier" },
};

const isColumnType = (type: string | undefined): type is ColumnType =>
  type !== undefined && Object.hasOwn(COLUMN_TYPES, type);

/** A segment's type as the catalog states it, or null where it states none. An
 * identifier column is Identifier whatever it is stored as (maintainer
 * 2026-11-04). */
export function segmentType(segment: CatalogSegment): ColumnType | null {
  if (segment.identifier === true) return "identifier";
  return isColumnType(segment.type) ? segment.type : null;
}

/** The one type every segment has; null where they differ, a segment with no
 * stated type differing from the rest, and where there are none. */
export function onlyType(
  segments: readonly CatalogSegment[],
): ColumnType | null {
  const types = new Set(segments.map(segmentType));
  return types.size === 1 ? [...types][0] : null;
}

/** The glyph every one of `types` shares; none where they differ or none is
 * stated. */
export function sharedGlyph(
  types: readonly ColumnType[],
): TypeGlyph | undefined {
  const glyphs = new Set(types.map((type) => COLUMN_TYPES[type].glyph));
  return glyphs.size === 1 ? [...glyphs][0] : undefined;
}

/** One type of a span's columns, and the years it holds there. */
export interface SpanType {
  type: ColumnType;
  years: string;
}

/** The types of a span's segments, first delivered first. */
export function spanTypes(
  segments: readonly CatalogSegment[],
  typeOf: (segment: CatalogSegment) => ColumnType | null,
): SpanType[] {
  const inOrder = [...segments].sort((a, b) =>
    (a.period.start ?? "").localeCompare(b.period.start ?? ""),
  );
  return [...Map.groupBy(inOrder, typeOf)].flatMap(([type, rows]) =>
    type ? [{ type, years: segmentYears(rows) ?? "" }] : [],
  );
}

/** A type in words, with its years where it does not hold all of `all`:
 * "Text", "Text 1990–1996", "Whole number from 1997". */
export function typeWords({ type, years }: SpanType, all: string): string {
  const { word } = COLUMN_TYPES[type];
  if (years === all) return word;
  return `${word} ${years.replace(/From|Through/g, (w) => w.toLowerCase())}`;
}
