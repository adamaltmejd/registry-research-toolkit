# Design: the project contract (`reg-core`)

Design rationale and constraints for `project_data.json`: its types, its structural
validator and the validation result every layer shares. The code (`project.rs`,
`structural.rs`, `validation.rs`) is the field-level reference; this file is the why.
The runtime around it, including the semantic layer and the order manifest, is
[../DESIGN.md](../DESIGN.md).

`reg-core` also holds the FQID and period grammars, the text folds and the interval
algebra. It opens no files or sockets, so the server, the MCP tools, the builder (`reg-build`) and the
SPA (through `reg-core-wasm`) share one implementation of each. The FQID grammar
includes `set/<provider>/<register>/<slug>` as a distinct presentation kind, disjoint
from three-part table and variable refs. A set ref is valid for catalog discovery and
`show`; it is not a valid project binding or source table. `class/` and `set/` lead with
literal kind namespaces; malformed forms cannot resolve as another kind.

## Scope

- **Delivery facts** live in `project_data.json`, so `mock_rules.json` holds only mock
  choices:
  - **`Source.unit`** (`person` or `firm`) and **`Source.unit_key`** (stored column name
    of the unit key; requires `unit`, refused as `unit_key_without_unit`).
  - **`Source.delivery`**: optional closed object (`delivery_empty` when `{}`) with
    subfolder **`path`** (relative `/`-separated segments passing `safe_file_name`,
    refused as `delivery_path_invalid`), **`file`** (stem pattern, `{year}` required for
    dated sources and forbidden for timeless `"_default"`, `delivery_file_pattern`,
    `file_name_invalid`), **`files`** (4-digit year map to flat file stems, forbidden on
    timeless sources), **`layout`** (delimited text layout moved from `mock_rules.json`:
    `extension`, `separator`, `header`, `encoding`, `line_end`, `quote`, `missing`,
    `decimal`, `date`; `,` decimal with `,` separator refused as
    `layout_decimal_separator`), and **`period`** (`{column, end_column?, encoding}`,
    `end_column` distinct from `column` case-insensitively,
    `delivery_period_same_column`).
  - **`Binding.stored`**: on a catalog binding, optional `{name?, type?, date_encoding?,
    special_values?}` (`stored_empty` when `{}`). `date_encoding` is
    `manifest::Encoding`; `special_values` is a list of `{code, label?}`, each code once,
    in the catalog's form (`invalid_special_value`), and `[]` says there are none
    ([../DESIGN.md](../DESIGN.md), "Date encodings"). On a manual binding, optional
    `{type}` (`manual.column` already gives the stored name, so `name` is
    `unexpected_field`). `type` is a closed `StoredType`
    (`int32`, `int64`, `float32`, `float64`, `decimal`, `text`, `boolean`, `date`,
    `datetime`).
  - **`Binding.statistics`**: optional `"code" | "number" | "date"` override for
    `describe_data.R` on catalog and manual bindings; refused beside `type = "identifier"`
    (`identifier_statistics`).
  - On a steward catalog (`reg-catalog` `materialize.rs`), the order file already names
    catalog sources' files, format and stored columns, so `delivery.{path,file,files,layout}`,
    `binding.stored`, and `delivery.period` on any row-filtered source are refused as
    `delivery_in_manifest`. `delivery.period` is permitted when no materialized file of
    the source has a `row_filter` (whole-delivery orders, replacing #2670 item 2's
    manifest v10); manual sources keep their `delivery` and `stored`.
- **The `project_data.json` shape.** `ProjectData`, `Source`, `Binding`, `Panel`, the
  study `window` and the period types. A `Source` carries a `table` (a table's public
  id, `provider/register` or `provider/register/table`) and a required `period`; each
  binding names a three-segment binding FQID in `variable`. The optional top-level
  `window: {"from": <year>, "to": <year>}` is the study period the semantic layer
  measures a source period against; absent means the full history.
- **`catalog`** is a required top-level string (schema 7.0.0 on): the catalog the
  project is drafted on and ordered from, `global` or a steward id (#2566). The
  structural layer checks the shape only: absent is `missing_required_field`, a
  non-string or `null` is `invalid_field_type`, and a string outside the slug grammar
  (`is_slug`; `global` is one) is `invalid_slug`. This crate keeps no list of stewards:
  whether the id is the serving catalog's is `catalog_mismatch`, in `reg-catalog`
  ([../DESIGN.md](../DESIGN.md), "Project semantic validation"). It names the catalog
  by id only: the URL is the user's deployment config, and `regkit_version` already
  records the release.
- **`extract_format`** is a required top-level string (required from schema 8.0.0):
  `dta`, `parquet` or `csv`, the format each delivered file is written in. It has no
  default, so no reader has to agree on one. The structural layer refuses an absent
  field (`missing_required_field`), a non-string, including explicit `null`
  (`invalid_field_type`), and a string outside the three (`invalid_enum_value`).
- **`linkage`** is an optional top-level closed object (schema 6.1.0 on),
  `{"database": <string>}`: the steward database the order draws from. The structural
  layer checks the shape only; whether the steward needs one and whether the id is one
  of its databases are holdings findings (`database_required`, `database_unknown`,
  `not_in_database`; [../DESIGN.md](../DESIGN.md), "Linkage spaces").
- **`Binding.follow_successor`** is an optional boolean in schema 5.1.0. Absent or
  false orders only the named variable. True permits the catalog order layer to extend
  along `continues` successors after that variable ends; the precise chain and refusal
  rules live in [../DESIGN.md](../DESIGN.md). The structural layer refuses non-boolean
  values, including explicit `null`; catalog resolution ensures the binding names a
  variable. Other object types remain closed and refuse this field.
- **`Binding.type`** is an optional override of the catalog type for the whole binding
  (schema 6.0.0, maintainer G10–G12 in #2071), in the catalog's published type names:
  `integer`, `decimal`, `text`, `date`, `datetime`, `boolean`, `geometry`, `uuid`,
  `binary`, `identifier`. Absent means the catalog type. A binding is not split by year:
  years whose delivery differs go in their own source by period, or the catalog is
  fixed. The structural layer refuses a non-string or explicit `null`
  (`invalid_field_type`) and any other name (`invalid_enum_value`), so a 5.x name
  (`categorical`, `numeric`, `id`, `opaque`) is refused. The 5.x `id_subtype`,
  `numeric_subtype`, `date_format` and `datetime_format` are gone (`unexpected_field`):
  an extract's storage comes from the steward's SQL types, never from the project. The
  override informs the order check (`binding_type_differs`,
  [../DESIGN.md](../DESIGN.md), "The logical order") and shapes the mock
  ([../reg-mock/DESIGN.md](../reg-mock/DESIGN.md), "Types"); it changes no entry and no
  order file.
- **`Binding.filter`** is an optional closed object `{codes?, prefixes?}` on a catalog
  binding: the codes of that variable the project wants rows for. Each entry is a
  non-blank printable-ASCII string of at most `CODE_ENTRY_MAX` (64) characters
  (`invalid_field_type`), none repeated in its list; the lists hold at least one entry
  between them, and at most one binding of a source has a filter. What the order check,
  the runner and the mock do with it is [../DESIGN.md](../DESIGN.md), "Row filters by
  code".
- **Manual items** (schema 6.2.0 on) are data the catalog does not document, entered
  by hand. A binding has `variable` (catalog) or `manual` (a closed
  `{column, type, codes?}`), and a source has `table` (catalog) or `manual` (a closed
  `{provider, register}` of free-text names, not ids). `Source` and `Binding` are
  untagged enums of closed structs, so each kind is a type and the schemas carry a
  `oneOf`. Rules, each preventing a document the order or the mock would misread:
  - the kind is decided by key presence, `null` included (`source_kind`,
    `binding_kind`): a `null` read as absent would pass the validator and then match
    neither variant, which panics `from_value` and aborts the WASM module;
  - a manual source holds manual bindings only (`binding_kind` on a `variable`): it has
    no table to resolve against;
  - a catalog source keeps at least one catalog binding (`catalog_source_unbound`):
    without one its period goes unchecked, it gets no file on a steward and its manual
    columns have no mock file to join;
  - `follow_successor`, `classification`, `type` and `filter` on a manual binding are
    `unexpected_field`: each names a catalog fact. The manual column's type lives in
    `manual.type`, because the binding `type` means "override the catalog";
  - `codes` on an `identifier` column is `identifier_codes`: the project is posted to
    the hosted server and copied into the order file, and codes listed there would be
    real ids;
  - a repeated code (`duplicate_code`) and two manual columns of one name in a source,
    case ignored as in a delivery (`duplicate_manual_column`), would give the mock two
    definitions of one thing.
  Blank names, blank codes and empty or malformed `codes` are `invalid_field_type`.
  Whether a manual column's name meets a catalog column in the same file, or whether
  the catalog does document it, needs the catalog and is not checked here: reg-mock
  refuses the first, and on a steward `materialize_order` checks both against the
  holdings (crates/DESIGN.md, "Manual columns").
  A manual binding keeps its position, so binding indices still point at the same
  bindings.
- **A source has no `edition` or `qualifier`.** Selecting an edition or a qualifier is
  deferred until curation; the primary segments serve every order (final over
  preliminary), and the closed source object refuses a document that carries either.
- **`Source.releases`** (schema 6.3.0 on) is an optional, non-empty list of release
  names on a catalog source: the releases that serve days two of the table's releases
  share ([../DESIGN.md](../DESIGN.md), "Concurrent releases"). Structurally each name is
  a non-blank string (`invalid_field_type`) and distinct from the earlier ones under
  case folding (`duplicate_release`, which names the first): a repeat would deliver one
  release twice. A manual source has no catalog releases (`unexpected_field`). Whether a
  name is one of the table's releases is the order check's.
- **A panel is a named grouping of sources** with a comment: its members are source
  names. The keys a panel needs come from the catalog (a table's curated row keys, or a
  steward's declared keys), not from the document.
- **`Source.period`** is an int year, a period token, a `{"from", "to"}` range, or a
  finite list of those segments. A list is an interrupted series
  (`[{"from": 2005, "to": 2010}, {"from": 2015, "to": 2020}]`): one source stays one
  register extraction, so panel keys and bindings are not duplicated across
  pseudo-sources. A list is non-empty, its members are segments (not nested lists), each
  member is non-inverted, and the members are sorted and non-overlapping. Adjacency is
  allowed: rejecting it would need calendar adjacency math for no safety gain. Sorted
  and disjoint keeps per-segment resolution deterministic. Bare `"_default"` is a
  separate year-independent selection (a timeless table's period), never a list or range
  member.
- **One period per source.** Every column of a source is ordered for the source period,
  and the order clips each column to the years it is delivered inside it. There is no
  per-column period (maintainer, 2026-10-23, #1838; it reverses #1462's
  `Binding.period`): a column first delivered in 2019 under a 2014–2020 source is
  ordered for 2019–2020 by that clip, and a researcher who wants fewer years narrows the
  source. Add a per-column period back only if researchers ask for one.
- **The structural validator**: every rule checkable from the document alone.
- **The validation result** (`{ok, issues}`), shared by the structural layer, the
  semantic layer. Composition concatenates `issues`.

## Logical selection and delivery facts

`project_data.json` keeps research selection logical: a `Source` groups bindings by the
catalog's table and a requested period; `Source.name` is an internal handle for panels,
never a filename in the order file (a manual source's mock files take its name when no
`delivery.file`/`delivery.files` overrides it;
[../reg-mock/DESIGN.md](../reg-mock/DESIGN.md)). The catalog's tables are logical (the
same table over many years and deliveries), so a `table` names the grain the researcher
thinks in, and the order check joins it to what is delivered
([../DESIGN.md](../DESIGN.md), "The logical order"). Alongside that logical selection,
schema 10.0.0 (#2597) gave delivered facts one home in `project_data.json` — optional
`source.unit`, `source.unit_key`, `source.delivery` (`path`, `file`, `files`, `layout`,
`period`), `binding.stored` (`name`, `type`, and since 10.1.0 `date_encoding` and
`special_values`) and `binding.statistics` — so mock generation
and delivery description read them from one document rather than duplicating them in mock
rules. On a steward's catalog, where the materialized order file already names every
catalog source's files, format and stored columns, `CatalogSource::steward_delivery_conflicts`
enumerates the conflicting fields once for both `reg-catalog` and `reg-mock`
(`delivery_in_manifest`), while permitting `delivery.period` to supplement an unfiltered
manifest (a whole-delivery order with no `row_filter`). The selection stays independent of
holdings, but the document names its catalog (`catalog`). 5.0.0 dropped the 4.x `steward`
field when the order stopped at the catalog and had no holdings stage to read it; 7.0.0
restores the binding because holdings are back (a steward server's `validate` and `order`
run the holdings stage) and because each catalog validates a document against its own
content, so a document of global ids validates `ok` everywhere and nothing else says which
catalog checks it.

Every source carries an explicit period. Dated selections use finite periods. Bare
`"_default"` selects a timeless table's data; whether the table is timeless is the
catalog rule `period_default_on_dated_table`, not a structural one; it is not a
whole-history request. Each source persists its own concrete period. Editing the study
window does not change that period; a source disjoint from the window blocks the order.
An empty project is a valid draft that cannot be ordered.

## Closed project root

`ProjectData` is a closed object (decided 2026-07-14). An unknown top-level key is
`unexpected_field`, as on `Source`, `Binding` and `Panel`. There is no
steward-namespaced block and no placeholder `extensions` field. If a real consumer needs
extension data, add one explicit `extensions` container with a defined owner and
validation boundary then.

Out of scope on purpose:

- **Semantic rules.** FQID resolution against a catalog, classification existence,
  steward membership and drift need an artifact and live in `reg-catalog`'s validate
  operation. The dependency runs one way: this crate knows no catalog.
- **`project_data.codes.json`.** Deferred to the MONA rebuild. It is about recoding
  catalog columns; a manual column's `manual.codes` states the codes it holds, the same
  kind of fact as its type, and is distinct from it.
- **Cohort predicates (`where`).** Filtering to a population belongs to the MONA-side
  runner, not the order spec; the one row filter the document carries is a binding's
  `filter`, by code. An audit-filter use case needs its own contract; v1 reserves no
  escape hatch.

## The supported version

The structural layer requires `schema_version` and `regkit_version` to be present
strings and does not compare them. The version decision is separate and runs first:
`version_issue` accepts exactly `SCHEMA_VERSION` and reports anything else, an old
major, a newer minor or a different patch, as one `unsupported_schema_version` issue
(path `/schema_version`). It is reported instead of the layers below it, because they
would read the document as the current contract, the claim just rejected. Nothing is
migrated or reinterpreted. An absent or non-string `schema_version` is a malformed
document, not a version claim, and gets the structural layer's `missing_required_field`
or `invalid_field_type`. `regkit_version` is the toolkit release as plain `X.Y.Z` (the
release tag is `vX.Y.Z`), and `/api/context` reports the same field. It is a record, not
a check: nothing compares it with the loaded catalog, and the order manifest echoes it.

`project::check` runs the two in that order and is the single entry point: the server's
validate and order operations call it.

## Two layers: types and validator

The crate splits a shape layer from a rule layer:

- **Types** (`project.rs`) are pure shape. They keep each value's raw spelling (an int
  year stays an int, `"2018"` stays a string) and serialize every optional field, absent
  as `null`; that encoding is what the project hash covers. `follow_successor` retains
  absence separately from explicit false, although both disable following. Structural
  rules are not re-encoded as deserialization failures: that would turn the
  issue-accumulating contract into a fail-fast one, and every consumer needs the full
  list.
- **The structural validator** (`structural.rs`) reads the raw JSON tree, not the types.
  A wrong enum value must surface as an accumulated `invalid_enum_value`, not a
  deserialization error, and the validator must report on documents the types cannot
  hold.

`ProjectData::from_value` is the only way to build a project from JSON: it runs the
validator first and deserializes only an accepted document, so a deserialization error
after acceptance is validator/type drift, not user error. Enum values come from the same
list that defines their serde encoding, so the two cannot disagree.

The optional `openapi` feature derives the types' input-shape schemas (`ProjectData` and
`Project*`) and `IssueLevel`. `reg-catalog` enables it and publishes them in
`openapi.json`, with its own `Validation` and `Issue` for the result; the plugin's
project JSON Schema is generated from that contract. The enum schemas come from the same
wire list. A doc comment on one of these types is its schema description.

`ok` is true when no issue is an error. Warnings and infos do not block, so `ok` is not
a clean bill of health.

## Shared validator corpus

The structural rules are pinned as data: each case is a directory with an `input.json`
and its `expected_ValidationResult.json`, readable without code. The corpus is
`crates/reg-core/tests/project/corpus/`, which also pins the Rust validator's message
quoting. There are one or more cases per rule, positive and negative, each a whole
payload with its complete expected issue set; the directory name states the behavior.
Semantic cases live with the semantic layer.

## Structural rules and issue codes

Issue codes are stable: tests pin them and new codes are additive.

  | Code                                   | Rule                                                                                                                                                                                                                                                                                                                |
  | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `invalid_root`                         | The root is not an object.                                                                                                                                                                                                                                                                                          |
  | `missing_required_field`               | A required field (top level, source, binding, panel, member) is absent.                                                                                                                                                                                                                                             |
  | `invalid_field_type`                   | A field has the wrong JSON type (`members` not an array, `period` null). An int is a JSON integer that fits `i64`.                                                                                                                                                                                                  |
  | `invalid_enum_value`                   | A binding `type`, `extract_format` or `stored.date_encoding` is outside its allowed set.                                                                                                                                                                                                                            |
  | `unexpected_field`                     | An unknown key on a closed object, whatever its value (`steward`, `register_variant`, `value_set`, `representation`, the 5.x subtype and format fields and a panel's keys are unknown keys in 6.0.0).                                                                                                               |
  | `invalid_fqid`                         | A binding `variable` is not `<provider>/<register>/<slug>`, a `classification` is not `class/<family>/<version>`, or a `table` is not `<provider>/<register>[/<table>]`. Segments are exactly `[A-Za-z0-9_-]+`, so the retired `@version` pin is a stray `@`.                                                       |
  | `filter_empty`                         | A binding's `filter` has no entry in either list.                                                                                                                                                                                                                                                                   |
  | `filter_duplicate`                     | A `filter` entry repeats an earlier one in its list.                                                                                                                                                                                                                                                                |
  | `filter_multiple`                      | A second binding of one source has a `filter`.                                                                                                                                                                                                                                                                      |
  | `fqid_table_mismatch`                  | A binding's provider and register differ from its source's `table`. The table lives once, on the source.                                                                                                                                                                                                            |
  | `invalid_period`                       | A `Source.period` is not an int year in 1900–2099, a period token, bare `"_default"`, a range with valid finite endpoints, or a valid list (empty, a non-segment member, an inverted member, unsorted or overlapping members; member paths `/period/<i>`). A calendar-impossible day (`2019-02-29`) is invalid too. |
  | `invalid_window`                       | The study window's `to` is before its `from`.                                                                                                                                                                                                                                                                       |
  | `empty_bindings`                       | A source has no bindings.                                                                                                                                                                                                                                                                                           |
  | `duplicate_source_name`                | Two sources share a `name`.                                                                                                                                                                                                                                                                                         |
  | `display_name_collision`               | Two bindings of one source share an explicit `display_name`.                                                                                                                                                                                                                                                        |
  | `duplicate_panel_id`                   | Two panels share a `panel_id`.                                                                                                                                                                                                                                                                                      |
  | `empty_members`                        | A panel has no members.                                                                                                                                                                                                                                                                                             |
  | `source_referenced_by_multiple_panels` | One source appears in two panels.                                                                                                                                                                                                                                                                                   |
  | `panel_member_unknown_source`          | A panel member's `source` names no source.                                                                                                                                                                                                                                                                          |
  | `unit_key_without_unit`                | A source states `unit_key` without `unit`.                                                                                                                                                                                                                                                                          |
  | `delivery_empty`                       | A source's `delivery` object has no fields.                                                                                                                                                                                                                                                                         |
  | `delivery_path_invalid`                | A source's `delivery.path` is not a safe relative subfolder path.                                                                                                                                                                                                                                                   |
  | `delivery_file_pattern`                | `delivery.file` has an unsupported placeholder, lacks `{year}` on a dated source, or uses `{year}`/`delivery.files` on a timeless source.                                                                                                                                                                           |
  | `file_name_invalid`                    | A stem in `delivery.file` or `delivery.files` fails `safe_file_name`.                                                                                                                                                                                                                                               |
  | `layout_decimal_separator`             | `delivery.layout` combines a `,` decimal mark with a `,` separator.                                                                                                                                                                                                                                                 |
  | `delivery_period_same_column`          | `delivery.period.end_column` names the same column as `column` (case ignored).                                                                                                                                                                                                                                      |
  | `stored_empty`                         | A catalog binding's `stored` object has none of `name`, `type`, `date_encoding` and `special_values`.                                                                                                                                                                                                               |
  | `invalid_special_value`                | A `stored.special_values` code is neither digits nor the form `YYYYMM00`, `YYYY0000` or `YYYY00`.                                                                                                                                                                                                                   |
  | `identifier_statistics`                | A binding sets `statistics` beside `type = "identifier"`.                                                                                                                                                                                                                                                           |

**Codes other layers emit.** The order check adds the catalog rules
([../DESIGN.md](../DESIGN.md), "The logical order"); the version decision adds
`unsupported_schema_version`. All belong to the same stable registry.

## One grammar

The structural layer parses periods with the period grammar in this crate, the same code
the reader resolves them with, and compares list members by the bounds that grammar
gives (`HT2018` lies inside `2018`). The Python era kept a bound-for-bound copy in
`reg_schema` and a parity test to hold the two together; with one implementation a
document that passes the structural gate cannot later fail period resolution over a
grammar disagreement. FQIDs get only a shape check here (segment count and characters);
whether a slug is well formed and names something is resolution's job.
