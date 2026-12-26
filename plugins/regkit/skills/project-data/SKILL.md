---
name: project-data
description: Write and maintain a register project's project_data.json with the catalog
  MCP tools. It is the data order, and the record of what a project holds. Use to draft
  or change an order, to describe delivered data (through describe_data.R and the export
  gate), or to answer questions about a project file.
---

# Register projects

A `project_data.json` lists the register columns a study uses: each source is one
table over a period, and each binding is one variable delivered from it. A project that
waits for data sends it as its order; a project whose data is delivered writes the same
file from what it holds ("Delivered data" below). The agent drafts and checks the file.
The document's schema is [project_data.schema.json](project_data.schema.json), generated
from the server's API contract.

The catalog server's `search`, `show`, `segments` and `coverage` tools are described in
the `catalog-search` skill. `reg-mock`, used below, is a local tool at the latest release
(`project-setup` skill, `references/local-tools.md`).

## Drafting a project

1. **Order from the catalog the data comes from, and record it.**
   - Read `meta.project_schema_version` from one of its responses. This skill writes
     project schema `11.0.0`. If the server advertises another version, stop and draft
     nothing: tell the user the catalog (a steward's, usually) has to move to the current
     toolkit release first. Otherwise set `schema_version` to it.
   - In a steward's project that is the project's `steward-catalog` server, for the
     steward's holdings (`catalog-search` skill, `references/data-stewards.md`);
     otherwise the plugin's `catalog`. Data found only in the global catalog cannot go in
     a steward's order.
   - Set `catalog` (required) to that catalog's id: `meta.steward.owner`, or `global`
     when `meta` has no `steward`. Every other catalog's server refuses the project
     (`catalog_mismatch`).
   - Set `regkit_version` (required) to the serving catalog's `meta.catalog_version` as
     it is, plain `X.Y.Z`. If it is not a release version (for example `dev`), ask which
     release to use. Never infer it from the local executable or from memory.
2. **Find each variable with `search` and `show`, then its table with `segments` over the
   study period.**
   - To list the variables on one table, page `schema` (`ref` = the table, `period`,
     `limit`, `cursor`).
   - A source is a `table` and a `period`. `table` is the table's public id,
     `<provider>/<register>/<table>`, or `<provider>/<register>` for a register with only
     its implicit table. A binding names a variable by FQID; its type is the catalog's
     (`segments`).
   - Set a binding's `type` only when the delivered column is known to differ from the
     catalog, in the catalog's type names (`integer`, `decimal`, `text`, `date`,
     `datetime`, `boolean`, `geometry`, `uuid`, `binary`, `identifier`). It also settles a
     type that changes within a year (`validate` says `form_change`). It covers the whole
     binding: if only some years differ, split them into their own source by period.
     Report a `binding_type_differs` warning to the user, as the catalog may need fixing.
   - A panel lists source names. A source cannot select an edition or a qualifier; final
     data is served over preliminary where both exist.
   - A few tables were delivered in releases whose years overlap (`show` lists them under
     `shared_release_days`). A source that meets such a year blocks with
     `release_ambiguous` until `releases` names which (`["2003 - 2004"]`); each is then
     delivered on its own. Ask the user which release they want, or pick a period outside
     the shared years.
3. **Write periods in the document's grammar, not that of the read tools.**
   - `{"from": 2015, "to": 2019}` is a range, `[2015, 2019]` two separate years, `2019`
     one year. A range string such as `"2015..2019"` is refused (`invalid_period`).
   - `"_default"` is the period of a timeless table, delivered once and not per year
     (`show` says `timeless`), and of no dated one. That includes registers that are in
     effect a snapshot (RTB, Flergenreg): each year is a separate delivery of the whole
     table, so pick the year whose state the study needs, usually the latest `coverage`
     lists, and ask the user when it matters.
4. **Keep one project to one database.** "Database" means a catalog database, not a data
   holder: the global catalog is one, so SCB, Pliktverket and Riksarkivet sources sit in
   one project without `linkage`.
   - A steward whose data sits in several databases, each with its own person key, needs
     `"linkage": {"database": "<id>"}`: `validate` names them in `database_required`, and
     `segments` gives each held row its `space`, the database the column is in.
   - A variable that database lacks is `not_in_database`. Never merge two databases into
     one project: make one project per database. The researcher joins the extracts later,
     outside this toolkit.
5. **Enter by hand only what `resolve`, `search` and `show` do not find.** A catalog
   binding is checked against the catalog, a manual one is not. A steward's table that
   `show` marks `not_orderable` is documented: tell the user to ask the steward, never
   enter it by hand.
   - A column the delivery has that a documented table lacks is a binding
     `{"manual": {"column": "<delivery name>", "type": "<type>"}}` in that table's source;
     the source keeps at least one catalog binding.
   - A file or years the catalog has no table for is a source with
     `"manual": {"provider": "<name>", "register": "<name>"}` in place of `table`, holding
     manual bindings only.
   - Optional `codes` lists the column's codes (`[{"code": "HT", "label": "Hösttermin"}]`,
     `"sentinel": true` for a missing-value code), taken from documentation, never from
     values read on MONA, and never on an `identifier` column.
   - On a steward, a manual column in a catalog source is extracted by its name from the
     steward's files, unchecked: `validate` reports a `manual_item` warning, and the
     extract runner prints it for the data manager, who checks the approval covers it.
     Tell the user so. Where the steward declined to offer the column
     (`manual_column_unmapped`), tell the user the approval must cover it. State a column
     the steward stores as a person or unit number as `identifier`
     (`manual_type_differs`).
   - A manual source has no table in the steward's files: the data manager adds it by
     hand.
6. **Set `extract_format` (required), the format of each delivered file**: `parquet`,
   unless the user asks for `dta` (Stata) or `csv`. The `project-setup` pipeline reads
   Parquet.
   - **Set `unit` on every source**, `"person"` or `"firm"`: what its rows are about.
     Ordering does not need it, but `reg-mock compile` refuses a source without it
     (`unit_missing`).
   - **Set `unit_key` too**: the column holding that unit's id, spelled as delivered. It
     marks the id that mock files join on. It is usually a row key (`PersonNr` on SCB's
     registers, `LopNr` on a steward's catalog), which `order` lists in `row_keys` once
     the file validates (step 8). A source with no row key (`row_key_undeclared`, or a
     manual source) names the id column it binds.
7. **Save the file as `project_data.json` in the project folder.**
8. **Validate the saved file; fix every `error` and repeat until `ok` is true.** Run
   `reg-mock order --catalog <catalog-mcp-url> --project project_data.json --operation
   validate`, which sends the file itself (`catalog-search` skill, "A project file on
   disk"), rather than passing the document to `order`. When `reg-mock` cannot make the
   call (not installed, no network, no credential), pass the document to the `order` tool.
   Report the warnings to the user.
   Then run it once with `--operation order` (the tool's `operation: "order"`) and report
   its `sensitive_variables` note, with the columns it names in `columns` (their variables
   are in `related_fqids`).
   - A code list that changes version over the years (municipality codes, say) gives no
     warning: each order entry names its years' version in `classification`, and a
     `form_change` info says when the codes change.
   - `classification_version_ambiguous` means the variable carries several versions on
     the same days; each entry still names its own.
   - A binding's `classification` (`class/<family>/<version>`, listed by `show class`)
     keeps that version only and clips the other years (`period_clipped`), so do not pin
     one to silence a warning.
9. **On a steward's catalog, show the user the order file**: `order` with `operation:
   "materialize_order"` (from the file, as in step 8) returns the MONA order file the
   steward's extract runner reads, one file per table and delivery with its columns and
   row filter.
   - It submits nothing; the steward makes the order it runs. It needs a non-blank `name`
     and at least one catalog source.
   - The tool's answer is not itself a file the runner reads: the order file is its
     `data`, without `meta`. When the user wants the file (to hand to the steward, or as
     the steward's coordinator), make it with `reg-mock fetch ... --mode materialize
     --order-file order_file.json` (`mock-data` skill, step 1), or with "Generate order"
     on the steward's site (its project page, where the steward has an extract runner).
     Never hand over `.regkit/mock/answers/manifest.json`: it is the wrapped answer, and
     the runner refuses it.

**Order only the rows needed.** When the study needs a known subset of a coded variable
(prescriptions by ATC group, diagnoses by chapter), give one binding of the source a
`filter` with exact `codes` and/or `prefixes`; only rows with such a value are delivered:
`{"variable": "sos/lmed/atc", "filter": {"prefixes": ["N06A", "R03"]}}`. It is the main
way to keep an extract small.

- One filtered binding per source, codes or prefixes only (no ranges, no exclusions),
  printable ASCII, at most 64 characters each. Find the codes with `values`.
- A prefix on an integer variable is refused, as is a filter on a variable that is not
  coded or is an identifier.
- `values` lists ICD-10 codes with a dot (`I21.9`), and a delivery may write them
  without (`I219`), where a filter on the dotted form selects no rows. Where
  `segments` states `code_spelling: "undotted"`, write them without the dot (`I219`): a
  dotted entry is refused (`filter_code_spelling`). Elsewhere write both spellings
  (`"codes": ["I21.9", "I219"]`) wherever `filter_spelling_unstated` appears. A prefix
  that stops before the dot (`I21`) selects both.
- In analysis code, remove the dot from a diagnosis column before comparing
  (`gsub(".", "", x, fixed = TRUE)`) and compare with codes written without it, instead
  of trusting one spelling.
- Where the data holder delivers several codes in one string (PAR's `DIAGNOS`), an entry
  matches any of them once the steward's holdings mark the column packed.
- `filter_codes_unchecked`: the catalog has no code list, so check the codes against the
  variable's documentation.
- Tables sharing a file keep each other's codes (`code_filter_union`), and a shared file
  with an unfiltered table is not filtered (`code_filter_dropped`): tell the user. Mock
  data draws only the filtered codes.

**Row keys need no binding.** Every ordered table also delivers the ids that identify a
row (the person key in a person table): `order` lists them per source and period in
`row_keys`, under the register's own spelling (`PersonNr` or `personnr` on SCB's
registers, `LopNr` on a steward's catalog). Other identifiers (a parent's personnummer, a
name, an address) are never row keys: bind them if the study needs them. A table with no
stated row key gets a `row_key_undeclared` info; bind the column that identifies its
rows. The Flergenreg reused-personnummer flags are ordinary variables:
`scb/flergenreg/ateranvant-personnr` and the per-parent `aterpnrfar`, `aterpnrmor` and
adoptive variants, code `1` for a reused personnummer and `0` for not. Bind them when
needed. `SenPNr` is only in `sos/lova`.

A minimal document on the global catalog (set `schema_version`, `regkit_version` and
`catalog` as in step 1). `sources` is a list, each source holds its own `bindings`, and
`period` is a range in one source and a year list in the other:

```json
{
  "schema_version": "11.0.0",
  "regkit_version": "X.Y.Z",
  "catalog": "global",
  "name": "example",
  "extract_format": "parquet",
  "sources": [
    {
      "name": "deaths",
      "table": "scb/rtb/doda-kvartal",
      "period": {"from": 2015, "to": 2019},
      "unit": "person",
      "unit_key": "PersonNr",
      "bindings": [
        {"variable": "scb/rtb/alderslut"},
        {"variable": "scb/rtb/civilstand"}
      ]
    },
    {
      "name": "enlistment",
      "table": "riksarkivet/inskrivning",
      "period": [1990, 1995],
      "unit": "person",
      "unit_key": "PENR",
      "bindings": [
        {"variable": "riksarkivet/inskrivning/ar-for-inskrivning"},
        {"variable": "riksarkivet/inskrivning/forsvarsgren"}
      ]
    }
  ]
}
```

## Recording delivery facts

Once a delivery's files, column spellings, storage types or text layout are known, record
them in `project_data.json`, not in `mock_rules.json`: `delivery`, a binding's `stored`
and `statistics`, and a new `unit_key` where the delivery spells the id otherwise.

**Read [delivered-data.md](references/delivered-data.md) before writing any of them.** A
wrong `delivery.layout.header` can publish a person's record, and a wrong `quote` can
count one person twice.

## Delivered data

Run `describe_data.R` on **each delivery**: when the first arrives, and again whenever a
new or updated one does. Prompt the user to run it whenever they mention a new delivery
or ask to reconcile `project_data.json` with what was delivered.
[delivered-data.md](references/delivered-data.md) has the steps: generate it with
`reg-mock describe`, run it on the data server through the project's export gate, read
the approved package and propose the edits.

Never ask the user to read or paste row-level values, codes or distributions from the
server: everything comes through the gated package, the catalog, or documentation.

## Questions about my project

1. Read the user's `project_data.json`. Each server reads one `schema_version` exactly;
   if `validate` returns `unsupported_schema_version`, say so and stop; for an older
   project, offer to move it by [UPGRADING.md](../../UPGRADING.md). Its `catalog`
   names the server to ask: `global` the plugin's `catalog`, a steward's id the project's
   `steward-catalog` server. `catalog_mismatch` means the call went to the other one:
   switch servers. Moving a project to another catalog is the user's decision, made by
   editing `catalog`; never change it to make a check pass.
2. Order the file: `reg-mock order ... --operation order`, with the fallback of step 8 of
   "Drafting a project". It returns the logical order as flat lists, each element tagged
   with its `source`: `entries` (the table, the period and the spelling delivered, per
   variable), `school_year_tables` (the tables among them whose years run from 1 July),
   `row_keys` (a table's row-key columns), `manual` (columns entered by hand), `clips`
   (periods that cannot be delivered) and `findings`. Ambiguous
   windows block it: the call fails with `order_blocked` and lists every issue, and
   `validate` lists the same issues. A window only a preliminary release covers does not
   block; it is warned (`preliminary_data`), so tell the user. There are no physical files yet; give the user the logical order and the
   project file. Answer what will be delivered from the order, not from the document.
3. For what a variable means or how it changed, use `show`, `segments` and `values` over
   the project's period.
