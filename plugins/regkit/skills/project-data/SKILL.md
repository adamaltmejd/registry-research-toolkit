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
file from what it holds ("Delivered data" below). The agent drafts and checks the file. The document's schema is
[project_data.schema.json](project_data.schema.json), generated from the server's API
contract.

The catalog server's `search`, `show`, `segments` and `coverage` tools are described in
the `catalog-search` skill. `reg-mock`, used below, is a local tool at the latest release
(`project-setup` skill, `references/local-tools.md`).

## Drafting a project

1. Read `meta.project_schema_version` from a response of the catalog you order from.
   This skill writes project schema `10.0.0`. If the server
   advertises another version, stop and draft nothing: tell the user the catalog (a
   steward's, usually) has to move to the current toolkit release first. Otherwise set
   the document's `schema_version` to it. Order from the catalog the data comes from: in a steward's
   project, the project's `steward-catalog` server, for the steward's holdings
   (`catalog-search` skill, `references/data-stewards.md`); otherwise the
   plugin's `catalog`. Data found only in the global catalog cannot go in a steward's
   order. Set `catalog` (required) to that catalog's id: `meta.steward.owner` from one of
   its responses, or `global` when `meta` has no `steward`. `validate`, `order` and
   `materialize_order` refuse the project on any other catalog's server
   (`catalog_mismatch`). Set `regkit_version` (required) to the serving
   catalog's release, plain `X.Y.Z`: `meta.catalog_version` from a catalog tool
   response, as it is. If it is not a release version (for example, `dev`), ask which
   catalog release to use. Never infer it from the local executable or from memory.
2. Find each variable with `search` and `show`, then `segments` for the table that
   delivers it over the study period. To list the variables on one table, page
   `schema` (`ref` = the table, `period`, `limit`, `cursor`); `show` on a large register
   returns every table and variable at once. A source is a `table` and a `period`.
   `table` is the table's public id, `<provider>/<register>/<table>`, or
   `<provider>/<register>` for a register with only its implicit table. A binding names a variable by FQID; its
   type is the catalog's (`segments`). Set the optional `type` only when the delivered
   column is known to differ from the catalog, in the catalog's type names (`integer`,
   `decimal`, `text`, `date`, `datetime`, `boolean`, `geometry`, `uuid`, `binary`,
   `identifier`). It also settles a type that changes within a year (an academic-year
   register; `validate` says `form_change`, and `reg-mock compile` refuses with
   `column_types_disagree` without it). It covers the whole binding: if only some years differ, split them
   into their own source by period. A `binding_type_differs` warning from `validate`
   then names both types; report it to the user, as the catalog may need fixing. A panel
   lists source names. A source cannot select an edition or a qualifier; final data is
   served over preliminary where both exist. A few tables were delivered in releases
   whose years overlap (`show` on the table lists them under `shared_release_days`). A
   source whose period meets such a year blocks with `release_ambiguous` until it names
   the releases to use in `releases` (`["2003 - 2004"]`); each named release is
   delivered on its own, and its entries say which release they come from. Ask the user
   which release they want, or pick a period outside the shared years.
3. Write periods in the document's own grammar, which is not the `period` argument of
   the read tools: `{"from": 2015, "to": 2019}` is a range, `[2015, 2019]` is two
   separate years, `2019` is one year. A range string such as `"2015..2019"` is refused
   with `invalid_period`. `"_default"` is the period of a timeless table, one that is
   delivered once and not per year (`show` on the table says `timeless`). On a dated
   table it is the error `period_default_on_dated_table`, also for registers that are in
   effect a snapshot (RTB, Flergenreg): each year there is a separate delivery of the
   whole table, so pick the year whose state the study needs, usually the latest year
   `coverage` lists, and ask the user when it matters.
4. "Database" means a catalog database, not a data holder: the global catalog is one
   database, and a steward's catalog may hold several. Sources from several global
   providers (SCB, Pliktverket, Riksarkivet) sit in one project without `linkage`. A
   steward whose data sits in several databases, each with its own person key, needs
   `"linkage": {"database": "<id>"}`: `validate` names the databases in a
   `database_required` error, and `segments` gives each held row its `space`, the id of
   the database the column is in. One project draws from one of a steward's databases. A
   variable that database lacks is a `not_in_database` error naming the databases that
   have it. Never merge two databases into one project: make a separate project for each
   database. The researcher joins the extracts later, outside this toolkit. A steward
   with one database needs no `linkage`.
5. Data the catalog does not document can be entered by hand, but only after `resolve`,
   `search` and `show` find no variable or table for it (a steward's table that `show`
   marks `not_orderable` is documented: tell the user to ask the steward, never enter it
   by hand): a catalog binding is checked against the catalog, a manual one is not. A column the delivery has that a documented
   table lacks is a binding `{"manual": {"column": "<delivery name>", "type": "<type>"}}`
   in that table's source; the source keeps at least one catalog binding. A file or
   years the catalog has no table for is a source with
   `"manual": {"provider": "<name>", "register": "<name>"}` in place of `table`, holding
   manual bindings only. Optional `codes` lists the column's codes
   (`[{"code": "HT", "label": "Hösttermin"}]`, `"sentinel": true` for a missing-value
   code), taken from documentation, never from values read on MONA, and never on an
   `identifier` column. On a steward, a manual column in a catalog source is extracted
   by its name from the steward's files, unchecked: `validate` reports it with a
   `manual_item` warning, and the extract runner prints it for the data manager, who
   checks the approval covers it. Tell the user so. `validate` blocks such a column when
   a file of the source's years lacks it (`manual_column_missing`: narrow the period to
   the years that have it, or order those years in a second source on the same table)
   or holds it twice in different case (`manual_column_ambiguous`: ask the steward), or
   when it is a catalog variable (`manual_column_orderable`: do what its message says). It
   warns when the steward declined to offer the column (`manual_column_unmapped`, with
   the steward's reason: tell the user the approval must cover it) and when the steward
   stores it in another type than stated, or as a person or unit number not stated as
   `identifier` (`manual_type_differs`: state the stored type, `identifier` for the
   latter).
   A manual source has no table in the steward's files: the data manager adds it by
   hand (its `manual_item` is an info).
6. Set `extract_format` (required), the format each delivered file is written in:
   `parquet`, `dta` (Stata) or `csv`. Write `"extract_format": "parquet"` unless the
   user asks for another format; the `project-setup` pipeline reads Parquet.
7. Call `order` with `operation: "validate"` and the document as `project`. Fix every
   issue whose `level` is `error` and validate again until `ok` is true; report the
   warnings to the user. A variable whose code list (municipality codes, say) changes
   version over the years gives no warning: each order entry names the version of its
   years in `classification`, and a `form_change` info says when the codes change. A
   `classification_version_ambiguous` warning means the variable carries more than one
   version on the same days, in the period the warning names (several releases of one
   table ordered for a year they share); each entry still names its own version. The
   binding's
   `classification`, a version id `class/<family>/<version>` (`show class` lists the
   families and versions), keeps one version only: it delivers the years where the
   variable carries that version and clips the rest (`period_clipped`), so do not pin to
   silence a warning. A version the variable has no codes from over the period is a
   `classification_incompatible` error.
8. Save the file as `project_data.json` in the project folder.
9. On a steward's catalog, `order` with `operation: "materialize_order"` returns the MONA
   order file the steward's extract runner reads: one file per table and delivery, its
   columns and row filter. Show it to the user to confirm what the extract will hold. It
   submits nothing; the steward makes the order it runs. It needs a non-blank `name`
   (`project_unnamed`) and at least one catalog source (`order_manual_only`). The tool's
   answer is not itself a file the runner reads: the order file is its `data`, without
   `meta`. When the user wants the order file (to hand to the steward, or as the steward's
   coordinator), make it with `reg-mock fetch ... --mode materialize --order-file
   order_file.json` (`mock-data` skill, step 1), or with "Generate order" on the
   steward's site (its project page, where the steward has an extract runner). Never hand over `.regkit/mock/answers/manifest.json`:
   it is the wrapped answer, and the runner refuses it.

A large table the study needs only part of (prescriptions by ATC group, diagnoses by
chapter) can be ordered by code: give one binding of the source a `filter` with exact
`codes` and/or `prefixes`, and only rows whose value is one of them are delivered:
`{"variable": "sos/lmed/atc", "filter": {"prefixes": ["N06A", "R03"]}}`. Use it whenever
the study needs a known subset of a coded variable: it is the main way to keep an
extract small. One filtered binding per source, codes or prefixes only (no ranges, no
exclusions), printable ASCII, at most 64 characters each. On a column the data holder
delivers as several codes in one string (PAR's `DIAGNOS`), an entry matches any of the
codes once the steward's holdings mark the column packed. Find the codes with `values`; `validate` refuses a code or
prefix the variable does not have (`filter_code_unknown`, `filter_prefix_unknown`), a
prefix on an integer variable, and a filter on a variable that is not coded or is an
identifier. `filter_codes_unchecked` means the variable has no code list in the catalog:
check the codes against its documentation. Tables sharing a file keep each other's
codes (`code_filter_union`), and a shared file with an unfiltered table is not filtered
(`code_filter_dropped`): tell the user. Mock data draws only the filtered codes.

Every ordered table also delivers its row-key columns, the ids that identify a row
(the person key in a person table), without a binding: `order` lists them per source
and period in `row_keys`, under the register's own spelling (`PersonNr` or `personnr`
on SCB's registers, `LopNr` on a steward's catalog). No binding is needed. Other
identifiers (a parent's personnummer, a name, an address) are never row keys: bind them
if the study needs them. A table with no stated row key gets a `row_key_undeclared`
info; bind the column that identifies its rows. The Flergenreg reused-personnummer flags are
ordinary variables: `scb/flergenreg/ateranvant-personnr` and the per-parent
`aterpnrfar`, `aterpnrmor` and adoptive variants, code `1` for a reused personnummer and
`0` for not. Bind them when needed. `SenPNr` is only in `sos/lova`.

A minimal document on the global catalog (set `schema_version`, `regkit_version` and
`catalog` as in step 1). `sources` is a list, each source holds its own `bindings`, and
`period` is a range in one source and a year list in the other:

```json
{
  "schema_version": "10.0.0",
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
      "bindings": [
        {"variable": "riksarkivet/inskrivning/ar-for-inskrivning"},
        {"variable": "riksarkivet/inskrivning/forsvarsgren"}
      ]
    }
  ]
}
```

## Recording delivery facts

Once a delivery's files, column spellings, physical storage types or text layout are
known, record them directly in `project_data.json` (not in `mock_rules.json`, which keeps
only mock choices):

- **Source unit and key:** `unit` (`"person"` or `"firm"`) and `unit_key` (the delivered
  column name holding the unit's key, e.g. `"LopNr"` or `"lopnr"`; requires `unit`).
  `reg-mock` reads both directly.
- **Source `delivery`:** optional object with any of:
  - `path`: relative subfolder inside the data folder (e.g. `"raw/scb"`), no leading `/`
    or `..`. Absent means files sit directly in the data folder.
  - `file`: delivered file stem without extension (`"lisa_{year}"` on a dated source,
    where `{year}` is required; a literal stem without `{year}` on a timeless `"_default"`
    source).
  - `files`: per-year overrides (`{"2020": "LISA_2020_rev"}`, 4-digit year keys to flat
    stems, dated sources only).
  - `layout`: delimited text layout overriding `extract_format` for this source (e.g.
    tab-separated `.txt` or semicolon-separated Windows-1252 files from SCB or
    Socialstyrelsen). Every field is optional and defaults to the runner's CSV:
    `extension` (`csv`|`txt`|`tsv`|`dat`, default `csv`), `separator` (`,`|`;`|`\t`|`|`,
    default `,`), `header` (default `true`, but see below), `encoding` (`utf-8`|`windows-1252`, default
    `utf-8`), `line_end` (`lf`|`crlf`, default `lf`), `quote` (`needed`|`none`, default
    `needed`, but see below), `missing` (`""`|`NA`|`.`, default `""`), `decimal` (`.`|`,`, default `.`,
    refused with `,` separator), `date` (`iso`|`yyyymmdd` for date columns only, default
    `iso`). Leave `header` out unless the user has confirmed it for every file of the
    source: a written `true` makes `describe_data.R` publish each file's first line, which
    in a file without a header is a person's record. Leave `quote` out too; write `none`
    only when the user has confirmed that no file of the source quotes its fields: in a
    quoted file it keeps the quote marks in the ids, so one person can count as two. Ask
    again about both when a file is added.
  - `period`: `{"column": "<name>", "end_column": "<name>", "encoding": "date"|"year"|"yyyymm"|"yyyymmdd"}`
    for the delivered period column and optional spell end column (`end_column` omitted for
    non-spell tables).
- **Binding `stored`:**
  - On a catalog binding: `{"name": "<delivered column name>", "type": "<stored_type>"}`
    (either or both), where `type` is one of `int32`, `int64`, `float32`, `float64`,
    `decimal`, `text`, `boolean`, `date`, `datetime`. Use this when a non-steward delivery
    spells a column differently from the catalog (e.g. `"lopnr"` for `LopNr`) or stores it
    in a specific physical type (e.g. `"int64"`).
  - On a manual binding: `{"type": "<stored_type>"}` only (`manual.column` already gives
    the delivered column name).
- **Binding `statistics`:** optional `"code" | "number" | "date"` override on a catalog
  or manual binding to set the statistics class when describing the delivery; refused
  beside `type = "identifier"`.

On a **steward's catalog**, the order file (`materialize_order`) already names every
catalog source's files, format and stored columns. `validate`, `order` and
`materialize_order` refuse `delivery.path`, `delivery.file`, `delivery.files`,
`delivery.layout`, `binding.stored`, and `delivery.period` on any row-filtered catalog
source (`delivery_in_manifest`). `delivery.period` is allowed on a steward catalog source
whose order covers the whole delivery (no `row_filter`), and `unit`, `unit_key` and
`statistics` are allowed on any source. Manual sources in a steward project have no
manifest files and keep their `delivery` and `stored`.

## Delivered data

Run `describe_data.R` on **each delivery**: when the first delivery arrives, and again
whenever a new or updated delivery arrives. Prompt the user to run it whenever they
mention a new delivery or ask to reconcile `project_data.json` with what was delivered.

`describe_data.R` is an ordinary gated job in a `project-setup` project: `reg-mock
describe` writes it at the project root (beside `run.R` or `runner.toml`, never in
`src/`) with the project's spec baked in from `project_data.json` and the saved catalog
answers (`.regkit/mock/answers/`). It does not need `mock_rules.json` or a compiled mock
spec, so it works before any mock exists. Everything leaves through the project's pinned
export gate (`aggregates` schema 5, one policy, same key store as research runs).

1. **Generate `describe_data.R`** (after `reg-mock fetch` has saved the current project's
   answers into `.regkit/mock/answers/`):

   ```bash
   reg-mock describe --project project_data.json \
     --answers .regkit/mock/answers --out describe_data.R --structure-only
   ```

   **Two runs on a new delivery.** First `--structure-only`: every file's name, columns,
   stored types and text layout, without reading the data or making cell keys, so it is quick
   whatever the delivery's size. It gives no row counts, and no types for text files. Use it to
   match files and columns to the catalog (steps 3 and 4). A steward's extract usually needs no
   such run: its columns are the order's, and the user can check each file's rows, number of
   columns and bytes on the server in the `run_log.csv` beside the files. Go straight to the
   figures there. The figures come next, for the sources and years the work needs:

   ```bash
   reg-mock describe --project project_data.json \
     --answers .regkit/mock/answers --out describe_data.R \
     --figures lisa=2015,2020 --figures visits
   ```

   `--figures` names a source as in `project_data.json`, once per source, with the years
   wanted or none for all its files. For calibrating mock data prefer one to three years per
   source. A year chooses the file that holds that year alone; a file of several years
   is chosen by its source without years. A name or year without a file is refused
   (`figures_source_unknown`, `figures_year_unknown`). Without either option every file is
   read, which on a large delivery takes hours. Codes, quantiles and statistics are pooled
   over the chosen files only: say which when you use them. Two packages with different choices
   from one source overlap (`lisa=2019`, then `lisa=2019,2020`), so their difference says
   something about the files only one of them covers. Ask the user to review the second beside
   the first, above all where such a file is small.

   Only catalog-typed code, number and date columns get value statistics; identifiers,
   löpnummer, key columns and free text get structure facts only. A binding's
   `statistics` override (`"code"`, `"number"` or `"date"`) is refused on any catalog
   identifier, held löpnummer or `unit_key` (`identifier_statistics`), and otherwise
   prints a warning on stdout naming each overridden column and stating what of its values
   the export will hold; show every warning to the user before running. A `structure_only`
   warning names each other bound column of a person source with a `unit_key` that gets no
   value statistics, and why (keys and identifiers are not listed). Add an override only
   for a column the user confirms holds codes, numbers or dates that may be exported;
   never `"code"` on free text (notes, names, addresses).
   A column whose delivered or catalog name holds `lopnr`, `löpnr` or `personnr` gets structure
   only, whatever its flag, type or override. When nothing else marked it, `describe`
   warns `identifier_flag_missing`: report it to the catalog (`feedback`) only if it holds
   an identifier itself, not a marker about one. A year in which the catalog marks a
   column not coded is described by the column's type, even
   where the catalog lists values for it.
2. **Run it on the data server** (a local mock run first: `reg-run local describe` on a
   runner project, or `Rscript describe_data.R` locally on a MONA project with mock
   data). On mock data a failing read or query also prints the DuckDB or R error; on
   delivered data only a code naming the file and column:
   - **A runner server (`reg-run`):** `describe_data.R` is the `[jobs.describe]` job in
     `runner.toml` (`run = "Rscript describe_data.R"`). Commit `describe_data.R`, submit
     `describe` as any job (`reg-run submit`), and wait for the human's review, approval
     and release.
   - **MONA:** the user uploads `describe_data.R` beside `run.R` (never in `src/`, which
     `run.R` checks) and submits it to the batch runner. In a project re-pinned since the
     last upload, they upload `run.R` and every file in `src/` too. It checks `run.R`'s `PINS`,
     takes the source hash of itself and `src/`, runs the pinned export gate into
     `output/describe/export`, and writes review copies in `output/describe/review`. The
     user reviews the export and sends the approved package out through MONA's own
     export.
   - **Memory:** the script takes at most half of the machine's memory, up to 8 GiB, or up to 60 GiB
     in a batch run on delivered data on MONA; the log says how much. To set another limit
     there, write `MEMORY_GIB <- <number>` in `run.R`, below `DATA_DIR`, and upload `run.R`
     again: lower if the job is stopped for memory, higher if a source gets `query_failed`
     with `type=out_of_memory`. R itself needs a few GiB more. The figures are the same
     whatever the limit; a local mock run ignores it.
   - **Disk, before the run:** a source of more than 100 million rows is first copied to
     temporary Parquet files. It needs free disk of about 1.25 times the size of its used
     columns as Parquet, plus 10 GiB; the run logs its estimate. In a test, 1.5 billion rows
     with six columns used 22 GiB of disk and 10.5 GiB of memory, and took an hour. A number
     column whose values nearly all differ needs more, about 35 GiB per billion rows. With
     too little, that source gets `query_failed` and the log says what to do. On
     MONA the files lie in the project's `.regkit/tmp-describe/`. To use a larger disk, set
     `TEMP_DIR <- "<existing folder>"` in `run.R`, below `DATA_DIR`, and upload `run.R`
     again; a local mock run ignores it. The folder must be one that only the project's
     members can read, since the files hold rows. They are deleted when the run ends, and
     after a killed run at the next start. If `TEMP_DIR` changes after a killed run, the
     user deletes the project's `regkit-describe-*` folder in the old place by hand.
3. **Read the approved package and propose edits.** `reg-mock` never reads the package
   directly. Read the approved `counts.parquet`, `quantiles.parquet` and
   `statistics.parquet`:
   - `describe_files`, `describe_columns`, `describe_layout`, `describe_headers`: match
     delivered files and columns to the catalog (`resolve`, `search`, `schema`,
     `segments`). A file whose text layout could not be parsed cleanly reports
     `undetermined` with no header line, column names or statistics; a headerless file
     reports no header line or column names. `header` = `unconfirmed` is a file whose first
     line may be a person's record: it reports its number of `columns` only.
     `delivery.layout.header` on its source settles it, but covers **every file of the
     source**, and `true` publishes the first line of each. Ask the user about each file of
     the source by name, not only this one. State `true` only when they confirm that all
     have a header, never on a guess; state `false` when none has. If they differ, state
     nothing. Then run again. Without a statement, a header counts only when it names every
     column the project expects in the file, so a file the project does not list needs a
     source first.
     `group_4` of a `describe_files` row says why a source has no figures. A source without
     one there can still be incomplete: a matched person file with neither `group_4` nor
     `n_persons` has no usable unit key, and the source's figures leave it out (or it holds
     too few persons for the gate to publish their number). The reasons:
     - `not_selected`: the run was not asked for this file's figures (step 1). The source's
       figures cover its other files only.
     - `read_failed`: this file could not be read. For a text file (`undetermined`) the
       cause can also be a stray quote mark further down the file. Where the log says that a
       field starts with a quote mark, ask the user about each file of the source by name:
       does it quote its fields? State `delivery.layout.quote` = `"none"` only when they
       confirm that none does, never on a guess; a quoted file with a stray quote mark has
       to be delivered again.
     - `header_unconfirmed`: as above.
     - `headerless`: this file has no header, so its columns cannot be told apart.
     - `source_incomplete`: this file was read, but another chosen file of the source has
       `read_failed`, `header_unconfirmed` or `headerless`.
     - `query_failed`: the source's data could not be read through.
     - `unit_key_quotes`: a person id starts with a quote mark, so the same person would
       count twice. The log names the files. Check `delivery.layout.quote` with the user; if it
       is right, the file has to be delivered again.
     - `unit_key_spellings`: two person ids differ only by white space or quote marks around
       them, so the same person may count twice. The log names the files that have them. Ask
       the data holder to deliver the ids with one spelling. A pipeline that joins on the id has
       the same problem.

     The run's log names the source's files, the column and the kind of error, never a
     value. Ask the user about any file or column the catalog does not explain; never guess.
   - `describe_dates`, `describe_coverage`, `describe_keys`: check period columns and
     their encodings (`date`, `year`, `yyyymm`, `yyyymmdd`), year coverage, and key
     shapes (`int64`, `not_whole`, `beyond_exact`, `leading_zeros`, `spaces`,
     `not_digits`, `repeated`).
   - `describe_codes`, `describe_present`, `quantiles.parquet`, `statistics.parquet`:
     feed code weights, quantiles, missing shares, zero shares and realism checks into
     `mock_rules.json` (`mock-data` skill). A column missing from one chosen year's file does
     not withhold the source: its pooled figures then cover the other years only. Check each
     column's years in `describe_columns` and `describe_present` before you use them.

   The gate rounds statistics to four significant digits, and a date is a day number
   since 1970-01-01, so a date quantile from 1997 on is to the nearest 10 days. A
   time-zone timestamp counts as its UTC day.
4. **Propose updates to `project_data.json`** (let the user review and accept them):
   record delivered subfolder `delivery.path`, file stem pattern `delivery.file` /
   per-year `delivery.files`, delimited text `delivery.layout` (its `header`
   and `quote` only as "Recording delivery facts" says, never copied from the package),
   `delivery.period`,
   `unit` and `unit_key`, per-binding `stored` names and types (omitting what a steward's
   order file already gives), and any manual bindings or sources (step 5 above). Validate
   until `ok` is true. After a structure-only run, or where files were unmatched,
   save the updated `project_data.json`, run `reg-mock describe` again (`reg-mock fetch`
   first if anything else than `delivery`, `stored`, `unit`, `unit_key` and
   `statistics` changed, such as a source's `period`, its bindings or a manual item), and run a second roundtrip to obtain statistics for the matched files.
5. **Update mock data and inputs** (`mock-data` skill): propose
   `mock_rules.json` updates from the package, compile and generate. Check `SOURCES` in
   `src/inputs.R` against `describe_files` and `describe_columns`.

`describe_data.R` reads files only: Parquet, `.dta` and delimited text get full
descriptions once matched, while `.sas7bdat` is structure-only in this sprint (file and
column inventory only, no spec matching or value statistics). Data delivered in SQL
Server is not covered yet. Never ask the user to read or paste row-level values, codes or
distributions from the server: everything comes through the gated package, the catalog, or
documentation.

## Questions about my project

1. Read the user's `project_data.json`. Each server reads one `schema_version` exactly;
   if `validate` returns `unsupported_schema_version`, say so and stop; for an older
   project, offer to move it by [UPGRADING.md](../../UPGRADING.md). Its `catalog`
   names the server to ask: `global` the plugin's `catalog`, a steward's id the project's
   `steward-catalog` server. `catalog_mismatch` means the call went to the other one:
   switch servers. Moving a project to another catalog is the user's decision, made by
   editing `catalog`; never change it to make a check pass.
2. Call `order` with `operation: "order"` and the document as `project`. It returns the
   logical order as flat lists, each element tagged with its `source`: `entries` (the
   table, the period and the spelling delivered, per variable), `row_keys` (a table's
   row-key columns), `manual` (columns entered by hand), `clips` (periods that cannot be
   delivered) and `findings`. Ambiguous
   windows block it: the call fails with `order_blocked` and lists every issue, and
   `validate` lists the same issues. A window only a preliminary release covers does not
   block; it is warned (`preliminary_data`), so tell the user. There are no physical files yet; give the user the logical order and the
   project file. Answer what will be delivered from the order, not from the document.
3. For what a variable means or how it changed, use `show`, `segments` and `values` over
   the project's period.
