# Delivery facts and delivered data

Read this when something is known about a delivery (files, column spellings, storage
types, text layout), when a delivery arrives, or before writing any `delivery`, `unit`,
`unit_key`, `stored` or `statistics` field. "The skill's step" means a step of "Drafting
a project" in [SKILL.md](../SKILL.md).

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
    stems, dated sources only; here and in `{year}` a school-year table's year is its
    first, so `2020` is 2020/21).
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
    in a file without a header is a person's record. `describe_data.R` holds a text file to
    a written `separator`, `decimal` and `encoding` and detects those left out, so state one
    where the run's log or package shows it was detected wrongly. Leave `quote` out too; write `none`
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
  - Also on a catalog binding, where the delivery writes a date otherwise than the catalog
    says (`segments` gives `date_encoding` and `special_values`):
    `"date_encoding": "date"|"year"|"yyyymm"|"yyyymmdd"` for a date held as text or a
    number, never on the `delivery.period` column or a native date; and
    `"special_values": [{"code": "19000101", "label": "no end date"}]`, what the column
    holds in place of a date: digits in year-month-day order, or `YYYYMM00`, `YYYY0000`
    or `YYYY00` for an unknown part. The list replaces the whole of the catalog's; `[]` says the
    delivery has none.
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
whose order file has no `row_filter` (its table has no period column, or the order takes a
whole delivery with no stated end), and `unit`,
`unit_key` and `statistics` are allowed on any source. Manual sources in a steward
project have no manifest files and keep their `delivery` and `stored`.

## Delivered data

Run `describe_data.R` on **each delivery**: when the first delivery arrives, and again
whenever a new or updated delivery arrives. Prompt the user to run it whenever they
mention a new delivery or ask to reconcile `project_data.json` with what was delivered.

`describe_data.R` is an ordinary gated job in a `project-setup` project: `reg-mock
describe` writes it at the project root (beside `run.R` or `runner.toml`, never in
`src/`) with the project's spec baked in from `project_data.json` and the saved catalog
answers (`.regkit/mock/answers/`). It does not need `mock_rules.json` or a compiled mock
spec, so it works before any mock exists. Everything leaves through the project's pinned
export gate (`aggregates` schema 6, one policy, same key store as research runs).

1. **Generate `describe_data.R`** (after `reg-mock fetch` has saved the current project's
   answers into `.regkit/mock/answers/`).

   **A delivery with no order yet** still needs a valid project, and `"sources": []` is
   refused (`project_empty`). Start from one placeholder manual source: the structure run
   lists every data file in the folder, whatever the sources name. Then replace it with the
   real sources (steps 3 and 4).

   ```json
   {
     "schema_version": "11.0.0",
     "regkit_version": "X.Y.Z",
     "catalog": "global",
     "name": "my-project",
     "extract_format": "parquet",
     "sources": [
       {
         "name": "placeholder",
         "manual": {"provider": "unknown", "register": "unknown"},
         "period": "_default",
         "bindings": [{"manual": {"column": "lopnr", "type": "identifier"}}]
       }
     ]
   }
   ```

   Set `schema_version`, `regkit_version` and `catalog` as [SKILL.md](../SKILL.md) step 1
   says, then:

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
   value statistics, and why. It also names a key column that is not an identifier
   (identifiers are not listed); where such a warning says to order a date as a variable and
   the user wants its figures, add its binding, `fetch` and run `describe` again. Add an
   override only for a column the user confirms holds codes, numbers or dates that may be
   exported; never `"code"` on free text (notes, names, addresses).
   A column whose delivered or catalog name holds `lopnr`, `löpnr` or `personnr` gets structure
   only, whatever its flag, type or override. When nothing else marked it, `describe`
   warns `identifier_flag_missing`: report it to the catalog (`feedback`) only if it holds
   an identifier itself, not a marker about one. A year in which the catalog marks a
   column not coded is described by the column's type, even
   where the catalog lists values for it.
2. **Run it on the data server** (a local mock run first: `reg-run local describe` on a
   runner project, or `Rscript describe_data.R` locally on a MONA project with mock
   data). `describe_data.R` needs DuckDB, which setup leaves out of a project whose data
   was not delivered. If `rproject.toml` lacks it, run `MAKEFLAGS=-j8 rv add duckdb`
   first, in the background (it may compile for 20 minutes or more), and on MONA add
   `"duckdb"` to `PACKAGES` in `run.R`, or the next mock run stops. On a runner server,
   commit `rproject.toml` and `rv.lock`: the human runs `reg-run packages` before the
   submit. Tell the user to read the file and column names in the package for ids and
   personal names before they approve it or send it out: a file can be named after a
   person, and a file pivoted wide by id has ids as column names. On mock data a failing
   read or query also prints the DuckDB or R error; on delivered data only a code naming
   the file and column:
   - **A runner server (`reg-run`):** `describe_data.R` is the `[jobs.describe]` job in
     `runner.toml` (`run = "Rscript describe_data.R"`). Commit `describe_data.R`, submit
     `describe` as any job (`reg-run submit`), and wait for the human's review, approval
     and release.
   - **MONA:** first set `DATA_DIR` in `run.R` if it is empty or the files have moved: ask
     the user for the folder (`project-setup` skill, question 4). The user uploads as for a
     batch ([mona.md](../../research/references/mona.md), "A batch on MONA", step 3), moves
     `describe_data.R` beside `run.R` too (never into `src\`, which `run.R` checks), and
     submits `describe_data.R` to the batch runner. It checks `run.R`'s `PINS`,
     takes the source hash of itself and `src/`, runs the pinned export gate into
     `output/describe/export`, and writes review copies in `output/describe/review`. The
     user compares the source id with a local mock run's, where there was one, reviews the
     copies (every row is new), checks the size of `output\describe\export\` against
     MONA's monthly limit, zips it, `receipt.json` included, and sends it out through
     MONA's own export.
   - **Memory:** the script takes at most half of the machine's memory, up to 8 GiB, or up to
     100 GiB (and 16 cores) in a batch run on delivered data on MONA; the log says how much.
     **On a server that allows a job less, such as 80 GB, lower it first:** write
     `MEMORY_GIB <- 60` in `run.R`, below `DATA_DIR`, and upload `run.R` again. The job can
     use more than the limit for a few minutes. Also lower it if the job is stopped for
     memory. If a source gets `query_failed` with
     `type=out_of_memory`, raise it above 100, on a server that allows that: the parts below
     grow with the limit only up to there, so the rest is spare room. The figures are the
     same whatever the limit; a local mock run ignores it.
   - **Disk, before the run:** a source of more than 10 million rows per GiB of that limit,
     and never fewer than 100 million (1 billion at 100 GiB or more), is first copied to
     temporary Parquet files. It needs free disk of about 1.25 times the size of its used columns as
     Parquet, plus 10 GiB; the run logs its estimate. Sources that read the same large file
     usually share one copy of the columns any of them uses, kept until the last of them is
     done. A number column whose values nearly all differ needs
     more, up to about 35 GiB per billion rows. With too little, that source gets
     `query_failed` and the log says what to do. On MONA the files lie in the project's
     `.regkit/tmp-describe/`. To use a larger disk, set `TEMP_DIR <- "<existing folder>"` in
     `run.R`, below `DATA_DIR`, and upload `run.R` again; a local mock run ignores it. The
     folder must be one that only the project's members can read, since the files hold rows.
     They are deleted when the run ends, and after a killed run at the next start. If
     `TEMP_DIR` changes after a killed run, the user deletes the project's
     `regkit-describe-*` folder in the old place by hand.
3. **Read the approved package and propose edits.** On MONA, once the user has approved
   it for model access, check it against its receipt
   ([export-gate.md](../../research/references/export-gate.md), "Importing an export"),
   keep it unchanged in `results/<date>-describe/` and commit it. Do not add its receipt
   to `src/approved.txt`: `run.R` compares with the last line there, which it finds only
   among its own exports, so the next batch would review every row. On a runner server
   `reg-run wait` installs the package in `results/<run>/`.

   Read the approved `counts.parquet`, `quantiles.parquet` and `statistics.parquet`:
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
       cause can also be a stray quote mark further down the file, or a written
       `delivery.layout` `separator`, `encoding`, `header` or `quote` that does not fit it.
       Where the log says that a field starts with a quote mark, ask the user about each file
       of the source by name: does it quote its fields? State `delivery.layout.quote` = `"none"`
       only when they confirm that none does, never on a guess; a quoted file with a stray
       quote mark has to be delivered again.
     - `header_unconfirmed`: as above.
     - `headerless`: this file has no header, so its columns cannot be told apart.
     - `source_incomplete`: this file was read, but another chosen file of the source has
       `read_failed`, `header_unconfirmed` or `headerless`.
     - `query_failed`: the source's data could not be read through.
     - `unit_key_quotes`: a person id starts with a quote mark, so the same person would
       count twice. The log names the files. Check `delivery.layout.quote` with the user; if it
       is right, the file has to be delivered again.
     - `unit_key_spellings`: two person ids differ only by white space or quote marks around
       them, or by leading zeros or a trailing `.0` (`00000001`, `1.0` and `1`), so the same
       person may count twice. The log names the files that have them. Ask
       the data holder to deliver the ids with one spelling. A pipeline that joins on the id has
       the same problem.

     The run's log names the source's files, the column and the kind of error, never a
     value. Ask the user about any file or column the catalog does not explain; never guess.
   - `describe_dates`, `describe_coverage`, `describe_keys`: check period columns and
     their encodings (`date`, `year`, `yyyymm`, `yyyymmdd`), year coverage, and key
     shapes (`int64`, `not_bigint`, `not_whole`, `beyond_exact`, `leading_zeros`, `spaces`,
     `not_digits`, `repeated`). `not_bigint` counts values that do not read as a 64-bit
     integer: in a text column where `not_digits` is 0, digit strings too large for one. Such
     ids are in no `int64` count, so a column of them can show 0 in every other shape but
     `repeated`. A date column's `describe_dates` rows also count, by name,
     each special value the catalog or `stored.special_values` states and each date with
     an unknown month or day, stated or not (`YYYYMM00`, `YYYY0000`, `YYYY-MM-00`,
     `YYYY-00-00`); its quantiles, mean and SD leave all of them out. A stated value that
     fewer persons than the floor hold has no row at all, so a missing row does not say
     the delivery lacks it. Propose an unstated form in `stored.special_values`, with the
     values already stated.
   - `describe_present`: `unread` counts a number column's rows whose value reads as no
     number, one with a dot under a decimal comma too; `quantiles.parquet` and
     `statistics.parquet` leave them out. Where a text file writes a decimal comma, state
     `delivery.layout.separator` and `decimal` and run again; else ask the user what the
     column holds in place of numbers.
   - `describe_codes`, `describe_present`, `quantiles.parquet`, `statistics.parquet`:
     feed code weights, quantiles, missing shares, zero shares and realism checks into
     `mock_rules.json` (`mock-data` skill). A column missing from one chosen year's file does
     not withhold the source: its pooled figures then cover the other years only. Check each
     column's years in `describe_columns` and `describe_present` before you use them.

   The gate rounds statistics to four significant digits, and a date is a day number
   since 1970-01-01, so a date quantile from 1997 on is to the nearest 10 days. A text
   or number column with a `yyyymmdd` or `date` encoding is described as a date. A
   time-zone timestamp counts as its UTC day.
4. **Propose updates to `project_data.json`** (let the user review and accept them):
   record delivered subfolder `delivery.path`, file stem pattern `delivery.file` /
   per-year `delivery.files`, delimited text `delivery.layout` (its `header`
   and `quote` only as "Recording delivery facts" says, never copied from the package),
   `delivery.period`,
   `unit` and `unit_key`, per-binding `stored` names and types (omitting what a steward's
   order file already gives), and any manual bindings or sources (step 5 of the skill). Validate
   until `ok` is true. After a structure-only run, or where files were unmatched,
   save the updated `project_data.json`, run `reg-mock describe` again (`reg-mock fetch`
   first if anything else than `delivery`, `stored`, `unit`, `unit_key` and
   `statistics` changed, such as a source's `period`, its bindings or a manual item), and run a second roundtrip to obtain statistics for the matched files.
5. **Update mock data and inputs** (`mock-data` skill, step 4): draft `mock_rules.json`
   from the package with `reg-mock calibrate`, then compile and generate. Check
   `SOURCES` in `src/inputs.R` against `describe_files` and `describe_columns`.

`describe_data.R` reads files only: Parquet, `.dta` and delimited text get full
descriptions once matched. `.sas7bdat` files get a file and column inventory only, with no
spec matching or value statistics. Data delivered in SQL
Server is not covered yet. Never ask the user to read or paste row-level values, codes or
distributions from the server: everything comes through the gated package, the catalog, or
documentation.
