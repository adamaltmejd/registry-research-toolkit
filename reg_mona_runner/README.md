# Extract runner

`extract.R` extracts a steward's orders inside MONA. Each order is an order file
(version 9) that the steward's catalog wrote for one sub-project; the script writes the
ordered columns into that sub-project's export folder, in the format the researcher
chose for the project: Parquet, Stata `.dta` or CSV. Run it by hand in
MONA. Use the copy at the release tag the steward pins:
`https://raw.githubusercontent.com/adamaltmejd/registry-research-toolkit/vX.Y.Z/reg_mona_runner/extract.R`.
`census.R` ("Census" below) collects the database facts the steward's holdings build
reads, once per delivery.

## Steward configuration

Everything steward-specific is one JSON file the steward repository keeps (SWECOV's is
`mona/extract-config.json` in swecov-steward), read from `extract-config.json` in R's
working directory or from the path in `REG_EXTRACT_CONFIG`:

```json
{
  "steward": "<the steward id, as in the order's provenance.steward>",
  "base": "<the export root>",
  "odbc": {
    "Driver": "ODBC Driver 18 for SQL Server",
    "Server": "MONASQL",
    "Database": "P1105",
    "Trusted_Connection": "Yes"
  },
  "fetch_rows": 1000000
}
```

`odbc` holds the `DBI::dbConnect(odbc::odbc(), ...)` arguments, all strings; the script
adds `encoding = "UTF-8"` and `bigint = "character"`. The runners need Microsoft's
"ODBC Driver 18 for SQL Server" or later and refuse any other driver with exit code 2,
naming the driver they got. Name the driver as above, not a `dsn`: MONA's DSNs name the
legacy "SQL Server" driver, and a DSN takes precedence over a `Driver` beside it. The
driver must be installed where the runner runs, which on MONA can be another machine
than the interactive session (`odbc::odbcListDrivers()` under the same `Rscript` or
`R CMD BATCH` shows which). A missing or malformed file stops
the run with exit code 2 before any order.

`fetch_rows`, optional, is how many rows the runner fetches at a time (100,000 when
absent); each fetch is one Parquet row group, split at arrow's own cap (1,048,576 rows
in current versions) and wherever a text column would pass 1 GB. Larger row groups
compress better and read faster. Larger fetches cost memory: the runner holds a whole
fetch in R and, while writing it, its converted copy, so peak memory grows with
`fetch_rows` times the width of the widest file. Size it for the machine the runner
runs on (on MONA, a batch server has far more memory than an interactive session).

`census`, optional, holds `census.R`'s settings ("Census" below); `extract.R` ignores
it.

## Folders

All under the export root:

```text
<base>\
  orders\                  orders waiting to run, named <project>.json
  orders\archive\          orders that ran, as <project>_<date>.json
  export_data\             one folder per finished order, <project>_<date>\, and
                           <project>.partial\ for one that has not finished
```

`<project>` is the order file's name without `.json`, which the coordinator chooses: the
name the steward site gives the file (`commuting-and-earnings`), or a name such as `P1234`.

## Run an order

1. The coordinator makes the order file from the reviewed `project_data.json` with
   "Generate order" on the steward site's project page, the steward server's
   `POST /api/project/materialize` or the MCP `materialize_order` tool. The runner
   trusts the file fully: no allowlist, no hash check. The steward repository documents its own order workflow (SWECOV: `mona/ORDERS.md`).

2. Upload the order file to MONA together with `extract.R` and `extract-config.json`,
   and save it as `orders\<project>.json` (for example `orders\commuting-and-earnings.json`
   or `orders\P1234.json`).

3. In R on MONA, with the working directory holding `extract-config.json`,
   `source("extract.R")`, or run `Rscript extract.R`. Every order in `orders\` runs, one
   after the other.

4. Read the console (or the batch run's `.Rout`). Each order prints a header line,
   then a count block: the rows its files will hold, its rough size in the order's
   format, its three largest files, the columns not in the size, any count that failed
   and how long counting took. Then one line per finished file, with rows, size on
   disk, elapsed time and the time left; a file running longer than five minutes gets
   a progress line every five minutes. Each order ends with a `done … exit 0` line, or
   with `FAILED (exit code N): reason` in the failing file's row, an error block with
   the full R or database message, what the next run does, and a `stopped … exit N`
   line. The error block can quote row values: keep it, and screenshots of it, on
   MONA. The run's last line is `finished … exit N`, the exit code a batch job ends
   with (0 when every order finished, else the first failed order's code). A date-time finer than the format holds (Parquet: a microsecond; `.dta`: a
   millisecond) is cut, never rounded, and the console names each such column with the
   number of values cut; CSV keeps every digit.

   The count runs one count query per file, which reads the whole table (or view) under
   the order's filter: it is faster than the extract but adds to the run on a large
   view. It is information only: a count that fails is printed and the file is
   extracted anyway. The size is rough: it takes text columns at their declared maximum
   length, ignores Parquet's compression, and leaves out long text columns, which it
   names.

The script first installs any of its R packages (DBI, odbc, jsonlite) that is missing,
and haven (for `.dta`) or arrow (for `.parquet`) when an order needs it, into R's
default library from MONA's mirror, so the first run on a new server takes longer. It
installs only when the default library is writable and a CRAN mirror is configured. If
DBI, odbc or jsonlite cannot be installed, the run stops with exit code 2 before any
order, and the console names the package; if haven or arrow cannot, only the orders that
need it fail, with exit code 2. Install it yourself, or ask MONA support (unwritable
library, no or unreachable mirror).

## Results

A successful order writes `export_data\<project>_<date>\`:

- one file per delivered table in the order's format, named after the database table,
  such as `sos_sv.dta` (or `.parquet`, `.csv`); a register delivered as one table per
  year, such as LISA, gives one file per year. A table that holds several years is one
  file, holding only the ordered years' rows (`run_log.csv` shows the filter). A `.dta`
  file is Stata 14 format (UTF-8); a CSV is UTF-8 with a header row and an empty field
  for a missing value. A `.dta` column whose name is not a Stata variable name (for
  example one over 32 characters) is written under its alias, the order's `stata_name`
  (a Stata-safe form of its first 25 characters, `_` and 6 hex digits), with the full
  name as the variable label. An SCB löpnummer (a pseudonymised person or firm key the
  order marks) is written as a 64-bit integer whatever its storage, so keys join across
  files. [DESIGN.md](DESIGN.md), "Types per format", lists what each column type becomes;
- `run_log.csv`: each file's row count, the count made before extracting
  (`rows_counted`, empty if that count failed), column count, the period filter applied
  and, for
  a filtered file, how many rows it left out because their period value is missing or
  unreadable (`rows_without_period`), and the file's size on disk (`bytes_written`).

The order then moves to `orders\archive\`.

An order is written into `export_data\<project>.partial\`, each file under a `.partial` name
until it is complete, and the folder takes its dated name only when the order succeeds.
A failed order stays in `orders\`; the console shows the exit code and the reason, and
`<project>.partial\` keeps the files that finished; the line after the error block says
what the next run resumes, or what to do by hand. A run that was stopped leaves the same
folder. Fix the cause and run the script again: it resumes, keeping each finished file
whose order entry is unchanged and whose table still has the same number of rows, and
extracts the rest. If `export_data\<project>_<date>\` already exists (the same order finished
earlier that day), the run refuses before touching anything: move or delete that
folder, then run again.
Run one `extract.R` at a time per order: two runs of the same order would share its
`.partial` folder.

  | Code    | What to do                                                                                                                                                                                                                                                                                                                                  |
  | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | 2       | Check the steward configuration, the export root, the R packages (DBI, odbc, jsonlite, haven, arrow) and the database                                                                                                                                                                                                                       |
  | 3, 4, 6 | The file is not a usable order: write it again with `materialize`                                                                                                                                                                                                                                                                           |
  | 5       | Not an order from this steward's holdings: rebuild the project in its view                                                                                                                                                                                                                                                                  |
  | 7       | A table or column is not in the database, or is stored otherwise than the order expects: report it to the catalog team. Or the format cannot hold a column (its type, or a `.dta` name that is not a Stata name even as an alias, or a full name over 80 characters, which a label cannot hold): the researcher orders it as Parquet or CSV |
  | 8       | The query or the write failed: check disk space, then report it. Or a value does not fit `.dta` exactly (the log names the column): the researcher orders it as Parquet or CSV. Or an SCB löpnummer column holds a value that is not a whole number (the log names the column and the count): report it to the catalog team                                                                                                                                                             |

## Safety

Everything the script writes stays on MONA. The extract files are microdata; only
approved aggregates leave MONA. `run_log.csv` has file names, counts and the order's
own fields. The console can hold row values too: a failure prints the full R or
database message, which can quote a value, between marker lines that say so. Don't copy
or screenshot that block off MONA.

## Tests

The automated testthat suite — run by `bash scripts/gate.sh r` (or by hand with
`Rscript -e 'testthat::test_dir("reg_mona_runner/tests/testthat")'`) — covers only the
refusals and validation that fire before the database, and the rounding of the census's
published counts; it needs no database. Extraction and the census's SQL are verified by
a manual run on MONA.

## Census

`census.R` collects, once per delivery, every database fact the steward's holdings build
reads: the storage export (which objects and columns are held, with their types) and a
profile of every column of every selected object: nulls of every column, the int64 key
shape `extract.R` needs for an SCB löpnummer on key and `[[lopnr]]` columns, date
encodings and the years a declared period column holds, empty codes in `[[packed]]`
columns, and duplicates of each declared row key.
It writes two files to export, `storage_export.csv` and `census.csv`, with names, types
and rounded counts only. Exact results stay in a state folder on MONA, and a rerun
scans only what changed. Design and the `census.csv` format: [DESIGN.md](DESIGN.md),
"Census". Use the copy at the release tag the steward pins, as for `extract.R`.

### Settings

A `census` object in the steward's `extract-config.json` (`extract.R` ignores it):

```json
"census": {
  "delivery": "2026-11",
  "schemas": ["dbo"],
  "types": ["VIEW"],
  "exclude_prefixes": ["x_"],
  "keys": [
    {
      "schema": "dbo",
      "table": "<table>",
      "columns": [{ "name": "<column>", "lopnr": true }, { "name": "<column>" }]
    }
  ],
  "periods": [
    { "schema": "dbo", "table": "<table>", "column": "<column>", "encoding": "year" }
  ]
}
```

- `delivery`: a label for the delivery the database holds (1 to 64 ASCII letters,
  digits, `.`, `_`, `-`). Change it when a new delivery arrives: every object is then
  scanned again, and `census.csv` records the label. The holdings build checks it against
  this file (`inputs.extract_config` in the steward config). Change it also to
  rescan a delivery that may have been rewritten in place.
- `schemas` and `types` (`VIEW`, `BASE TABLE`) select the objects, and
  `exclude_prefixes` leaves out objects whose names start with one of them (exact
  case). This is the steward's whole published selection: every selected object is
  held.
- `stable_schemas`, optional: the selected schemas whose objects the holder never
  redefines in place (new data comes as a new object under a new name), such as SCB's
  `dbo` in P1105. An object there that an earlier run finished is reused while its
  columns, their types and its row count are unchanged, without checking a view's
  definition. Leave out a schema whose views can be redefined in place.
- `keys`, optional: the declared row keys to check for duplicates, copied from the
  holdings build report's `census_keys`. `lopnr: true`
  marks an SCB löpnummer, grouped as `extract.R` writes it (`001` and `1` are one key).
  A key on an object the census does not select, or naming a column it lacks, stops the
  run with exit 2. The key's columns are profiled for the int64 key shape.
- `lopnr` and `packed`, optional: the columns the steward's `[[lopnr]]` and `[[packed]]`
  entries mark, copied from the build report's `census_lopnr` (`{schema, table,
  column}`) and `census_packed` (the same plus `separator`). Only these columns (and
  key columns) get the int64 key shape, and only `packed` columns a count of empty
  codes under their own separator: the census looks for no other key or packed
  column. A marked column missing from both lists shows in the build's worklist as
  unprofiled. One the census does not select, or a missing column, stops the run with
  exit 2.
- `periods`, optional: the declared period columns, each with its `encoding` (`year`,
  `yyyymm`, `yyyymmdd` or `date`, as in an order), copied from the holdings build
  report's `census_periods`. Only these columns get rows per year in
  `census.csv`, read under the declared encoding. One the census does not select, a
  missing column, or an encoding its storage cannot be read under stops the run with
  exit 2.

### Run it

1. Set `delivery` for the delivery, and upload `census.R` and `extract-config.json` to
   MONA.
2. In R on MONA, with the working directory holding `extract-config.json`:
   `Rscript census.R`, `R CMD BATCH census.R`, or `source("census.R")`. It installs
   DBI, odbc and jsonlite when missing (and digest on R older than 4.5), as `extract.R`
   does.
3. Read the console. One line per object: `scanned` with the reason (`new`, `delivery`,
   `database`, `failed before`, `columns changed`, `rows changed`, `definition
   changed`, `runtime types`, `measure version`, `period changed`, `key changed`) and the time, or `reused`; then any `dropped` object (no
   longer selected; its state is deleted); then `finished … exit N`. An object that an
   earlier run finished is counted (`COUNT_BIG(*)`) to decide whether it changed, which
   reads a view's query once. A scanned object is read once
   per 4,000 measures (once, for every SWECOV object), once more for the years of its
   declared period columns and once more per declared key. A view whose declared
   columns no longer match what it returns fails with `view metadata stale: <column>
   declared <type>, returns <type>; the holder runs sp_refreshview`, without a scan:
   ask the holder to refresh the view, then run the census again.
4. An object whose query fails prints `FAILED (SQLSTATE …)` and the driver's message in
   an error block that may quote a value: keep it, and screenshots of it, on MONA. The
   run goes on, the object is listed as failed in `census.csv`, and the next run scans
   it again. Exit codes: 0, 8 when an object failed or a file could not be written, 2
   for setup (packages, configuration or `census` settings, export root, connection,
   listing, a selection with no object, a key or period column that cannot be checked).
5. A run that stops (closed session, killed batch) keeps every object it finished:
   run it again and it resumes. A run removes the previous outputs as soon as it
   knows the export root, before it checks its `census` settings, and writes them only
   at its end, `census.csv` last, so a run that
   fails at setup or stops leaves none (or, stopped between the two, only
   `storage_export.csv`).
6. After a run whose last line is `finished … exit 0` (or 8, with the failed objects
   listed as such), export `<base>\census\storage_export.csv` and
   `<base>\census\census.csv`, both, through MONA's normal export review, and commit
   both to the steward repository as pinned inputs (`reg-build pin`). Never export
   `<base>\census\state\`: it holds exact counts.

### A new table in a delivery

Years are published only for declared period columns, and a table that is new in a
delivery has no declaration when the census first runs. If the delivery documents
already name a new multi-year table and its year column, add it to `periods` before the
run, and the first run counts its years. Otherwise the census publishes nothing that
points to the period column: it profiles date shapes on declared period columns only.

The person updating the steward's `holdings.toml` for the new tables asks the user which
column and encoding hold each new multi-year table's period, with what the documents
say. With that answer and the documents' years the entry is
complete, and the next census run, with the column added to `periods`, counts the
years, and the holdings build after that rerun compares them with the authored delivery
years. Spell tables are skipped: the census counts spell start years and a spell can
cover later years. If neither the user nor the documents know
the column and encoding, a rerun cannot help: the entry waits until someone identifies
them.

### What the files protect

They hold names, SQL types and counts, no value, no minimum or maximum, no length.
Every count is rounded up to the next multiple of 10, and a true 0 is published as 0
(maintainer ruling 2026-11-27, #2680): 0 means none, 10 means 1 to 10. There is no cell
key and no salt. The counts describe columns and value shapes; rows per year are
published only for the declared period columns, so a year is a table's delivery period,
never a person's date. The research output that the export
gate checks keeps the cell key (`reg_export_gate/DESIGN.md`).
