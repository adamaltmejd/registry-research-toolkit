# Design: the MONA extract runner (`reg_mona_runner`)

`extract.R` turns order files into extract files inside MONA. It reads the MONA order
file (version 9) that `materialize_order` writes, whose contract is
[../crates/DESIGN.md](../crates/DESIGN.md) ("MONA order file") and
`crates/reg-core/src/manifest.rs`. A steward's data manager runs it by hand; no agent
and no network reach MONA, so the script is one self-contained file that gets uploaded
with the orders. Run steps are in [README.md](README.md).

## Shape

- **One file, base R plus DBI, odbc and jsonlite, and a writer per format.** R is >=
  4.2, but on MONA it runs in code page 1252, not UTF-8 (R 4.6.2 ucrt, probed
  2026-12-02, #2727), so nothing assumes the native encoding: the script is ASCII, a
  name reaches SQL Server as `NCHAR()` code points ("SQL"), and the JSON and CSV it
  reads and writes are UTF-8 bytes, read with their strings marked UTF-8 and written
  from `enc2utf8()`. jsonlite parses the manifest; a hand-written JSON parser would be
  more code to trust than the dependency. haven writes `.dta` and arrow writes
  `.parquet`: both formats are binary with type metadata, which no hand-written writer
  should reproduce.
- **It installs its own packages.** A batch server can lack them, and MONA's CRAN mirror
  and library path are already in R's options. So the run starts by installing whichever
  of DBI, odbc and jsonlite is missing, with plain `install.packages(pkg)` into R's
  default library (`.libPaths()[1]`); it never adds a library path, and installs only
  when that library is writable and a CRAN mirror is set (otherwise `install.packages`
  would prompt for a personal library or a mirror). One still missing after that ends
  the run with exit code 2 and a console line naming the package, before any order is
  read, since no order ran. The install
  runs when the script runs, which for this script is when it is sourced: sourcing it is
  running it. haven and arrow are installed the same way, but per order and only for the
  format that order needs, so a MONA without arrow still runs `.dta` and `.csv` orders;
  one still missing fails that order with exit code 2. The export gate carries the same
  helper (`reg_export_gate/DESIGN.md`, "The R file"), since each file is uploaded alone.
- **One generic script, one steward file.** The steward id, the export root and the ODBC
  connection arguments are a closed JSON file the steward repository keeps
  (`extract-config.json`, or the path in `REG_EXTRACT_CONFIG`), read after the package
  install, so every steward runs the released `extract.R` unchanged (SWECOV move, R11).
  A missing or malformed file is exit code 2 before any order. The tests write their own
  file; there is no other override. The file's optional `census` object is `census.R`'s
  ("Census"), which `extract.R` accepts and ignores. Each connection sets
  `SET LOCK_TIMEOUT` to ten minutes (`LOCK_TIMEOUT_MS`, `shared.R`): SQL Server's
  default waits for a lock forever, and a census query blocked behind another session's
  lock ran 90 hours on MONA (2026-12) with no output. A query blocked longer fails like
  any other (error 1222); a long scan that is running is never cut short.
- **ODBC Driver 18 for SQL Server or later** (maintainer, 2026-12-07). A connection
  through another driver is refused at connect (exit 2), naming the driver, its
  version and the `odbc` setting to change (`DBI::dbGetInfo()`: the driver library
  must be `msodbcsql`, major version 18 or more). The legacy Windows "SQL Server"
  driver that MONA's DSNs name failed a row whose long column (`varchar(max)` and the
  like) came before an ordinary one (SQLSTATE 07009, P1105 2026-11-24), and describes
  `date`, `datetime2` and `varchar(max)` as down-level types (`nvarchar(10)`,
  `nvarchar(19)`, `text`), which hides real view metadata drift. Driver 18 connects
  on MONA with its defaults (encryption on, no `TrustServerCertificate`; probe
  2026-12-07). There is no legacy path before v1.
- **One copy of what the scripts share** (#2680, #2984). `extract.R` and `census.R` are
  each uploaded alone, so neither can source a helper file on MONA. Their shared steward
  helpers (configuration, Driver 18, console, package install, SQL quoting and
  `sql_batch`) live in `shared.R`, copied between `shared.R: begin` and `shared.R: end`
  marker lines; their shared per-value SQL fact expressions (storage classes, dialect
  type maps and named shims for T-SQL and DuckDB, `period_key`, `year_expr`, `key_expr`,
  key-shape and date-encoding predicates, `null_predicate`, `lopnr_storage_ok`) live in
  `facts.R`, copied between `facts.R: begin` and `facts.R: end` marker lines into
  `extract.R`, `census.R` and `crates/reg-mock/src/describe_data.R` (`facts.R` emits
  plain SQL; `extract.R` and `census.R` double quotes for dynamic SQL at their own calls;
  dialect agreement is checked against `tests/testthat/facts-dialect-corpus.json`). The
  xtask test `runner_shared` checks every copy and fails when any differs, and
  `gate.sh regen` (`REG_META_BLESS=1`) rewrites them. The shipped scripts stay one
  download each; a sourced common file would add a second upload and the risk of a
  mismatched pair on MONA.
- **No dry run** (maintainer, 2026-10-21). A rerun of an unfinished order resumes it
  ("Resuming"), so a run is cheap to repeat. An order whose dated export folder
  already exists is refused before anything is touched: the coordinator moves or
  deletes that folder by hand (same-day reruns are rare).
- **Source or Rscript.** Under `source()` in an interactive session the script reports
  its exit code instead of quitting, since quitting would end the data manager's
  session. Under `Rscript` it exits with the code.

## The run

Every `<base>/orders/*.json` runs independently, in name order; the file stem is a name
the coordinator chooses (the name the steward site gives the file, such as
`commuting-and-earnings`, or one such as `P1234`) and names everything the order writes. An order writes into `<base>/export_data/<project>.partial/` and, once
complete, renames it to `<project>_<YYYY-MM-DD>/`, which must not exist yet:

1. Parse and check the whole manifest before touching the database: version, then mode
   and steward, then shape. The manifest, its provenance and every object the runner
   reads (files, columns, storage, row filters) are closed, so an unknown field there is
   a refusal. A column's `role` is read: one of `ordered`, `row_key`, `carried` and
   `manual`, and only a `manual` column may carry `declined`, a non-empty string. What
   the runner does not read (clips, findings, a column's `refs` and `slot`, the
   provenance ids) is only required by name: order files come from the
   catalog's writer, not by hand (maintainer, Q8, 2026-11-04). A field the order file
   writes as null is required and may be null (a timeless file's `delivery`, a storage
   `length`); a field it omits when empty is optional. `extract_format` is required: the
   runner has no default format. A column without an expected storage `type` is refused,
   since the storage check below needs one.
2. Plan the files: one per manifest file, named `<name>.<format>` (the catalog names the
   file after the physical table, [../crates/DESIGN.md](../crates/DESIGN.md), "MONA
   order file"), its columns in manifest order (ordered columns first, then held keys).
   A name outside slug spelling is refused, so a manifest cannot name a path; so are two
   files whose names differ only in case (MONA's file system would let one overwrite the
   other), a stem of the run's own logs, and a Windows device name (`nul`, `con`, ...),
   which would swallow the data. So is a file listing a column twice, or naming both a
   partition and a projection. A schema, table or column name is at most 128 UTF-16
   units, SQL Server's `sysname`.
3. Resolve every file before writing any: its table in the schema the order names, from
   `INFORMATION_SCHEMA.TABLES` (exactly one hit), then each column and the period
   column's `DATA_TYPE`, length, precision and scale. Names match byte-exactly
   (`Latin1_General_BIN2`). Each column's storage must equal the order's expected
   storage exactly: type, length, precision and scale, a null being SQL `NULL` and -1
   `max`. A drifted column is refused, naming the file, the column and both storages,
   never a value: the order was made against other holdings, and a drift is not
   permission to coerce. A view is also held against what it returns ("Stale view
   metadata", below, the census's query): the order was made from its declared types,
   so a stale view passes the storage check, and the casts to those types would cut
   grown text or round numbers that now have decimals. A different column count, or a
   difference in an ordered or filter column, is refused; the storage export then has
   to be pinned again and the order made anew. The row-filter column has no expected
   storage; its type is checked against the encoding (below). A column the format cannot hold is refused here
   too, before any row is read: for `.dta` and `.parquet` a SQL type outside the mapping
   below, for `.dta` a name it is written under that is not a Stata variable name (the
   order gives every such column a `stata_name`, so this is a backstop) or a full name
   longer than a variable label holds (80 characters).
4. Count, before writing any file, the rows each file's extract will write: one
   `COUNT_BIG(*)` per file with the file's own filter, through the same `sp_executesql`
   path as the extract ("Pre-count" below). Print the order's totals, its three
   largest files, the columns not in the size, the failed counts and how long the
   count took ("Console" below).
5. Extract each file with one `SELECT`, fetched in chunks of `fetch_rows` rows (the
   steward configuration's; 100,000 when it names none) into the order's one format
   (below) under `<name>.partial`, renamed to its own name once
   complete, printing one line per finished file. `run_log.csv` (file, rows,
   rows_counted, columns, filter, rows_without_period, bytes_written; the file name's
   extension is the format) gets each file's row as it finishes. `bytes_written`, the
   file's size on disk, is there to compare with the size estimate.

On success the folder is renamed and the order moves to
`orders/archive/<project>_<YYYY-MM-DD>.json`. On failure the order stays in `orders/`, the
console prints the failure (below, "Row values"), and the `.partial` folder keeps its
finished files: only the file that was being written and any `.tmp` copy are removed,
and a `.tmp` copy whose file is missing is renamed back, since it is then the only
whole copy. A refusal before the folder is opened (setup, or an existing dated
folder) touches nothing. After the error block a line says what is left, before the
`stopped` and `finished` lines ("Console"): the files the next run resumes, a complete folder to rename by hand (its rename failed), or a
published export whose order could not be archived. A run that is stopped
(Esc, Ctrl-C, a killed batch job) leaves the same folder plus that file's `.partial`
copy. Either way the folder name says the order did not finish, and the next run
resumes from it (#2630).

## Pre-count

The person running an order on MONA should know its size and likely run time before
the expensive part starts (#2624). The count runs in every order, after the manifest checks and table resolution and
before the first file is written, with no flag and no extra step, since a batch run takes no arguments; it is
information only and never gates, prompts or refuses.

- **What it counts.** For each manifest file, the rows its extract selects: the
  extract's own `WHERE` (one shared builder), so the count and the extract agree.
  `run_log.csv` keeps it as `rows_counted` beside the rows written (`rows`); the two
  differ only if the table changed during the run.
- **What it costs.** One `COUNT_BIG(*)` per file, which is a scan of the table, or of
  the view's query, under the filter. It reads no columns and writes nothing, so it is
  cheaper than the extract, but on a large view it is not free: it can add a
  noticeable share of the extract's time. No figure is measured: agents are never on
  MONA. The console reports how long counting took.
- **Size.** Rows times the column widths written in the order's format ("Types per
  format"): a `.dta` long 4 bytes, a double 8; Parquet's own widths before
  compression; a CSV field's usual text plus its comma; a string at its declared length.
  Parquet's figure is then scaled to the size on disk by one factor, 0.11, calibrated
  on P1105 (2026-11-24: 33 GB written against 300 GB estimated); `.dta` and CSV are
  written uncompressed. It is rough: a declared string length is a maximum, and a CSV
  number's text varies. P1105's files ran 0.4 to 5.7 times their estimate (5th to
  95th percentile); per-type factors did not narrow that to 2x, so the order total is
  the figure to plan by. Recalibrate when an order's total is off by more than 2x. A string with no declared length (`max`, `text`, `ntext`), and
  a CSV column of a type the table does not list, has no width: the console names
  those columns as not in the size. A file with no column of known width has an
  unknown size, not zero. The console shows the size as an estimate, `~33 GB est. on disk`,
and marks one that leaves such a column or file out with `+`.
- **Time left.** No throughput is known before the first rows arrive, so there is no
  time before the extract starts. During it, the rate is the cells (rows times
  columns) actually fetched per second so far in the order. The work left is each
  unfinished file's counted cells, less what the current file has fetched; a
  finished file drops out whatever its actual rows were, so a count that was off
  does not carry into later estimates. The rate is not shown before extracting has run
  five minutes: the first small files are mostly query overhead. A file whose count
  failed is left out of the time left. With no counted work left (the last file done, or only uncounted
  files left) no time is given, and a file's closing line comes after its
  `rows_without_period` count. A total over no estimate reads unknown, not 0. The rate ignores
  that text columns cost more than numbers, so the estimate settles as the run goes on.
  Rows count as written when fetched: a `.dta` file is written whole at its end (see
  "Memory"), and that write is not in the estimate.
- **Failure.** A count that fails (a driver error, an R error or warning) is listed in
  the count block, with its message in an error block ("Row values"), `rows_counted` is empty for that file, and the extract runs as
  it would have without it. The console lines of the pre-count and progress are
  formatted inside a guard too: a warning or error there (such as R's `OutDec` locale
  option clashing with a separator) drops the line, never the order. A run that passed
  before the pre-count still passes.

## Console

The coordinator follows a batch run by reading its `.Rout` file, where no line can
be overwritten, so the console prints few lines in fixed-width, ASCII-only columns
(#2631; trial on MONA, 2026-11-23). Durations are `h:mm`, an estimate has a `~`, and
a file is named without the order's format, which the header gives. Every line is
flushed as it is printed: R buffers a batch run's output, and the header otherwise
reached the `.Rout` only with the count block, minutes later.

```text
order P1234   136 files   parquet   -> export_data/P1234_2026-11-23
count      0:05   2,916,948,188 rows   ~33 GB+ est. on disk
  largest    table_c          1,183,402,551 rows   ~15 GB
             table_a              6,233,616 rows   ~99 MB
             table_b                912,004 rows   ~9.7 MB+
  not sized  table_d          COLUMN_X (varchar(max))
  failed     none
extract                          rows       size  elapsed     left
    1/136  table_a          6,233,616      80 MB     0:03
   97/136  table_c     310,000,000 of 1,183,402,551  1:05    ~3:10
   97/136  table_c      1,183,402,551      81 GB     1:16    ~1:02
done   136 files   2,916,948,188 rows   171 GB   4:12   exit 0
finished   1 order   0 failed   exit 0
```

- **One line per finished file**: its place among the order's files (kept files of
  a resumed run first), rows written, size on disk, time since extracting began and
  the time left. No line when a file starts.
- **A long file** gets a progress line in the same columns once it has run five
  minutes, then at most every five minutes, so a file of a billion rows does not look
  hung.
- **A failure** takes the file's row, `FAILED (exit code N): reason`, followed by the
  error block, what is left ("Resuming") and a closing line in `done`'s place:
  `stopped   132 of 136 files   <rows>   <size>   2:07   exit 8`. The first failure is
  the one reported: a warning or error raised while the order stops (closing a file,
  clearing a database result) is listed in the error block as `also, while stopping:`
  and cannot replace it. On MONA (2026-11-24) such a warning, `Result already
  cleared`, hid the fetch error that stopped P1105.
- **The last line** of every run is `finished   <n> orders   <m> failed   exit N`, or
  `finished   exit N` when the run stopped before any order: the exit code the batch
  job ends with, printed in an interactive session too, where the script does not
  quit.
- **A filtered file with no rows** gets a line after the count and again after it is
  written: `<file>: no rows pass its code filter and period. Check how the codes are
  written (for example with or without a dot).` A code spelled otherwise than the
  delivery writes it selects nothing without an error. The line holds no count or
  value, and the run still exits 0: a rare code may have no rows in a year. It does
  not catch a filter of which only some entries are misspelled; the order check warns
  of those.
- **A column the project names by hand** (role `manual`, [../crates/DESIGN.md](../crates/DESIGN.md),
  "Manual columns") gets a line under the header (and the resume line), before the count:
  `manual     BirthDay   3 files   not in the catalog; check that the approval covers it`,
  with ` (a person or unit number)` after the name when the column is a löpnummer
  (`lopnr`), and, when the steward declined to offer it, a second line quoting its reason:
  `           the steward declined to offer this column: <reason>`. It is printed with
  `note()`, never as an R warning, which would fail the order; `run_log.csv` is
  unchanged, since a new column there would break resume. The catalog does not describe
  the column, so this line is the data manager's cue to check the approval covers it.
- **A resumed run** says so under the header, before the count, which can take
  minutes: `resume     an earlier run left 132 files finished in P1234.partial;
  counting rows to check them`. After the count, `resume     132 of 136 files kept
  from an earlier run` says how many stand.
- **The count block** keeps each file's count out of the console: `run_log.csv` has
  it (`rows_counted`).

## SQL

The script is ASCII. Non-ASCII identifiers sent as R string bytes fail on MONA, so every
name reaches SQL Server as an `nvarchar` expression of `N'...'` runs and `NCHAR(n)` code
units, which is a value and never SQL text. The `SELECT` is assembled server-side from
`QUOTENAME()`d names and run by `sp_executesql`; the filter bounds are its parameters,
bound from R. Its text is appended to the batch's `@sql` a few terms per statement
(`shared.R`, `SQL_TERMS`), for both scripts: one expression joining every term is a `+`
chain as deep as the terms are many, and a wide table's census `SELECT` reached SQL
Server's stack limit (SQLSTATE 42000, MONA 2026-12-02).

A filter keeps a row whose period value lies in any range (OR), comparing at the
encoding's grain:

  | Encoding   | Column types                  | Compared value                              | Bound       |
  | ---------- | ----------------------------- | ------------------------------------------- | ----------- |
  | `year`     | int, float, decimal, varchar  | `TRY_CAST(col AS bigint)`                   | `YYYY`      |
  | `yyyymm`   | int, float, decimal, varchar  | `TRY_CAST(col AS bigint)`, a calendar month | `YYYYMM`    |
  | `yyyymmdd` | int, float, decimal, varchar  | `TRY_CAST(col AS bigint)`, a calendar day   | `YYYYMMDD`  |
  | `date`     | date, datetime2, varchar, ... | `TRY_CAST(col AS date)`                     | the ISO day |

A bound is the ISO day truncated to the encoding's digits, which is the contract's
widening: a finer bound covers its whole year or month. `date` compares days, so a
datetime keeps every time of a bound day. Blank text reads as NULL (SQL Server would cast
it to 1900-01-01 or 0), and so does a `yyyymm` that is not six digits naming a calendar
month (`201813`) and a `yyyymmdd` that is not eight digits naming a calendar day
(`20170230`). Text is checked as written (`0201801` is no month, `099912` is one), a
number by its range; the digit count comes first, as style 112 would read `180101` as a
day. A fractional number (`20180101.5`, tested exactly in the column's own type with
`col = ROUND(col, 0, 1)`) reads as NULL under any integer encoding. A NULL or unparseable period value
matches no range and is left out of a filtered file, unless the filter has `keep_undated`
(a request for the whole delivery,
[../crates/DESIGN.md](../crates/DESIGN.md), "Order file"): the `WHERE` then also takes a
NULL value, and `filter` in `run_log.csv` says `OR no period`. A second query counts those
rows, left out or kept, for `run_log.csv` (`rows_without_period`, an aggregate, empty for
an unfiltered file). The filter and the count read the same value. Another type for
an encoding (a date column read as `year`) is refused before any query rather than
guessed.

**Manual columns** (2026-12-17; [../crates/DESIGN.md](../crates/DESIGN.md), "Manual columns").
A column of role `manual` has a null `variable` on its references and may carry
`declined`. It is selected, checked for storage drift and written by its server storage
like any other: the stated type is never read on MONA. The only difference is the
`manual` console line ("Console").

**Spell overlap** (#2608; [../crates/DESIGN.md](../crates/DESIGN.md), "Spell overlap").
`row_filter.end_column` names a spell table's end. A range then keeps
a row when `start <= to` and (`end IS NULL OR end >= from`), the end read by the same
`period_key` as the start, so blank or unreadable text is NULL, an open spell, and kept.
An absent bound drops its test; a range without `to` tests `start IS NOT NULL`, so a
NULL or unreadable start is left out, unless `keep_undated`, and counted in
`rows_without_period` as for any filtered file. The end column's type is resolved after the
start's and checked against the encoding the same way. Each bound is still one parameter (`to` against the start,
`from` against the end), so the 2,100 count with a code filter is unchanged; the
code filter is ANDed as before. `filter` in `run_log.csv` names both columns
(`Start-Stop (yyyymmdd): 2019-01-01..`). An `end_column` naming the period column is
refused at the manifest check.

**Code filter** (#2604; [../crates/DESIGN.md](../crates/DESIGN.md), "Row filters by
code"). `code_filter` goes in the one `WHERE` the extract and the pre-count share:

`code_filter = {column, codes[], prefixes[]}` is ANDed with the period filter. Each
entry is a bound parameter: `col = @pN` for a code (`varchar` or `nvarchar` like the
column, `bigint` on integer and float storage, each bound as text), `col LIKE @pN` for a prefix, the bound value being the
prefix with `[`, `%`, `_` escaped as `[[]`, `[%]`, `[_]`, then `%`. Terms are ORed. It
compares under the column's own collation, so an index on the column serves it.
Entries outside printable ASCII or longer than 64 characters, more than 1,000 entries, and
more than 2,100 parameters with the period bounds are refused at the manifest check (the
order never writes them). The column's storage is checked like the period column's:
`char`, `varchar`, `nchar` or `nvarchar`, or `tinyint`, `smallint`, `int` or `bigint`,
which takes exact codes of at most 18 digits only, or `float`, which takes those below
2^53 in magnitude; anything else is refused before any query. A column marked `lopnr` is refused: a key is not a code. `rows_without_period` counts rows that pass the code filter and lack a period
value. `filter` in `run_log.csv` names the code filter after the period filter
(`ATC: 1 code, 2 prefixes`); `rows` is the rows kept. On a column the order marks `packed`
(its separator), an entry matches any code of the value:
`CAST(@s AS max) + v + @s + N'.' LIKE '%' s c s '%'` for a code,
`CAST(@s AS max) + v LIKE '%' s p '%'` for a prefix, the separator `@s` bound once more
and counted toward the 2,100 ([../crates/DESIGN.md](../crates/DESIGN.md), "Packed
columns"). `v` is `RTRIM(col)` on `char` and `nchar` storage, which drops their padding,
and the bare column otherwise. The `CAST` to `varchar(max)` or `nvarchar(max)` keeps a
full-width value from being truncated at 8,000 bytes; the `N'.'` keeps the separator
after the last code, since `LIKE` ignores the trailing blanks of its expression. No index serves such a
term. A packed column must be `char`, `varchar`, `nchar` or `nvarchar`, and an entry
holding the separator is refused at the manifest check.


## CSV

Header row of the manifest's column names. Numbers in fixed notation to 15 significant
digits (a float id never prints as `1e+15`); `bigint` is read as text and `decimal` and
`numeric` are fetched as text, so an 18-digit key never passes through a double. `char`,
`varchar` and `text` are fetched as `nvarchar`, so they arrive as UTF-8 whatever the
client code page. In every format `char` and `nchar` are fetched with `RTRIM`, without
the blanks SQL Server pads them with: code that compares or merges `0180` would
otherwise miss `0180 ` without an error (the mock writes no padding). A value of blanks
only is `""`; text that is still not UTF-8 fails the order. `bit` is 0/1, days
`YYYY-MM-DD`, date-times `YYYY-MM-DD HH:MM:SS` and every fractional digit SQL Server
holds, trailing zeros dropped (legacy `datetime` at its displayed milliseconds), NULL an
empty field. A text field is quoted only when it must be: when empty (so it differs from
NULL), or holding a quote, comma, line break or edge whitespace. Lines end in LF. Rows
come in the server's order: there is no `ORDER BY`, which would sort whole registers for
nothing.

## Types per format

The researcher picks one format per project (`extract_format`,
[../crates/reg-core/DESIGN.md](../crates/reg-core/DESIGN.md)); the order carries it and
every file of the order is written in it. The project must state one. CSV keeps every value
as text but its reader guesses the types back, losing a leading-zero code, a date or a
large id. What each SQL type becomes:

  | SQL type                                                   | R value fetched | `.dta` (format 118)                       | `.parquet`             | `.csv`                |
  | ---------------------------------------------------------- | --------------- | ----------------------------------------- | ---------------------- | --------------------- |
  | `tinyint`, `smallint`, `int`                               | integer         | long; above 2147483620 refused            | int32                  | digits                |
  | `bigint`                                                   | text            | double `%20.0g`; at or above 2^53 refused | int64                  | digits                |
  | `decimal(p, s)`, `numeric(p, s)`, p <= 15                  | text            | double `%20.0g`                           | decimal128(p, s)       | the decimal as text   |
  | `decimal(p, s)`, `numeric(p, s)`, p > 15                   | text            | str (exact digits)                        | decimal128(p, s)       | the decimal as text   |
  | `float`, `real`                                            | double          | double; beyond Stata's range refused      | float64, float32       | 15 significant digits |
  | `bit`                                                      | logical         | long 0/1                                  | bool                   | 0/1                   |
  | `date`                                                     | text            | `%td` day                                 | date32                 | `YYYY-MM-DD`          |
  | `datetime`, `datetime2`, `smalldatetime`                   | text            | `%tc`, cut to the millisecond            | timestamp(us, UTC), cut to the microsecond | `YYYY-MM-DD HH:MM:SS[.f]` |
  | `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`    | UTF-8 text      | str or strL; NULL as `""`                 | string                 | text                  |
  | `time`, `datetimeoffset`                                   | -               | refused at resolve (7)                    | refused at resolve (7) | refused at resolve (7) |
  | any other (`money`, binary, ...)                           | as odbc returns | refused at resolve (7)                    | refused at resolve (7) | as text               |

An SCB löpnummer column (the order's `lopnr`, [../crates/DESIGN.md](../crates/DESIGN.md),
"SCB löpnummer columns") is written as `bigint` whatever its storage: int64 in Parquet,
digits in CSV, and in `.dta` a double `%20.0g`, refused at or above 2^53. Its storage
must be an integer, a decimal, a double-precision `float` or text, as the holdings
compiler requires (else exit 7 before any row is read): a `real` (`float(1..24)`) has
already merged distinct keys above 2^24.

Choices behind the table:

- **An SCB löpnummer is int64, whatever MONA stores** (#2648, maintainer 2026-11-24). MONA
  stores one person key as `int`, `bigint`, `decimal`, `float` or text, differing between
  tables and even between years of one table, and a careless cast (a double to text gives
  `123.0`) breaks a join silently. The value is read in its storage type and converted
  in R: an integer as it is; a `decimal` or a `float` only when whole (a `float` below
  2^53, above which it may have rounded in storage); text only when digits with an
  optional minus (a `char` or `nchar` column arrives without its padding, as above;
  no other whitespace is removed). Leading zeros are dropped. Any
  other value, or one beyond int64, fails the order (exit 8) naming the file, the column
  and how many such values the fetched chunk holds, never a value. `.dta` follows the
  `bigint` rule below: Stata has no 64-bit integer, and a double holds every
  pseudonymised key exactly. A holder's own serial is not marked and keeps its type.

- **Never round, never cut**, with one exception below (a date-time's fraction). A
  value a `.dta` file cannot hold exactly fails the order (exit 8) naming the column,
  never a value; a column whose type or name it cannot hold fails before any row is
  read (exit 7). The refusal names `parquet` and `csv`, which hold everything.
- **`bigint` is a double in `.dta`.** Stata has no 64-bit integer. A double holds every
  integer below 2^53 (about 9 \* 10^15) exactly, which covers every pseudonymised
  `LopNr` and a 12-digit personal or organisation number, and a numeric id merges like
  SCB's own Stata deliveries. The alternative, a string, never refuses but makes every
  id a `destring` away from a merge with other numeric-id files. The value is checked
  after parsing, so one that rounded on parse is still caught (a value at or above 2^53
  parses to at least 2^53).
- **A decimal goes by its declared precision**, a schema fact, so a column's Stata type
  never depends on its rows: up to 15 digits fit a double, a wider decimal stays exact
  as text. Parquet keeps decimal128 at the column's own precision and scale.
- **Dates and date-times are fetched as ISO text** (`CONVERT` styles 23 and 121).
  Read raw, ODBC Driver 18 returns a `datetime` as an R date-time whose fraction
  carries float error (`13:45:06.787` as `13:45:06.786999`, MONA probe 2026-12-07),
  and a `CAST` of `datetime` to text is `Jan  1 2026  4:33PM`. The runner reads the
  text: a date-time is a time of no zone, written as UTC. A `.dta` `%tc` value is whole
  milliseconds since 1960, computed exactly. CSV keeps every digit, trailing zeros
  dropped. Likewise text is fetched as `nvarchar` (read raw, `varchar` holding a
  Latin-1 `Å` arrives as an invalid string) and `decimal` as text (read raw, a
  `decimal(18,0)` arrives as a double and loses digits).
- **A time finer than the format holds is cut, and the console says so.** `datetime2`
  holds 100 ns and system timestamps usually fill all seven digits; Parquet's
  timestamp holds a microsecond and Stata's `%tc` a millisecond. Refusing them would
  fail nearly every `datetime2` column, so the fraction is truncated (never rounded,
  so a time never moves into the next second or day), and each column that lost a
  non-zero digit gets one console line after its file: `<column>: fraction cut to us
  in N values` (`ms` for `.dta`). It is the format's limit, not the runner's; an order
  that needs every digit is ordered as CSV (coordinator review, 2026-11-23). Legacy
  `datetime` counts in 1/300 s ticks; it is written at its displayed millisecond
  precision (style 121), as SQL Server shows it.
- **Text NULL is `""` in `.dta`.** Stata has no missing string, and reads an empty
  string as missing. CSV and Parquet keep NULL apart from `""`.
- **Stata limits.** Format 118 (Stata 14 and later) is UTF-8 with 32-character names and
  strL for text over 2045 bytes. A column whose name is not a Stata variable name is
  written under the column's `stata_name`, the order's alias
  ([../crates/DESIGN.md](../crates/DESIGN.md), "MONA order file"), with its full name as
  the variable label. Only a column that is not a Stata variable name has an alias, and
  no two columns of a file are written under one name, or the order is refused (exit 6).
  `%tc` holds milliseconds: a `datetime2`'s finer digits are cut and counted (above).
- **Memory.** CSV and Parquet stream one chunk of `fetch_rows` rows at a time. A chunk
  is written in row slices of at most 1 GB of text per column (Parquet) or per slice
  (CSV), since an arrow string array and an R string hold under 2 GB; a Parquet row
  group is one slice, split again at arrow's own cap (1,048,576 rows in current
  versions). Peak memory is the fetched chunk plus its converted copy, so it grows
  with `fetch_rows` times the width of the file; the steward sizes `fetch_rows` for
  the machine the runner runs on. haven cannot append, so a `.dta` file is collected whole and written once: the
  ceiling is MONA's RAM for the order's widest file (`simplify:` in the script).

The type table is verified by the manual run on MONA (see Tests); a long (`%12.0g`) and
a double (`%20.0g`) differ in the `.dta` display format.

## Resuming

Run one `extract.R` at a time per order: two runs of the same order share its
`.partial` folder, and nothing locks it (a coordinator rule, not code).

An unfinished order's folder, `<project>.partial/`, holds its finished files, `run_log.csv`
with a row for each, and `order.json`, a copy of the order that ran. The next run of
the same order number reads both after the pre-count and keeps a finished file only if
its whole manifest entry is identical to the new order's (the format too, through the
file name), it is listed in the log, and its source now counts the rows it was written
with. Everything else in the folder is removed before extracting, a `.partial` file
included, and the kept files are not extracted again. The pre-count is the only check
on the source: a resume assumes the source tables did not change between the runs in a
way that keeps their row counts. A count that fails keeps nothing for that file. A
missing or unreadable `order.json` or log keeps nothing. `order.json` is removed when
the order completes.

Resuming works only within one runner version: a log whose columns differ (written by
another version) is unreadable, and the console says so before its files are cleared,
`run_log.csv is from another runner version: N finished file(s) will be extracted
again`. There is no compatibility path before v1 (coordinator review, 2026-11-23).

`run_log.csv` and `order.json` are written to a `.tmp` name and renamed over the old
copy, so a readable checkpoint is always there (where the share refuses to rename over
a file, the old one is removed first, and a run stopped in that moment resumes nothing).
Keep-or-delete is decided from one listing of the folder's regular files by exact
name. When the order completes, the folder must hold exactly the order's files, the
log and `order.json`; then `order.json` is removed and the folder renamed to its dated
name. If that name already exists the order is refused, at the start of the run and
again here, and the `.partial` folder stays resumable. A rename that fails reports
its value rather than a warning, so the fallbacks above run and are not turned into an
exit 8 by the order's warning rule.

The unit is the file: a file of a billion rows that fails at the end is written again
whole.

## Row values

Everything the runner writes stays on MONA: the extract files are microdata, and only
approved aggregates leave MONA. `run_log.csv` holds file names, counts and manifest
fields only.

The console (and a batch run's `.Rout`) can hold row values too. A failure prints its headline (exit
code, the file, what failed, a driver error's SQLSTATE) and then, between marker lines
whose header says the text may contain row values and must not be copied off MONA, the
underlying message in full: the driver's message (SQL Server's conversion errors quote
the offending value) or the R error's, with the runner functions it was raised in. A
failed count prints the same block. Before 2026-11-23 these messages were withheld, and
a failed order showed only an error class, which left the data manager unable to
diagnose a failure on MONA (P1105 trial). Like the extract, the console stays on MONA:
the error block must not be copied or screenshotted off it, which is the data
manager's responsibility (coordinator, 2026-11-23). An R warning during an
order still fails it (R warns when it cannot translate a string, so a value may have
changed), and prints the warning in the same block.

The manifest decides which tables and columns are read: nothing checks it against an
allowlist or the project hash. The data manager's review of the order, and the catalog
that wrote it, are the control on what is extracted.

## Exit codes

Stable; the process exits with the code of the first order, in name order, that failed.

  | Code | Meaning                                                                                                                                         |
  | ---- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
  | 0    | every order extracted (or no orders)                                                                                                            |
  | 2    | setup: a package not installable, no `orders/` folder, no connection, no archive                                                                |
  | 3    | the order is not JSON                                                                                                                           |
  | 4    | `version` is not 9                                                                                                                              |
  | 5    | `provenance.mode` is not `steward_holdings`, or another steward's order                                                                         |
  | 6    | malformed manifest: unknown or missing field, bad value, unsafe file name, a null storage type                                                  |
  | 7    | a table not in its schema, a missing column, storage drift, a stale or undescribable view, a wrong period type, a column the format cannot hold (SQL type, `.dta` name, label) |
  | 8    | a query or a file write failed, or a value the format cannot hold exactly                                                                       |

## Census

`census.R` collects, on the platform, every database fact a steward's holdings build
needs, in one incremental pass (#2680, maintainer rulings 2026-11-27). Which facts those
are, which steward field each fills and which build step reads it is the fact list in
[../crates/DESIGN.md](../crates/DESIGN.md), "Steward facts". This section is the
platform side.

- **A separate script beside `extract.R`**, uploaded alone and sharing the steward's
  `extract-config.json`: its `base`, its `odbc` connection and a `census` object (COS
  ruling 2026-11-27), which `extract.R`'s closed config check accepts and ignores. The
  steward helpers (`shared.R`) and the per-value SQL fact expressions and storage rules
  (`facts.R`: `period_key`, `year_expr`, `key_expr`, key-shape and date-encoding
  predicates, `lopnr_storage_ok`) are not mirrored by hand: both scripts carry both
  blocks ("Shape"). The int64 reading of text keys, which `extract.R` does in R
  (`lopnr_digits`), is restated in T-SQL here and named where it is. The same ASCII
  rule holds: names reach SQL Server as `NCHAR()` expressions through `QUOTENAME` and
  `sp_executesql`, never spliced into SQL.
- **Settings.** The `census` object is closed: `delivery` (below), `schemas` and
  `types` (`VIEW`, `BASE TABLE`), optional `exclude_prefixes` (object names left out,
  matched exactly, such as SWECOV's archived `x_` views), optional `stable_schemas`,
  selected schemas whose objects the holder never redefines in place ("Fingerprint and
  reuse"; steward knowledge, such as SCB's `dbo` in P1105), optional `keys`, the
  declared row keys as physical columns per table, each column with its `lopnr` mark,
  optional `periods`, the declared period columns, each `{schema, table, column,
  encoding}` with one of `extract.R`'s encodings, optional `lopnr`, the columns the
  steward's `[[lopnr]]` entries mark, each `{schema, table, column}`, and optional
  `packed`, the columns its `[[packed]]` entries mark, each `{schema, table, column,
  separator}`. The holdings build report lists all four (`census_keys`,
  `census_periods`, `census_lopnr`, `census_packed`, "Steward facts" in the crates
  design) and the steward copies them in. `keys` alone does not cover the marks: a
  key lists the columns of a declared row key only, and a `[[lopnr]]` column outside
  every row key (SWECOV's workplace and organisation keys beside the person key) is
  in `lopnr` alone. A malformed object, a key, period, lopnr or packed column on an
  object the selection does not hold or naming a column it lacks, or a period encoding the
  column's storage cannot be read under (`extract.R`'s refusal), is exit 2 before any
  scan.
  Output goes under `<base>/census/`, so the census needs no path setting of its own.
- **Views first, no lineage** (ruling 2). The census profiles the objects researchers
  order: the views, and a base table only where no view covers it. That is the steward's
  export selection ("Physical possession" in the crates design: every exported object is
  held), so the one selection chooses both what the storage export lists and what the
  census profiles. Selection stays structural, never a content decision. No view column
  takes a fact from the base column it reads: each object is profiled as researchers
  see it. On SWECOV all 1,833 exported objects are views.
- **A profile per column, chosen by storage type, never by name.** An object's
  measures are `COUNT_BIG(CASE …)` aggregates in one `SELECT` beside its
  `COUNT_BIG(*)`. SQL Server allows 4,096 expressions in a select list; the census puts
  at most 4,000 in one query, so every SWECOV object is one scan and a wider one costs
  one more scan per 4,000. A scan's cost is per row: each measure is evaluated for every
  row, and the text measures are long string expressions (on MONA, 2026-12, about 10 to
  17 µs per text column per row: LISA's `Individ` views took 0:14 to 1:24 each as their
  text columns grew from 24 to 49, `Hreg_Reg_1993_2022`, 42 million rows, 6:14). So **only what the holdings build reads is
  counted** ("Steward facts" in the crates design); a fact for a later consumer (#2674's
  text-date field, a `.dta` order's 16-digit check) adds its measures when that consumer
  is built, and the next run counts them as a new measure version. And a column is
  profiled only for what the steward has declared of it (maintainer, 2026-12-07): the
  census discovers no key and no packed column. Which columns are SCB löpnummer keys
  is the catalog's identifier flags and the steward's `[[lopnr]]` ruling; whether a
  column holds several codes is the documents' (a comma does not tell text from a
  separator), and packed columns are rare (mostly Socialstyrelsen's). Per column:
  - every storage: `nulls`, and in `census.csv` `values`, the non-null values, from the
    exact `rows` and `nulls` (a published 0 there means the column is empty, which
    `rows` and `nulls`, each rounded, cannot show);
  - on a key column (`keys`) or a `[[lopnr]]` one (`lopnr`), the int64 key shape.
    Numeric storage: `not_bigint`, values `TRY_CAST(… AS bigint)` refuses (on integer
    storage, `bit` to `bigint`, it is 0 by the type and recorded without SQL); `not_whole`
    (`decimal`, `numeric`, `money`, `float`, `real`), values with a fraction;
    `beyond_exact`, only on approximate storage (`float`, `real`), values at or beyond
    2^53 (2^24 for `real`), where distinct keys may have merged (an exact `bigint` or
    `decimal` beyond 2^53 is a valid int64);
    Text storage (legacy `text` and `ntext` read as `(max)`): `not_digits`,
    `leading_zeros`, `spaces` and `not_bigint`, `extract.R`'s int64 rule under
    `Latin1_General_BIN2` (so `[0-9]` is ASCII only and no collation reads a full-width
    hyphen as a minus): text is cast to bigint from at most 40 characters, a signed
    digit string with its leading zeros dropped (`TRY_CAST` of a (max) value over 8000
    bytes would fail the query), `spaces` ignores a `char` column's padding, which
    `extract.R` trims, and `leading_zeros` counts values that convert but are written
    without a leading zero (or `-0` as `0`), so two keys may collide;
  - date encodings, on a declared period column (`periods`) only, the one column the
    build reads them for, of numeric or text storage `period_key` reads: per encoding (`year`,
    `yyyymm`, `yyyymmdd`, and `date` for text), `not_read:<encoding>`, the non-null
    values that do not read under it (on a `(max)` column at most 40 characters, after its
    leading spaces, are read, as `extract.R` trims; a longer value reads as nothing: `TRY_CAST` and `TRY_CONVERT` of a `(max)` value
    over 8000 bytes fail the query). It counts failures, not successes, so a published
    0 says exactly that every value reads: a rounded count of values read could publish
    10 beside 10 non-null values when one of them fails. `extract.R` reads any whole
    number as a `year`, so the census also counts `not_year4`, the non-null values that
    are not a whole number of four digits, the shape a worklist can propose from.
    Text read as `date` follows the session's `DATEFORMAT` and language, as
    `extract.R`'s filter does; both run under the coordinator's login on MONA.
    Date and date-time storage needs no shape: it is its type;
  - separators, on a `[[packed]]` column of text storage (`packed`), for its own
    separator if it is a candidate the census names (`space`, `comma`, `semicolon`,
    `pipe`, `slash`, `plus`; another is not profiled, and the build lists the column
    as unprofiled): `empty_token:<name>`, the values holding it at the start or end or
    twice in a row (a `char` value without its padding): an empty code, which breaks
    the separator contract whatever the codes are, and on which the build refuses the
    entry. Nothing else is counted: `contains` and `not_split` (until 2026-12) served
    only the dropped `[[packed]]` proposals.

  A count that does not apply to the storage is absent. Observed values, minimums,
  maximums and value sets are never collected (ruling 2026-11-14: they go to project
  enrichment and mock data, never the public catalog).
- **Years present, for declared period columns only** (maintainer ruling 2026-11-27,
  the years a period column holds; COS 2026-12-02). The census publishes rows per year
  only for the columns its `periods` settings declare, read under the declared
  encoding through `period_key`, one measure per year present, named
  `year:<encoding>:<yyyy>` (four digits, zero-padded: `date` storage holds years
  before 1000) so the build can tell a stale declaration (a `201201` read
  as `yyyymm` is 2012, as `date` text it is 2020-12-01). A value that does not read is
  left out (its count is `not_read`), and under `year` only a value of four digits is
  a year label (text as written, so `02019` is none; `not_year4` counts the rest, and
  no value is in both). No column's years are inferred: their
  only consumer is the holdings build's `delivery` and `period_encoding` check of a
  declared period column, and a year label from any other column publishes a value,
  not a period: a birth year, or a code that parses as a month (`202501` in a
  codebook) or a year (a kommun's `1280`). Declared, a year label is the table's
  delivery period, not an attribute of a person. A spell table's declared column is
  its spell start (the start-year caveat is in "Steward facts"). The years are not known before the
  column is read, so after the profile query one more query per object counts them: an
  unpivot, `CROSS APPLY (VALUES (1, <year of column 1>), (2, …)) AS v(k, y)`, grouped by
  `v.k, v.y`, at most 4,000 columns per query. It is one scan per batch, with a long
  `(column, year, rows)` result; `GROUPING SETS` would need `GROUPING()` per column to
  tell a NULL year from another set's row. An object with no declared period column
  gets no extra scan.
- **Declared keys** (maintainer ruling 2026-11-27). Per declared key,
  `duplicate_rows`, the rows whose key tuple occurs more than once among rows with no
  NULL component, and `key_nulls`, the rows with a NULL component: a `GROUP BY` of the
  key columns, one more scan of that object, and the only measure that reads several
  columns together. It groups each column by the value the delivery holds, not the
  stored one: a column marked `lopnr` by `extract.R`'s int64 reading (trimmed, leading
  zeros dropped, a whole decimal or a double below 2^53 as its integer), so stored `001`
  and `1`, distinct in SQL, count as the duplicate they become in the file, and a value
  that reading refuses is NULL there and counts in `key_nulls`; other text byte for
  byte, as `extract.R` writes it (as Unicode under `Latin1_General_BIN2`: a binary
  collation on `varchar` first converts to its code page, which can merge characters a
  UTF-8 collation holds; plus its byte length, since
  SQL Server compares text with trailing spaces ignored even under a binary collation),
  and other storage as stored.
  A key's identity is its ordered columns with their marks, since a mark changes the
  grouping; `census.csv` writes it as JSON in the column field,
  `[{"name":"LopNr","lopnr":true},{"name":"Ar","lopnr":false}]`, which no column name
  can be mistaken for and a name holding commas does not break.
- **The state holds exact values and stays on the platform.** One JSON file per object
  under `<base>/census/state/`, named by the SHA-256 of its schema and name, never
  exported, printed in part or logged: the fingerprint, the delivery label, the
  server (`@@SERVERNAME`) and database name (an export root pointed at another server or
  database rescans), per column
  and measure the exact count and the measure's version, a view's run-time column
  types where it was described (below), the years (with the
  declared period columns they were read for) and the
  keys, and the status. It holds no row value. A file is written through a `.tmp` name
  after its object finishes, as `extract.R` writes its checkpoint ("Resuming"), so a
  run of many hours that stops resumes after the last finished object. One file per
  object, not one whole state: rewriting a state that grows with every object after
  each of SWECOV's 1,833 objects writes on the order of the square of its size. Exact
  values for every column, not only the ones a steward asked about, are what answer a
  later question (the 2026-11-26 prefix verdict) without a rescan.
- **Fingerprint and reuse** (ruling 3; maintainer ruling 2026-12-07). A rerun reads
  each selected object's state. An object that is new, whose state was taken under
  another label, server or database, that failed, or whose columns with their storage
  types (name, type, length, precision, scale, in order) or exact `COUNT_BIG(*)`
  changed, is scanned whole. The count, a scan of a view's query, runs only for an
  object whose state passed the checks before it. Otherwise the rule depends on the schema (maintainer, 2026-12-07):
  - **Stable schemas** (`stable_schemas`) are reused on their columns and row count
    alone, with no definition or run-time-type check. It trusts the holder's practice
    that an object there is never redefined in place: new data arrives as a new object
    under a new name (SCB's `dbo` in P1105). What it misses is an object redefined or
    rewritten in place with the same columns and row count, until the next delivery
    label rescans it.
  - **Other schemas** (a steward's own views) are reused when, for a view, its
    definition and its run-time column types are unchanged too. The definition is the
    SHA-256 of `OBJECT_DEFINITION` (`HASHBYTES`, metadata only; COS ruling 2026-11-27),
    so a view redefined with the same columns and rows is rescanned; where the login
    cannot see it (`OBJECT_DEFINITION` is NULL, as for SCB's views on MONA) it is
    recorded as none, and the types carry the check (option A, maintainer 2026-12-07).
    The run-time types are the view's columns as SQL Server compiles it now (below),
    which the state keeps: an unchanged definition over a changed base table returns
    other types. A view redefined to other values with the same columns, types and row
    count is missed when its definition cannot be read, until the next delivery label.
    A state from before 2026-12 has no run-time types, so such a view is scanned once
    more (`runtime types`).

  A reused object whose measure versions, declared keys and declared period columns
  match its state needs no query; otherwise only the measures whose version changed or
  that are new to it are counted, only the keys added are checked, and the years are
  read again when the declared period columns or the years' version changed. A measure
  no longer counted (fewer wanted than the state holds, such as a state from before the
  2026-12 measure cut) is dropped from the state without a scan, so an older census's
  finished objects are reused. A column newly declared (a key, a period, a `lopnr`
  or `packed` mark) adds its measures through the same partial scan, unless the state
  already holds them. An object in the state that
  the selection no longer holds is reported as dropped and its file deleted. A row
  count is read only when the rule needs it: a whole scan takes it from its own
  profile query, which selects `COUNT_BIG(*)` beside the measures.
- **Stale view metadata fails the object** (MONA, 2026-12). A view is not
  schema-bound: when its base table changes and the holder does not run
  `sp_refreshview`, its declared columns (`INFORMATION_SCHEMA`, `sys.columns`) no longer
  say what it returns, and a measure chosen by the declared type fails deep in its SQL
  (`dbo.CIS2020`'s `NgS1`, declared `varchar(200)`, returns `float`). So before any
  scan of a view, and before a view outside the stable schemas is reused, the census describes it:
  `sys.dm_exec_describe_first_result_set` of `SELECT *` from the view, the text built
  server-side from its `object_id` (no name passes through R), joined to its
  `sys.columns` by ordinal. A column whose name, type, length, precision or scale
  differs fails the object with `view metadata stale: <column> declared <type>, returns
  <type>; the holder runs sp_refreshview` and no scan. The query is `shared.R`'s, which
  `extract.R` runs on each view it reads ("Run", step 3); a view whose shifted columns
  keep their names and types describes as sound. This needs ODBC Driver 18 ("Shape"):
  under the legacy driver the described types were down-level (`date` as
  `nvarchar(10)`), which would fail hundreds of sound views.
- **The delivery label forces the rescan** (COS, 2026-12-01; it replaces the
  `REG_CENSUS_RESCAN=1` flag of the merged design). `delivery` names the delivery the
  database holds, and the coordinator changes it when a new one arrives. Each profile
  records the label it was taken under, and one taken under another label is pending,
  so a new delivery rescans every object, and a run that stops and is restarted still
  never reuses a profile from before the change, with no mark-all-stale pass and no
  flag to forget on the restart. `census.csv` records the label, and the holdings build
  compares it with the label in the pinned `extract-config.json`. Reason: a delivery
  with an unchanged schema writes a byte-identical storage export, so the export digest
  alone lets an old census pass beside a new delivery (Codex, #2691); a label bumped
  for the delivery refuses the build until that delivery's census is committed. A rescan
  within one delivery (an in-place rewrite suspected) is a new label.
- **The console says what ran and why.** A header line (database, label, objects,
  columns, keys, periods), then per object `scanning <schema.object> ...` before its first
  query, so a run that stalls names the object it stalls on (MONA, 2026-12: 90 hours
  with no line after the last finished object), and once it is done one line: `scanned` with its reason (`new`,
  `delivery`, `database`, `failed before`, `columns changed`, `rows changed`,
  `definition changed`, `runtime types`, `measure version`, `period changed`, `key changed`) and its time, or `reused`, then the dropped objects,
  then the totals and the `finished … exit N` line. It prints no count and no length: the
  exact values are in the state. A query that fails prints its SQLSTATE and the driver's
  message in the error block that stays on the platform ("Row values"), records the
  object as failed in the state and goes on; so does a query that waited ten minutes
  for a lock ("Shape", `SET LOCK_TIMEOUT`). Exit codes: 0, 8 when any object failed or
  a file could not be written, 2 for setup.
- **The census files are exported.** At the end of a run, and only then (a run removes
  the previous two as soon as it knows the export root, before it checks its `census`
  settings, and writes `census.csv` last, so
  a run that fails or stops leaves no census and a partial census is never exported),
  two files in `<base>/census/`, which go through the platform's
  normal export review and are committed to the steward repository as pinned inputs:
  - `storage_export.csv`: the nine `INFORMATION_SCHEMA.COLUMNS` fields the holdings
    reader reads, for the selected objects, so `inputs.storage_export` is unchanged. It
    is byte for byte what SWECOV's import of the hand-run query wrote: a header row,
    names and types quoted (quotes doubled), numbers bare, NULL empty, CRLF, UTF-8, in
    the database's own `ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`. That order
    is kept, never re-sorted in R: the holdings build's `storage_export:row=N` locators
    count it.
  - `census.csv`, the format the holdings build reads (and a steward mapping another
    metadata source writes, below), version 1. `#` lines first, among them
    `# census_version=1`, `# delivery=<label>`, `# database=<name>` and
    `# storage_export_sha256=<hex>`, the SHA-256 of the storage export written in the
    same run, which binds the two files. Then the header
    `schema,object,column,measure,count` and, per selected object in the storage
    export's order, its rows: `status:ok` (column and count empty) and `rows` (column
    empty); per column by ordinal its measures, sorted by name, with the published
    count; per declared key, sorted by identity, `duplicate_rows` and `key_nulls` with
    the identity in the column field. A failed object has one row,
    `status:failed:<SQLSTATE>` (`none` when the driver gave none), and no counts. Fields
    holding a comma, a quote or a line break are quoted; lines end in CRLF. A rerun with
    no change writes the same bytes: the file carries no date.

  They hold names, storage types and counts, no values and no lengths.
- **Disclosure: counts round up to 10** (maintainer ruling 2026-11-27, which amends the
  2026-11-25 one-model ruling for the census only). Every published count rounds up to
  the next multiple of 10, and a true 0 publishes as 0: 0 means none, 10 means 1 to 10.
  No cell key, no p-table, no salt. The counts describe values and columns (key shape,
  date shapes, separators), not people, and row and null counts are coarsened by the
  rounding. Rows per year are published only for declared period columns ("Years
  present"), so a year label is a table's delivery period, not an attribute of a
  person, and one view adding a person to another cannot reveal that person's birth
  year. What remains is the rounding rule's accepted residual: on an object of a few
  known rows a positive count (`duplicate_rows` on a two-row view) still says
  something about those rows. So a published 0 is exact, which is
  what a verdict needs: under the cell key a true 1 to 5 could publish as 0, and a 0 did
  not establish that no key failed (the 2026-11-26 key check). For the same reason
  overlapping objects (a view and the base table it reads, or a UNION ALL view and its
  yearly tables) are no longer a reason to avoid views. Research output through the
  export gate keeps the cell key (`reg_export_gate/DESIGN.md`): its noise has mean 0
  and blocks differencing between overlapping outputs.
- **SQL Server 2022 on MONA.** No `REGEXP_LIKE`: shapes use `LIKE` with `[0-9]` classes
  under `Latin1_General_BIN2` (ASCII digits only), `LEN` (which ignores trailing
  spaces), `DATALENGTH`, `CHARINDEX`, `UNICODE`, `PATINDEX`, `TRY_CAST` and
  `TRY_CONVERT`, as `extract.R` does.
- **Generic.** Nothing in the script names a steward, a register or a column pattern. A
  steward whose holder gives metadata another way (IFAU's documentation API,
  `ifau-steward/DISCOVERY.md`) maps that source onto the same fact list and writes the
  same `census.csv` format (COS ruling 2026-11-27), so the holdings build has one reader.

**Workflow per delivery.**

1. A delivery arrives on the platform.
2. The coordinator sets a new `delivery` label in the steward's `extract-config.json`
   and runs `census.R`; an interrupted run is restarted unchanged and resumes.
3. The storage export and the census file pass the platform's export review and are
   committed to the steward repository with the new label, pinned (`reg-build pin`).
4. The holdings build reads them. An existing `[[lopnr]]` or `[[packed]]` entry the census
   contradicts refuses the build. Everything else is a worklist: period encodings that
   do not read, years that disagree with `delivery`, duplicate keys, objects without a
   current profile, keys not yet checked and marked columns not yet profiled, with the
   `census_keys`, `census_periods`, `census_lopnr` and `census_packed` lists to copy
   into the settings ("Steward facts" in the
   crates design). A reviewed steward PR commits the entries it accepts; nothing is
   applied automatically (ruling 5).
5. `reg-build diff --holdings` against the previous build shows what changed.

**SWECOV's one-off evidence** (ruling 4). Of swecov-steward's files, only
`mona/key_check-2026-11-26.csv` is a stored database result. Its other database facts are
conclusions written into ruling text (`series/*.toml`, `scope.toml`,
`SOS_2026_REFRESH.md`): empty columns, period columns and their encodings, row counts
that show one extract contains another, the years of the Socialstyrelsen views, one
household key's uniqueness. Its root `*-evidence` files rest on the storage
export, documents or rulings, not on queries. The first census run re-derives what it
can measure: the key check (`[[lopnr]]` evidence then cites the census file), the empty
columns, the years present, the declared keys' uniqueness, and the encodings of the 179
declared period columns, which record no evidence today (three of them, an `int` and a
`float` holding dates and a `char(4)` year, need the values' shape, not the storage
type). A diff compares them with the old evidence; once they agree, the key check CSV is
deleted and the conclusions cite the census file. A disagreement is a finding about the
data, decided in review, never smoothed over. Conclusions across columns stay as rulings
("Steward facts" in the crates design). The census's storage export replaces
swecov-steward's `tools/storage_export.sql` and `tools/import_storage_export.py`.

**Tests.** The testthat suite covers the census settings refused before the database
and the published rows built from given true counts (rounded up to 10, a true 0 kept, no
length); the SQL is checked by hand on MONA. The script runs only when evaluated in the
global environment (`Rscript`, `R CMD BATCH`, `source()`), so the test loads its
definitions with `sys.source()` into another.

## Tests

Process-level, run by `scripts/gate.sh r` and CI's `r` job (or narrowed by hand with
`Rscript -e 'testthat::test_dir("reg_mona_runner/tests/testthat")'`): the script runs
under `Rscript` against an export root with no database, and tests read the exit code,
the console and the export folder. The suite has one case per refusal code that fires
before the database (2 to 6) and needs no SQL Server. `census.R`'s two cases are
described under "Census", and `test-facts-dialect.R` checks `facts.R`'s DuckDB shims
against `facts-dialect-corpus.json`.

Extraction is not in the automated suite: no test requires a SQL Server. It is verified
by a manual run on MONA with real code and real orders, covering the formats, the
filters and file topology, and refusals 7 and 8.
