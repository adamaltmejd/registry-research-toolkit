# Export gate on MONA

`export_gate.R` is the last step of an analysis pipeline on MONA. The pipeline writes
true figures and cell keys; the gate checks them against a fixed schema and disclosure
policy and, only if everything passes, writes the published figures itself, with a
`receipt.json`, into an export folder: every count from its true persons and cell key,
every figure on fewer than 10 true persons suppressed (null), every statistic rounded to
4 significant digits. It never exports the pipeline's own files: only values it wrote
leave. If anything fails, the export folder stays empty and a report says which rule
failed and where, never a value. Rationale and formats: [DESIGN.md](DESIGN.md).

These steps are a MONA trial with the toolkit's default schema, `aggregates`: persons
by year and group, and a mean per year. A real project gets its pipeline, key store and
gate files from the plugin's `project-setup` skill.

## 1. Files to bring

From this folder of the toolkit:

```text
export_gate.R                         the check (version in its EXPORT_GATE_VERSION line)
schemas/aggregates.schema.json        which files and columns the export may hold
schemas/aggregates-min10.policy.json  the disclosure policy: cell key, floor of 10, 4 digits
```

Upload all three unchanged; MONA's upload accepts `.json`. Do not paste their contents
into a new file: the receipt records each file's SHA-256, and pasting can change the
bytes (line endings).

## 2. Folders on MONA

Put everything in one project folder:

```text
export_gate_trial\
  export_gate.R
  aggregates.schema.json
  aggregates-min10.policy.json
  staging\          the pipeline writes its output here; the gate only reads it
  export\           appears only when the check passes: the gate's files plus receipt.json
  .diagnostics\     the gate's report and review; stays on MONA, never exported
```

## 3. Preflight

The gate needs R 4.2 or newer, `arrow` 9.0.0 or newer and `jsonlite`, plus SHA-256:
`tools::sha256sum` on R 4.5 or newer, else the `digest` package. Each call of
`export_gate()` first installs whichever of these is missing or too old with
`install.packages()`, into R's default library (`.libPaths()[1]`) from the mirror R is
already set up with on MONA. It installs only when the default library is writable and a
CRAN mirror is configured; otherwise it refuses, naming the package, and you install it
yourself. Sourcing the file installs nothing. On a batch server that lacks your
packages, the first run installs them and takes longer.

If an install fails, the gate refuses `setup` with the package's rule: `arrow_missing`,
`arrow_too_old`, `jsonlite_missing` or `sha256_missing` (for `digest`); the console
above the refusal shows R's install output. The usual causes:

- **The default library is not writable, or no CRAN mirror is set.** The gate does not
  try to install. Ask MONA support to install the package named, or to make the library
  writable.
- **The mirror is unreachable.** Ask MONA support; the gate cannot run without the
  packages.
- **`arrow_too_old` with an older arrow already loaded.** The pipeline called
  `arrow::write_parquet()` first, and R cannot replace a loaded package, so the gate
  does not try. Restart R, run `install.packages("arrow")` before anything loads arrow,
  then rerun the pipeline.

## 4. The pipeline's last step

Build the trial files from any data `d` with one row per person and year and the
columns `id` (the person), `year`, `group` (any grouping, such as sex or county) and
`value` (any number, such as income). Each count is two columns: its true distinct
persons and its cell key, the sum of the persons' record keys modulo 2^26. The trial
draws record keys at random; a real project keeps them in its key store, so the same
persons draw the same noise in every run. Then run the gate:

```r
trial <- "\\\\micro.intra\\projekt\\<project>\\export_gate_trial"  # edit
source(file.path(trial, "export_gate.R"))
staging <- file.path(trial, "staging")
schema <- file.path(trial, "aggregates.schema.json")

# A fresh staging folder: never check a mix of old and new output.
unlink(staging, recursive = TRUE)
dir.create(staging)

ids <- unique(d$id)
keys <- data.frame(id = ids, key = sample.int(2^26, length(ids)) - 1)
d <- merge(d, keys)

# Per cell: the true distinct persons and their keys' sum modulo 2^26.
cells <- function(by) {
  persons <- unique(d[c(by, "id", "key")])
  n <- aggregate(list(n_true = persons$id), persons[by], length)
  k <- aggregate(list(n_key = persons$key), persons[by], function(x) sum(x) %% 2^26)
  out <- merge(n, k)
  out$n_true <- as.integer(out$n_true)
  out$n_key <- as.integer(out$n_key)
  out
}

counts <- cells(c("year", "group"))
counts <- data.frame(
  table = "persons_by_year_group", year = as.integer(counts$year),
  group_1 = as.character(counts$group), group_2 = NA_character_,
  group_3 = NA_character_, group_4 = NA_character_, group_5 = NA_character_,
  unit = NA_character_, n_true = counts$n_true,
  n_key = counts$n_key, units_true = NA_integer_, units_key = NA_integer_,
  review_flag = NA_character_
)

by_year <- cells("year")
means <- aggregate(list(value = d$value), d["year"], mean, na.rm = TRUE)
by_year <- merge(by_year, means)
# Persons with a value that is not zero: a mean on 1 or 2 of them is suppressed.
some <- d[!is.na(d$value) & d$value != 0, ]
totals <- aggregate(list(total = some$value), some[c("year", "id")], sum)
by_year$nonzero_true <- as.integer(table(factor(totals$year, by_year$year)))
# The share of the year's total held by the largest person and the two largest: the gate
# flags `dominance` from them. NA for a value that can be negative.
share <- function(n) {
  vapply(by_year$year, function(y) {
    x <- sort(totals$total[totals$year == y], decreasing = TRUE)
    if (length(x)) sum(head(x, n)) / sum(x) else 0
  }, 0)
}
non_negative <- all(d$value >= 0, na.rm = TRUE)
statistics <- data.frame(
  table = "mean_by_year", year = as.integer(by_year$year), group_1 = NA_character_,
  group_2 = NA_character_, group_3 = NA_character_, group_4 = NA_character_,
  group_5 = NA_character_, unit = NA_character_,
  statistic = "mean", variable = "value", n_true = by_year$n_true, n_key = by_year$n_key,
  units_true = NA_integer_, units_key = NA_integer_, nonzero_true = by_year$nonzero_true,
  top_1_share = if (non_negative) share(1) else NA_real_,
  top_2_share = if (non_negative) share(2) else NA_real_,
  review_flag = NA_character_, value = by_year$value
)
# A mean over no values is NaN in R; the gate refuses NaN, so make it NA.
statistics$value[is.nan(statistics$value)] <- NA

# Every other file of the schema with zero rows: the staged columns, the
# schema's less its counts (the gate writes those).
empty <- function(file) {
  cols <- Filter(function(c) !c$role %in% c("count", "person_count"), file$columns)
  types <- list(string = character(), integer = integer(), double = numeric())
  as.data.frame(setNames(lapply(cols, function(c) types[[c$type]]),
    vapply(cols, `[[`, "", "name")))
}
for (file in jsonlite::read_json(schema)$files) {
  frame <- switch(file$name,
    counts.parquet = counts, statistics.parquet = statistics, empty(file))
  arrow::write_parquet(frame, file.path(staging, file$name))
}

export_gate(
  staging,
  output = file.path(trial, "export"),
  schema = schema,
  policy = file.path(trial, "aggregates-min10.policy.json"),
  # The code's tree hash, recorded in the receipt; a project's run.R hashes
  # run.R and src/ before its pipeline runs.
  source = source_hash(trial, "export_gate.R")
)
```

Column types matter: R `integer` is the schema's `integer`, `numeric` its `double`,
`character` its `string`. A factor, or a truth computed as `numeric`, is refused as
`structure` (`column_type`): convert with `as.character()` or `as.integer()`.

## 5. Success

The console shows

```text
export gate <version>: pass, 7 files
  written with receipt.json to \\micro.intra\...\export_gate_trial\export
```

`export\` holds exactly the schema's seven files and `receipt.json`. They are the gate's
own: `n_persons` is the true count plus the cell key's noise (at most 5 either way), a
cell on 1 to 9 true persons is null with any figure resting on it, the means are
rounded, and the true counts and keys are gone. The receipt lists each suppression
(file, column, rule and row number): report those as suppressed by the gate, and a
pipeline's own nulls as not applicable. `staging\` is left as it was. Review the files
in `export\`, zip the `export` folder and send it out through MONA's export as usual.
Never include `.diagnostics\` or `staging\`.

Outside MONA, check the files against the receipt: `shasum -a 256 *.parquet` (macOS,
Linux) or `Get-FileHash *.parquet` (Windows) in the exported folder must print the
receipt's `sha256` values. The files in `staging\` will not match: they are not what was
exported.

## 6. Refusal

The call stops with an error, for example

```text
export gate <version>: refused (structure)
  cell_key_invalid file=counts.parquet column=n_key
Error: export gate refused (structure); report in ...\.diagnostics\export_gate_report.json
```

There is no `export` folder (a previous export there was removed when the run started),
`staging\` is left as it was, and `.diagnostics\export_gate_report.json` lists the same
findings. Fix the pipeline and run it again from a fresh staging folder. A small cell
never refuses: it is suppressed, so a mock run that passes predicts a MONA run that
passes.

A finding names a file or column of the schema. A file or column the schema does not
declare is never named, since its name could be data; it is shown by position instead:
`extra_file position=1` is the first entry of `staging\` sorted by bytes (dots and
digits, then capitals, then lowercase),
`extra_column file=statistics.parquet position=11` the file's eleventh column.

  | Code         | Meaning and what to do                                                                                                     |
  | ------------ | -------------------------------------------------------------------------------------------------------------------------- |
  | `setup`      | A path, package, schema or policy problem, or writing the export failed; see the rule                                      |
  | `inventory`  | `staging` does not hold exactly the schema's files: one missing, an extra or hidden file, a folder, a stray `receipt.json` |
  | `structure`  | A file is not Parquet, a column is missing, extra, out of order or of the wrong type, or a truth, key or design figure is impossible (a negative truth, a key on a true 0) |
  | `disclosure` | A NaN (use `NA`), or a statistic without its truth or its `nonzero_true`                                                   |
  | `backstop`   | A published value, text or number, looks like a personnummer                                                               |

The `backstop` scan is a last check, not a control. MONA data carries pseudonymized
`LopNr`, not personnummer, so it catches almost none of the real identifiers there, and
a 10-digit personnummer of someone born 2000–2009 stored as an integer loses its leading
zero and is not caught either. The real controls are the disclosure policy and the fixed
schema.

If `export\` holds anything but the gate's last export (its `receipt.json` and the files
that receipt lists), the gate refuses `setup` (`output_not_gate_export`) and deletes
nothing: move the other files away yourself. Windows can add a hidden `desktop.ini` or
`Thumbs.db` to a folder opened in Explorer; that counts too.

`move_failed` (or `output_not_removable`) on Windows usually means a program holds the
folder open: close any Explorer window showing `export\` or the project folder, and any
file open from `export\`, then rerun. A failed run removes the `.export-gate-...` folder
it was writing; if one is ever left beside `export\`, delete it.

## 7. Trial drills

Each drill changes one thing in step 4 and reruns it. The first must pass with a
suppression; the others must refuse with the code shown, leaving no `export` folder:

1. `counts$n_true[1] <- 3L` → passes; `n_persons` is null on row 1 and the receipt
   records `count_units_too_small` there.
2. `writeLines("note", file.path(staging, "notes.txt"))` after the files are written →
   `inventory`.
3. `counts$group_1[1] <- "19121212-1212"` (Skatteverket's published test number) →
   `backstop`.
4. `counts$n_true <- as.numeric(counts$n_true)` → `structure`.
5. `statistics$value[1] <- NaN` after the NaN line → `disclosure`.
6. `counts$n_key[1] <- NA` → `structure` (`cell_key_invalid`).

Then run step 4 unchanged once more: it passes, and the new export replaces the old.

## Report back

Note the R, arrow and jsonlite versions, which SHA-256 route R used
(`exists("sha256sum", asNamespace("tools"))` is `TRUE` on R 4.5 or newer), whether the
gate installed anything, how long the gate took, whether two passing runs over the same
staging wrote the same receipt, any `.export-gate-...` folder left beside `export\`, and
anything that refused unexpectedly (the rule and file, not the data).
