# Design: `reg-export-gate`, the Rust export gate

The export gate's design (trust boundaries, the schema, policy and receipt formats, the
checks, the disclosure control, the refusal codes, the rewrite, the review and the case
corpus) is in [`reg_export_gate/DESIGN.md`](../../reg_export_gate/DESIGN.md). This file
holds what is specific to the Rust implementation, which is the reference: the R gate
imitates it (maintainer, 2026-10-25). Issue #1803.

## Shape


- **One crate, library and binary.** Its one workspace dependency is `reg-base` (the
  identifier shape, SHA-256 and lowercase hex, ISO days), never `reg-core`, so a
  `reg-core` change needs no gate version and moves no server's pin. It reads no catalog.
  The binary only parses arguments and prints the result; tests drive the library, and the
  corpus runs through both. It runs as a child process of whatever calls it (the
  runner, a pipeline), never linked into it: it installs a process-wide panic hook and
  aborts when out of memory.
- **Dependencies.** `parquet` (arrow-rs) with `arrow-array` and `arrow-schema` reads and
  will write Parquet. Reading accepts the codecs R's arrow, pyarrow, DuckDB and Polars
  write: snappy, zstd, gzip and lz4; another codec is `unreadable`. `serde` and
  `serde_json` load the schema and policy as closed types; a p-table bound is parsed
  from its JSON text with Rust's correctly rounded parser (`raw_value`), since
  `serde_json`'s own float parsing is best-effort without `float_roundtrip`, a feature
  that would change the parsing of every crate in a workspace build. `bytes` hands the
  file bytes, read once, to the decoder. No statistics dependency: the gate computes no
  p-value, interval or fit statistic.
- **Schema and policy loading** applies the setup rules in the R gate's order on the
  parsed JSON (unreadable, not the format, `format_version` exactly the integer 1, the
  reserved name), then deserializes into `deny_unknown_fields` types and checks names,
  versions and column roles.
- **Inventory** sees links and other non-regular entries on every platform (the R gate
  misses links on Windows).
- **Structure** decodes each file from its bytes in memory, with the author's embedded
  Arrow schema (`ARROW:schema`) ignored: column types come from the Parquet types alone,
  so the type check reads the same file the same way whatever the author's writer
  recorded. One consequence: a string column R's arrow writes from a factor is plain
  `string` here; the R gate reads a dictionary as its value type to match. The same
  holds for other hints (a pyarrow `date64` stored as a Parquet date is `date` here),
  and a hint that contradicts the Parquet types is ignored rather than `unreadable`.
- **Reading** opens each staging file once, with `O_NOFOLLOW | O_NONBLOCK`, checks the
  open handle is a regular file and reads at most the policy's byte cap plus one byte
  (`Caps`; a sealed export under the ceiling's, since any policy may have written it):
  a link or FIFO swapped in after the inventory is `unreadable`, and nothing is read
  through a link. (Off Unix the open follows links; the checks still run on the bytes read.)
- **Decoding** checks the footer's row counts against the row cap (each row group, and
  their sum without wrapping), then the columns against the schema, and only then
  decodes rows, so a column that would be refused, a nested one say, is never expanded.
  Rows are counted again as they decode, and their decoded Arrow size is summed against
  a 64 MiB bound (`too_large` too): the row cap alone does not stop one huge compressed
  string repeated. It counts finished batches only: the decoder's page buffers, sized by
  each page header (up to 2 GiB a page), are not counted, so memory is not strictly
  bounded. Running out of memory aborts the process, which leaves no export, since the
  export is written last.
- **Decoder panics** are caught and are `unreadable`. The default panic hook would print
  the message first, and a decoder message can quote an author's name or value, so the
  crate installs a hook that is silent while a thread decodes and defers to the previous
  hook otherwise. It is installed on the first check; the binary sets its own silent
  hook before that, so no panic prints anything, and must not set one after, or it
  replaces this one. Any other panic in a check is `internal_error`, with no message.
- **The rewrite** builds each published file from the decoded one: each count written
  from its truth and cell key, the suppressed cells nulled, the double statistics
  rounded, the check-only and review-flag columns dropped. It writes a fresh Arrow schema of the export types (`integer` as `int64`)
  with no key-value metadata at all: arrow-rs's `ARROW:schema` entry is skipped, so the
  exported files carry none, where R's arrow always writes one. Pinned options: data
  page v1, no compression, no dictionary, no statistics, row groups of 1,048,576 rows,
  `created_by` `reg-export-gate <version>`. Byte identity holds per gate version.
- **The backstop** scans the published tables with `reg_base::identifier_shape`, a scan
  by hand over runs of ASCII digits (the `regex` crate has no lookaround). The runner's
  note form uses the same function, re-exported by `reg-core`, which is why it lives in
  `reg-base`: the runner never links the gate. `tests/backstop/shapes.json` pins it to the
  R pattern: inputs and the R pattern's verdict, computed once by running it.
- **Clearing a prior export** treats a link or any non-regular entry in the output
  folder, and an output that is itself a link, as not the gate's
  (`output_not_gate_export`), including `output/` naming a link: the gate drops a
  trailing separator, which would make the OS follow it. The prior receipt is read as
  staging files are. It checks, then deletes, by path: a pipeline that swaps the output
  folder for a link between the two has the gate delete files of the listed names, if
  regular, in whatever folder the link points to. That gives a same-user pipeline no
  power it lacks already (it can delete those files itself), so it stays; closing it
  needs deletion relative to an open folder handle (`unlinkat`), which `std` does not
  offer without `unsafe`.
- **Paths are compared by identity on disk** (device and inode), not by spelling, so a
  case or Unicode variant on a case-insensitive volume is the same folder; the check
  creates `.diagnostics` first, so an output name the volume folds to it is seen. That
  output, one named `.diagnostics` in any ASCII case, or staging inside that folder, is
  `paths_overlap`.
- **The report** is written beside `output` only where it can touch neither staging nor
  the export, checked again once its folder exists, and only when staging resolves (no
  report on `staging_missing`). Its sizes (`Sizes`: the caps in effect, each file's
  staged bytes, rows and written bytes) are filled in as `run` reaches each step, so a
  refusal reports what the steps before it saw. It goes into a real folder, as a new
  file (`O_NOFOLLOW`, never over an existing one; a planted link or hard link named like the report is
  unlinked first). The export's own files are written the same way.
- **The review** (`reg_export_gate/DESIGN.md`, "Review") is its own module,
  `review.rs`, which takes the files the gate wrote, their review flags and the named
  baseline, and gives the review JSON; the same module renders it with values
  (`review`, below). The JSON is the contract and the module the boundary.
  `run` computes the review once every rewrite has been read back and before the export
  is placed: a review over the record cap is `too_large` on the review, and a panic
  there is `internal_error`, like any other in the check (`reg_export_gate/DESIGN.md`,
  "File caps"). So every pass has a review within the cap; writing it beside the report
  is best effort, as the report is, and a write that fails leaves a pass without one.
  It decodes both exports with the structure step's `decode` under the ceiling,
  against the schema's published columns, so a baseline file of other columns or types
  is not comparable.
- **Setup loading is stricter than R** on toolkit files: `1.0` is not the integer 1 and
  a non-string `description` is invalid (both gates reject duplicate JSON keys in any
  schema or policy object as `schema_invalid` or `policy_invalid`).
- **One column, one role** (`schema::dedicated`, `dedicated` in R): a truth a rule
  reads as one thing only (`rank`'s and `wald_chi2`'s parameters, `n_obs`'s and the
  cluster count's `units`) is named by no other field of its file, a statistic's
  non-zero contributors only by `nonzero` fields, a support resolved
  through any column with `units`, whatever role the columns declare; the
  `exact_units_without_persons` test likewise reads which fields name the `n_units`
  truth, never a `person_count` label, and requires its `persons` to be the truth of a
  gate-written `n_persons` in the same file (`reg_export_gate/DESIGN.md`, "Bindings").

## Applying the disclosure control

What the check does after structure (`reg_export_gate/DESIGN.md`, "The disclosure
control"):

- **Values in, values out.** The decoded tables are not only read: the rewrite builds
  each published column from the decoded one, or writes a count from its truth and key.
  Staging holds the schema's columns less the gate-written ones, so the structure step
  checks staging against that list, and the rewrite emits the full published list in
  schema order.
- **The p-table** loads with the policy into a closed type and is validated there
  (`policy_invalid` otherwise). The lookup compares the cell key as `key as f64 / 2^26`,
  exact for a 26-bit integer, with each bound as Rust parses its JSON text (correctly
  rounded), so the R gate, comparing the same two doubles, picks the same row. Truths
  stay in `i128` arithmetic; a truth whose count could leave `int64` is `truth_invalid`.
- **The value rules** (`rules.rs`): `cell_key_invalid`, `truth_invalid`,
  `design_invalid` and `review_flag_invalid` run on the decoded files in the structure
  step, beside the decoding findings. The model rules read their columns by name
  (`model.rs`).
- **The support join** (`cells.rs`) runs in the structure step too, after every file
  decodes: per naming file, rows are keyed by the support file's dimensions it shares
  (as the review's typed cells, so `int32` and `int64` keys match), each support row is
  matched through a hash map that summarizes each key (whether a cell has a truth, the
  largest, and the first small cell in support-file order, whose name the rows share),
  so memory stays linear in the rows however many cells share a key; each row keeps
  its key's summary for the disclosure step. A support row's dimension that the
  naming file lacks must be null. The join's
  findings (a duplicate or orphan cell, a null cell truth, a cell above `within`) are
  located on the support file; an orphan is told only once every file naming the
  support file decoded, so a decoding refusal elsewhere adds no second finding.
- **Suppression** (`disclosure.rs`) runs on the truths after the noise, so a null
  spreads in one pass: a count's statistics, and a term's inference columns with its
  estimate. Counts naming `persons` are floored on them too, a count whose key is 0 beside
  a truth of 1 or more goes (`cell_key_zero`), statistics go on their
  `unit_support`, and statistics with `cells` on their row's cells (`cell_too_small`).
  A statistic on 1 to `min_contributors` less one of the contributors its `nonzero` counts goes
  next (`contributors_too_small`; the cell statistic `estimate` on a row of two or more
  parameters, a regression's term, is not read; a cell statistic on any other row takes
  every statistic on the row's cells with it).
  The residual-df rule reads the `n_obs` the gate has just written (before
  suppression) less `params_true`, at the floor plus D, over a named list of model
  statistics and, of the counts, only `clusters`; the cluster rule reads the cluster
  count and the `n_persons` the gate has just written and the p-table's D (the 2D
  rule, on no truth the reader cannot see) and the clusters' own floor, under one
  reason, and suppresses the row's supplied inference with a suppressed cluster
  count; on a row with a non-null `clusters_true`, a supplied `p_value` is suppressed
  whatever G and its label, and an interval unless labelled `normal`
  (`clustered_inference`; setup refuses a non-`double` statistic of those names). Next,
  a row whose `params_true`, or `fit_params_true` (the fewest parameters of any fit a
  test spans, named by `wald_chi2` and by nothing else; setup refuses `wald_chi2` naming
  any other column), is 1 or less (an intercept-only fit) loses the inference
  class, `model::INFERENCE_CLASS`, every model statistic but the estimate
  (`intercept_only`; setup refuses a statistic of the class that is not a `double` or
  sits in a file without `rank` naming its parameters beside `n_obs`), and last, a row
  whose published `rank` is below the policy's required `r_squared_min_rank` (3 in the
  shipped policy) or null loses `r_squared` (`few_parameters`). An
  `n_units` on a row whose `unit` the policy lists in `exact_units` is written as its
  truth, floored on its persons only; setup refuses a list that could reach an
  `n_units` without persons, or whose truth is a person truth of its file
  (`exact_units_without_persons`). Each suppression is a (file, column, rule, cell,
  row) record, `cell` the first support cell under the floor for `cell_too_small`
  where that names it unambiguously (the support count names no persons and is not
  `clusters`, so its own floor is the only suppression it can take) and null
  otherwise, sorted by column in schema order, then rule, then cell, for the receipt
  (format 4).
- **Rounding** writes the double nearest the `%.*e` rendering (`format!` and `parse`,
  both correctly rounded).
- **The backstop** runs on what is published, after the control.
- **Review flags** are checked against the policy's closed list, dropped in the rewrite
  and written into the review by row, as a list: the pipeline's code, then the gate's
  `dominance` (a published statistic whose shares reach the policy's (n, k) pairs,
  compared as doubles, k parsed as a p-table bound is) and `balanced_panel` (a
  published count from which a reader who knows the periods and the missing rows gets
  the exact persons, tested exactly in `i128` at the shortest design that holds the true
  rows, and with the missing rows as a margin at the two T beside the larger of the true
  and the published count over the persons; on an exact-unit row, from published counts
  only: flagged unless the published persons count N, unsuppressed, gives a window
  [N − D, N + D] that misses 1 to y − 1, the persons an unperturbed y rows can give
  back, compared in `i128` with no scan of the window), `cell_key_zero` (a count whose key
  is 0 beside a truth, suppressed by whichever rule), `zero_contributors` (a published
  non-zero `double` beside a `nonzero` count of 0), `small_share` (a `mean` between 0 and 1
  whose share, or its complement, is under 10 persons) and `id_like_labels` (a labelled
  table of 20 or more rows with 90% or more of its counts suppressed), each once.

## The binary

- `reg-export-gate check --staging DIR --output DIR --source COMMIT [--schema FILE]
  [--policy FILE] [--baseline DIR --baseline-receipt SHA256]`: the gate as the R gate's
  `export_gate()` runs it, for the runner, the corpus and a researcher running it by
  hand. `--source` is required (a usage error without it), and any text that is not a
  full commit id refuses `setup` (`source_invalid`) once the schema and policy load; the
  receipt records it as `{"commit": …}`. The baseline
  is the approved export the review compares with; one flag without the other is a
  usage error. A receipt that is not a hash only fails to verify, as in R.
- `reg-export-gate review --export DIR --receipt SHA256 --schema FILE --flags FILE
  [--baseline DIR --baseline-receipt SHA256] [--flagged] [--table FILE:TABLE [--start N]]`:
  one view of the rendered review of a sealed export (below): every table's counts, and
  the open table's page of at most 200 rows. `SHA256` is 64 lowercase hex digits, as
  `sha256sum` prints them; `FILE`, `TABLE` and `N` are 0-based places, and a place past
  the end opens no table.
- `reg-export-gate check-config --schema FILE --policy FILE`: loads the schema and
  policy with `check`'s own code (`check_config`, the setup rules `check` applies to
  them) and nothing else: no staging, no output, no report. A runner calls it before a
  job, so a gate that cannot check under the files (one older than a policy field, say)
  stops the run in seconds, not after the job. A gate older than the command answers
  with its usage error, exit 2, which the runner reads as a stale gate. The corpus runs
  it on every case that names both files.
- `reg-export-gate source-hash DIR PATH...`: the tree hash MONA's `run.R` records as
  the source (`reg_export_gate/DESIGN.md`, "The source id in the receipt"), of PATH
  under DIR, so a researcher can match a MONA receipt to a commit's checkout (each file
  hashed with CRLF read as LF). It prints
  the hash, or exits 1 (a fixed line on stderr, no path) when a path is outside the
  grammar or an entry is a link, another type, unreadable or resolves outside DIR;
  `tests/source_hash/` holds it to the shared fixture.
- `reg-export-gate stock --out DIR`: writes the stock files, the schema and policy the
  toolkit ships (`reg_export_gate/schemas/`, compiled into the binary), byte for byte
  into DIR (made if absent; an empty DIR is a usage error) as `<name>.schema.json` and
  `<name>.policy.json`, the plugin's file names, and prints each file name; exit 2 (a
  fixed line, no path) when a file cannot be written. A runner server takes its stock
  files from the gate it pins (`reg-run gate pin` installs them), so a gate never comes with files it cannot load and the files arrive inside
  the binary the server's update already checks against the release's digests; no
  separate release asset carries them.

`check` prints one line on stdout, `pass` or `refused: <code>`, and nothing else, so its
caller learns only the category; findings go to the report. On a `setup` refusal it also
prints one line on stderr when the project pins another version of the stock schema than
the gate reads (both versions, no value). `review` prints the render
on a pass and `check-config` prints `pass`; on a refusal, each prints `refused: <code>`
on stdout and the findings on stderr, one per line (rule, then file, column, position:
never a value). `check-config` refuses only `setup`. Arguments are parsed by hand,
as `reg-meta` does, and a usage error prints fixed text, never an argument. Exit status:
0 pass, 2 usage, 10 setup, 11 inventory, 12 structure, 13 disclosure, 14 backstop, 15
delivery (`review` only).

## How the runner calls the gate

Before the job, `reg-run` runs `check-config` on the files it will pass to `check`
(`crates/reg-run/DESIGN.md`, "The gate"): exit 10 is `gate_config_mismatch`, and on the
server anything else but 0 is `runner_error`.

The gate runs as a child process of the runner. After the job, the runner calls the
explicit form,

```text
reg-export-gate check --staging <run staging> --output <run gate folder>/export
  --schema <configured schema> --policy <configured policy> --source <run commit>
```

with a new gate folder per run that the runner owns and the job never sees, apart from
staging (`paths_overlap` otherwise). The gate writes `export/` and, beside it,
`.diagnostics/` (report and review) and its transient `.export-gate-*` folder, so the
whole gate folder is the runner's. A fresh folder means `output_not_gate_export` never
arises. The baseline arguments are optional here: the review page shows the rendered
review, compared with the baseline current when the page is shown, so a gate-time
review in `.diagnostics/` is a record, and the source of the review flags.

Exit status maps onto the runner's closed status; the runner reads nothing from stdout
or the report:

| Gate exit | stdout | Runner status |
|---|---|---|
| 0 | `pass` | `awaiting_review` |
| 10 | `refused: setup` | `gate_refused:setup` |
| 11 | `refused: inventory` | `gate_refused:inventory` |
| 12 | `refused: structure` | `gate_refused:structure` |
| 13 | `refused: disclosure` | `gate_refused:disclosure` |
| 14 | `refused: backstop` | `gate_refused:backstop` |
| 2, any other status, a signal | | `runner_error` |

A usage error is the runner's own call, not the project's, and an abort (out of memory)
is not a refusal. `internal_error` is a setup finding, so it maps to
`gate_refused:setup`. `check` never exits 15. Under the runner nearly every setup
finding is the server's (its schema, policy and folders) or the gate's own
(`internal_error`), not the project's code, so the skill text tells an agent that
`gate_refused:setup` is a human's to look at, not a reason to change the pipeline.
`gate_refused:disclosure` never means a small cell (those are suppressed and pass): it
means a NaN or a figure without its truth, a pipeline bug that the mock run shows too.

On a pass the runner hashes `receipt.json` at once and records the hash, then copies the
receipt and the files it lists, each verified, into the run's read-only sealed folder
(the runner's note, `crates/reg-run/DESIGN.md`, "Sealing"). It may also compare the
receipt's schema and policy name, version and SHA-256 with the `runner.toml` pins it
checked before the job, a second look at the same fact. Review and release use the
sealed copy, never the gate folder as found: on the process backend jobs run as the
runner's account, so a stray process could still write there, and a changed file fails
verification. The runner also hashes and keeps the gate-time review
(`.diagnostics/export_gate_review.json`) with the run, for the review flags: a run
record beside the sealed package, never part of it. `review` reads only that file's
`receipt` and `flags`, never its `baseline`.

## `review`: the renderer

`--export` is the run's sealed copy and `--receipt` its recorded hash; the baseline is
the approved package the runner keeps. It prints one view of the rendered review
(`reg_export_gate/DESIGN.md`, "The rendered review") as JSON on stdout and exits 0: the
counts of every table, and the page of the table `--table` opens, ranked and cut in the
gate, so the output and the runner's work depend on the page, not the export. It
is `review.rs` with values: the same verification for both folders, the same comparison
and row numbers, and the structure step's `decode` against the schema's published
columns. No second Parquet reader exists anywhere. The suppressions come from the
verified receipt, and the flags from `--flags`, the run's gate-time review, which the
runner seals with the run.

- The export must verify against `--receipt` exactly as a baseline does (the receipt
  hashes to it, the folder holds exactly the receipt and its files, each hashes to its
  entry), or it refuses `delivery` (`receipt_mismatch`, exit 15): the human must never
  review bytes other than the sealed ones. A baseline that does not verify is reported
  as such and every row is `new`, as in the review.
- The schema must be the file the export's receipt names (its SHA-256), or it refuses
  `setup` (`receipt_schema_mismatch`); an unreadable or invalid schema refuses as in
  `check`. No policy is read: `same_policy` comes from the two receipts.
- The flags file must be a gate review naming `--receipt` as its export, or it refuses
  `delivery` (`receipt_mismatch`).
- It reads no staging folder and has no argument for one, so no true figure can reach
  it. It writes nothing.
- Tests (`tests/review/`, at the binary's boundary, Rust only since R has no renderer):
  one golden of the render for the corpus case `review-rows-added-removed`, with
  `counts.parquet`'s table open (changed, new and removed rows in page order, a
  suppressed cell, a flagged row, every file's table counts, a check-only sentinel
  absent), and
  the `receipt_mismatch` refusal on an export with one byte changed.

## Binaries

The runner ships for macOS arm64 and Linux x86_64 and arm64, and the gate ships for
each: `reg-run local` runs it on the researcher's Mac and on Linux arm64 developer
machines, and servers may be either Linux. The release builds `reg-export-gate` on the
`aarch64-apple-darwin`, `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`
legs of `release.yml`. Windows stays out.

Open: the Linux builds link the runner image's glibc (Ubuntu 24.04-era), and the first
trial server's glibc is not known. If it is older, the Linux legs build on an older
image or as static musl targets; the choice waits for that answer, and the runner's
binary takes the same one.

## The R gate follows

`export_gate.R` stays the MONA implementation (MONA runs no executables) and imitates
this one, naming the gate version it matches in `EXPORT_GATE_VERSION`. Where it cannot
match is in `reg_export_gate/DESIGN.md`, "The R file". A corpus change lands with the
Rust change, and R follows in the same change wherever a MONA project needs the
behavior; both are at 0.16.0. R reads a rounded rendering back through jsonlite (C
`strtod`), since `as.numeric` is not correctly rounded at extreme exponents, and reads
p-table bounds through the same parser, so both gates compare the same doubles. Integer
truth rules compare in `i128` here; R has no `i128`, so it widens to Arrow's
`decimal128`, where a sum or difference of two `int64` values cannot overflow, and no
overflow reaches `internal_error`. The review compares cells as typed values here, in R
as exact text tokens from Arrow casts (a double by its bits), which are equal exactly
when the values are. The renderer is Rust only.
