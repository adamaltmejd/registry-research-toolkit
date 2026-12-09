# Design: `reg-export-gate`, the Rust export gate

The export gate's design (trust boundaries, the schema, policy and receipt formats, the
checks, the refusal codes, the rewrite and the case corpus) is in
[`reg_export_gate/DESIGN.md`](../../reg_export_gate/DESIGN.md). This file holds what is
specific to the Rust implementation, which is the reference: the R gate imitates it
(maintainer, 2026-10-25). Issue #1803.

## Shape

- **One crate, library and binary.** No dependency on `reg-core` or `reg-catalog`: the
  gate reads no catalog. The binary only parses arguments and prints the result; tests
  drive the library, and the corpus runs through both.
- **Dependencies.** `parquet` (arrow-rs) with `arrow-array` and `arrow-schema` reads and
  will write Parquet. Reading accepts the codecs R's arrow, pyarrow, DuckDB and Polars
  write: snappy, zstd, gzip and lz4; another codec is `unreadable`. `serde` and
  `serde_json` load the schema and policy as closed types. `bytes` hands the file bytes,
  read once, to the decoder.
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
  open handle is a regular file and reads at most the byte cap plus one byte: a link or
  FIFO swapped in after the inventory is `unreadable`, and nothing is read through a
  link. (Off Unix the open follows links; the checks still run on the bytes read.)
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
- **The rewrite** builds a fresh Arrow schema of the export types (`integer` as `int64`)
  with no key-value metadata at all: arrow-rs's `ARROW:schema` entry is skipped, so the
  exported files carry none, where R's arrow always writes one. Pinned options: data
  page v1, no compression, no dictionary, no statistics, row groups of 1,048,576 rows,
  `created_by` `reg-export-gate <version>`. Byte identity holds per gate version.
- **The backstop** scans by hand over runs of ASCII digits (the `regex` crate has no
  lookaround). `tests/backstop/shapes.json` pins it to the R pattern: inputs and the R
  pattern's verdict, computed once by running it.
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
  report on `staging_missing`). It goes into a real folder, as a new file (`O_NOFOLLOW`,
  never over an existing one; a planted link or hard link named like the report is
  unlinked first). The export's own files are written the same way.
- **The review** (`reg_export_gate/DESIGN.md`, "Review") is its own module,
  `review.rs`, which takes the files the gate wrote and the named baseline, and gives
  the review JSON. That JSON is the contract and the module the boundary: a reviewer's
  interface on the server, which the maintainer plans, would read the same review.
  `gate()` computes it after a pass, apart from the check (a panic there means no
  review, never a refusal), and writes it beside the report. It decodes both exports
  with the structure step's `decode`, against the schema's published columns, so a
  baseline file of other columns or types is not comparable. Server-mode `check` passes
  no baseline (#2739; moot under the runner, below).
- **Setup loading is stricter than R** on toolkit files: `1.0` is not the integer 1, a
  non-string `description` is invalid, and a duplicate JSON key is `schema_invalid` or
  `policy_invalid`.

## The binary

- `reg-export-gate check --staging DIR --output DIR [--schema FILE] [--policy FILE]
  [--baseline DIR --baseline-receipt SHA256]`: the gate as the R gate's `export_gate()`
  runs it, for the corpus and for a researcher running it by hand. The baseline is the
  approved export the review compares with; one flag without the other is a usage
  error. A receipt that is not a hash only fails to verify, as in R.
- `reg-export-gate check --project NAME --staging DIR`: server mode (below).
- `reg-export-gate export --project NAME --receipt SHA256`: the reviewer's export of a
  server-mode output (below). `SHA256` is 64 lowercase hex digits, as `sha256sum` prints
  them.

stdout gets one line, `pass` or `refused: <code>`. `check` prints nothing else, so the
pipeline learns only the category; findings go to the report. `export`, which only the
reviewer runs, also prints a refusal's findings on stderr, one per line (rule, then
file, column, position, detail: never a value). Arguments are parsed by hand, as `reg-meta`
does, and a usage error prints fixed text, never an argument. Exit status: 0 pass, 2
usage, 10 setup, 11 inventory, 12 structure, 13 disclosure, 14 backstop, 15 delivery.

## Server mode

Deleted in gate 0.9.0 with `export` ("Planned: the runner's gate").

In server mode the pipeline names a project and its staging folder, nothing else. The
project's config, `/etc/reg-export-gate/projects/<name>.json`, names the rest:

```json
{
  "format": "reg-export-gate/project",
  "format_version": 1,
  "schema": "schemas/trial.schema.json",
  "policy": "schemas/trial.policy.json",
  "output": "/data/project-x/output",
  "destination": "/mnt/agent-inbox/project-x"
}
```

The config folder is a constant in the binary, not read from the environment or the
arguments, which the pipeline controls; tests pass another folder through the library
(`check_project`). The format is closed. Setup rules, Rust only:

- `config_missing`: no config folder, a name that is not a slug (so it cannot leave
  `projects/`), or no such file.
- `config_invalid`: the project file, or its schema or policy, is not a regular file
  reached from the config folder by plain relative names with no link at any step (a
  link in a folder someone else can write could be retargeted after the check; a FIFO
  would block the read); or the config is not a closed format-1 project config; or its
  output or destination is not absolute.
- `config_writable`: the config, the schema, the policy or any folder from them up to
  the config folder has a group or other write bit, or an owner other than the config
  folder's (or root), who could set one. Whoever can write those chooses the check the
  pipeline is held to. Off Unix there are no mode bits to read, so server mode always
  refuses there.
- `paths_overlap` extends to the config folder and the destination: staging, the output
  and the output's folder may not be, or lie inside, either; neither may lie inside
  staging or the output, or be the diagnostics folder beside the output. A destination
  that does not exist yet is apart. The check runs before the diagnostics folder is
  created.

A config refusal writes no report (the output is not known to be the deployer's yet);
stdout still says `refused: setup`. `check` in server mode is advisory: the pipeline
controls the run. The guard is `export`, which the reviewer runs under the same config.

Deployment invariants: the config folder and the destination are writable only by the
reviewer's user; the destination is the agent VM's read-only view of a shared folder;
the deployer copies the chosen schema and policy from `reg_export_gate/schemas/` into
the config folder, a reviewed step.

## Export and delivery

No review UI in v1 (maintainer, 2026-11-04). The output folder is the pipeline's to
write at any time, so the reviewer binds what they inspect to the hash they name:

1. Copy the output folder somewhere only the reviewer can write.
2. Hash the copy's `receipt.json` and check every file in the copy against the hash the
   receipt lists (`sha256sum`).
3. Inspect the copy with any tool (DuckDB, R, Python).
4. Run `export --project NAME --receipt <that hash>`.

`export` then succeeds only if the live output folder is byte for byte what was
inspected. Hashing the live folder instead leaves a window: the pipeline can show one
passing set during the review and swap in another before the hash or the export.
`export` runs under the same config as `check` and trusts nothing in the output:

1. The config loads as for `check`. The destination must be a real folder with no group
   or other write bit (`destination_writable`); the output's folder must exist
   (`output_parent_missing`) and be apart from the destination and the config folder
   (`paths_overlap`).
2. The output is read once, each file as staging files are: no link, never blocking,
   under the 8 MiB cap. It must be a real folder holding exactly the schema's files and
   `receipt.json`, all regular files, and the receipt's SHA-256 must be the one named
   (`receipt_mismatch`).
3. The files are checked again (structure, disclosure, backstop, under the configured
   schema and policy, with those codes) and rewritten. The fresh receipt must equal the
   one read, byte for byte, and each file read must hash to its rewrite
   (`receipt_mismatch`). A genuine export reproduces exactly (byte identity per gate
   version). The author's own Parquet does not, even under the genuine receipt (it
   decodes to the same values). A rewritten file over 8 MiB is `too_large` in `check` as
   well, so `export` accepts exactly the outputs `check` can write. The gate writes
   uncompressed, so a compressed staging file under the cap can grow past it. That costs
   capacity: at 100,000 rows, about ten non-null `int64` columns fill 8 MiB. The
   maintainer kept the cap at that cost (2026-11-04), over dropping it and letting
   `export` read larger outputs.
4. The destination and every folder above it must be safe from everyone but the user
   running `export`, or the pipeline could move the destination aside and put its own
   folder or a link there (`destination_writable`). The destination is owned by that
   user; each folder above it is owned by that user or root. None has a group or other
   write bit, except that a folder above may be sticky (`/tmp`). The config folder must
   be owned by that user or root, with the same rule for the folders above it
   (`config_writable`). `std` has no `geteuid` and the crate has no `unsafe`, so the
   user is read as the owner of a probe folder the gate creates and removes in the
   destination.
5. The gate writes its own bytes, never the folder's, to
   `<destination>/<first 16 hex digits of the receipt hash>/`, through a new folder and
   a rename as for an export, then reads them back and compares hashes (`hash_mismatch`,
   and the folder is removed). If that folder exists, the receipt was exported before:
   it is re-verified the same way and nothing is written.

**Known limit: check-only columns are not delivered** (maintainer, 2026-11-15). The
output holds no check-only columns, so step 3 could re-check only the published figures
and not re-prove the rules on the true ones. Server-mode `check` is advisory and
`export` is the guard, so a rule `export` cannot enforce must fail closed: `export`
refuses any schema with a check-only column (`check_only_unsupported`, setup) before it
reads the output. A server-mode project that needs those rules waits for a delivery
step that can enforce them (for example, one that re-reads staging).

Delivery rules, Rust only: `receipt_mismatch`, `destination_writable`, `hash_mismatch`.
`export` writes no report: its reader is the reviewer, on stderr. Ownership and mode
bits are what the gate reads. An ACL that grants the pipeline's user write access
passes, so the deployment must not set one on the config folder or the destination. The
probe folder (`.export-gate-probe-*`) and the new folder (`.export-gate-*`) appear in
the destination for a moment, and a killed export can leave the latter behind with
verified gate bytes in it. The agent's side ignores dot-folders.

## The R gate follows

`export_gate.R` stays the MONA implementation (MONA runs no executables) and imitates
this one, naming the gate version it matches: 0.3.0 (maintainer, 2026-11-04), with the
size caps, validity read from Arrow and a duplicate column refused as `column_order`.
Where it cannot match is in `reg_export_gate/DESIGN.md`, "The R file". From then on a
corpus change lands with the Rust change, and R follows. Both are at 0.4.0, which added
the policy's two optional statistic rules (`statistic_support_too_small`,
`statistic_not_rounded`) for the mock-stats pair. R reads a rounded rendering back
through jsonlite (C `strtod`), since `as.numeric` is not correctly rounded at extreme
exponents.

The R file may lag: 0.5.0 (check-only columns, the truth rules, `units_required`) was
Rust only (maintainer, 2026-11-15) until a MONA project needed it. The aggregates
default did (maintainer, 2026-11-17), so both are at 0.6.0, which also added a
statistic's `group` (`group_cell_too_small`). The share and group rules share one leaf,
`small_split`. Integer truth rules compare in `i128` here; R has no `i128`, so it
widens to Arrow's `decimal128`, where an `int64` difference cannot overflow, and no
overflow reaches `internal_error`.

0.7.0 adds the review (#2725) to both, in one PR: Rust compares cells as typed values,
R as exact text tokens from Arrow casts (a double by its bits), which are equal exactly
when the values are.

## Planned: the runner's gate (0.9.0)

The binary's side of the private-server runner (`reg_export_gate/DESIGN.md`,
"Private-server runner", which also has `aggregates` version 3 and the rendered review's
format). Four changes ship together: the check applies the disclosure control (count
noise, suppression, rounding and review flags, and it derives nothing; that note, "The
gate applies the disclosure control"), a `review` subcommand, binaries for the runner's
platforms, and the deletion of server mode. When the change lands, its text replaces
"Server mode" and "Export and delivery" and this heading goes.

### Applying the disclosure control

What the Rust side adds to the check, in order after structure:

- **Values in, values out.** The decoded tables are no longer only read: the rewrite
  builds each published column from the decoded one, or writes a count from its truth
  and key. Staging holds the schema's columns less the gate-written ones, so the
  structure step checks staging against that list, and the rewrite emits the full
  published list in schema order.
- **The p-table** loads with the policy into a closed type and is validated there
  (`policy_invalid` otherwise). The lookup compares the cell key as `key as f64 / 2^26`,
  exact for a 26-bit integer, with each bound as `serde_json` parses it (correctly
  rounded), so the R gate, comparing the same two doubles, picks the same row. Truths
  stay in `i128` arithmetic as today; the noise is added there and range-checked before
  it becomes an `int64`.
- **One method.** The policy's `cell_key` is required, so every count is gate-written
  and every value-dependent rule suppresses; the code for pipeline-written counts goes:
  `perturbation`, the `share` role, `count_units_required`, `statistic_min_support`,
  and the rules `count_perturbation_exceeded`, `unsupported_count`,
  `unsupported_share`, `share_cell_too_small` and `min_cell_count` as a refusal, the
  shipped `trial` and `mock-stats` files, and the corpus cases that pin them (the other
  note, "One method").
- **Suppression** runs on the truths after the noise, so a null spreads in one pass:
  a count's statistics, and a term's inference columns with its estimate. The cluster
  rule (`cluster_count_too_small`) reads the row's `clusters`, the `n_persons` it has
  just written and the p-table's D, and suppresses the row's supplied inference with
  it. Each suppression is a (file, column, rule, row) record, sorted, for the receipt.
- **Rounding** uses the rendering the check uses today (`%.*e` and a correctly rounded
  parse), now as the value written.
- **No distribution functions.** The gate computes no p-value, interval or fit
  statistic, so it takes no statistics dependency. (The t-reference sensitivity check
  the other note keeps as an upgrade would need one, `statrs`.)
- **Review flags** are checked against the policy's closed list, dropped in the
  rewrite and written into the review (`format_version` 2) by row.
- **New structure checks**: `cell_key_invalid`, `truth_invalid`, `design_invalid`
  (a rank, `restrictions`, `clusters`, `inference` and its `values`, a `p_value` on a
  `normal` row) and `review_flag_invalid`, as the other note lists them.
- **The receipt** is `format_version` 2, with the suppression record. `review`'s
  verification reads it, so the render can mark the gate's nulls.

Exit codes and categories do not change.

### How the runner calls the gate

The gate runs as a child process of the runner, never linked into it: it installs a
process-wide panic hook and aborts when out of memory (above). The runner calls the
explicit form,

```text
reg-export-gate check --staging <run staging> --output <run gate folder>/export
  --schema <configured schema> --policy <configured policy>
```

with a new gate folder per run that the runner owns and the job never sees, apart from
staging (`paths_overlap` otherwise). The gate writes `export/` and, beside it,
`.diagnostics/` (report and review) and its transient `.export-gate-*` folder, so the
whole gate folder is the runner's. A fresh folder means `output_not_gate_export` never
arises. The baseline arguments are optional here: the page shows the rendered review
(below), compared with the baseline current when the page is shown, so a gate-time
review in `.diagnostics/` is a record, and the source of the review flags (`review`,
below).

Exit status maps onto the runner's closed status, unchanged from today's contract; the
runner reads nothing from stdout or the report:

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
`gate_refused:setup`, as it does today. `check` never exits 15. Under the runner nearly
every setup finding is the server's (its schema, policy and folders) or the gate's own
(`internal_error`), not the project's code, so the skill text tells an agent that
`gate_refused:setup` is a human's to look at, not a reason to change the pipeline.
`gate_refused:disclosure` no longer means a small cell (those are suppressed and pass):
it means a NaN or a figure without its truth, a pipeline bug that the mock run shows
too.

On a pass the runner hashes `receipt.json` at once and records the hash, then copies the
receipt and the files it lists, each verified, into the run's read-only sealed folder
(the runner's note, "Sealing"). It may also compare the receipt's schema and policy
name, version and SHA-256 with the `runner.toml` pins it checked before the job, a second
look at the same fact. Review and release use the sealed copy, never the gate folder as
found: on the process backend jobs run as the runner's account, so a stray process could
still write there, and a changed file fails verification. The runner also hashes and
keeps the gate-time review (`.diagnostics/export_gate_review.json`) with the run, for
the review flags: a run record beside the sealed package, never part of it. `review`
reads only that file's `receipt` and `flags`, never its `baseline`.

### `review`: the renderer

```text
reg-export-gate review --export DIR --receipt SHA256 --schema FILE --flags FILE
  [--baseline DIR --baseline-receipt SHA256]
```

`--export` is the run's sealed copy and `--receipt` its recorded hash; the baseline is
the approved package the runner keeps. It prints the rendered review
(`reg_export_gate/DESIGN.md`, "The rendered review") as JSON on stdout and exits 0. It
is `review.rs` with values: the same `verify()` for both folders, the same comparison
and row numbers, and the structure step's `decode` against the schema's published
columns. No second Parquet reader exists anywhere. The suppressions come from the
verified receipt, and the flags from `--flags`, the run's gate-time review, which the
runner seals with the run; it must name `--receipt` as its export, or `review` refuses
`delivery` (`receipt_mismatch`).

- The export must verify against `--receipt` exactly as a baseline does (the receipt
  hashes to it, the folder holds exactly the receipt and its files, each hashes to its
  entry), or it refuses `delivery` (`receipt_mismatch`, exit 15): the human must never
  review bytes other than the sealed ones. A baseline that does not verify is reported
  as such and every row is `new`, as in the review.
- The schema must be the file the export's receipt names (its SHA-256), or it refuses
  `setup` (`receipt_schema_mismatch`, a new rule); an unreadable or invalid schema
  refuses as in `check`. No policy is read: `same_policy` comes from the two receipts.
- A refusal prints `refused: <code>` on stdout and its findings on stderr (rule, file,
  position, never a value), as `export` does today. Exit codes stay 0, 2, 10 and 15;
  `delivery` now means "the named export is not the sealed one".
- It reads no staging folder and has no argument for one, so no true figure can reach
  it. It writes nothing.
- Tests: one golden of the render for an existing review case (changed, new and removed
  rows, a suppressed cell, a flagged row, a check-only sentinel absent), and the
  `receipt_mismatch` refusal on an export with one byte changed. Both at the binary's
  boundary, Rust only (R has no renderer).

### Binaries

The runner ships for macOS arm64 and Linux x86_64 and arm64, and the gate must ship for
each: `reg-run local` runs it on the researcher's Mac and on Linux arm64 developer
machines, and servers may be either Linux. The release matrix adds `reg-export-gate` to
the `aarch64-apple-darwin` and `aarch64-unknown-linux-gnu` legs. Linux arm64 developer
machines already build and test it. macOS arm64 has never run the crate's
suite (its unix-only file opens included), so the implementing change runs it once on a
macOS runner before merging, rather than first meeting it at release. Windows stays out.

Open: the Linux builds link the runner image's glibc (Ubuntu 24.04-era), and the first
trial server's glibc is not known. If it is older, the Linux legs build on an older
image or as static musl targets; the choice waits for that answer, and the runner's
binary takes the same one.

### Deleting server mode

Deleted in the same change, with their tests, per the dead-code rule:

| Deleted | Replaced by |
|---|---|
| `check --project NAME --staging DIR` and `check_project` | the runner's explicit `check` call, after the job's processes have exited, with the run's folders |
| `/etc/reg-export-gate/projects/<name>.json`, `config.rs`, `CONFIG_DIR`, rules `config_missing`, `config_invalid`, `config_writable` | the runner's server configuration names the gate files; `runner.toml` pins them; the runner validates its configuration at start and on reload |
| `export --project NAME --receipt SHA256`, `deliver.rs`, rules `check_only_unsupported`, `destination_writable`, `hash_mismatch` | sealing (receipt hash recorded at gate time, every file verified against it before review and release), the approval record, the agent API's release endpoint and `reg-run wait`'s verification |
| the reviewer's copy, hash and inspect procedure | the runner's review page, from `review` |
| `tests/project/`, `tests/deliver/` | the runner's boundary tests; the corpus and `tests/paths/` keep the check's |

`receipt_mismatch` stays, for `review`. The research skill's export-gate reference
loses its server section to the runner's skill text. MONA's flow is unchanged; the R gate
follows the check's changes, not these deletions (`reg_export_gate/DESIGN.md`, "The R gate
and the corpus").

### Proposal: `identifier_shape` moves to `reg-core`

For the maintainer to confirm. The runner's note form flags anything shaped like a
personal identity number with the backstop's `identifier_shape`. The runner never links
the gate, and would otherwise pull in the Parquet stack for one pure function, so the
function moves to `reg-core` and the gate calls it from there: one implementation,
still pinned by the gate's `tests/backstop/shapes.json`. The gate then depends on
`reg-core`, whose dependencies (serde, serde_json, sha2, a Unicode table) it nearly all
has already; it still reads no catalog.
