# Execution and transfer

Use existing tools and the smallest runner with explicit inputs, failure propagation and
rerun commands. Do not build a general workflow engine for a two-question trial.

## Local and remote responsibilities

Local: fixture tests, full mock pipeline/assertions, exact-artifact mock check,
packaging, verified import, interpretation, figures/tables, HTML, paper and slides.

Restricted server: ingestion, persistent private intermediate caches, real assertions,
investigations, aggregate data files and the mandatory final export-gate check
([export-gate.md](export-gate.md)). MONA returns the gate's output folder as a ZIP;
a runner server releases the approved package to `reg-run wait` ([runner.md](runner.md)). No model calls or automatic
raw-data synchronization. Tables and figures are rendered locally.

The real input folder is outside the project, on the server that holds the data. Mock
inputs are in the project's Git-ignored `.regmeta/mock-data/`, laid out as the real
folder is. A run is mock unless the server makes it real: a runner sets
`RRT_MODE=real`. On MONA `run.R` is real when `DATA_DIR` exists and there is no mock
data, mock the other way round, and stops, naming both folders, when both exist or
neither does. Unless the run is a confirmed mock run, it removes the previous real
export, review copies and manifest before anything that can fail; a mock run keeps its
own state and output (`.regmeta/mock-run/`, `output/mock/`). An unreadable directory,
invalid input or failed assertion in the selected mode halts execution; never retry
with another mode.
Print the selected mode prominently. Verify that mock inputs belong to an approved
invented input set before reading them; a mode flag or filename is not sufficient:
`reg-mock` lists its files in `mock_manifest.json` and labels each with `reg_mock`
metadata, and a real input must not carry the label (`check_inputs()` in
`src/inputs.R`).
No separate hash manifest: the committed spec and seed fix the bytes. Derive separate
cache, result and local-render paths from the selected mode. Ignore caches, mock
outputs, private intermediates, logs, environments and machine-specific configuration.
Disclosure-checked, human-approved real aggregate results and local renders may be
tracked in Git. Mock runs must never overwrite real outputs; missing real results must
never make a paper or slide build use mock results. Refuse input/output overlap. Source
readers must not alter their inputs.

## MONA

The order of work (catalog, `project_data.json`, mock inputs, the delivery, the gate,
MONA's export) and who does each step is in [mona.md](mona.md). On MONA the real input
folder is the delivered files' folder, in the project's read-only `PXXXX_Data`.

A batch is every file in `src/`, uploaded through MONA's web form, and `run.R`
submitted to the batch runner with no arguments. The form takes text files only and
keeps no folders, so `src/` is flat and holds only what runs on MONA; `run.R` is
uploaded once and does not change between batches. The run's last step calls the pinned
`export_gate.R`, uploaded unchanged in `src/` with the chosen schema and policy, never
folded into the project's own code: the receipt's gate version must name those exact
bytes. A Python pipeline runs the gate as a separate `Rscript` step after it
([export-gate.md](export-gate.md)). What leaves is the zip of `output/export/` (the
schema's Parquet files and `receipt.json`), never `.diagnostics/`, the review copies or
staging. Verify accepted formats and runtime before claiming compatibility; do not
concatenate modules into one file. Small nonpersonal reference files the project writes
(a country key) go in `data/` as text, uploaded once to the project folder's `data\`
and again when one changes; never in `src/`.

There is no Git on MONA. The run writes the hash of `run.R` and of every file in `src/` and
`data/` to `output/run_manifest.json` and prints a short source id. A mock run from a clean
local checkout prints the same id for the same files, which names the commit that ran.
Missing packages install from MONA's own mirror in the run's preparation step; nothing
else is downloaded during a run.

`run.R` checks the mode, that the code is ASCII, the input folder, the packages and the
pinned files before any expensive work, and lists the pipeline steps that produced
warnings, by name only, in the log and the manifest; a mock run stops on one.
Diagnostics are not exported: the gate's report stays in `output/.diagnostics/` on MONA.
The batch log (`run.Rout`) also stays on MONA; it may be verbose, and it is never
exported or pasted to the agent.

Use manual MONA upload/export. A simulated local run establishes packaging only. Do not
open the restricted desktop or use a remote model to inspect its data.

## Runner servers

A private server with the toolkit's runner takes the code by git push and runs it as a
job, the gate after it, and a human's review before any release
([runner.md](runner.md)). There is no upload, no sync script and no server path in the
project: `runner.toml` names the jobs, and the server's own config holds the data paths,
the gate files and the reviewers. Never ask for a server alias, credentials or a
private path, and never use ssh.

A server without the runner is not supported by this skill: ask the researcher how its
runs, reviews and releases are done before writing anything for it.

## Incremental builds

The R template uses `targets`: `src/pipeline.R` declares the steps and the cache is in
`.regmeta/targets/` on MONA and `$RRT_CACHE` on a runner server, so a refused gate costs only the steps that changed. For another
stack use an established dependency-aware tool (for example pytask for a
Python/file-based pipeline) rather than writing a cache manager. A Makefile may expose
convenient commands; if Make is the dependency engine, explicitly handle
code/configuration/environment changes rather than relying on output existence alone.
This skill does not mandate a particular engine.

Keep one current cached artifact per active target plus the small dependency state
required by the engine. Model the dependencies between source versions, source adapters,
processing scripts and imported helpers, configuration/parameters, dependency locks,
analyses and output writers. Declare dependencies explicitly; do not assume a workflow
engine discovers every imported helper or changed external dataset. Split processing and
investigation code so changing one regression does not invalidate unrelated
preprocessing. Preserve unchanged source metadata or use appropriate stage-specific
fingerprints during deployment; do not make the global Git commit hash a dependency of
every target. Record that commit in provenance separately.

A regression-only edit should reuse valid analysis data and rerun that regression and
its downstream exports. An upstream data/processing change must invalidate affected
descendants. Partial target files must never count as valid cache entries. Use separate
mock/real caches, rebuild affected assertions with their data, and prune obsolete
generated caches when their active dependencies disappear. Never retain a full
historical cache per commit.

Always execute the export gate over the complete current candidate output set at the
end, even when all analytical targets were reused. Reassemble only requested current
outputs so stale files cannot leak into a new result set. Retain no old remote release
history; use the locally tracked release record as input when the project policy needs
prior-disclosure comparisons, without exposing unreviewed content to the model. Verify
cache reuse and invalidation on mocks with a small targeted check before remote handoff.

## Local handoff gate

1. Run the small fixture-only suite, if the project has one.
2. Prepare the committed execution snapshot (the project folder's committed
   source files).
3. Run that snapshot on separate mock inputs in a fresh directory using the actual
   pipeline/assertions, ending with the export gate.
4. Once an import check exists, verify the labelled mock export against its
   `receipt.json` and import it.
5. Record revision, artifact digest, commands, runtimes and outcomes outside the
   execution snapshot. Real run/release remain pending until completed.

## Archive

Default builds select active tickets and skip closed question-specific computations, not
just their output files. Shared processing remains active only while selected work needs
it. Closed investigations remain in Git. Rerun their recorded commit and command in an
isolated checkout. Do not create growing Git bundles or repository copies per
investigation. Transfer artifacts can be deleted and rebuilt from retained commits.
Reproducibility also requires permitted retention of data versions and dependencies
within their environment.
