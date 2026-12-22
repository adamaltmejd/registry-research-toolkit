---
name: research
description: Work on research questions in a register project that `project-setup` has
  set up. Add a question and its analysis, run the pipeline on mock data through the
  export gate, prepare a batch for the server that holds the data (MONA or another),
  and import results a human has approved. Use when the user asks for an analysis, a
  result, a run or a batch in such a project.
---

# Research in a register project

The project folder has `AGENTS.md`, `RESEARCH.md`, `project_data.json`, `src/`, and
`run.R` (a MONA project) or `runner.toml` (a project on a runner server). If it does
not, use the `project-setup` skill first. If a question needs data the project lacks,
change the order with the `project-data` skill and the mock files with `mock-data`
before writing the analysis.

## Boundaries

- No agent runs where the row-level data is. On MONA the researcher uploads, runs and
  exports; on a runner server the agent submits and a human approves each start and
  each release.
- The agent reads code, catalog metadata, mock data and results a human has approved
  for model access. Never a real run's log, error text, diagnostics file, screenshot or
  unapproved export. A gate pass is not that approval.
- A failed real run is reported to the agent by codes only: on a runner server its
  status (`code_error`, `gate_refused:structure`, ...), a refusal's gate findings (rule,
  file, column; an undeclared one by position, never a value), perhaps the server's
  message for the job's exit code ([runner.md](references/runner.md), "Job messages") and perhaps a human's
  note; on MONA the gate's category (`setup`, `inventory`, `structure`, `disclosure`,
  `backstop`) or the step a run stopped in before the gate (packages, pins, pipeline and
  which target). Reproduce it on mock data. A small cell never refuses (the gate
  suppresses it and passes), so most refusals are pipeline bugs the mock run shows too.
  A refusal on real data after a passing mock run is one the real data alone can cause:
  `structure` `too_large` (more rows or bytes than the mock), `backstop` on a real value,
  or an impossible real value; a human investigates it on the server. `setup` is a
  human's to look at (paths, packages, pins, the server's gate files), not a reason to
  change the analysis.
- On MONA a real run that passes is reported by its source id and its
  `TARGETS WITH WARNINGS` line: the names of the steps that warned, never the warnings'
  text. A warned step's result is suspect: find the cause from the code and mock data
  (shape mock data to provoke it), and fix it or rule it harmless before the export is
  used.
- A mock run shows that the code runs. It is never a result.
- reg-run's folder (`reg-run config-dir` prints it; `~/.config/reg-run/` by default)
  is the human's alone: while `reg-run connect` runs it holds the session's tokens.
  Never read, list or use anything in it, even to get past a 401: `submit`, `wait` and
  git use the agent address with no token. Ask the human instead.

## A question

One Markdown ticket per question, `questions/q<NNN>-<slug>.md`, with `id`, `title`,
`status` and `depends_on` frontmatter and the question, method and answer in prose
([contracts.md](references/contracts.md), "Questions"). Ask the researcher about
anything that changes the population or the estimand; state other assumptions in the
ticket. The agent proposes methods, not research questions.

## An analysis

[example/](example/) is a worked question on LISA 2021 and 2022: persons and mean
disposable income by sex and year. Read it as a pattern. Never copy it into a project.
Its `mock/` is a project's `.regkit/mock/`.

1. **Inputs** (`src/inputs.R`). Add each source to `SOURCES`: its files by year (a file
   that pools years has no year name and maps its own `year` column), as paths inside
   the input folder, and its stored column names by the project's names, from the order
   answer or the approved `describe_data.R` package (`project-data` skill). A file's year is never parsed from
   its name. `check_inputs()` reads Parquet metadata: a project with other formats
   (`.fst`) adapts it with its own mock marker, checked against `REG_MODE`.
2. **Analysis** (the question's file, `src/q<NNN>.R`, named by the ticket's id). A
   function from input rows to person-level rows, never counts or statistics. Put the
   data assertions in it (`stopifnot` on keys, ranges, uniqueness): they run on mock
   and real data alike, so assert a real-world bound only where the mock is shaped to it
   (`mock-data`, Limits).
3. **Disclosure** (the end of the same file). One function turns the rows into the
   schema's tables: every count as its true persons and cell key (`cell_counts()`, with
   the keys `read_keys(cell_keys)` reads once per step), every statistic as computed,
   the minimal set only, and an optional `review_flag`. The gate perturbs, suppresses
   and rounds; nothing in the project does ([export-gate.md](references/export-gate.md),
   "The disclosure policy"). For a regression, `term_counts()` gives every staged
   term's truths and keys and its support cells from the cells the pipeline declares
   for it ([regression.md](references/regression.md)). A statistic that is not finite (0/0, a mean over an
   empty subset) becomes null, "not applicable", in `release_tables()`.
4. **Pipeline** (`src/pipeline.R`). Add the question's file to `SRC_FILES`. Per input,
   a `format = "file"` target for its files that always runs, and one that reads them.
   The key step, `cell_keys` (`prepare_keys()`), takes the person ids of every input
   whose persons a table counts (a small `<input>_ids` target each, so the step, which
   runs every time, never loads a whole input), and, named by unit, the ids of any
   other unit a table counts (`school = school_ids`). It is the only step that writes
   the key file: add a new input's ids to it, never a second key step. Then one target per
   analysis and per disclosed result, each result taking `cell_keys` and named in
   `release_tables()`. `staged` stays the last target.

Code is ASCII. MONA's R reads a file in code page 1252, not UTF-8, so a column name
or label with å, ä or ö typed into code changes on the real run only. Write such text
with `\uXXXX` escapes (`"V\u00e5rd"` for Vård); comments may hold any text. On MONA
every run checks `run.R` and the R files in `src/` and stops, naming file and line, on a
non-ASCII character outside a comment. Write a runner project's code the same way,
though nothing checks it there.

### Regression terms and a binary outcome

A coefficient rests on cells of persons, which the pipeline declares for each staged
term (`term_counts()`), and a 0/1 outcome is staged as counts, never a share. The
shapes, the estimation rows and the rules are in
[regression.md](references/regression.md).

### Designs the schema fits

- **An F test with G − 1 degrees of freedom.** Publish `wald_chi2`, `restrictions` and
  `clusters` on the test row. The reporting helper
  ([scripts/derived.R](scripts/derived.R)) rebuilds F(q, G − 1) after release (`wald_f`,
  `wald_f_p_value`); stage no F or p-value yourself.
- **More than five keys.** Join the extra key values in `group_5` with a stated
  separator, named in the table's comment (`"<field k>|<institution>"`).
- **A binned plot of a 0/1 outcome.** Stage each bin's ones and zeros as two counts
  (`cell_counts()`); the gate adds the noise and applies the floor. The share is derived
  after release from the noisy counts, so the plotted share is noisy.
- **A profile demeaned within cutoff.** The coefficients of bin dummies in a regression
  with cutoff fixed effects: a `coefficients.parquet` model, one term per bin. With the
  cutoff effects absorbed, a bin's coefficient draws on every cutoff-by-bin cell its
  cutoffs link it to (a bin shared by two cutoffs carries one cutoff's persons into the
  other's bins), so each bin's term declares one cell per cutoff-by-bin cell of the
  model, or of its connected cutoffs where the design splits into parts, and
  `outcome = y` splits each into its ones and zeros (declare no split cells yourself). With many sparse cutoffs most bins are suppressed; the plain share from
  counts is the figure that remains.
- **A scatter of individual points** is never published, demeaned or not.
- **Counts of other units** (schools, firms, cutoffs). `cell_counts(rows, by, keys,
  unit = "school", unit_id = "school_id")` adds the unit's true count and key beside the
  persons, from keys `prepare_keys()` made for that unit (`prepare_keys(lisa_ids, school
  = school_ids)`); the gate writes `n_units`, floored on its units and on the persons,
  and every statistic on the row rests on both. Person-years are a unit of their own
  (`unit = "person_year", unit_rows = TRUE`: one row per person and year, each keyed by
  its person). A unit needs one of the two; neither or both stops the step. A count of rows that divides back to its persons (a balanced panel) is
  flagged `balanced_panel` by the gate.
- **A magnitude of a variable that is non-negative by definition** (a turnover, a gross
  wage) carries its dominance shares from `dominance_shares(rows, by, value, id, weight)`,
  merged on the statistic's rows: the gate flags `dominance` where one unit holds half
  the total or two hold 70%. Pass what the statistic uses: its weight column, and as
  `id` the protected unit's id where that is not the person (a firm's). A negative
  value stops the helper. A variable that can be negative (disposable income, a change,
  profits and losses) gets no shares: where a few units may dominate it, set
  `dominance` yourself. A statistic that is not a magnitude leaves both columns out.

## Files

`src/` is flat and holds only text files that run on the server: no subfolders, no
tests, no notes. `src/staging.R` and the pinned files (`cell_key.R`, the schema, the
policy, and on MONA `export_gate.R`) are not edited; on MONA neither are `run.R` (but
for `PACKAGES`) and `src/review.R`, and `src/approved.txt` changes only at import
("Results"). The export is the schema's Parquet files and `receipt.json`; tables and
figures are made locally from them.

- **One file per question.** Steps several questions share (reading, cleaning, a
  cohort) go in a few area files named by what they hold (`src/cohort.R`). Each
  question is one file, `src/q<NNN>.R`: its analysis, then its tables at the end, so a
  question's code is in one place. A file is never renamed or split for tidiness: MONA
  keeps a file a batch no longer uploads. Moving a function between files reruns no
  target, so move code freely and keep the names.
- **`SRC_FILES`** in `src/pipeline.R` lists the files the pipeline sources, in order.
  On MONA every run, mock runs too, stops on a file in `src/` that it does not list
  (other than `pipeline.R`, `review.R`, `approved.txt` and the pinned files), naming
  it, and on a listed file that is missing. A file that goes stays out of the list, and
  the researcher removes it on MONA.
- **`data/`** holds reference files the project writes itself: a country key, a code
  mapping. Small, nonpersonal, text (CSV), committed, flat, never anything from the
  server. The pipeline reads it as a `format = "file"` target
  (`file.path("data", "<file>.csv")`) and a reader target, so a change reruns what uses
  it. Read text with `encoding = "UTF-8"`. On MONA the researcher uploads one to the
  project's `data/` folder once, and again when it changes; a file removed from `data/`
  is deleted there too, and the source id covers every file in `data/`, hidden ones too.
  On a runner server `data/` travels with the commit.

## Packages and data.table

A new package goes in `rproject.toml` (`rv add <package>`), and on MONA also in
`PACKAGES` in `run.R`; a mock run stops if the lists differ. MONA installs it from its
own mirror, in whatever version that holds; the run manifest records the versions that
ran. A runner server builds the lockfile's packages when a human runs `reg-run
packages`; until then a run of the new commit ends `env_missing`, so tell the researcher
when a batch changes `rv.lock`.

With data.table:

- Write `dt[flag == TRUE]`, never `dt[flag]`: a single name there is looked up outside
  the table, not as a column. `jarl.toml` turns off the rule that would "fix" it.
- `:=` and `set*()` change a table in place. A step that modifies its input starts with
  `copy()`, or it alters the cached result of the step before it.

## A mock run

A run is a mock run unless the server says otherwise, so every local run is one.

- **MONA:** `Rscript run.R`. It is mock when `.regkit/mock-data/` exists and
  `DATA_DIR` does not, real the other way round, and stops on both or neither. It
  checks that the code is ASCII, the input folder, the packages and the pinned files,
  builds the pipeline (unchanged steps are skipped) and ends with the export gate. A
  mock run keeps its own keys, staging and archive (`.regkit/mock-run/`) and output
  (`output/mock/`). A pass leaves `output/mock/export/`, the review copies in
  `output/mock/review/` and `output/mock/run_manifest.json`, and prints a source id
  and a `BASELINE` line. A refusal leaves no export; its report is
  `output/mock/.diagnostics/export_gate_report.json`, readable on a mock run. A real
  run on MONA writes the same under `output/`.
- **A runner server:** `reg-run local pipeline` runs the job as the server would, on a
  read-only copy of the working tree's tracked and untracked files that `.gitignore`
  does not ignore, committed or not (`export-ignore` applies only on the server, and
  `git push` sends only commits), with `.regkit/mock-data/` as
  `REG_DATA`, fresh staging and cache folders (`--keep-cache` keeps the cache between
  mock runs, [runner.md](references/runner.md)), the mock keys in `.regkit/keys/`, then
  the gate (`reg-export-gate` on the path, with the project's pinned schema and policy).
  Both tools run at the latest release (`project-setup` skill, `references/local-tools.md`).
  Its last line is the status the server would give: `awaiting_review` is a pass.
  Everything is shown on the terminal; the gate folder's path is on stderr.

A step that warns stops a mock run, which shows the warnings: fix the cause. Fix a
refusal in the analysis or the disclosure stage. Never change the policy to make a run
pass. The project's first mock run is also its first check of the tooling: a failure
before the pipeline starts (packages, pins, the mock folder) is a setup fault, fixed
there.

Tests in `tests/` run locally only, on small hand-written fixtures, never on mock data
or real data. Add one for a named failure an assertion cannot catch. Do not test that
the gate refuses a bad file: the gate's own cases cover it.

## Spending real runs

A real run can take hours (one took 5 h 40 min, mostly matching), and a human starts
each one. Spend them with care:

- The real run's cache stays on the server, so a run rebuilds only what changed.
  Changing a function reruns every target that calls it and everything after them, and
  changing `SOURCES` reruns the reads, so an edit to an early, expensive step (reading,
  matching, a cohort) reruns the whole pipeline. Batch such edits together, and check
  them on mock data first.
- A follow-up check is a new target on cached results (`<rows>` of an existing step),
  leaving the expensive step as it is, so the run reruns only the new target (beside
  the steps that always run: the file checks, the key step and staging).
- What the agent learns from a real run comes as a small diagnostic table through the
  gate, disclosed like any other (counts by a few groups, a share missing), which a
  human reviews and releases. Never ask for the log or for values read off the screen.

## A batch on MONA

A batch is the committed `src/` and `data/` at one commit.

1. `air format .` and `jarl check .`, then commit. From the clean checkout, run the
   tests and a mock run that ends in a pass.
2. Write the commit and the printed source id in the ticket. The id is a hash of
   `run.R` and every file in `src/` and, when the project has a `data/` folder, in it, so the real run prints the same id
   when the files on the server are the committed ones.
3. Tell the researcher what to do, in a few lines: empty `src/` on the server and
   upload every file in `src/` into it (and a changed `data/` file; delete one removed
   from `data/`), submit `run.R`, compare the source id, review, export
   ([mona.md](references/mona.md)).

`run.R` is uploaded once. Tell the researcher when a batch needs it again (a changed
data folder, package list, schema, policy or pin). After a re-pin they upload `run.R` and
every file in `src/`: `run.R`'s `PINS` must match the files beside it.

## A batch on a runner server

A batch is one commit, run as one job. [runner.md](references/runner.md) has the
commands, the status codes and what each asks of the agent.

1. `air format .` and `jarl check .`, then commit. Run the tests and
   `reg-run local <job>` (the job the batch runs, usually `pipeline`) until it ends
   `awaiting_review`, or `finished` for a job with `export = false`, which exports
   nothing.
2. Push the commit to the runner's repository, on a branch of your own:
   `git push runner HEAD:agent/<name>`. Only `agent/*` branches take an agent's push.
   A push that adds or changes `rv.lock` needs a human's `reg-run packages` first, or the
   run ends `env_missing`: tell the researcher before submitting.
3. `reg-run submit <project> agent/<name> <job>` prints the run id. Write the commit
   and the run id in the ticket.
4. `reg-run wait <id>`. When the server approves starts, tell the researcher to approve
   this one first: `wait` waits through start approval. It ends when the run awaits
   review (exit 11: tell the researcher, then wait again), with a final status and no
   release (exit 10, the status and any note printed), or with the approved package
   installed in `results/<id>/` and recorded in `results/manifest.json` (exit 0). A job
   with `export = false` succeeds with `finished` (exit 0), with no package to install.

What the agent may do: push to `agent/*`, submit, wait, cancel its own run before it
awaits review (`reg-run cancel <id>`, for a run started by mistake), read status codes
and humans' notes, fetch and install approved packages, and read the project's approved
releases.
What it must never do: ask for a run's log, error text, screenshots or unapproved
output, point a browser at the review UI, or use ssh or any other route to the server.

## Results

**On MONA.** The researcher reviews the export where it was made, sends it out, and
approves it for model access. Then:

1. Import only what the researcher sent out from the server, never a local mock run's
   `output/mock/export/`: a receipt does not say which mode ran. Check every file
   against `receipt.json`, and the receipt against the pins in `run.R`
   ([export-gate.md](references/export-gate.md), "Importing an export"). A mismatch
   is a rejected import.
2. Keep the export unchanged in `results/<date>/` and commit it. Append the SHA-256 of
   its `receipt.json` to `src/approved.txt` as a new last line and commit it with the
   export: the next run on the server then shows the researcher only what changed since
   this export.

**On a runner server.** `reg-run wait` has checked the package against its receipt and
the receipt against the approved SHA-256 before installing it in `results/<id>/`, which
Git ignores, and records the run in `results/manifest.json`: its run id, job, commit and
receipt SHA-256, no value. Commit the manifest after each install; never edit it by
hand. The manifest is the record of which approved runs a paper's tables come from: a
co-author or a replication package fetches those runs again and checks each receipt
against it. The runner's approvals replace `src/approved.txt`: each review compares
with the last approved run of the same job on the branch, or on `main`.

**Either way**, write the answer in the ticket, with the commit, the source id or run
id and the result folder. A cell the receipt lists as suppressed is "suppressed by the
gate"; the pipeline's own nulls are "not applicable". Neither is zero, and neither is
rebuilt from margins. Degrees of freedom, adjusted R², the model F, standard p-values
and intervals come from [scripts/derived.R](scripts/derived.R) on the installed export
(`absorbing =` every model that absorbs fixed effects: it gets no degrees of freedom),
labelled as derived from the perturbed `n_obs` ([export-gate.md](references/export-gate.md),
"Importing an export").

Make tables, figures and text locally from `results/`. A new sample, grouping or
statistic needs a new real run; a change of presentation does not.

## A new gate version

The gate's files ship with this plugin. A plugin update that changes them is a
deliberate re-pin in each project: [export-gate.md](references/export-gate.md),
"What changed", says per version which files to replace unchanged, which project
functions change and what the first review after it shows. A gate reads one version of the
schema and drops the old one: a project pinned to a dropped version is refused at setup,
with a line naming both versions, and moves by "Schema migrations" in the same file.
Everything else a release changes in a project's files, and the re-pin steps, are in
[UPGRADING.md](../../UPGRADING.md).

## Toolkit problems

A catalog answer that looks wrong, a missing variable or a step of this skill that did not
work: offer the user a note about it, as the `catalog-search` skill's "Feedback" section
says.

## References

- [contracts.md](references/contracts.md): tickets, source contracts, runs, results and
  disclosure.
- [execution.md](references/execution.md): local and server work, incremental builds.
- [export-gate.md](references/export-gate.md): the gate, its pins, the disclosure
  policy, cell keys, importing, the derived figures, what changed per version.
- [mona.md](references/mona.md): a project on MONA.
- [runner.md](references/runner.md): a project on a runner server.
- [regression.md](references/regression.md): staging regression terms and a 0/1 outcome.
