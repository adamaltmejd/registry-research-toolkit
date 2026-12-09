---
name: research
description: Work on research questions in a register project that `project-setup` has
  set up. Add a question and its analysis, run the pipeline on mock data through the
  export gate, prepare a batch for the server that holds the data (MONA or another),
  and import results a human has approved. Use when the user asks for an analysis, a
  result, a run or a batch in such a project.
---

# Research in a register project

The project folder has `AGENTS.md`, `RESEARCH.md`, `project_data.json`, `run.R` and
`src/`. If it does not, use the `project-setup` skill first. If a question needs data
the project lacks, change the order with the `project-data` skill and the mock files
with `mock-data` before writing the analysis.

## Boundaries

- No agent runs where the row-level data is. The researcher uploads, runs and exports.
- The agent reads code, catalog metadata, mock data and results the researcher has
  approved for model access. Never a batch log, a diagnostics file or an unapproved
  export. A gate pass is not that approval.
- A refused real run is reported to the agent by its category code only (`setup`,
  `inventory`, `structure`, `disclosure`, `backstop`). A real run that fails before the
  gate is reported by the step it stopped in (packages, pins, pipeline and which
  target), never by the log's text. Reproduce either on mock data. A small cell never
  refuses (the gate suppresses it and passes), so most refusals are pipeline bugs the
  mock run shows too. A refusal on real data after a passing mock run is one the real
  data alone can cause: `structure` `too_large` (more rows or bytes than the mock),
  `backstop` on a real value, or an impossible real value; the researcher investigates
  it on the server. `setup` there is the researcher's to look at (paths, packages,
  pins), not a reason to change the analysis.
- A real run that passes is reported by its source id and its `TARGETS WITH WARNINGS`
  line: the names of the steps that warned, never the warnings' text. A warned step's
  result is suspect: find the cause from the code and mock data (shape mock data to
  provoke it), and fix it or rule it harmless before the export is used.
- A mock run shows that the code runs. It is never a result.

## A question

One Markdown ticket per question, `questions/q<NNN>-<slug>.md`, with `id`, `title`,
`status` and `depends_on` frontmatter and the question, method and answer in prose
([contracts.md](references/contracts.md), "Questions"). Ask the researcher about
anything that changes the population or the estimand; state other assumptions in the
ticket. The agent proposes methods, not research questions.

## An analysis

[example/](example/) is a worked question on LISA 2021 and 2022: persons and mean
disposable income by sex and year. Read it as a pattern. Never copy it into a project.
Its `mock/` is a project's `.regmeta/mock/`.

1. **Inputs** (`src/inputs.R`). Add each source to `SOURCES`: its files by year (a file
   that pools years has no year name and maps its own `year` column) and its stored
   column names by the project's names, from the order answer or the data
   summary (`project-data` skill). A file's year is never parsed from its name.
2. **Analysis** (the question's file, `src/q<NNN>.R`, named by the ticket's id). A
   function from input rows to person-level rows, never counts or statistics. Put the
   data assertions in it (`stopifnot` on keys, ranges, uniqueness): they run on mock
   and real data alike.
3. **Disclosure** (the end of the same file). One function turns the rows into the
   schema's tables: every count as its true persons and cell key (`cell_counts()`, from
   the keys `step_keys()` reads once per step), every statistic as computed, the
   minimal set only, and an optional `review_flag`. The gate perturbs, suppresses and
   rounds; nothing in the project does ([export-gate.md](references/export-gate.md),
   "The disclosure policy").
4. **Pipeline** (`src/pipeline.R`). Add the question's file to `SRC_FILES`. Per input,
   a `format = "file"` target for its files that always runs, and one that reads them;
   then one target per analysis and per disclosed result, and each result named in
   `release_tables()`. Every disclosure step takes `cell_keys`, so a new key epoch runs
   it again.

Code is ASCII. MONA's R reads a file in code page 1252, not UTF-8, so a column name
or label with å, ä or ö typed into code changes on the real run only. Write such text
with `\uXXXX` escapes (`"V\u00e5rd"` for Vård); comments may hold any text. Every run
checks `run.R` and the R files in `src/` and stops, naming file and line, on a non-ASCII
character outside a comment.

## Files

`src/` is flat and holds only text files that run on the server: no subfolders, no
tests, no notes. `run.R` (but for `PACKAGES`), `src/staging.R`, `src/review.R` and the
four pinned files (`export_gate.R`, `cell_key.R`, the schema and the policy) are not
edited. `src/approved.txt` changes only at import ("Results"). The export is the
schema's Parquet files and `receipt.json`; tables and figures are made locally from
them.

- **A few stable files.** Steps several questions share (reading, cleaning, a cohort)
  go in a few area files named by what they hold (`src/cohort.R`). Each question is one
  file, `src/q<NNN>.R`: its analysis, then its tables. A file is never renamed or split
  for tidiness: the server keeps a file a batch no longer uploads. Moving a function
  between files reruns no target, so move code freely and keep the names.
- **`SRC_FILES`** in `src/pipeline.R` lists the files the pipeline sources, in order.
  Every run, mock runs too, stops on a file in `src/` that it does not list (other than
  `pipeline.R`, `staging.R`, `review.R`, `approved.txt` and the pinned files), naming
  it, and on a listed file that is missing. A file that goes stays out of the list, and
  the researcher removes it on the server.
- **`data/`** holds reference files the project writes itself: a country key, a code
  mapping. Small, nonpersonal, text (CSV), committed, flat, never anything from the
  server. The researcher uploads one to the project's `data/` folder on the server once,
  and again when it changes; a file removed from `data/` is deleted there too. The
  pipeline reads it as a `format = "file"` target (`file.path("data", "<file>.csv")`)
  and a reader target, so a change reruns what uses it. Read text with
  `encoding = "UTF-8"`. The source id covers every file in `data/`, hidden ones too: a
  file on the server that differs from the committed one, or is not in it, changes the
  id.

## Packages and data.table

A new package goes in `rproject.toml` (`rv add <package>`) and in `PACKAGES` in `run.R`;
a mock run stops if the lists differ. The server installs it from its own mirror, in
whatever version that holds; the run manifest records the versions that ran.

With data.table:

- Write `dt[flag == TRUE]`, never `dt[flag]`: a single name there is looked up outside
  the table, not as a column. `jarl.toml` turns off the rule that would "fix" it.
- `:=` and `set*()` change a table in place. A step that modifies its input starts with
  `copy()`, or it alters the cached result of the step before it.

## A mock run

```bash
Rscript run.R
```

The project's `.Rprofile` sets `REGMETA_MOCK`, so a local run is a mock run. Without
that file: `REGMETA_MOCK=1 Rscript run.R`.

The run checks the mode, that the code is ASCII, the input folder, the packages and the
pinned files, builds the pipeline (unchanged steps are skipped), writes staging and ends
with the export gate. A step that warns stops a mock run; read its warnings with the
`targets::tar_meta` call the error names and fix the cause (a real run only lists the
steps that warned). A pass leaves `output/export/`, the review copies in
`output/review/` (what changed since the last approved export) and
`output/run_manifest.json`, and prints a source id and a `BASELINE` line. A refusal
leaves no export; its report is `output/.diagnostics/export_gate_report.json`, readable
on a mock run. Fix the analysis or the disclosure stage. Never change the policy to
make a run pass.

The project's first mock run is also its first check of the tooling. A failure before
the pipeline starts (packages, pins, the mock folder) is a setup fault: fix it there.

Tests in `tests/` run locally only, on small hand-written fixtures, never on mock data
or real data. Add one for a named failure an assertion cannot catch. Do not test that
the gate refuses a bad file: the gate's own cases cover it.

## A batch

A batch is the committed `src/` and `data/` at one commit.

1. `air format .` and `jarl check .`, then commit. From the clean checkout, run the
   tests and a mock run that ends in a pass.
2. Write the commit and the printed source id in the ticket. The id is a hash of
   `run.R` and every file in `src/` and `data/`, so the real run prints the same id
   when the files on the server are the committed ones.
3. Tell the researcher what to do, in a few lines: empty `src/` on the server and
   upload every file in `src/` into it (and a changed `data/` file; delete one removed
   from `data/`), submit `run.R`, compare the source id, review, export. On MONA:
   [mona.md](references/mona.md). On another server:
   [operator-review.md](references/operator-review.md).

`run.R` is uploaded once. Tell the researcher when a batch needs it again (a changed
data folder, package list, schema, policy or pin).

A real batch can take hours (one took 5 h 40 min, mostly matching), and the researcher
starts each one. Spend them with care:

- The real run's cache stays on the server, so a batch rebuilds only what changed.
  Changing a function reruns every target that calls it and everything after them, so
  an edit to an early, expensive step (reading, matching, a cohort) reruns the whole
  pipeline. Batch such edits together, and check them on mock data first.
- To look into a real result, add a diagnostic as a new target on the cached results
  (`<rows>` of an existing step); leave the expensive step as it is, so the batch
  reruns only the new target.
- What the agent learns from a real run comes as a small diagnostic table through the
  gate, disclosed like any other (counts by a few groups, a share missing), which the
  researcher reviews and exports. Never ask for the log or for values read off the
  screen.

## Results

The researcher reviews the export where it was made, sends it out, and approves it for
model access. Then:

1. Import only what the researcher sent out from the server, never a local mock run's
   `output/export/`: a receipt does not say which mode ran. Check every file against
   `receipt.json`, and the receipt against the pins in `run.R`
   ([export-gate.md](references/export-gate.md), "Importing an export"). A mismatch is
   a rejected import.
2. Keep the export unchanged in `results/<date>/` and commit it. If the project's
   `run.R` is baseline-aware (it sets `APPROVED`;
   [export-gate.md](references/export-gate.md), "The review"), append the SHA-256 of
   its `receipt.json` to `src/approved.txt` as a new last line and commit it with the
   export: the next run on the server then shows the researcher only what changed since
   this export. Otherwise skip this.
3. Write the answer in the ticket, with the commit, the source id and the result folder.
   A cell the receipt lists as suppressed is "suppressed by the gate"; the pipeline's
   own nulls are "not applicable". Neither is zero, and neither is rebuilt from
   margins. Degrees of freedom, adjusted R², the model F, standard p-values and
   intervals come from [scripts/derived.R](scripts/derived.R) on the imported export,
   labelled as derived from the perturbed N
   ([export-gate.md](references/export-gate.md), "Importing an export").

Make tables, figures and text locally from `results/`. A new sample, grouping or
statistic needs a new batch; a change of presentation does not.

## References

- [contracts.md](references/contracts.md): tickets, source contracts, runs, results and
  disclosure.
- [execution.md](references/execution.md): local and remote work, transfers,
  incremental builds.
- [export-gate.md](references/export-gate.md): the gate, its pins, the disclosure
  policy, cell keys, importing, the derived figures.
- [mona.md](references/mona.md): a project on MONA.
- [operator-review.md](references/operator-review.md): another server, and approval for
  model access.
