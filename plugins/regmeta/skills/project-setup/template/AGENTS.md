# <project name>

A register research project. `RESEARCH.md` says what it studies.

## Boundaries

- No agent runs on the server that holds the row-level data (<MONA, project P1234>).
  The researcher uploads, runs and exports.
- Row-level data never leaves that server. Only what the export gate passed and the
  researcher reviewed.
- Read an export only after the researcher has approved it for model access. Never read
  a batch log or a diagnostics file from a real run.
- Read only this folder and the sources the researcher names.

## Layout

```text
RESEARCH.md        what the project studies
project_data.json  the data: the order, and what is delivered
run.R              the runner; uploaded once; only its settings block changes
rproject.toml, rv/, .Rprofile, air.toml, jarl.toml   local R tooling; never uploaded
src/               everything that runs on the server: flat, text only
data/              reference files the project writes: flat, text, uploaded when changed
tests/             local tests on small fixtures
questions/         one ticket per research question
output/            a run's export/, review/, run_manifest.json (ignored)
results/           approved real exports, by date
.regmeta/          mock/ (rules, committed); mock-data/, keys/, staging/, targets/, exports/ (ignored)
```

## Commands

- A mock run: `Rscript run.R` (the `.Rprofile` sets `REGMETA_MOCK`). It ends with the
  export gate and prints a source id.
- Before a commit: `air format .` and `jarl check .`.
- Packages: `rv sync`. A new package goes in `rproject.toml` and in `PACKAGES` in
  `run.R`; say so to the researcher, because `run.R` is then uploaded again.
- A real run happens only on the server: `run.R` as it is, with no arguments.

## A batch

1. Commit, then a mock run from the clean checkout that passes the gate.
2. The researcher uploads every file in `src/`, empties `src\` in
   `<MONA code folder, e.g. //micro.intra/projekt/P1234$/P1234_Gem/project>`, moves the
   uploaded files into it (a new or changed `data/` file into `data\`, and deletes from
   `data\` a file removed from `data/`) and submits `run.R` to the batch runner. A run
   stops on a file in `src/` that `SRC_FILES` in `src/pipeline.R` does not list.
3. The source id in the log equals the mock run's, and the researcher reports the
   `TARGETS WITH WARNINGS` line below it (names only). The researcher checks the
   `BASELINE` line, reviews `output\review\` (`_changes.csv` first), zips
   `output\export\` and exports it.
4. At import, the receipt's SHA-256 goes on a new line of `src/approved.txt`: the next
   run reviews only what changed since that export.

## Pins

- Catalog: <global | steward host>, release `reg_meta/v<X.Y.Z>`; `reg-mock` the same.
- Export gate 0.9.0, schema `aggregates` (version 3), policy `aggregates-min10`, cell key
  0.5.0.
  Their hashes are `PINS` in `run.R`; a run stops on a file that differs.

## Skills (plugin `regmeta`)

- `catalog-search`: what a register, variable or code means.
- `project-data`: change `project_data.json`; the data summary.
- `mock-data`: make or update the mock files.
- `research`: questions, analyses, runs, batches, results.
