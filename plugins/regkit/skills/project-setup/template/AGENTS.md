# <project name>

A register research project. `RESEARCH.md` says what it studies.

## Boundaries

- No agent runs on the server that holds the row-level data (<MONA, project P1234 |
  the runner server, project <name>>). A human starts, reviews and releases every real
  run.
- Row-level data never leaves that server. Only what the export gate passed and a human
  reviewed.
- Read an export only after a human has approved it for model access. Never ask for or
  read a real run's log, error text, diagnostics or screenshots.
- Read only this folder and the sources the researcher names.

## Layout

```text
RESEARCH.md        what the project studies
project_data.json  the data: the order, and what is delivered
run.R | runner.toml   MONA's batch script | the runner's jobs and gate pins
rproject.toml, rv.lock, rv/, .Rprofile, air.toml, jarl.toml   R tooling
src/               everything that runs on the server: flat, text only
data/              reference files the project writes: flat, text
tests/             local tests on small fixtures
questions/         one ticket per research question
reports/           local scripts that make tables and figures from an export
output/            mock tables; MONA: also a run's export/, review/, run_manifest.json (ignored)
results/           approved exports: MONA by date; runner results/<run>/ (ignored) and
                   manifest.json (committed)
.regkit/           mock/ (rules, committed); mock-data/, keys/, staging/, output/, targets/ (ignored)
```

## Commands

- Before a commit: `air format .` and `jarl check .`, where installed.
- Packages: `rv sync`. A new package goes in `rproject.toml` (`rv add`).

<Keep the one batch section that applies; delete the other.>

## A batch on MONA

1. A mock run: `Rscript run.R` (mock unless `DATA_DIR` exists, so always locally). It
   ends with the export gate and prints a source id. A new package also goes in
   `PACKAGES` in `run.R`; say so to the researcher, because `run.R` is then uploaded
   again.
2. Commit, then a mock run from the clean checkout that passes the gate.
3. The researcher uploads every file in `src/`, empties `src\` in
   `<MONA code folder, e.g. //micro.intra/projekt/P1234$/P1234_Gem/project>`, moves the
   uploaded files into it (a new or changed `data/` file into `data\`, and deletes from
   `data\` a file removed from `data/`) and submits `run.R` to the batch runner. A run
   stops on a file in `src/` that `SRC_FILES` in `src/pipeline.R` does not list.
4. The source id in the log equals the mock run's, and the researcher reports the
   `TARGETS WITH WARNINGS` line below it (names only). The researcher checks the
   `BASELINE` line, reviews `output\review\` (`_changes.csv` first), zips
   `output\export\` and exports it.
5. At import, the receipt's SHA-256 goes on a new line of `src/approved.txt`: the next
   run reviews only what changed since that export.

## A batch on the runner

1. A mock run: `reg-run local pipeline` (mock data, the server's contract, the gate). It
   prints the status the server would give; `awaiting_review` is a pass (`finished` for
   a job with `export = false`).
2. Commit, push to the runner: `git push runner HEAD:agent/<name>` (the remote is
   `$REG_RUN_URL/git/<project>.git`); `submit` and `wait` read `REG_RUN_URL` too. When
   `printenv REG_RUN_URL` is empty, it is set on this machine to `reg-run connect`'s agent
   address, `http://127.0.0.1:7651`, never in a committed file. Ask before editing a
   settings file (`research` skill, `references/runner.md`, "Setting up the remote", for
   Claude Code and Codex). Never port 7650.
3. `reg-run submit <project> agent/<name> pipeline` prints the run id;
   `reg-run wait <id>` waits. A human approves the start and later the release. On
   `approved` the package is in `results/<id>/` and the run in `results/manifest.json`
   (written by `wait`, never by hand): commit the manifest. Every branch shares the
   cache: before trying a change to an expensive step, add `--cache trial` to `submit`,
   or the shared result is overwritten. When the lockfile changes or a step reads a file
   `targets` does not track, use a cache name not used before: `targets` does not notice
   a package update (`research` skill, `references/runner.md`, "The cache").
4. A status other than `approved` is all there is: a code, perhaps the server's message
   for the job's exit code, and perhaps a human's note.
   Reproduce it on mock data. Never ask for the log, and never open the review UI.

## Pins

- Catalog: <global | steward host>, release `<X.Y.Z>` (`regkit_version`). `reg-mock`,
  `reg-run` and `reg-export-gate` run at the latest release.
- Schema `aggregates` (version 5), policy `aggregates-min10` (version 7), cell key 0.8.0,
  as the `regkit` plugin ships them. Their hashes are `PINS` in `run.R` or `[gate]` in
  `runner.toml`; a run stops on a file that differs.
- Export gate: on MONA the pinned `export_gate.R` 0.15.0; a runner server runs its own
  `reg-export-gate`, and its receipts name that version.

## Skills (plugin `regkit`)

- `catalog-search`: what a register, variable or code means.
- `project-data`: change `project_data.json`; describe a delivery (`describe_data.R`).
- `mock-data`: make or update the mock files.
- `research`: questions, analyses, runs, batches, results.
