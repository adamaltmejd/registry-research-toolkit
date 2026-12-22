# Existing projects: what must change

For the agent working in a project made with an older regkit. A release can change what
the tools accept in a project's own files. No tool converts them: edit them as below.

## Before you start

- Update the local tools ([local-tools.md](skills/project-setup/references/local-tools.md))
  and the plugin. Both are the user's to run when installed with Homebrew or a plugin
  marketplace. On a runner server, a human also runs `reg-run update <server>`, then
  `reg-run connect <server>`.
- Work in a clean Git tree and commit each entry on its own.
- Check the files, not memory of what the project was set up with. `regkit_version` in
  `project_data.json` names the release an order was written against, not which files the
  project has moved.

| The project has                                                         | Apply                         |
| ----------------------------------------------------------------------- | ----------------------------- |
| pins in `run.R` or `[gate]` unlike [export-gate.md][gate]'s table       | "Re-pin the gate files"       |
| `CELL_KEY_VERSION` below `0.8.0` in `src/cell_key.R`                    | After 0.119.0: cell key 0.8.0 |
| `runner.toml` (check on each machine)                                   | After 0.119.0                 |
| `"weights"` in `mock_rules.json`                                        | After 0.119.0                 |
| no `fetched_project.json` in `.regkit/mock/answers/`                    | After 0.119.0: saved answers  |
| a `describe_data.R` made by `reg-mock` 0.119.0 or older                 | After 0.119.0: describe again |
| `runner.toml`, and `tar_make(` without `callr_function = NULL`          | After 0.120.0                 |
| `schema_version` `10.0.0` in `project_data.json`                        | After 0.120.0: project 10.1.0 |
| a `describe_data.R` to replace for a MONA batch job                    | After 0.120.0: describe batch memory |
| bindings under `scb/frida/` in `project_data.json`                     | After 0.120.0: FRIDA bindings |

Apply the entries that match, in the order below. "After X" means a change newer than
release X. The gate's own notes are in [export-gate.md][gate], under "What changed" and
"Schema migrations".

The entries start from toolkit 0.119.0 (export gate 0.15.0, `project_data.json`
`10.0.0`). The earlier ones are in
[UPGRADING.md as it last had them](https://github.com/adamaltmejd/registry-research-toolkit/blob/9b337e720d10baf8c5a715653b93c6da8473fa25/plugins/regkit/UPGRADING.md):
for a project older than 0.119.0, tell the user and follow those before the entries here.
Where they draft or rewrite a file, use the current `project-data`, `project-setup` and
`mock-data` skills (write a version 2 `mock_rules.json` again with `mock-data`). Keep the
project's cell-key file and epoch: a state folder named `.regmeta/` is renamed `.regkit/`
before the first run, on MONA too, or that run makes new keys. The exception is a
`cell_key.R` below 0.7.0 with non-ASCII ids: then the researcher decides on a new epoch.

[gate]: skills/research/references/export-gate.md

## Re-pin the gate files

First read the "What changed" entries for the other files to replace (`cell_key.R` and
so on). Keep the project's own functions out of files you replace.

**Runner server (`runner.toml`).** From the project folder, with `reg-export-gate` at the
latest release:

1. `reg-export-gate stock --out src` writes the gate's `aggregates.schema.json` and
   `aggregates-min10.policy.json` over the copies in `src/`. A schema or policy the
   project wrote under another name is not touched.
2. `sha256sum src/aggregates.schema.json src/aggregates-min10.policy.json` (macOS:
   `shasum -a 256`).
3. In `runner.toml`, set `version` (the file's own `"version"`) and `sha256` in both
   `[gate]` lines. Both must equal the table in [export-gate.md][gate]. If the files are
   newer than the table, update the plugin first: it says what the code must change.
4. `reg-run local pipeline`.
5. Before `reg-run submit`, the human runs `reg-run update <server>`, so the server pins
   the same gate. A run that was awaiting review under the old gate can't be approved:
   submit it again.

**MONA (`run.R`).** `stock` does not write `export_gate.R`, which MONA runs. Take every
pinned file from the plugin instead:

1. Copy `export_gate.R`, `aggregates.schema.json`, `aggregates-min10.policy.json` and
   `cell_key.R` from the `project-setup` skill's `pinned/` into `src/`.
2. Note `DATA_DIR`, `PACKAGES` and any `MEMORY_GIB` or `TEMP_DIR` in the project's
   `run.R`, copy the skill's `template/run.R` over it and put them back. Its `PINS` match
   the copied files. A project with its own schema or policy also keeps its `SCHEMA` or
   `POLICY` line and that file's `PINS` entry.
3. `Rscript run.R` (a mock run).
4. Tell the researcher to upload `run.R` and every file in `src/`.

## After 0.119.0: no `weights` on a column the catalog marks not coded

`reg-mock compile` classifies a column by its type in any year the catalog marks it not
coded, even where the catalog lists values for it (such as a survey weight). If compile
refuses a rule with `weights_not_coded`, delete the column's `weights`. Where the column
is numeric and uncoded in every ordered year, `quantiles` can take their place. Mock data
no longer draws the listed values in those years.

## After 0.119.0: each machine sets the runner's address

Runner projects only. `reg-run submit`, `wait` and `cancel` take the address from
`REG_RUN_URL` alone. It belongs to a machine, so it is not in the committed settings, and
each collaborator does steps 3 to 5 and 7 on their own.

1. Merge into `.claude/settings.json` the `permissions.deny` rules of
   [project-setup](skills/project-setup/SKILL.md), step 3, item 8, if the project lacks
   them.
2. If that file has `env.REG_RUN_URL`, move the line out: delete it there, and have the
   user restart the agent. It overrides an address set by a sandbox's route, so step 3
   answers only after this.
3. Run `printenv REG_RUN_URL`. If it prints an address, keep it and skip steps 4 and 5.
4. Claude Code: merge `{"env": {"REG_RUN_URL": "http://127.0.0.1:7651"}}` into
   `.claude/settings.local.json`, and add that file to `.gitignore` if it is not there.
   Use the `--agent` address if `reg-run connect` runs with one.
5. Codex: the user adds `[shell_environment_policy]` with
   `set = { REG_RUN_URL = "http://127.0.0.1:7651" }` to `~/.codex/config.toml`.
6. In `AGENTS.md`, delete any claim that `submit` and `wait` find the address themselves,
   or that `.claude/settings.json` sets it.
7. The user restarts the agent.

## After 0.119.0: cell key 0.8.0

"What changed", "Plugin 0.39.0". `src/cell_key.R` sums keys exactly in cells of more than
2^27 rows, and a `describe_data.R` generated from now on stops on an older copy. The gate,
schema and policy stay, and so do the project's keys: never start a new key epoch for this.

1. Copy `cell_key.R` from the `project-setup` skill's `pinned/` over `src/cell_key.R`.
   `[gate]` in `runner.toml` does not name it.
2. MONA only: set the `cell_key.R` hash in `PINS` in `run.R` to the one in
   [export-gate.md][gate]'s table, and tell the researcher to upload `run.R` and every file in
   `src/`.
3. Add `.regkit/staging-describe/` and `.regkit/tmp-describe/` to `.gitignore`.
4. Run on mock data (`reg-run local pipeline`, or `Rscript run.R`).
5. If the project has a `describe_data.R`, generate it again with `reg-mock describe`
   ([project-data](skills/project-data/references/delivered-data.md), "Delivered data").

## After 0.119.0: saved answers

Answers that `reg-mock` 0.119.0 or older saved hold no `fetched_project.json`, so the first
edit of `project_data.json`, even of a delivery fact or `statistics`, is refused
`answers_stale`. Run `reg-mock fetch` once, as in the
[mock-data](skills/mock-data/SKILL.md) skill, and commit the answers. Later edits of those
facts need no new fetch.

## After 0.119.0: describe again

Never run a `describe_data.R` made by `reg-mock` 0.119.0 or older on delivered data. It can
publish the first record of a text file without a header as its column names.

1. Replace `describe_data.R` with a new one from `reg-mock describe`
   ([project-data](skills/project-data/references/delivered-data.md), "Delivered data"), and have the old copy
   on MONA replaced too.
2. If an earlier package or review copy describes delimited text files, ask the user to check
   its `describe_headers` and `describe_columns` rows for a person's record. If they find
   one, they follow the data holder's rules for a disclosure.
3. A text file whose first line does not name every column the project expects needs
   `delivery.layout.header` on its source. It covers every file of the source: ask the user
   about each one before you state `true`.
4. A source with a file that has no header, or that cannot be read, now gets no figures at
   all. An older package may hold figures from the source's other files only: do not use
   them as the whole source's. Nor does it count persons right where a file with a stray
   quote mark was read with the marks kept (`describe_layout`: `quote` = `none`). A source
   whose person ids start with a quote mark, or differ only by white space or quote marks
   around them, gets none either (`unit_key_quotes`, `unit_key_spellings`). Rows whose person
   id is only white space are now left out, as rows with an empty id are. An older package
   counts them as one more person.
5. Codes from numeric columns are now whole numbers (`1`, not `1.0`). `weights` copied from
   an older package's `1.0` codes need the new form.

## After 0.120.0: the job builds in its own process

Runner projects only. `tar_make()` by default builds in a `callr` child, which is outside
the job's process group: stopping the job (Ctrl-C in `reg-run local`, or a cancel or a
timeout on a runner of 0.120.0 or older) can leave the pipeline running, with its store
locked.

1. Replace the job's `make.R` (`src/make.R`, or where the project keeps it) with the
   template's [src/make.R](skills/project-setup/template/src/make.R). Carry over
   `ALLOWED_WARNINGS`, and put any other edit of the project's inside `local()`, which sees
   base R only: call anything else there as `package::name`.
2. A `runner.toml` job that calls `tar_make()` itself passes `callr_function = NULL`.
3. `reg-run local pipeline`.

## After 0.120.0: project 10.1.0

`project_data.json` is read at `10.1.0` only, and `mock_spec.json` at version 3.

1. Check that the serving catalog answers `meta.project_schema_version` `10.1.0`. If it
   does not, stop and tell the user, and change nothing: a steward's server on an older
   toolkit reads `10.0.0` only.
2. Set `schema_version` to `10.1.0`. The project's hash changes.
3. Remove `zero_rate` from a column the catalog or `delivery.period` writes with a date
   encoding, `year` columns included (`zero_rate_not_amount`): it is a date, not an
   amount. Its zeros go in as special value `0` (the catalog's, or in
   `stored.special_values`, which replaces the catalog's list) with their share in
   `null_rate`.
4. Run `reg-mock fetch` again, then `reg-mock compile` and `reg-mock generate`, as in the
   [mock-data](skills/mock-data/SKILL.md) skill. Commit the answers and `mock_spec.json`.
5. A column written as `yyyymmdd` or `date` is now a date. Where `compile` refuses its
   `quantiles` (`quantiles_invalid`), remove them or take them from a new
   `describe_data.R` export.
6. A `map` on a period column with encoding `date` takes keys written `YYYY-MM-DD`, not
   `YYYYMMDD`.
7. A manual `date` or `datetime` column with only sentinel dates and no period date
   encoding is now structure only by default in `describe_data.R`. If the project needs
   date figures for it, explicitly set `statistics` to `date` on that binding before
   generating the script.
8. If the project has a `describe_data.R`, generate it again with `reg-mock describe`
   ([project-data](skills/project-data/references/delivered-data.md), "Delivered data"),
   and have the old copy on MONA replaced too.

## After 0.120.0: check the describe batch memory limit

By default, a new `describe_data.R` uses up to 100 GiB and 16 cores in a MONA batch
run, still at most half the machine's memory. Before replacing the script, check the job's
allowance. If it allows less, set `MEMORY_GIB` in `run.R` first (for example, `60` for
an 80 GB job), and have that copy uploaded with the script. The R process can exceed
DuckDB's limit. Follow [Delivered data](skills/project-data/references/delivered-data.md),
"Memory" and "Disk", for the measured overhead and temporary space.

## After 0.120.0: check FRIDA bindings against their columns

FRIDA variable identities changed. For every source using `scb/frida`, compare its
bindings with the catalog's columns, tables and years before fetching mock answers
again. A retained id can now cover fewer columns; a successful validation alone does
not show whether the project still requests the intended data.

The following `binding.variable` suffixes under `scb/frida/` have been removed. Replace
them with the remaining id, keeping the source's intended tables and years:

| Removed id | Remaining id |
| --- | --- |
| `antal-kontrolluppgifter-per-foretag` | `antal-kontrolluppgifter` |
| `ataganden-block-a` | `ataganden` |
| `avsattning-till-reservfond-2` | `avsattning-till-reservfond` |
| `finns-i-scbtb` | `forekomst-taxeringsinformation` |
| `fondemission-tillgang` | `fondemission` |
| `forbattringsutgifter-fastighet-tillgang` | `forbattringsutgifter-pa-annans-fastighet` |
| `forskott-till-leverantor` | `forskott-till-leverantorer` |
| `ovriga-skattepliktiga-ers-tjanst` | `ovriga-skattepliktiga-ersattningar` |
| `taxeringsar-sru` | `taxeringsar` |
| `underlag-fastighetsskatt-industri-05` | `fastighetsskatt-industri` |
| `underlag-fastighetsskatt-lokaler-10` | `fastighetsskatt-hyreshus-lokal` |

These retained ids have also been split. Select the new id where the project intended
these columns, rather than automatically adding both:

| Retained id | Columns moved to the new id | New id |
| --- | --- | --- |
| `ranta` | `PPRERTA`, individuals | `ranta-pprerta` |
| `avsattning-till-reservfond` | `BAVRESF`, reserve fund code | `avsattning-till-reservfond-bavresf` |
| `omstallningspension` | `PIGROP`, pension marker | `omstallningspension-pigrop` |
| `inkomst-naringsverksamhet-utanfor-eu` | `NRVEJEU`, income marker | `inkomst-naringsverksamhet-utanfor-eu-nrvejeu` |
| `vindvx` | `VINDVX`, amount in the sole-trader tables | `storlek-pa-differensvariabel-vindvx` |
| `bminmin` | `BMINMIN`, amount from 2015 | `minskning-med-indragning-av-aktier-bminmin` |
| `civilstand-inkomstar` | `BCIV`, legal form in the company tables | `juridisk-form-bciv` |

Validate and review the order, then run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Review the column rules in `mock_rules.json` where the
compiled columns change. Do not change the project's cell keys or epoch.
