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

"After X" means a change newer than release X. An entry about the catalog's ids, columns,
types or code lists applies only once the `meta.catalog_version` of the catalog the project
uses is newer than X. A steward's catalog can run an older release, and there the ids still
have their old meaning: leave the entry until that catalog moves.

| The project has                                                         | Apply                                    |
| ----------------------------------------------------------------------- | ---------------------------------------- |
| local tools or the Codex plugin from 0.122.0 or older                   | After 0.122.0: repository renamed        |
| pins, `cell_key.R`'s aside, unlike [export-gate.md][gate]'s table       | "Re-pin the gate files"                  |
| `CELL_KEY_VERSION` below `0.8.0` in `src/cell_key.R`                    | After 0.119.0: cell key 0.8.0 (can wait) |
| `runner.toml` (check on each machine)                                   | After 0.119.0                            |
| `"weights"` in `mock_rules.json`                                        | After 0.119.0                            |
| no `fetched_project.json` in `.regkit/mock/answers/`                    | After 0.119.0: saved answers             |
| a `describe_data.R` made by `reg-mock` 0.119.0 or older                 | After 0.119.0: describe again            |
| `runner.toml`, and `tar_make(` without `callr_function = NULL`          | After 0.120.0                            |
| `schema_version` `10.0.0` in `project_data.json`                        | After 0.120.0: project 10.1.0            |
| a `describe_data.R` to replace for a MONA batch job                     | After 0.120.0: describe batch memory     |
| bindings under `scb/frida/` in `project_data.json`                      | After 0.120.0: FRIDA bindings            |
| bindings under `scb/ulf/` in `project_data.json`                        | After 0.120.0: ULF bindings              |
| `rows_per_unit` in `mock_rules.json` calibrated from a describe package | After 0.121.0: rows per unit             |
| bindings under `scb/ulf/` in `project_data.json`                        | After 0.121.0: ULF answer scales         |
| a runner `make.R` that prints no `==== STEPS ====`                      | After 0.121.0: job log (optional)        |
| `runner.toml`, once the server runs a release after 0.121.0             | After 0.121.0: one store                 |
| bindings under `scb/ulf/` in `project_data.json`                        | After 0.121.0: ULF bindings              |
| bindings under `scb/frida/` in `project_data.json`                      | After 0.121.0: FRIDA bindings            |
| a coded column typed `decimal` in `mock_spec.json`                      | After 0.121.0: integer codes             |
| a binding `filter` beside a recorded `stored.type`                      | After 0.121.0: integer codes             |
| bindings under `scb/ulf/` in `project_data.json`                        | After 0.121.0: ULF code lists            |
| `scb/vattenbruk/inkop-vattenbruksorganismer-…` over 2020                | After 0.121.0: aquaculture 2020          |
| bindings under `scb/frida/` in `project_data.json`                      | After 0.122.0: FRIDA bindings            |
| bindings under `scb/ulf/` in `project_data.json`                        | After 0.122.0: ULF bindings              |
| `scb/fou/`, `scb/oljeleveranser-kommunvis/` or `riksarkivet/a1/`        | After 0.122.0: other bindings            |
| bindings under `scb/innovation-foretag/` in `project_data.json`         | After 0.123.0: CIS cooperation bindings  |
| dotted diagnosis codes in a `filter` or in `mock_rules.json`           | After 0.123.0: dotted diagnosis filters  |
| a column listed there, in `project_data.json` or `mock_rules.json`      | After 0.123.0: category columns are text |
| `schema_version` `10.1.0` or older in `project_data.json`               | After 0.124.0: project 11.0.0            |
| `"prefixes"` in a binding's `filter`                                    | After 0.124.0: mock codes under a prefix |
| `"quantiles"` in `mock_rules.json`                                      | After 0.124.0: quantiles stop at 0       |
| a column listed there, in `project_data.json` or `mock_rules.json`      | After 0.124.0: corrected code lists      |
| `char` columns delivered by a steward's MONA extract                    | After 0.124.0: `char` values             |
| no `integer64` handling in `src/inputs.R`                               | After 0.124.0: whole numbers             |
| a binding `filter`, on a steward's catalog                              | After 0.124.0: partial filter columns    |
| a `describe_data.R`, or a package one made                             | After 0.124.0: describe values           |
| `.regkit/mock/mock_spec.json`                                           | After 0.124.0: mock keys and ids         |
| bindings listed there, in `project_data.json`                           | After 0.124.0: check bindings            |
| `run.R` (MONA)                                                          | After 0.125.0: versions per result       |
| a step staging statistics or coefficients, or a `describe_data.R`       | After 0.125.0: export gate 0.16.0        |
| a steward's order to run, its `delivery.period` or period-column rules  | After 0.125.0: last year on every file   |
| bindings under `scb/fou/` in `project_data.json`                        | After 0.125.0: FoU company form columns  |
| the plugin added without `--sparse`                                     | Smaller plugin install (optional)        |

Apply the entries that match in two passes. `reg-mock` refuses a project with an old
`schema_version` or with an id the catalog no longer has, so no command in pass 2 can run
between two entries, also where an entry says to run one:

1. **Edit**, entry by entry in the order below, except that steps 1 and 2 of
   "After 0.120.0: project 10.1.0" (the `schema_version`) come first.
2. **Run**, once for all of them: validate and order the project, `reg-mock fetch`,
   `compile` (and `calibrate` where an entry asks) and `generate`, review the column rules in
   `mock_rules.json` where the compiled columns change, `reg-mock describe` where an entry
   asks for a new `describe_data.R`, and run the pipeline on the mock data.

No entry changes the project's cell keys or epoch. The gate's own notes are in
[export-gate.md][gate], under "What changed" and "Schema migrations".

The entries start from toolkit 0.119.0 (export gate 0.15.0, `project_data.json`
`10.0.0`). The earlier ones are in
[UPGRADING.md as it last had them](https://github.com/adamaltmejd/regkit/blob/9b337e720d10baf8c5a715653b93c6da8473fa25/plugins/regkit/UPGRADING.md):
for a project older than 0.119.0, tell the user and follow those before the entries here.
Where they draft or rewrite a file, use the current `project-data`, `project-setup` and
`mock-data` skills (write a version 2 `mock_rules.json` again with `mock-data`). Keep the
project's cell-key file and epoch: a state folder named `.regmeta/` is renamed `.regkit/`
before the first run, on MONA too, or that run makes new keys. The exception is a
`cell_key.R` below 0.7.0 with non-ASCII ids: then the researcher decides on a new epoch.

[gate]: skills/research/references/export-gate.md

## After 0.122.0: the repository is `adamaltmejd/regkit`

The toolkit's GitHub repository was renamed from `registry-research-toolkit`. No project
file changes. These are the user's to run, before any other entry:

1. Releases built under the new name are attested under it, and `reg-run update` from
   0.122.0 or older refuses them. Update the laptop before the next `reg-run update`:
   `brew upgrade regkit`, or without Homebrew update the plugin and then run its
   `scripts/install.sh`.
2. Codex only: the marketplace is now named `regkit`. Remove the plugin and the old
   marketplace, then add both again:

   ```sh
   codex plugin remove regkit@registry-research-toolkit
   codex plugin marketplace remove registry-research-toolkit
   codex plugin marketplace add adamaltmejd/regkit --sparse .agents/plugins --sparse plugins/regkit
   codex plugin add regkit@regkit
   ```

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
   `cell_key.R` from the `project-setup` skill's `pinned/` into `src/`. A replaced
   `cell_key.R` computes steps again ("After 0.119.0: cell key 0.8.0").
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
4. Claude Code: ask the user, then merge `{"env": {"REG_RUN_URL": "http://127.0.0.1:7651"}}`
   into their own `~/.claude/settings.json`. For this project alone, merge it into
   `.claude/settings.local.json` instead (ask the same way), and add that file to
   `.gitignore` if it is not there. Use the `--agent` address if `reg-run connect` runs
   with one.
5. Codex: the user adds `[shell_environment_policy]` with
   `set = { REG_RUN_URL = "http://127.0.0.1:7651" }` to `~/.codex/config.toml` and
   restarts Codex.
6. In `AGENTS.md`, delete any claim that `submit` and `wait` find the address themselves,
   or that `.claude/settings.json` sets it.
7. Claude Code takes up an added variable in the running session: run
   `printenv REG_RUN_URL` again, and have the user restart the agent only if it is still
   empty.

## After 0.119.0: cell key 0.8.0

"What changed", "Plugin 0.39.0". `src/cell_key.R` sums keys exactly in cells of more than
2^27 rows, and a `describe_data.R` generated from now on stops on an older copy. The gate,
schema and policy stay, and so do the project's keys: never start a new key epoch for this.

**Can wait** in a project that has no cell of more than 2^27 rows and needs no new
`describe_data.R`. Once `cell_key.R` is replaced, the next mock run and the next real run
compute again every step that counts with cell keys (`cell_counts()`,
`term_counts()`), on top of the steps that always run. Reading and analysis steps are
reused, and so is a later step whose input comes out the same: no count changes below
that size.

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

## After 0.120.0: check ULF bindings against their columns

ULF variable identities changed. For every source using `scb/ulf`, compare its
bindings with the catalog's columns, tables and years before fetching mock answers
again. A retained id can now cover fewer columns; a successful validation alone does
not show whether the project still requests the intended data.

The following `binding.variable` suffixes under `scb/ulf/` have been removed. Choose
the replacement for the intended column and years:

| Removed id | Column | Replacement id | Years |
| --- | --- | --- | --- |
| `ut3021` | `UT3020` | `utbildning-huvudgrupp-ut3020` | 1976–1981, 1984–1985, 1990–1991, 1993–2001 |
| `ut3021` | `UT3021` | `utbildning-huvudgrupp` | 2006, 2008–2012 |
| `stora-n` | `stora_n` | `bakgrund-berakning-antal-individer` | 1990–1991, 1993–1995 |

These retained ids also lost columns. Select the destination id where the project
intended these columns and years, rather than automatically adding both ids. In
pattern rows, substitute each listed `n` into every `{n}` in that row. Years apply
only to the listed columns; keep the source's intended tables and years.

| Retained id | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `skakningar-vibrationer` | `AM0250` | `kraftiga-skakningar-arbetet` | 1975–1979, 1990–1991, 1993–2001 |
| `fodelseland-alfabetisk-kod` | `BA0310` | `fodelseland-alfabetiskt` | 2002–2003 |
| `antal-med-kod-0{n}-i-tablan` (`n` = 4–9) | `BA300{n}` | `antal-med-kod-0{n}-i-tablan-1975` | 1975 |
| `antal-med-kod-{n}-i-hushallet` (`n` = 4, 6–9) | `BA300{n}` | `antal-med-kod-0{n}-i-tablan` | 2002–2007 |
| `antal-med-kod-{n}-i-hushallet` (`n` = 10–11) | `BA30{n}` | `antal-med-kod-{n}-i-tablan` | 2002–2007 |
| `antal-med-kod-12-i-hushallet` | `BA3012` | `antal-med-kod-12-i-tablan-fran-1994` | 2002–2007 |
| `antal-med-kod-12-i-tablan` | `BA3012` | `antal-med-kod-12-i-tablan-1993` | 1993 |
| `antal-med-kod-12-i-tablan` | `BA3012` | `antal-med-kod-12-i-tablan-fran-1994` | 1994–2001 |
| `antal-med-kod-13-i-hushallet` | `BA3013` | `antal-med-kod-13-i-tablan-fran-1994` | 2002–2007 |
| `antal-med-kod-13-i-tablan` | `BA3013` | `antal-med-kod-13-i-tablan-1993` | 1993 |
| `antal-med-kod-13-i-tablan` | `BA3013` | `antal-med-kod-13-i-tablan-fran-1994` | 1994–2001 |
| `antal-med-kod-14-i-tablan` | `BA3014` | `antal-med-kod-14-i-tablan-1993` | 1993 |
| `fodelseland-alfabetisk-kod` | `BM0310` | `fodelseland-make-maka-alfa` | 1994–1995 |
| `institution` | `BO0064` | `boendeform-harledd` | 1999–2001 |
| `finns-hiss-vid-flerfamhus` | `BO0090` | `hiss-finns-finns-inte-i-huset` | 1977, 1980–1983 |
| `hinder-trappor` | `BO1331` | `hinder-minst-1-finns` | 2004–2005 |
| `hinder-lutning` | `BO1332` | `hinder-minst-2-finns` | 2004–2005 |
| `hinder-vag` | `BO1333` | `hinder-minst-3-finns` | 2004–2005 |
| `teater-konsert-museum` | `FT3243M` | `teater-konsert-museum-ft3243m` | 2018–2019 |
| `fu04{n}4` (`n` = 1–6) | `FU04{n}4` | `barn-{n}-tillsammans-fran-aldersar` | 1993, 2000–2001 |
| `fu0474` | `FU0474` | `barn-7-tillsammans-fran-aldersar` | 2000–2001 |
| `fodelsear-barn-6` | `FU1899` | `fodelsear-barn-6-barntillsyn` | 1993 |
| `hjalp-av-annan-hushallsmedlem` | `HA0307` | `hjalp-av-annan-hushallsmedlem-ha0307` | 1990–1991 |
| `hjalp-av-nagon-utanfor-hushallet` | `HA0309` | `hjalp-av-nagon-utanfor-hushallet-ha0309` | 1990–1991 |
| `lakarbesok-senaste-3-man` | `HA0459` | `lakarbesok` | 2002–2003 |
| `astma` | `HA0528` | `astma-antal-diagnoser` | 1980–1981 |
| `blaskatarr-urininkontinens` | `HA0748` | `inkontinens-besvar` | 2004–2005 |
| `hjalp-av-nagon-utanfor-hushallet` | `HA0992` | `ha0992` | 2002–2005, 2007 |
| `hjalp-av-slakting` | `HA1323` | `hjalp-av-slakting-ha1323` | 1980–1981 |
| `hjalp-av-hemvardare` | `HA1324` | `hjalp-av-hemvardare-ha1324` | 1980–1981 |
| `hjalp-av-personal` | `HA1325` | `hjalp-av-personal-ha1325` | 1980–1981 |
| `rullstol-i-bostad` | `HA1702` | `rullstol-svart-i-bostad` | 2002–2005, 2007 |
| `hjalpmedel-inomhus` | `HA1707` | `ha1707` | 2003 |
| `hjalpmedel-inomhus` | `HA1708` | `ha1708` | 2004–2005 |
| `aktiv-politiskt-parti` | `MA0043` | `aktiv-politiskt-parti-ma0043` | 1984–1985 |
| `lyssnat-pa-ljudbocker` | `PSFT3294_21` | `lyssnat-pa-ljudbocker-hur-ofta` | 2021–2025 |
| `arbetsloshetstillfallen` | `SY2330` | `arbetsloshetstillfallen-ej-i-ak-senaste-5-ar` | 2004–2007 |
| `nagot-vald-i-annans-bostad` | `TR0025` | `nagot-vald-hot-annans-bostad` | 2002–2007 |
| `nagot-vald-pa-egen-arbetsplats` | `TR0026` | `nagot-vald-hot-egen-arbetsplats` | 2002–2007 |
| `nagot-vald-pa-tag-buss` | `TR0027` | `nagot-vald-hot-tag-buss` | 2002–2007 |
| `nagot-vald-pa-restaurant` | `TR0028` | `nagot-vald-hot-restaurang` | 2002–2007 |
| `nagot-vald-pa-gator-torg` | `TR0029` | `nagot-vald-hot-gator-torg` | 2002–2007 |
| `nagot-vald-pa-annan-plats` | `TR0030` | `nagot-vald-hot-annan-plats` | 2002–2007 |
| `nagot-lagenhetsvald` | `TR0031` | `nagot-lagenhetsvald-hot` | 2002–2007 |
| `nagot-gatuvald` | `TR0032` | `nagot-gatuvald-hot` | 2002–2007 |
| `tr1212` | `TR0304` | `tr0304` | 1990–1991 |
| `handelse-{n}-var` (`n` = 3–6) | `TR111{n}` | `tr111{n}` | 2000–2001 |
| `poliskontakt-handelse-{n}` (`n` = 1–6) | `TR112{n}` | `poliskontakt-{n}-tr0011` | 2000–2001, 2008–2009 |
| `skal-ej-poliskontakt-{n}` (`n` = 1–5) | `TR114{n}` | `skal-ej-poliskontakt-{n}-tr0011` | 2000–2001, 2008–2009 |
| `skal-ej-poliskontakt-6` | `TR1146` | `skal-ej-poliskontakt-6-tr0011` | 2000, 2008–2009 |
| `handelse-{n}-sjukskriven` (`n` = 2–3) | `TR127{n}` | `sjukskriven-{n}-tr0012` | 2000–2001 |
| `handelse-{n}-sjukskriven-dagar-1978` (`n` = 1–6) | `TR128{n}` | `tr128{n}` | 2000–2001 |
| `gymnasium` | `UT0330` | `gymnasium-ut0330` | 1980–1981, 1990–1991, 1993 |

## After 0.121.0: check calibrated rows per unit

The `mock-data` skill used to take `rows_per_unit.mean` from a describe package as
`n_units / n_persons`, which is rows per person who has a row. `generate` reads `mean` per
eligible person (or firm) and year, so such a mean of 1 or more gives every one of them a
row: a deaths register, say, then holds a death for every mock resident every year.

1. For each source in `mock_rules.json`, check whether `rows_per_unit.mean` came from a
   describe package (its `reason`, or the history of the file). Leave the others.
2. Recompute it with `reg-mock calibrate`, as in the [mock-data](skills/mock-data/SKILL.md)
   skill, section 4, stating what the delivery covers with `--persons`, and apply it once
   the user accepts.
3. Run `reg-mock compile` and `reg-mock generate`, and commit the rules and
   `mock_spec.json`.

## After 0.121.0: check ULF bindings of the 1980s work questions

The columns that answer on three steps (constantly, sometimes, no) left the ids whose
other columns answer yes or no. For every source using one of the ids below, compare its
years and columns: a project that wants the listed years selects the destination id, keeping
the source's tables and years. A project that wants other years too also keeps the retained
id for them.

| Retained id under `scb/ulf/` | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `jaktigt` | `AM0191` | `jaktigt-am0191` | 1980–1985 |
| `enformigt` | `AM0201` | `enformigt-am0201` | 1980–1985 |
| `psykisk-anstrangning` | `AM0211` | `psykisk-anstrangning-am0211` | 1980–1985 |
| `upprepade-rorelser` | `AM0221` | `upprepade-rorelser-am0221` | 1980–1983 |
| `olampliga-arbetsstallningar` | `AM0231` | `olampliga-arbetsstallningar-am0231` | 1980–1983 |
| `svettigt` | `AM0241` | `svettigt-am0241` | 1980–1983 |
| `brandfarliga-amnen` | `AM0261` | `brandfarliga-amnen-am0261` | 1980–1983 |
| `kundkontakter` | `AM0271` | `kundkontakter-am0271` | 1980–1981 |
| `syror-fratande-amnen` | `AM0601` | `syror-fratande-amnen-am0601` | 1980–1983 |

## After 0.121.0: job log (optional)

Runner projects only, and safe to skip: the run and what it releases are the same. The
template's `make.R` now puts a time on each line of the job's log (unless `_targets.yaml`
names a reporter) and ends the build with one line per step: how many of its branches, or
the step itself, were computed and reused. Replacing it computes no step again.

1. Replace the job's `make.R` (`src/make.R`, or where the project keeps it) with the
   template's [src/make.R](skills/project-setup/template/src/make.R). Carry over
   `ALLOWED_WARNINGS`, and put any other edit of the project's inside `local()`, which sees
   base R only: call anything else there as `package::name`.
2. `reg-run local pipeline`.

## After 0.121.0: one store per cache name

Runner projects only, once the server runs a release after 0.121.0. A job's `$REG_CACHE`
is one folder per project and cache name, shared by every branch, and no longer one per
branch. No project file changes. Tell the user:

1. A human moves the store to keep, once, with no run queued, awaiting start approval or
   running, and deletes the old folders it no longer names ("Moving to one store per cache
   name" below). Without the move the next run computes everything again.
2. A branch's run now replaces what the others reuse. Before trying a change to an
   expensive step that may be thrown away, submit with `--cache <name>`
   (`reg-run submit <project> <ref> <job> --cache <name>`); a new name starts empty.
   `targets` misses a package update: when `rv.lock` changes, use a cache name not used yet
   ([runner.md](skills/research/references/runner.md), "The cache", says what `main` needs).
3. A job can't leave a process running: what it leaves is stopped when the job ends. A
   process the runner cannot read (an `ssh-agent`, say) is not stopped; the server's log
   names it, and after a job that ended by itself the run goes on.
4. A store that only `--cache` runs have used is removed once none has used it for the
   server's `retention_days`. To keep a trial's results, name the store in `runner.toml`
   (`cache = "<name>"`) and run the job. A human sees every store's size and date, and
   deletes stores, on the project's stores page
   ([runner-human.md](skills/research/references/runner-human.md), "Stores").

### Moving to one store per cache name

The old per-branch folders, `<state>/caches/<project>/<cache name>/<branch>/` (a `/` in a
branch is written `%2F`), are no longer read. Move the one to keep: after
`reg-run update <server>`, with no run of the project queued, awaiting start approval or
running, and before submitting a new one. On the server, for each cache name:

```sh
cd <state>
old=caches/<project>/<cache>
du -sh "$old"/*                      # choose the folder to keep
mkdir -p stores/<project>
mv -T "$old/<keep>" stores/<project>/<cache> && ln -sT "$PWD/stores/<project>/<cache>" "$old/<keep>"
grep -rho --include=meta "$old/[^/|*]*" stores/<project>/<cache> | sort -u
```

`mv -T` stops if `stores/<project>/<cache>` already holds something: a run has computed
into it. Remove that folder first if its results are not wanted.

The last command prints the old folders the kept store still names. A `format = "file"`
target under `$REG_CACHE` records an absolute path, so `targets` finds it there; once the
path is gone it is computed again. A target records its new path when it is next computed.
The command reads the metadata of `targets` stores, in the folder or below it; a job that
records paths some other way needs its own check.

**Delete nothing the command prints.** Keep the link while it prints `$old/<keep>`, and any
other folder it prints (a store first cloned from that branch's) until it no longer does.
Delete the other folders one by one, by name:

```sh
ls "$old"
rm -rf "$old/<other>"                # one the check did not print
```

## After 0.121.0: check ULF bindings against their columns

More ULF variables held two different things and are split. For every source using
`scb/ulf`, compare its bindings with the catalog's columns and years. A retained id
now covers fewer columns, and a successful validation does not show that the project
still requests the intended data. Select the new id where the project intended these
columns, rather than automatically adding both. In pattern rows, substitute each listed
`n` into every `{n}`.

| Retained id (under `scb/ulf/`)                  | Columns moved to the new id | New id                               | Years     |
| ----------------------------------------------- | --------------------------- | ------------------------------------ | --------- |
| `har-somnbesvar`                                | `PHHASLEEP_22`              | `har-somnbesvar-graderat`            | 2022, 2025 |
| `ryggvark-eller-hoftsmartor`                    | `PHHAPAIN2_22`              | `ryggvark-eller-hoftsmartor-graderad` | 2022, 2025 |
| `vark-skuldror-nacke-axlar`                     | `PHHAPAIN1_22`              | `vark-skuldror-nacke-axlar-graderad`  | 2022, 2025 |
| `vark-armar-hander-fotter`                      | `PHHAPAIN3_22`              | `vark-armar-hander-fotter-graderad`   | 2022, 2025 |
| `svar-angslan-oro-angest`                       | `PHHA21OROB`                | `svar-angslan-oro-angest-vissa-svara` | 2021      |
| `motion`                                        | `PSFT3278_21`               | `motion-senaste-12-manaderna`         | 2021–2025 |
| `handelse-{n}-polisanmalan` (`n` = 1–6)         | `TR113{n}`                  | `polisanmalan-{n}-tr0011`             | 2000–2001 |
| `handelse-{n}-garningsman` (`n` = 1–6)          | `TR115{n}`                  | `garningsman-{n}-tr0011`              | 2000–2001 |
| `handelse-{n}-vapenhot` (`n` = 1–6)             | `TR116{n}`                  | `vapenhot-{n}-tr0011`                 | 2000–2001 |
| `stold-i-bostad`                                | `TR0081`                    | `stold-i-bostad-ja-nej`               | 1978, 1982–1983 |
| `stold-pa-vind`                                 | `TR0082`                    | `stold-pa-vind-ja-nej`                | 1978, 1982–1983 |
| `stold-i-fritidsbostad`                         | `TR0083`                    | `stold-i-fritidsbostad-ja-nej`        | 1978, 1982–1983 |
| `stold-av-bil`                                  | `TR0084`                    | `stold-av-bil-ja-nej`                 | 1978, 1982–1983 |
| `stold-fran-bil`                                | `TR0085`                    | `stold-fran-bil-ja-nej`               | 1978, 1982–1983 |
| `stold-av-cykel`                                | `TR0086`                    | `stold-av-cykel-ja-nej`               | 1978, 1982–1983 |
| `annan-stold`                                   | `TR0087`                    | `annan-stold-ja-nej`                  | 1978, 1982–1983 |
| `realskola` | `UT0073` | `realskola-fran-1996` | 1996–2001 |
| `flickskola` | `UT0074` | `flickskola-fran-1996` | 1996–2001 |
| `fackskola` | `UT0075` | `fackskola-fran-1996` | 1996–2001 |
| `gymnasium` | `UT0077` | `gymnasium-fran-1996` | 1996–1999 |
| `folkhogskola` | `UT0291` | `folkhogskola-fran-1996` | 1996–1999 |
| `ut0511` | `UT0512` | `ut0512` | 1994–1995 |
| `ut0590` | `UT0591` | `ut0591` | 1980–1981 |
| `ut0600` | `UT0601` | `ut0601` | 1980–1981 |
| `ut0610` | `UT0611` | `ut0611` | 1980–1981 |
| `ytterligare-utbildning` | `UT0830` | `ytterligare-utbildning-ut0830` | 1980–1981 |
| `anvant-internet-pa-fritiden` | `PSBO0264_22` | `anvant-internet-pa-fritiden-hur-ofta` | 2022 |
| `varit-ute-i-skog-och-mark` | `PSFT3225_21` | `varit-ute-i-skog-och-mark-fran-2021` | 2021–2025 |
| `svarigheter-funktionsnedsattning` | `PHHAFUNK21B` | `svarigheter-funktionsnedsattning-2021` | 2021 |
| `studiestod-kurs-1` | `UT1760` | `studiestod-kurs-1-fran-1994` | 1994–1995 |
| `studiestod-kurs-2` | `UT1770` | `studiestod-kurs-2-fran-1994` | 1994–1995 |
| `studiestod-kurs-3` | `UT1780` | `studiestod-kurs-3-fran-1994` | 1994–1995 |
| `studiestod-kurs-4` | `UT1790` | `studiestod-kurs-4-fran-1994` | 1994–1995 |

The theft counts `TR0181` to `TR0187` of 1996–2001 are no longer marked as coded: SCB's
yes or no list for those years does not fit them. A project that selects rows by those
codes must drop the filter.

## After 0.121.0: check FRIDA bindings against their columns

SCB's documentation gave some FRIDA columns each other's description in some years,
and the catalog now follows the column. For every source using `scb/frida`, compare
its bindings with the catalog's columns, tables and years. A successful validation does
not show that the project still requests the intended data.

The following `binding.variable` suffixes under `scb/frida/` have been removed:

| Removed id | Column | Replacement id | Years |
| --- | --- | --- | --- |
| `statlig-inkomstskatt-forvarv-2` | `SSFVI` | `statlig-inkomstskatt-forvarv` | all |
| `rakenskapsarets-slut-v7015` | `V7015`, the start of the year | `rakenskapsarets-borjan` | 2015 |
| `rakenskapsarets-borjan-alt` | `V7016`, the end of the year | `rakenskapsarets-slut-v7016` | 2015 |
| `forutbetalda-kostnader-och-upplupna-intakter-vg25` | `VG25` | `forutbetalda-upplupna-rantor` | 2022–2024 |
| `avsattningar-for-pensioner-va23` | `VA23`, all provisions | `va23` | 2022–2024 |
| `avsattningar-finansforetag` | `VG29`, the pensions part | `avsattningar-for-pensioner-mm` | 2022–2024 |

Each replacement follows the column, so where two columns had exchanged their
descriptions it holds another amount or date than the removed id named. A project that
wanted what the old id named takes the other one: `va14` for all prepaid costs and
accrued income, `va23` for all provisions, `avsattningar-for-pensioner-mm` for the
pensions part, `rakenskapsarets-slut-v7016` for the end of the 2015 financial year and
`rakenskapsarets-borjan` for its start.

These retained ids lost the columns below, most of them in exchange for the other column
of a pair. A project that wanted the amount an id names must request the column the id
holds now.

| Retained id (under `scb/frida/`) | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `statlig-inkomstskatt-forvarv` | `SKAP` | `statlig-inkomstskatt-kapitalinkomster` | 2000–2006 |
| `statlig-inkomstskatt-kapitalinkomster` | `SSFVI` | `statlig-inkomstskatt-forvarv` | 2000–2006 |
| `bostadsforman-smahusfastighet` | `BBOSTOF` | `bostadsforman-ej-smahusfastighet` | 2000–2006 |
| `bostadsforman-ej-smahusfastighet` | `BBOSTSF` | `bostadsforman-smahusfastighet` | 2000–2006 |
| `tjanstepension-stp` | `PSPT` | `sarskilt-pensionstillagg` | 2000–2006 |
| `sarskilt-pensionstillagg` | `PSTP` | `tjanstepension-stp` | 2000–2006 |
| `allman-pensionsavgift-forvarvsarbete` | `SPENAVA` | `allman-pensionsavgift-anstallning` | 2000–2006 |
| `allman-pensionsavgift-anstallning` | `SPENAVF` | `allman-pensionsavgift-forvarvsarbete` | 2000–2006 |
| `preliminar-a-skatt-pension-forsakring` | `SKUARB` | `avdragen-preliminar-a-skatt-arbetsgivare` | 2004–2006 |
| `skusoc` | `SKUSOC` | `preliminar-a-skatt-pension-forsakring` | 2004–2006 |
| `begart-substansminskningsavdrag` | `V8481` | `v8481` | 2016–2024 |
| `v8481` | `V8461` | `begart-substansminskningsavdrag` | 2016–2024 |
| `sparat-utd-avyttring-fore-utdelning` | `V4720` | `gransbelopp-avyttring-fore-utdelning` | 2012–2014 |
| `gransbelopp-avyttring-fore-utdelning` | `V4730` | `sparat-utd-avyttring-fore-utdelning` | 2012–2014 |
| `forutbetalda-upplupna-rantor` | `VA14` | `va14` | 2022–2024 |

## After 0.121.0: integer codes are integers, not decimals

A numeric variable whose values are a list of plain whole-number codes (a yes or no answer,
a set of categories) now has the type `integer` in the catalog, where it had `decimal`.
Apart from item 4, the tools accept a project's files as before. Apply:

1. Run `reg-mock fetch`, `reg-mock compile` and `reg-mock generate` again, and commit
   `mock_spec.json`. A column there that goes from `decimal` to `integer` is now written as
   an integer (`int32` in Parquet, `long` in Stata) instead of a double, with the same codes.
   Change pipeline code that expects a double.
2. The delivered file may still store such a column as a double (`float`), so analysis code
   must take either. Where the delivered storage is known, record it (`project-data` skill,
   [delivered-data.md](skills/project-data/references/delivered-data.md)): the mock then
   follows it.
3. A binding with `"type": "decimal"` on such a variable now gets the warning
   `binding_type_differs`. Remove the `type` unless it records how the delivered file
   stores the column.
4. `reg-mock compile` now refuses (`filter_storage`), as the runner does, a binding's
   `filter` on a column whose recorded `stored.type` it cannot select: `decimal`, `float32`,
   `boolean`, a date type, or a prefix on an integer or `float64` column. Remove the filter
   or those entries.

## After 0.121.0: check ULF bindings against their code lists

Variables whose years read the same code two ways are split. For every source using
one of the ids below, compare its years and columns with the table, also where an entry
above has just selected that id: a project that wants the listed years selects the
destination id (some existed before), keeping the source's tables and years. A project that wants other years
too also keeps the retained id for them. A successful validation does not show that the
project still requests the intended data.

| Retained id under `scb/ulf/` | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `nojd-med-arbetet` | `AM0001` | `nojd-med-arbetet-am0001` | 2016–2017, 2020 |
| `fysisk-belastning` | `AM0441` | `fysisk-belastning-am0441` | 2008–2011 |
| `kritiska-synpunkter` | `AM0862` | `kritiska-synpunkter-am0862` | 2002–2003 |
| `stod-av-chefen` | `AM0864A` | `stod-av-chefen-am0864a` | 2010–2011 |
| `kommer-overens-chefer` | `AM0869` | `kommer-overens-chefer-am0869` | 2002–2003 |
| `brak-pa-arbetet` | `AM0870` | `brak-pa-arbetet-am0870` | 2002–2003 |
| `am0863` | `AM0880` | `am0863-am0880` | 2016–2017, 2020 |
| `kansla-pa-vag-jobbet` | `AM1003` | `kansla-pa-vag-jobbet-am1003` | 2002–2003 |
| `arbetet-kraver-hart-jobb` | `AM1005` | `arbetet-kraver-hart-jobb-am1005` | 2002–2003 |
| `arbetet-kraver-for-mycket` | `AM1006` | `arbetet-kraver-for-mycket-am1006` | 2002–2003 |
| `motstridiga-krav` | `AM1011` | `motstridiga-krav-am1011` | 2002–2003 |
| `mycket-information-huvud` | `AM1012` | `mycket-information-huvud-am1012` | 2002–2003 |
| `starka-kanslor` | `AM1013` | `starka-kanslor-am1013` | 2002–2003 |
| `kansla-otillracklighet` | `AM1014` | `kansla-otillracklighet-am1014` | 2002–2003 |
| `svart-koppla-av-arbetet` | `AM1015` | `svart-koppla-av-arbetet-am1015` | 2002–2003 |
| `sjuknarvaro-antal-dagar` | `AM1024` | `sjuknarvaro-antal-dagar-am1024` | 2002–2003 |
| `overtid-beordrad` | `AT0564` | `overtid-beordrad-at0564` | 2002–2003 |
| `urvalsstratum-nr` | `BA0007` | `urvalsstratum-nr-2013` | 2013–2014 |
| `civilstand` | `BA0021` | `civilstand-ba0021` | 1975–1979 |
| `medborgarskapsland` | `BA0025` | `medborgarskapsland-2002` | 2002–2003 |
| `intervjuperson-vid-indirekt-intervju` | `BA0063` | `intervjuperson-vid-indirekt-intervju-1984` | 1984–2001, 2006 |
| `intervju-med-vem` | `BA0064M` | `intervju-med-vem-ba0064m` | 2012–2020 |
| `ny-nationalitetskod` | `BA0073` | `ny-nationalitetskod-2004` | 2004–2006 |
| `faders-nationalitet` | `BA0077` | `faders-nationalitet-1994` | 1994–2001 |
| `faders-nationalitet` | `BA0077` | `faders-nationalitet-2003` | 2003–2007 |
| `moders-nationalitet` | `BA0078` | `moders-nationalitet-1994` | 1994–2001 |
| `moders-nationalitet` | `BA0078` | `moders-nationalitet-2003` | 2003–2007 |
| `kommungrupper-9-grupper` | `BA0093` | `kommungrupper-9-grupper-ba0093` | 2008–2011 |
| `modersmal-annat-sprak` | `BA0237` | `modersmal-annat-sprak-ba0237` | 1984–1991 |
| `yrke-far` | `BA0252` | `yrke-far-ba0252` | 1976–1985 |
| `yrke-mor` | `BA0262` | `yrke-mor-ba0262` | 1984–1985 |
| `hustyp` | `BO0060` | `hustyp-bo0060` | 1975–1976 |
| `hustyp` | `BO0061` | `hustyp-bo0061` | 1977–1979 |
| `hustyp` | `BO0062` | `hustyp-bo0062` | 1980–1998 |
| `boendeform-harledd` | `BO0064` | `boendeform-harledd-2006` | 2006–2007 |
| `boendeform-harledd` | `BO0064MM` | `boendeform-harledd-bo0064mm` | 2016–2020 |
| `hustyp` | `BO0065M` | `hustyp-bo0065m` | 2016–2020 |
| `hustyp` | `BO0066` | `hustyp-bo0066` | 2004–2005 |
| `besittningsform` | `BO0110` | `besittningsform-bo0110` | 1975–1976, 1982–1983, 1990–1991 |
| `besittningsform` | `BO0111` | `besittningsform-bo0110` | 1977–1981, 1984–1985, 1993 |
| `besittningsform` | `BO0112` | `besittningsform-2008` | 2008–2015 |
| `besittningsform` | `BO0112M` | `besittningsform-bo0112m` | 2016–2020 |
| `kok-kokvra-annat-stalle` | `BO0134` | `kok-kokvra-annat-stalle-bo0134` | 1999 |
| `tillgang-tv` | `BO0224` | `tillgang-tv-bo0224` | 1975 |
| `byggar-for-huset` | `BO0280` | `byggar-for-huset-bo0280` | 1975 |
| `ej-sova-ostort` | `BO0321` | `ej-sova-ostort-1998` | 1998–1999 |
| `utbyte-av-tjanster` | `BO0430` | `utbyte-av-tjanster-bo0430` | 1975 |
| `nojd-med-hus-utemiljo` | `BO0489` | `nojd-med-hus-utemiljo-bo0489` | 1999 |
| `nojd-med-grannkontakt` | `BO0499` | `nojd-med-grannkontakt-bo0499` | 1976 |
| `nojd-med-boendekostnad` | `BO0515` | `nojd-med-boendekostnad-bo0515` | 1999 |
| `kvalitetsgrupp` | `BO1010` | `kvalitetsgrupp-bo1010` | 1975–1979 |
| `rymlig-och-modern-bostad` | `BO1020` | `rymlig-och-modern-bostad-bo1020` | 1977–1985 |
| `uppvaxtort` | `BO1111` | `uppvaxtort-bo1111` | 1994–1995 |
| `nojd-kollektivtrafiken` | `BO1491` | `nojd-kollektivtrafiken-bo1491` | 2006–2007 |
| `nojd-underhall-hus` | `BO1492` | `nojd-underhall-hus-bo1492` | 2006–2007 |
| `nojd-skotsel-gronomrade` | `BO1493` | `nojd-skotsel-gronomrade-bo1493` | 2006–2007 |
| `nojd-med-utomhusluften` | `BO1494` | `nojd-med-utomhusluften-bo1494` | 2006–2007 |
| `nojd-med-renhallning` | `BO1495` | `nojd-med-renhallning-bo1495` | 2006–2007 |
| `nojd-lekmojligheter-barn` | `BO1496` | `nojd-lekmojligheter-barn-bo1496` | 2006–2007 |
| `nojd-fritidssysselsattning` | `BO1497` | `nojd-fritidssysselsattning-bo1497` | 2006–2007 |
| `nojd-med-grannkontakt` | `BO1498` | `nojd-med-grannkontakt-bo1498` | 2006–2007 |
| `nojd-med-kok` | `BO1501` | `nojd-med-kok-bo1501` | 2006–2007 |
| `nojd-med-hygienutrymmen` | `BO1502` | `nojd-med-hygienutrymmen-bo1502` | 2006–2007 |
| `nojd-forvaringsutrymmen` | `BO1503` | `nojd-forvaringsutrymmen-bo1503` | 2006–2007 |
| `nojd-med-ljudisolering` | `BO1504` | `nojd-med-ljudisolering-bo1504` | 2006–2007 |
| `nojd-med-ventilation` | `BO1505` | `nojd-med-ventilation-bo1505` | 2006–2007 |
| `nojd-med-varme` | `BO1506` | `nojd-med-varme-bo1506` | 2006–2007 |
| `nojd-med-planlosning` | `BO1507` | `nojd-med-planlosning-bo1507` | 2006–2007 |
| `nojd-med-utsikt` | `BO1508` | `nojd-med-utsikt-bo1508` | 2006–2007 |
| `nojd-inbrottssakerhet` | `BO1509` | `nojd-inbrottssakerhet-bo1509` | 2006–2007 |
| `nojd-med-barnsakerhet` | `BO1510` | `nojd-med-barnsakerhet-bo1510` | 2006–2007 |
| `nojd-med-underhall` | `BO1511` | `nojd-med-underhall-bo1511` | 2006–2007 |
| `kontantmarginal` | `EK0001` | `kontantmarginal-1976` | 1976 |
| `bilforsakring` | `EK0224` | `bilforsakring-ek0224` | 1978 |
| `sparande` | `EK1220` | `sparande-ek1220` | 1977, 1979 |
| `fritidsbostad-disposition` | `FT0020` | `fritidsbostad-disposition-ft0020` | 1975–1991 |
| `ft0060` | `FT0060` | `ft0060-1978` | 1978, 1993 |
| `avstand-fritidsbostad` | `FT0070` | `avstand-fritidsbostad-ft0070` | 1978 |
| `tradgardsarbete` | `FT0201` | `tradgardsarbete-ft0201` | 1976 |
| `bilutflykter` | `FT0202` | `bilutflykter-ft0202` | 1976 |
| `fritidsbatsutflykter` | `FT0203` | `fritidsbatsutflykter-ft0203` | 1976 |
| `strovat-i-skog-och-mark` | `FT0204` | `strovat-i-skog-och-mark-ft0204` | 1976 |
| `nojes-motionspromenader` | `FT0205` | `nojes-motionspromenader-ft0205` | 1976 |
| `fritidsfiskat` | `FT0206` | `fritidsfiskat-ft0206` | 1976 |
| `badutflykt-friluftsbad` | `FT0207` | `badutflykt-friluftsbad-ft0207` | 1976 |
| `bio` | `FT0211` | `bio-ft0211` | 1976 |
| `teater-eller-konserter` | `FT0212` | `teater-eller-konserter-ft0212` | 1976 |
| `restaurangbesok` | `FT0214` | `restaurangbesok-ft0214` | 1976 |
| `idrott-som-askadare` | `FT0216` | `idrott-som-askadare-ft0216` | 1976 |
| `last-bocker` | `FT0217` | `last-bocker-ft0217` | 1976 |
| `last-veckotidningar` | `FT0218` | `last-veckotidningar-ft0218` | 1976 |
| `biblioteksbesok` | `FT0220` | `biblioteksbesok-ft0220` | 1976 |
| `studiecirklar-och-kurser` | `FT0223` | `studiecirklar-och-kurser-ft0223` | 1976 |
| `bio` | `FT0227` | `bio-ft0227` | 1980–1981 |
| `restaurangbesok` | `FT0229` | `restaurangbesok-ft0229` | 1980–1981 |
| `last-bocker` | `FT0230` | `last-bocker-ft0230` | 1980–1981 |
| `last-veckotidningar` | `FT0231` | `last-veckotidningar-ft0231` | 1980–1981 |
| `studiecirklar-och-kurser` | `FT0232` | `studiecirklar-och-kurser-ft0232` | 1980–1981 |
| `tradgardsarbete` | `FT0233` | `tradgardsarbete-ft0233` | 1982–1983, 1996–1998 |
| `strovat-i-skog-och-mark` | `FT0234` | `strovat-i-skog-och-mark-ft0234` | 1982–1983, 1996–1998 |
| `fritidsfiskat` | `FT0236` | `fritidsfiskat-ft0236` | 1982–1983, 1996–1998 |
| `fritidsbatsutflykter` | `FT0237` | `fritidsbatsutflykter-ft0237` | 1982–1983 |
| `jagat` | `FT0238` | `jagat-ft0238` | 1982–1983 |
| `badutflykt-friluftsbad` | `FT0239` | `badutflykt-friluftsbad-ft0239` | 1982–1983 |
| `ft0208` | `FT0240` | `ft0208-ft0240` | 1982–1983, 1998 |
| `ft0210` | `FT0241` | `ft0210-ft0241` | 1982–1983, 1998 |
| `ft0208` | `FT0276` | `ft0208-ft0276` | 1990–1991, 1999, 2006–2007 |
| `ft0210` | `FT0277` | `ft0210-ft0277` | 1990–1991, 1999, 2007 |
| `ft0276m` | `FT1276M` | `ft0276m-ft1276m` | 2014–2015, 2018–2019 |
| `ft0277m` | `FT1277M` | `ft0277m-ft1277m` | 2014–2015 |
| `ft0277m` | `FT2277M` | `ft0277m-ft1277m` | 2018–2019 |
| `orsak-ej-bada-foraldrar` | `FU0029` | `orsak-ej-bada-foraldrar-fu0029` | 1984–1985 |
| `barn-1-foraldrar` | `FU0061` | `barn-1-foraldrar-fu0061` | 1984–1985 |
| `barn-2-foraldrar` | `FU0062` | `barn-2-foraldrar-fu0062` | 1984–1985 |
| `barn-3-foraldrar` | `FU0063` | `barn-3-foraldrar-fu0063` | 1984–1985 |
| `barn-4-foraldrar` | `FU0064` | `barn-4-foraldrar-fu0064` | 1984–1985 |
| `barn-5-foraldrar` | `FU0065` | `barn-5-foraldrar-fu0065` | 1984–1985 |
| `barn-6-foraldrar` | `FU0066` | `barn-6-foraldrar-fu0066` | 1984–1985 |
| `foralder-kontakt-barn-2` | `FU0284` | `foralder-kontakt-barn-2-fu0284` | 1984–1985 |
| `foralder-kontakt-barn-3` | `FU0294` | `foralder-kontakt-barn-3-fu0294` | 1984–1985 |
| `foralder-kontakt-barn-4` | `FU0304` | `foralder-kontakt-barn-4-fu0304` | 1984–1985 |
| `avstand-barn-1` | `FU0416` | `avstand-barn-1-1984` | 1984 |
| `avstand-barn-1` | `FU0416` | `avstand-barn-1-1985` | 1985 |
| `avstand-barn-2` | `FU0426` | `avstand-barn-2-1984` | 1984 |
| `avstand-barn-2` | `FU0426` | `avstand-barn-2-1985` | 1985 |
| `avstand-barn-3` | `FU0436` | `avstand-barn-3-1984` | 1984 |
| `avstand-barn-3` | `FU0436` | `avstand-barn-3-1985` | 1985 |
| `avstand-barn-4` | `FU0446` | `avstand-barn-4-1984` | 1984 |
| `avstand-barn-4` | `FU0446` | `avstand-barn-4-1985` | 1985 |
| `avstand-barn-5` | `FU0456` | `avstand-barn-5-1984` | 1984 |
| `avstand-barn-5` | `FU0456` | `avstand-barn-5-1985` | 1985 |
| `avstand-barn-6` | `FU0466` | `avstand-barn-6-1984` | 1984 |
| `avstand-barn-6` | `FU0466` | `avstand-barn-6-1985` | 1985 |
| `avstand-barn-7` | `FU0476` | `avstand-barn-7-1984` | 1984 |
| `avstand-barn-7` | `FU0476` | `avstand-barn-7-1985` | 1985 |
| `byter-mellan-foraldrar-barn-3` | `FU2133` | `byter-mellan-foraldrar-barn-3-1993` | 1993 |
| `tillsyn-1-barn-1` | `GO0102` | `tillsyn-1-barn-1-go0102` | 1975–1978 |
| `tillsyn-1-barn-1` | `GO0103` | `tillsyn-1-barn-1-go0103` | 1979–1985 |
| `tillsyn-1-barn-1` | `GO0104R` | `tillsyn-1-barn-1-go0104r` | 2008–2020 |
| `tillsyn-2-barn-1` | `GO0105` | `tillsyn-2-barn-1-go0105` | 1975–1978 |
| `go0107r` | `GO0107` | `tillsyn-2-barn-1-go0107` | 2004–2005 |
| `tillsyn-2-barn-1` | `GO0107` | `tillsyn-2-barn-1-go0107` | 1990–1991, 2006–2007 |
| `tillsyn-3-barn-1` | `GO0108` | `tillsyn-3-barn-1-go0108` | 1975–1978 |
| `tillsyn-3-barn-1` | `GO0110` | `tillsyn-3-barn-1-go0110` | 1990–1991, 2004–2007 |
| `tillsyn-1-skolbarn-1` | `GO0111` | `tillsyn-1-skolbarn-1-go0111` | 1975–1978 |
| `tillsyn-1-skolbarn-1` | `GO0113` | `tillsyn-1-skolbarn-1-go0113` | 1990–1991 |
| `tillsyn-2-skolbarn-1` | `GO0114` | `tillsyn-2-skolbarn-1-go0114` | 1975–1978 |
| `tillsyn-2-skolbarn-1` | `GO0116` | `tillsyn-2-skolbarn-1-go0116` | 1990–1991 |
| `tillsyn-3-skolbarn-1` | `GO0117` | `tillsyn-3-skolbarn-1-go0117` | 1976–1978 |
| `tillsyn-3-skolbarn-1` | `GO0119` | `tillsyn-3-skolbarn-1-go0119` | 1990–1991 |
| `huvudsaklig-tillsyn-barn-1` | `GO0131` | `huvudsaklig-tillsyn-barn-1-go0131` | 1978 |
| `restid-tillsyn-barn-1` | `GO0141` | `restid-tillsyn-barn-1-1978` | 1978 |
| `restid-tillsyn-barn-1` | `GO0142` | `restid-tillsyn-barn-1-1978` | 1999 |
| `go0160` | `GO0161` | `go0161` | 1998–2001 |
| `tillsyn-1-barn-2` | `GO0202` | `tillsyn-1-barn-2-go0202` | 1975–1978 |
| `tillsyn-1-barn-2` | `GO0203` | `tillsyn-1-barn-2-go0203` | 1979–1985 |
| `tillsyn-1-barn-2` | `GO0204R` | `tillsyn-1-barn-2-go0204r` | 2008–2020 |
| `tillsyn-2-barn-2` | `GO0205` | `tillsyn-2-barn-2-go0205` | 1975–1978 |
| `go0207r` | `GO0207` | `tillsyn-2-barn-2-go0207` | 2004–2005 |
| `tillsyn-2-barn-2` | `GO0207` | `tillsyn-2-barn-2-go0207` | 1990–1991, 2006–2007 |
| `tillsyn-2-barn-2` | `GO0207R` | `go0207r` | 2016–2017 |
| `tillsyn-3-barn-2` | `GO0208` | `tillsyn-3-barn-2-go0208` | 1975–1978 |
| `tillsyn-3-barn-2` | `GO0210` | `tillsyn-3-barn-2-go0210` | 1990–1991, 2004–2007 |
| `tillsyn-1-skolbarn-2` | `GO0211` | `tillsyn-1-skolbarn-2-go0211` | 1975–1978 |
| `tillsyn-1-skolbarn-2` | `GO0213` | `tillsyn-1-skolbarn-2-go0213` | 1990–1991 |
| `tillsyn-2-skolbarn-2` | `GO0214` | `tillsyn-2-skolbarn-2-go0214` | 1975–1978 |
| `tillsyn-2-skolbarn-2` | `GO0216` | `tillsyn-2-skolbarn-2-go0216` | 1990–1991 |
| `tillsyn-3-skolbarn-2` | `GO0217` | `tillsyn-3-skolbarn-2-go0217` | 1976–1978 |
| `tillsyn-3-skolbarn-2` | `GO0219` | `tillsyn-3-skolbarn-2-go0219` | 1990–1991 |
| `huvudsaklig-tillsyn-barn-2` | `GO0231` | `huvudsaklig-tillsyn-barn-2-go0231` | 1978 |
| `restid-tillsyn-barn-2` | `GO0241` | `restid-tillsyn-barn-2-1978` | 1978 |
| `restid-tillsyn-barn-2` | `GO0242` | `restid-tillsyn-barn-2-1978` | 1999 |
| `go0260` | `GO0261` | `go0261` | 1998–2001 |
| `tillsyn-1-barn-3` | `GO0302` | `tillsyn-1-barn-3-go0302` | 1975–1978 |
| `tillsyn-1-barn-3` | `GO0303` | `tillsyn-1-barn-3-go0303` | 1979–1985 |
| `tillsyn-1-barn-3` | `GO0304R` | `tillsyn-1-barn-3-go0304r` | 2008–2020 |
| `tillsyn-2-barn-3` | `GO0305` | `tillsyn-2-barn-3-go0305` | 1975–1978 |
| `go0307r` | `GO0307` | `tillsyn-2-barn-3-go0307` | 2004–2005 |
| `tillsyn-2-barn-3` | `GO0307` | `tillsyn-2-barn-3-go0307` | 1990–1991, 2006–2007 |
| `tillsyn-2-barn-3` | `GO0307R` | `go0307r` | 2011–2012, 2016–2017 |
| `tillsyn-3-barn-3` | `GO0308` | `tillsyn-3-barn-3-go0308` | 1975–1978 |
| `tillsyn-3-barn-3` | `GO0310` | `tillsyn-3-barn-3-go0310` | 1990–1991, 2004–2005 |
| `tillsyn-1-skolbarn-3` | `GO0311` | `tillsyn-1-skolbarn-3-go0311` | 1975–1978 |
| `tillsyn-1-skolbarn-3` | `GO0313` | `tillsyn-1-skolbarn-3-go0313` | 1990–1991 |
| `tillsyn-2-skolbarn-3` | `GO0314` | `tillsyn-2-skolbarn-3-go0314` | 1975–1978 |
| `tillsyn-2-skolbarn-3` | `GO0316` | `tillsyn-2-skolbarn-3-go0316` | 1990–1991 |
| `tillsyn-3-skolbarn-3` | `GO0317` | `tillsyn-3-skolbarn-3-go0317` | 1976–1978 |
| `tillsyn-3-skolbarn-3` | `GO0319` | `tillsyn-3-skolbarn-3-go0319` | 1990–1991 |
| `huvudsaklig-tillsyn-barn-3` | `GO0331` | `huvudsaklig-tillsyn-barn-3-go0331` | 1978 |
| `restid-tillsyn-barn-3` | `GO0341` | `restid-tillsyn-barn-3-1978` | 1978 |
| `restid-tillsyn-barn-3` | `GO0342` | `restid-tillsyn-barn-3-1978` | 1999 |
| `go0360` | `GO0361` | `go0361` | 1998–2001 |
| `tillsyn-1-barn-4` | `GO0402` | `tillsyn-1-barn-4-go0402` | 1975–1978 |
| `tillsyn-1-barn-4` | `GO0403` | `tillsyn-1-barn-4-go0403` | 1979–1985 |
| `tillsyn-1-barn-4` | `GO0404R` | `tillsyn-1-barn-4-go0404r` | 2008–2020 |
| `tillsyn-2-barn-4` | `GO0405` | `tillsyn-2-barn-4-go0405` | 1975–1978 |
| `tillsyn-2-for-barn-nr-4` | `GO0407` | `tillsyn-2-barn-4-go0407` | 2004 |
| `tillsyn-2-barn-4` | `GO0407` | `tillsyn-2-barn-4-go0407` | 1990–1991, 2007 |
| `tillsyn-3-barn-4` | `GO0408` | `tillsyn-3-barn-4-go0408` | 1975–1978 |
| `tillsyn-3-barn-4` | `GO0410` | `tillsyn-3-barn-4-go0410` | 1990–1991, 2007 |
| `tillsyn-1-skolbarn-4` | `GO0411` | `tillsyn-1-skolbarn-4-go0411` | 1975–1978 |
| `tillsyn-1-skolbarn-4` | `GO0413` | `tillsyn-1-skolbarn-4-go0413` | 1990–1991 |
| `tillsyn-2-skolbarn-4` | `GO0414` | `tillsyn-2-skolbarn-4-go0414` | 1975–1978 |
| `tillsyn-2-skolbarn-4` | `GO0416` | `tillsyn-2-skolbarn-4-go0416` | 1990–1991 |
| `tillsyn-3-skolbarn-4` | `GO0417` | `tillsyn-3-skolbarn-4-go0417` | 1976–1978 |
| `tillsyn-3-skolbarn-4` | `GO0419` | `tillsyn-3-skolbarn-4-go0419` | 1990–1991 |
| `huvudsaklig-tillsyn-barn-4` | `GO0431` | `huvudsaklig-tillsyn-barn-4-go0431` | 1978 |
| `restid-tillsyn-barn-4` | `GO0441` | `restid-tillsyn-barn-4-1978` | 1978 |
| `restid-tillsyn-barn-4` | `GO0442` | `restid-tillsyn-barn-4-1978` | 1999 |
| `go0460` | `GO0461` | `go0461` | 1998–2001 |
| `tillsyn-1-barn-5` | `GO0502` | `tillsyn-1-barn-5-go0502` | 1975–1978 |
| `tillsyn-1-barn-5` | `GO0503` | `tillsyn-1-barn-5-go0503` | 1979–1985 |
| `tillsyn-1-barn-5` | `GO0504R` | `tillsyn-1-barn-5-go0504r` | 2008–2020 |
| `tillsyn-2-barn-5` | `GO0505` | `tillsyn-2-barn-5-go0505` | 1975–1978 |
| `tillsyn-2-barn-5` | `GO0507` | `tillsyn-2-barn-5-go0507` | 1990–1991 |
| `tillsyn-3-barn-5` | `GO0508` | `tillsyn-3-barn-5-go0508` | 1975–1978 |
| `tillsyn-3-barn-5` | `GO0510` | `tillsyn-3-barn-5-go0510` | 1990–1991 |
| `tillsyn-1-skolbarn-5` | `GO0511` | `tillsyn-1-skolbarn-5-go0511` | 1975–1978 |
| `tillsyn-1-skolbarn-5` | `GO0513` | `tillsyn-1-skolbarn-5-go0513` | 1990–1991 |
| `tillsyn-2-skolbarn-5` | `GO0514` | `tillsyn-2-skolbarn-5-go0514` | 1975–1978 |
| `tillsyn-2-skolbarn-5` | `GO0516` | `tillsyn-2-skolbarn-5-go0516` | 1990–1991 |
| `tillsyn-3-skolbarn-5` | `GO0517` | `tillsyn-3-skolbarn-5-go0517` | 1976–1978 |
| `tillsyn-3-skolbarn-5` | `GO0519` | `tillsyn-3-skolbarn-5-go0519` | 1990–1991 |
| `huvudsaklig-tillsyn-barn-5` | `GO0531` | `huvudsaklig-tillsyn-barn-5-go0531` | 1978 |
| `restid-tillsyn-barn-5` | `GO0541` | `restid-tillsyn-barn-5-1978` | 1978 |
| `restid-tillsyn-barn-5` | `GO0542` | `restid-tillsyn-barn-5-1978` | 1999 |
| `go0560` | `GO0561` | `go0561` | 1998–2001 |
| `tillsyn-1-barn-6` | `GO0604` | `tillsyn-1-barn-6-go0604` | 2000–2001, 2006–2007 |
| `idrott-barn-1` | `GO0611` | `idrott-barn-1-go0611` | 1982–1983 |
| `fritidsgard-barn-1` | `GO0619` | `fritidsgard-barn-1-go0619` | 1982–1983 |
| `tillsyn-1-barn-7` | `GO0704` | `tillsyn-1-barn-7-go0704` | 2000–2001 |
| `idrott-barn-2` | `GO0711` | `idrott-barn-2-go0711` | 1982–1983 |
| `fritidsgard-barn-2` | `GO0719` | `fritidsgard-barn-2-go0719` | 1982–1983 |
| `idrott-barn-3` | `GO0811` | `idrott-barn-3-go0811` | 1982–1983 |
| `fritidsgard-barn-3` | `GO0819` | `fritidsgard-barn-3-go0819` | 1982–1983 |
| `fardtjanst` | `HA0339` | `fardtjanst-ha0339` | 1994 |
| `utgift-fardtjanst-manad` | `HA0357` | `utgift-fardtjanst-manad-1994` | 1994 |
| `motion` | `HA0394` | `motion-ha0394` | 1977 |
| `motion` | `HA0395A` | `motion-ha0395a` | 2008–2013 |
| `senast-hos-tandlakare` | `HA0436` | `senast-hos-tandlakare-ha0436` | 1995–1997 |
| `hur-ofta-besvar-av-sjukdom-1` | `HA0631` | `hur-ofta-besvar-av-sjukdom-1-2002` | 2002–2005, 2007 |
| `hur-ofta-besvar-av-sjukdom-2` | `HA0632` | `hur-ofta-besvar-av-sjukdom-2-2002` | 2002–2005, 2007 |
| `hur-ofta-besvar-av-sjukdom-3` | `HA0633` | `hur-ofta-besvar-av-sjukdom-3-2002` | 2002–2005, 2007 |
| `hur-ofta-besvar-av-sjukdom-4` | `HA0634` | `hur-ofta-besvar-av-sjukdom-4-2002` | 2002–2005, 2007 |
| `hur-ofta-besvar-av-sjukdom-5` | `HA0635` | `hur-ofta-besvar-av-sjukdom-5-2002` | 2002–2005, 2007 |
| `hur-ofta-besvar-av-sjukdom-6` | `HA0636` | `hur-ofta-besvar-av-sjukdom-6-2002` | 2002–2005, 2007 |
| `gripsvarigheter` | `HA0765` | `gripsvarigheter-ha0765` | 1981 |
| `inkop-av-livsmedel` | `HA1009` | `ha1009` | 1994–2001 |
| `matlagning` | `HA1029` | `ha1029` | 1994–2001 |
| `tvatt` | `HA1050` | `tvatt-ha1050` | 1990–1991 |
| `stadning` | `HA1069` | `ha1069` | 1994–2001 |
| `stiga-upp` | `HA1090` | `stiga-upp-ha1090` | 1990–1991 |
| `bad` | `HA1150` | `bad-ha1150` | 1990–1991 |
| `ansokt-hjalp-kommunen` | `HA1386` | `ansokt-hjalp-kommunen-ha1386` | 2004–2005 |
| `ensam-och-overgiven` | `HA1752` | `ensam-och-overgiven-ha1752` | 2002–2003 |
| `besittningsform` | `HHBO0112M` | `besittningsform-bo0112m` | 2021–2025 |
| `sambo-gift` | `HHBO0675_22` | `sambo-gift-hhbo0675-22` | 2022–2025 |
| `tillgang-till-dator` | `HS090` | `tillgang-till-dator-hs090` | 2021–2025 |
| `tillgang-till-bil` | `HS110` | `tillgang-till-bil-hs110` | 2021–2025 |
| `aktiv-fackforening` | `MA0008` | `aktiv-fackforening-ma0008` | 1978 |
| `nyheter-tv` | `MA0193` | `nyheter-tv-ma0193` | 1978 |
| `sportprogram` | `MA0194` | `sportprogram-ma0194` | 1978 |
| `samhallsprogram` | `MA0195` | `samhallsprogram-ma0195` | 1978 |
| `lokalradio` | `MA0197` | `lokalradio-ma0197` | 1978 |
| `talat-pa-mote` | `MA0506` | `talat-pa-mote-ma0506` | 1993 |
| `fackforening-vilken` | `MA1000U20` | `fackforening-vilken-ma1000u20` | 2020 |
| `fackforbund-centralorganisation` | `MA12FACKORG` | `fackforbund-centralorganisation-2016` | 2016–2017, 2020 |
| `sysselsattning-make-maka-sambo` | `MPL031A` | `sysselsattning-make-maka-sambo-2014` | 2014–2017 |
| `sysselsattning-make-maka-sambo` | `MPL031A` | `sysselsattning-make-maka-sambo-2018` | 2018–2020 |
| `intervju-med-vem` | `PBSTART1` | `pbstart1` | 2021 |
| `internet-i-bostaden` | `PD080` | `internet-i-bostaden-pd080` | 2021–2025 |
| `niva-pagaende-studier` | `PE020A1U14` | `niva-pagaende-studier-pe020aa` | 2014 |
| `niva-pagaende-studier` | `PE020AA` | `niva-pagaende-studier-pe020aa` | 2012–2013 |
| `hur-ofta-alkohol` | `PH180` | `hur-ofta-alkohol-ph180` | 2022, 2025 |
| `sysselsattning-16-ar` | `PL031A` | `sysselsattning-16-ar-2014` | 2014–2017 |
| `sysselsattning-16-ar` | `PL031A` | `sysselsattning-16-ar-2018` | 2018–2020 |
| `fast-eller-tidsbegransad` | `PL140` | `fast-eller-tidsbegransad-pl140` | 2008, 2010–2013 |
| `fast-eller-tidsbegransad` | `PL140A` | `fast-eller-tidsbegransad-pl140` | 2009 |
| `fackforening-vilken` | `PSMA1000U20` | `fackforening-vilken-ma1000u20` | 2021–2022 |
| `vald-kravde-vard-antal-ganger` | `PSTR0011B` | `vald-kravde-vard-antal-ganger-pstr0011b` | 2024 |
| `vald-ej-kravde-vard-antal-ganger` | `PSTR0012BM` | `vald-ej-kravde-vard-antal-ganger-pstr0012bm` | 2024 |
| `utsatt-for-hot-antal-ggr` | `PSTR0014B` | `utsatt-for-hot-antal-ggr-pstr0014b` | 2024 |
| `plats-vald-som-kravde-vard-handelse-1` | `PSTR11VAR1` | `plats-vald-som-kravde-vard-handelse-1-tr11var1` | 2021, 2024 |
| `plats-vald-som-kravde-vard-handelse-2` | `PSTR11VAR2` | `plats-vald-som-kravde-vard-handelse-2-tr11var2` | 2021, 2024 |
| `plats-vald-som-kravde-vard-handelse-3` | `PSTR11VAR3` | `plats-vald-som-kravde-vard-handelse-3-tr11var3` | 2021, 2024 |
| `plats-vald-som-kravde-vard-handelse-4` | `PSTR11VAR4` | `plats-vald-som-kravde-vard-handelse-4-tr11var4` | 2021, 2024 |
| `plats-vald-som-kravde-vard-handelse-5` | `PSTR11VAR5` | `plats-vald-som-kravde-vard-handelse-5-tr11var5` | 2021, 2024 |
| `plats-vald-som-kravde-vard-handelse-6` | `PSTR11VAR6` | `plats-vald-som-kravde-vard-handelse-6-tr11var6` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-1` | `PSTR12VAR1` | `plats-vald-som-ej-kravde-vard-handelse-1-tr12var1` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-2` | `PSTR12VAR2` | `plats-vald-som-ej-kravde-vard-handelse-2-tr12var2` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-3` | `PSTR12VAR3` | `plats-vald-som-ej-kravde-vard-handelse-3-tr12var3` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-4` | `PSTR12VAR4` | `plats-vald-som-ej-kravde-vard-handelse-4-tr12var4` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-5` | `PSTR12VAR5` | `plats-vald-som-ej-kravde-vard-handelse-5-tr12var5` | 2021, 2024 |
| `plats-vald-som-ej-kravde-vard-handelse-6` | `PSTR12VAR6` | `plats-vald-som-ej-kravde-vard-handelse-6-tr12var6` | 2021, 2024 |
| `plats-hot-handelse-1` | `PSTR14VAR1` | `plats-hot-handelse-1-tr14var1` | 2021, 2024 |
| `plats-hot-handelse-2` | `PSTR14VAR2` | `plats-hot-handelse-2-tr14var2` | 2021, 2024 |
| `plats-hot-handelse-3` | `PSTR14VAR3` | `plats-hot-handelse-3-tr14var3` | 2021, 2024 |
| `plats-hot-handelse-4` | `PSTR14VAR4` | `plats-hot-handelse-4-tr14var4` | 2021, 2024 |
| `plats-hot-handelse-5` | `PSTR14VAR5` | `plats-hot-handelse-5-tr14var5` | 2021, 2024 |
| `plats-hot-handelse-6` | `PSTR14VAR6` | `plats-hot-handelse-6-tr14var6` | 2021, 2024 |
| `make-i-arbetskraften` | `SM0050` | `make-i-arbetskraften-sm0050` | 1980–1983 |
| `hektar-akerjord-make-maka` | `SM0340` | `hektar-akerjord-make-maka-2007` | 2007 |
| `hektar-skog-make-maka` | `SM0341` | `hektar-skog-make-maka-2007` | 2007 |
| `typ-av-pension-maka` | `SM0390` | `typ-av-pension-maka-sm0390` | 1996–2001 |
| `hektar-akerjord-pensionerad-make-maka` | `SM0396` | `hektar-akerjord-pensionerad-make-maka-2007` | 2007 |
| `hektar-skog-pensionerad-make-maka-sambo` | `SM0397` | `hektar-skog-pensionerad-make-maka-sambo-2007` | 2007 |
| `sysselsattning-make-harledd` | `SMGRAD1` | `sysselsattning-make-harledd-smgrad1` | 2008–2013 |
| `arbetskamrater-fritiden` | `SO0020` | `arbetskamrater-fritiden-1982` | 1982–1983 |
| `hur-ofta-traffa-foraldrar` | `SO0032A` | `hur-ofta-traffa-foraldrar-so0032a` | 2008–2013, 2016–2017, 2020 |
| `avstand-foraldrar` | `SO0034` | `avstand-foraldrar-1985` | 1985 |
| `barn-utanfor-hushallet` | `SO0041` | `so0041` | 1976–1977, 1990–1991, 2002–2007 |
| `hur-ofta-traffa-barn` | `SO0042A` | `hur-ofta-traffa-barn-so0042a` | 2008–2011, 2016–2017, 2020 |
| `hur-ofta-traffa-barn` | `SO0042M` | `hur-ofta-traffa-barn-so0042a` | 2012–2013 |
| `hur-ofta-traffa-syskon` | `SO0052A` | `hur-ofta-traffa-syskon-so0052a` | 2008–2011, 2016–2017, 2020 |
| `hur-ofta-traffa-syskon` | `SO0052M` | `hur-ofta-traffa-syskon-so0052a` | 2012–2013 |
| `avstand-syskon` | `SO0054` | `avstand-syskon-1985` | 1985 |
| `hur-ofta-traffa-andra` | `SO0062A` | `hur-ofta-traffa-andra-so0062a` | 2008–2013 |
| `muntlig-kontakt-forsakr-kassa` | `SS0023` | `muntlig-kontakt-forsakr-kassa-1978` | 1978 |
| `muntlig-kont-ang-forsakr-kassa` | `SS0024` | `muntlig-kont-ang-forsakr-kassa-1978` | 1978 |
| `skriftlig-kontakt-forsakr-kassa` | `SS0025` | `skriftlig-kontakt-forsakr-kassa-1978` | 1978 |
| `annat-satt-forsakringskassa` | `SS0026` | `annat-satt-forsakringskassa-1978` | 1978 |
| `muntlig-kontakt-sjukhus-lakare` | `SS0033` | `muntlig-kontakt-sjukhus-lakare-1978` | 1978 |
| `muntlig-kont-ang-sjukhus-lakare` | `SS0034` | `muntlig-kont-ang-sjukhus-lakare-1978` | 1978 |
| `skriftlig-kontakt-sjukhus-lakare` | `SS0035` | `skriftlig-kontakt-sjukhus-lakare-1978` | 1978 |
| `annat-satt-sjukhus-lakare` | `SS0036` | `annat-satt-sjukhus-lakare-1978` | 1978 |
| `muntlig-kontakt-taxeringsnamnd` | `SS0043` | `muntlig-kontakt-taxeringsnamnd-1978` | 1978 |
| `muntlig-kont-ang-taxeringsnamnd` | `SS0044` | `muntlig-kont-ang-taxeringsnamnd-1978` | 1978 |
| `skriftlig-kontakt-taxeringsnamnd` | `SS0045` | `skriftlig-kontakt-taxeringsnamnd-1978` | 1978 |
| `annat-satt-taxeringsnamnd` | `SS0046` | `annat-satt-taxeringsnamnd-1978` | 1978 |
| `muntlig-kontakt-forsakr-bolag` | `SS0073` | `muntlig-kontakt-forsakr-bolag-1978` | 1978 |
| `muntlig-kont-ang-forsakr-bolag` | `SS0074` | `muntlig-kont-ang-forsakr-bolag-1978` | 1978 |
| `skriftlig-kontakt-forsakr-bolag` | `SS0075` | `skriftlig-kontakt-forsakr-bolag-1978` | 1978 |
| `annat-satt-forsakringsbolag` | `SS0076` | `annat-satt-forsakringsbolag-1978` | 1978 |
| `muntlig-kontakt-arbetsgivare` | `SS0083` | `muntlig-kontakt-arbetsgivare-1978` | 1978 |
| `muntlig-kont-ang-arbetsgivare` | `SS0084` | `muntlig-kont-ang-arbetsgivare-1978` | 1978 |
| `skriftlig-kontakt-arbetsgivare` | `SS0085` | `skriftlig-kontakt-arbetsgivare-1978` | 1978 |
| `annat-satt-arbetsgivare` | `SS0086` | `annat-satt-arbetsgivare-1978` | 1978 |
| `muntlig-kontakt-fackforening` | `SS0093` | `muntlig-kontakt-fackforening-1978` | 1978 |
| `muntlig-kont-ang-fackforening` | `SS0094` | `muntlig-kont-ang-fackforening-1978` | 1978 |
| `skriftlig-kontakt-fackforening` | `SS0095` | `skriftlig-kontakt-fackforening-1978` | 1978 |
| `annat-satt-fackforening` | `SS0096` | `annat-satt-fackforening-1978` | 1978 |
| `muntlig-kontakt-reparation` | `SS0103` | `muntlig-kontakt-reparation-1978` | 1978 |
| `muntlig-kont-ang-reparation` | `SS0104` | `muntlig-kont-ang-reparation-1978` | 1978 |
| `skriftlig-kontakt-reparation` | `SS0105` | `skriftlig-kontakt-reparation-1978` | 1978 |
| `annat-satt-reparation` | `SS0106` | `annat-satt-reparation-1978` | 1978 |
| `muntlig-kontakt-annan-1` | `SS0123` | `muntlig-kontakt-annan-1-1978` | 1978 |
| `muntlig-kont-ang-annan-1` | `SS0124` | `muntlig-kont-ang-annan-1-1978` | 1978 |
| `skriftlig-kontakt-annan-1` | `SS0125` | `skriftlig-kontakt-annan-1-1978` | 1978 |
| `annat-satt-annan-1` | `SS0126` | `annat-satt-annan-1-1978` | 1978 |
| `muntlig-kontakt-annan-2` | `SS0133` | `muntlig-kontakt-annan-2-1978` | 1978 |
| `muntlig-kont-ang-annan-2` | `SS0134` | `muntlig-kont-ang-annan-2-1978` | 1978 |
| `skriftlig-kontakt-annan-2` | `SS0135` | `skriftlig-kontakt-annan-2-1978` | 1978 |
| `annat-satt-annan-2` | `SS0136` | `annat-satt-annan-2-1978` | 1978 |
| `i-arbetskraften` | `SY0051` | `i-arbetskraften-sy0051` | 1984–1995 |
| `heltid-helar-2` | `SY0082` | `heltid-helar-2-1984` | 1984 |
| `arbetsgivare-sektor` | `SY0100` | `arbetsgivare-sektor-sy0100` | 1975–1981 |
| `huvud-skal-ej-arbeta` | `SY0150` | `huvud-skal-ej-arbeta-sy0150` | 1975, 1977 |
| `hektar-akerjord-jordbrukare` | `SY0340` | `hektar-akerjord-jordbrukare-2007` | 2007 |
| `hektar-skog-jordbrukare` | `SY0341` | `hektar-skog-jordbrukare-2007` | 2007 |
| `typ-av-pension` | `SY0386` | `typ-av-pension-sy0386` | 1977–1978 |
| `typ-av-pension` | `SY0389` | `typ-av-pension-sy0389` | 1975–1976 |
| `typ-av-pension` | `SY0390` | `typ-av-pension-sy0390` | 1996–2001 |
| `hektar-akerjord-pensionar` | `SY0396` | `hektar-akerjord-pensionar-2007` | 2007 |
| `hektar-skog-pensionar` | `SY0397` | `hektar-skog-pensionar-2007` | 2007 |
| `yrkeskod-fob80-nyk-arbetslosa-pof` | `SY4363` | `yrkeskod-fob80-nyk-arbetslosa-pof-1982` | 1982–1983 |
| `avstand-till-gronomrade` | `TK0060` | `avstand-till-gronomrade-tk0060` | 1975 |
| `avstand-narmaste-granne` | `TK0070` | `avstand-narmaste-granne-tk0070` | 1980–1981 |
| `fardmedel-vid-inkop` | `TK0074` | `fardmedel-vid-inkop-tk0074` | 1975 |
| `avstand-till-postkontor` | `TK0090` | `avstand-till-postkontor-tk0090` | 1975 |
| `avstand-till-postkontor` | `TK0091` | `avstand-till-postkontor-tk0091` | 1976, 1978–1981 |
| `bussfrekvens-morgon` | `TK0109` | `bussfrekvens-morgon-tk0109` | 1978–1981 |
| `fardsatt-skola` | `TK0144` | `fardsatt-skola-tk0144` | 1982–1983 |
| `fardsatt-till-arbetet` | `TK0164` | `fardsatt-till-arbetet-tk0164` | 1982–1983 |
| `restid-arbetet-kollektivt` | `TK0167` | `restid-arbetet-kollektivt-tk0167` | 1999 |
| `slag-av-handelse-1` | `TR0094` | `slag-av-handelse-1-tr0094` | 1978 |
| `slag-av-handelse-2` | `TR0095` | `slag-av-handelse-2-tr0095` | 1978 |
| `slag-av-handelse-3` | `TR0096` | `slag-av-handelse-3-tr0096` | 1978 |
| `slag-av-handelse-4` | `TR0097` | `slag-av-handelse-4-tr0097` | 1978 |
| `slag-av-handelse-5` | `TR0098` | `slag-av-handelse-5-tr0098` | 1978 |
| `slag-av-handelse-6` | `TR0099` | `slag-av-handelse-6-tr0099` | 1978 |
| `plats-vald-som-kravde-vard-handelse-1` | `TR11VAR1` | `plats-vald-som-kravde-vard-handelse-1-tr11var1` | 2016–2017, 2020 |
| `plats-vald-som-kravde-vard-handelse-2` | `TR11VAR2` | `plats-vald-som-kravde-vard-handelse-2-tr11var2` | 2016–2017, 2020 |
| `plats-vald-som-kravde-vard-handelse-3` | `TR11VAR3` | `plats-vald-som-kravde-vard-handelse-3-tr11var3` | 2016–2017, 2020 |
| `plats-vald-som-kravde-vard-handelse-4` | `TR11VAR4` | `plats-vald-som-kravde-vard-handelse-4-tr11var4` | 2016–2017, 2020 |
| `plats-vald-som-kravde-vard-handelse-5` | `TR11VAR5` | `plats-vald-som-kravde-vard-handelse-5-tr11var5` | 2016–2017, 2020 |
| `plats-vald-som-kravde-vard-handelse-6` | `TR11VAR6` | `plats-vald-som-kravde-vard-handelse-6-tr11var6` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-1` | `TR12VAR1` | `plats-vald-som-ej-kravde-vard-handelse-1-tr12var1` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-2` | `TR12VAR2` | `plats-vald-som-ej-kravde-vard-handelse-2-tr12var2` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-3` | `TR12VAR3` | `plats-vald-som-ej-kravde-vard-handelse-3-tr12var3` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-4` | `TR12VAR4` | `plats-vald-som-ej-kravde-vard-handelse-4-tr12var4` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-5` | `TR12VAR5` | `plats-vald-som-ej-kravde-vard-handelse-5-tr12var5` | 2016–2017, 2020 |
| `plats-vald-som-ej-kravde-vard-handelse-6` | `TR12VAR6` | `plats-vald-som-ej-kravde-vard-handelse-6-tr12var6` | 2016–2017, 2020 |
| `plats-hot-handelse-1` | `TR14VAR1` | `plats-hot-handelse-1-tr14var1` | 2016–2017, 2020 |
| `plats-hot-handelse-2` | `TR14VAR2` | `plats-hot-handelse-2-tr14var2` | 2016–2017, 2020 |
| `plats-hot-handelse-3` | `TR14VAR3` | `plats-hot-handelse-3-tr14var3` | 2016–2017, 2020 |
| `plats-hot-handelse-4` | `TR14VAR4` | `plats-hot-handelse-4-tr14var4` | 2016–2017, 2020 |
| `plats-hot-handelse-5` | `TR14VAR5` | `plats-hot-handelse-5-tr14var5` | 2016–2017, 2020 |
| `plats-hot-handelse-6` | `TR14VAR6` | `plats-hot-handelse-6-tr14var6` | 2016–2017, 2020 |
| `hogsta-avslutade-utbildningen` | `UT0023` | `hogsta-avslutade-utbildningen-ut0023` | 2004–2005 |
| `linje-gymnasium` | `UT0490` | `linje-gymnasium-ut0490` | 1979, 1984–1985 |
| `kursarrangor-kurs-1` | `UT1600` | `kursarrangor-kurs-1-ut1600` | 1975–1977 |
| `kursarrangor-kurs-1` | `UT1601` | `kursarrangor-kurs-1-ut1601` | 1978–1981 |
| `kursarrangor-kurs-1` | `UT1602` | `kursarrangor-kurs-1-ut1602` | 1982–1983, 1985 |
| `kursarrangor-kurs-1` | `UT1605` | `kursarrangor-kurs-1-ut1605` | 1990–1995 |
| `kursarrangor-kurs-1` | `UT1607` | `kursarrangor-kurs-1-ut1607` | 2002–2005 |
| `kursarrangor-kurs-2` | `UT1610` | `kursarrangor-kurs-2-ut1610` | 1975–1977 |
| `kursarrangor-kurs-2` | `UT1611` | `kursarrangor-kurs-2-ut1611` | 1978–1981 |
| `kursarrangor-kurs-2` | `UT1612` | `kursarrangor-kurs-2-ut1612` | 1982–1983, 1985 |
| `kursarrangor-kurs-2` | `UT1615` | `kursarrangor-kurs-2-ut1615` | 1990–1995 |
| `kursarrangor-kurs-2` | `UT1617` | `kursarrangor-kurs-2-ut1617` | 2002–2005 |
| `kursarrangor-kurs-3` | `UT1620` | `kursarrangor-kurs-3-ut1620` | 1975–1977 |
| `kursarrangor-kurs-3` | `UT1621` | `kursarrangor-kurs-3-ut1621` | 1978–1981 |
| `kursarrangor-kurs-3` | `UT1622` | `kursarrangor-kurs-3-ut1622` | 1982–1983, 1985 |
| `kursarrangor-kurs-3` | `UT1625` | `kursarrangor-kurs-3-ut1625` | 1990–1995 |
| `kursarrangor-kurs-3` | `UT1627` | `kursarrangor-kurs-3-ut1627` | 2002–2005 |
| `kursarrangor-kurs-4` | `UT1630` | `kursarrangor-kurs-4-ut1630` | 1975–1977 |
| `kursarrangor-kurs-4` | `UT1631` | `kursarrangor-kurs-4-ut1631` | 1978–1981 |
| `kursarrangor-kurs-4` | `UT1632` | `kursarrangor-kurs-4-ut1632` | 1982–1983, 1985 |
| `kursarrangor-kurs-4` | `UT1635` | `kursarrangor-kurs-4-ut1635` | 1990–1995 |
| `kursarrangor-kurs-4` | `UT1637` | `kursarrangor-kurs-4-ut1637` | 2002–2005 |
| `kursarrangor-1-ams-bidrag-omkodad` | `UT2090` | `kursarrangor-1-ams-bidrag-omkodad-1993` | 1993–1995 |
| `kursarrangor-forandrad-2` | `UT2100` | `kursarrangor-forandrad-2-1993` | 1993–1995 |
| `kursarrangor-forandrad-3` | `UT2110` | `kursarrangor-forandrad-3-1993` | 1993–1995 |
| `kursarrangor-forandrad-4` | `UT2120` | `kursarrangor-forandrad-4-1993` | 1993–1995 |
| `typ-av-pagaende-studier` | `UT2340` | `typ-av-pagaende-studier-2008` | 2008–2011 |
| `deltagandets-syfte` | `UT2390` | `deltagandets-syfte-ut2390` | 1975, 1979 |
| `ut3032` | `UT3030` | `faders-hogsta-utbildning` | 1976–1979, 1994–2001 |
| `ut3042` | `UT3040` | `moders-hogsta-utbildning` | 1976–1979, 1994–2001 |
| `foraldrars-hogsta-utbildning` | `UT3050` | `foraldrars-hogsta-utbildning-ut3050` | 1975 |
| `hogsta-avslutade-utbildningen` | `UTB100A` | `hogsta-avslutade-utbildningen-utb100a` | 2013 |
| `kalibrering-alder-kon` | `X_ALDKON` | `kalibrering-alder-kon-x-aldkon` | 2021–2025 |
| `kalibrering-alder-kon` | `X_ALDKON_1980` | `kalibrering-alder-kon-1980` | 1980 |
| `kalibrering-alder-kon` | `X_ALDKON_1981` | `kalibrering-alder-kon-1980` | 1981 |
| `kalibrering-alder-kon` | `X_ALDKON_1982` | `kalibrering-alder-kon-1980` | 1982 |
| `kalibrering-alder-kon` | `X_ALDKON_1983` | `kalibrering-alder-kon-1980` | 1983 |
| `kalibrering-alder-kon` | `X_ALDKON_1984` | `kalibrering-alder-kon-1980` | 1984 |
| `kalibrering-alder-kon` | `X_ALDKON_1985` | `kalibrering-alder-kon-1980` | 1985 |
| `kalibrering-civilstand` | `X_CIV_1993` | `kalibrering-civilstand-1993` | 1993 |
| `kalibrering-civilstand` | `X_CIV_1994` | `kalibrering-civilstand-1993` | 1994 |
| `kalibrering-civilstand` | `X_CIV_1995` | `kalibrering-civilstand-1993` | 1995 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2008` | `kalibrering-disponibel-inkomst-2008` | 2008 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2009` | `kalibrering-disponibel-inkomst-2008` | 2009 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2010` | `kalibrering-disponibel-inkomst-2008` | 2010 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2011` | `kalibrering-disponibel-inkomst-2008` | 2011 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2012` | `kalibrering-disponibel-inkomst-2008` | 2012 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2013` | `kalibrering-disponibel-inkomst-2008` | 2013 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2014` | `kalibrering-disponibel-inkomst-2008` | 2014 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2015` | `kalibrering-disponibel-inkomst-2008` | 2015 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2016` | `kalibrering-disponibel-inkomst-2008` | 2016 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2017` | `kalibrering-disponibel-inkomst-2008` | 2017 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2018` | `kalibrering-disponibel-inkomst-2008` | 2018 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2019` | `kalibrering-disponibel-inkomst-2008` | 2019 |
| `kalibrering-disponibel-inkomst` | `X_INKOMST_2020` | `kalibrering-disponibel-inkomst-2008` | 2020 |

## After 0.121.0: aquaculture purchase columns in 2020

Under `scb/vattenbruk/`, `inkop-vattenbruksorganismer-mangd` (kg) and
`inkop-vattenbruksorganismer-kostnad` (kronor) keep their ids, so `project_data.json` needs
no edit. For 2020 they exchanged columns: the quantity is now `Inkop_Satt_kg` and the cost
`Inkop_Satt_kr`, as in every other year (SCB's 2020 release names them the other way
round). Change analysis code and `mock_rules.json` that name either column for 2020, and
before using delivered 2020 data ask the user to check which column holds kronor.

## After 0.122.0: check FRIDA bindings against their columns

More FRIDA columns follow what they hold. For every source using `scb/frida`, compare
its bindings with the catalog's columns, tables and years. A successful validation does
not show that the project still requests the intended data.

The following `binding.variable` suffixes under `scb/frida/` have been removed:

| Removed id | Column | Replacement id | Years |
| --- | --- | --- | --- |
| `v712-11` | `V712_115` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-119` | 2007–2011 |
| `v712-11` | `V712_115` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-115` | 2013 |
| `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-116-2` | `V712_116` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-115` | 2007–2012 |
| `avdrag-bransle-metallurg-ovriga` | `V712_118` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-118` | 2013 |
| `avdrag-bransle-metallurg-ovriga` | `V712_119` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-118` | 2007–2012 |
| `naringsgren` | `BSNI2007` (`korstrackor`) | `naringsgren-huvudsaklig-bsni2007` | 2008, 2012–2015 |
| `naringsgren` | `BKUNGR` (`individtabeller`) | `bkungr` | 2000–2006 |
| `va17-2` | `VA17` | `va17` | 2024 |
| `in-och-upplaning-fran-allmanheten` | `VA18` | `upplaning-fran-allmanheten-block-a` | 2022–2024 |

These retained ids lost the columns below.

| Retained id (under `scb/frida/`) | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-115` | `V712_115` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-119` | 2012 |
| `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-118` | `V712_118` | `avdr-for-skatt-pa-bransle-metallurgiska-processer-v712-118-2007` | 2007–2012 |
| `maskintimmar-summa` | `MTIMTRAKT` | `maskintimmar-summa-jord-och-skogsbruk` | 2007 |
| `antal-anstallda` | `VG70` | `vg70` | 2022–2024 |
| `skulder-till-kreditinstitut` | `VA17` | `va17` | 2022–2023 |
| `livranta` | `PKULI428` | `livranta-helt-skattepliktig` | 2016 |
| `zsaink` | `ZSAINK` | `antagandeinkomst-sjuk-aktivitetsersattning` | 2016 |
| `underskott-av-aktiv-naringsverksamhet-nundat1` | `NUNDER` | `underskott-naringsverksamhet` | 2014 |
| `numrering` | `V7014` | `lopnummer-deklarationsblanketter` | 2017–2024 |

## After 0.122.0: check ULF bindings against their columns

More ULF variables held two different things. For every source using `scb/ulf`, compare
its bindings with the catalog's columns and years. A successful validation does not show
that the project still requests the intended data.

The following `binding.variable` suffixes under `scb/ulf/` have been removed:

| Removed id | Column | Replacement id | Years |
| --- | --- | --- | --- |
| `sy0422` | `SY0422` | `forvarvsarbete-onskad-omfattning-sy0422` | all |
| `sy0423` | `SY0423` | `forvarvsarbete-heltid-sy0423` | all |
| `yrke-nuvarande-arbete-isco-4-siffrig-iscoup-2` | `ISCOup_2` | `iscoup-2` | 2012–2015, 2018–2019 |

These retained ids lost the columns below. Several of them took another column in
exchange, so check the years each one now covers.

| Retained id (under `scb/ulf/`) | Column moved | Destination id | Years |
| --- | --- | --- | --- |
| `ha1089` | `HA1089` | `stiga-upp` | 2002–2005, 2007 |
| `veckor-fritidsbostad` | `FT0080` | `veckor-fritidsbostad-ft0080` | 1980–1981 |
| `ft0081` | `FT0081` | `veckor-fritidsbostad` | 2002–2005, 2007 |
| `ej-sova-ostort` | `BO0321` | `ej-sova-ostort-1998` | 2006–2007 |
| `kiropraktor-mm` | `HA0470` | `kiropraktor-homeopat` | 1975, 1977, 1980–1981 |
| `legat-pa-sjukhus` | `HA0450` | `legat-pa-sjukhus-eller-sjukhem-ha0450` | 1975, 1977, 1980–1981 |

The codes of `BO0321` differ after the move. 0.122.0 listed `1` Ja, ofta, `2` Ja, ibland, `3` Nej aldrig,
`8` and `9` for 2006–2007; the replacement id lists `1` Ja, `2` Nej, `8` and `9`. Check filters, recodes and
mock rules on the column.

## After 0.122.0: check bindings in three other registers

For every source using one of these registers, compare its bindings with the catalog's
columns and years. A successful validation does not show that the project still requests
the intended data.

| Register | Old `binding.variable` suffix | Column and table | New suffix | Years |
| --- | --- | --- | --- | --- |
| `scb/fou` | `orgnr-12` | `SCBID`, `svenska-internationella-koncerner` | `orgnr-12-moderbolag` | 2017, 2019, 2021, 2023 |
| `scb/oljeleveranser-kommunvis` | `kalenderar` (removed) | `ar` | `ar` | 2024–2025 |
| `scb/oljeleveranser-kommunvis` | `namn-pa-foretaget` (removed) | `bolag` | `bolag` | 2024–2025 |
| `scb/oljeleveranser-kommunvis` | `kommun` (removed) | `Kommun` | `kommunnamn` | 2012, 2015–2023 |
| `scb/oljeleveranser-kommunvis` | `kommun-lk` (removed) | `lk` | `kommunkod` | 2012, 2015–2022 |
| `riksarkivet/a1` | `atb-alpost` | `ATB`, `alpost` | `antagningsomgang-atb` | HT1977–VT1982 |
| `riksarkivet/a1` | `motsv-arpost` | `MOTSV`, `arpost` | `markerad-motsvarande-utbildning` | HT1977–VT1982 |
| `riksarkivet/a1` | `ar-023` | `AR_023`, `arpost` | `ar-023-svar-ar-522` | HT1986–VT1987 |
| `riksarkivet/a1` | `aleh` | `ALEH`, `arpost` | `ytterligare-handl-ale` | HT1977 |

The catalog now spells the oil column `kommun` for all years, while the 2012–2017 deliveries use `Kommun`.

## After 0.123.0: CIS cooperation bindings

The cooperation columns (`CO11` to `CO85`) under `scb/innovation-foretag` are now one variable per
partner type and place. For every source using the register, compare its bindings with the catalog's
columns and years. A successful validation does not show that the project still requests the intended data.

These `binding.variable` suffixes were removed. In a suffix, `<place>` is by the column's last digit:
`1` `sverige`, `2` `ovriga-europa`, `3` `usa`, `4` `kina-indien`, `5` `ovriga-lander`. The old
`cis2002-*` suffixes ended `sverige` for `1` and `platskolumn-<digit>` for the others.

| Removed id (under `scb/innovation-foretag/`)          | Columns      | Replacement id                                |
| ---------------------------------------------------- | ------------ | --------------------------------------------- |
| `cis2002-samarbete-koncernforetag-…`                  | `CO1x`       | `samarbete-koncernforetag-<place>`             |
| `cis2002-samarbete-leverantorer-…`                    | `CO2x`       | `samarbete-leverantorer-<place>`               |
| `cis2002-samarbete-konkurrenter-…`                    | `CO4x`       | `samarbete-konkurrenter-<place>`               |
| `cis2002-samarbete-konsulter-…`                       | `CO5x`       | `samarbete-konsulter-<place>`                  |
| `cis2002-samarbete-universitet-…`                     | `CO6x`       | `samarbete-universitet-<place>`                |
| `cis2002-samarbete-offentlig-forskning-…`             | `CO7x`       | `samarbete-privata-fou-institut-<place>`       |
| `typ-av-samarbetspartner-geografiskt-fordelat-co31x`  | `CO31x`      | `samarbete-privata-kunder-<place>`             |
| `typ-av-samarbetspartner-geografiskt-fordelat-co32x`  | `CO32x`      | `samarbete-offentliga-kunder-<place>`          |
| `typ-av-samarbetspartner-geografiskt-fordelat-co8x`   | `CO8x`       | `samarbete-offentliga-forskningsinstitut-<place>` |

The old name of the `CO7x` ids was wrong: in 2014–2016 the column is private R&D institutes, and public
research institutes are `CO8x`. Check any analysis that relied on the name.

The catalog now also has cooperation columns for 2002–2014 (for 2008–2010 not `CO5x`). Do not
pool a column across waves by its name: `CO7x` is public research institutes through 2008–2010 and private
R&D institutes from 2010–2012, and other ids cover a wider group or place in early waves (the variable's
description says which). The `CONA` ids and the 2000–2002 ids did not change.

## After 0.123.0: dotted diagnosis filters

**An order with a dotted diagnosis filter may have delivered no rows: check it.** A
delivery may write ICD-10 codes without the dot (`I219` for `I21.9`), and a filter
matches the text exactly. Tell the user to look at the row counts of any extract already
delivered with such a filter.

The catalog states `code_spelling: "undotted"` (`segments`, `show`) on
`sos/par/huvuddiagnoskod` and `sos/dors/underliggande-dodsorsak`, and a steward's catalog
may state it on more variables. On those:

1. In `project_data.json`, write each `filter` code and prefix without its dot (`I219`,
   not `I21.9`; `I21`, not `I21.`). `validate` refuses a dotted one
   (`filter_code_spelling`). Validate and order again.
2. In `mock_rules.json`, do the same for the column's `codes`, `weights` keys and
   `codes_from` file, and for a key pool attribute's codes that the column draws. Update
   `reg-mock`, then run `reg-mock fetch`, `compile` and `generate` again: mock data now
   writes these columns' codes without dots. `reg-mock` 0.123.0 and older keeps the dots
   of codes it takes from a value set or `mock_rules.json`, so a filter whose codes and
   prefixes all have four or more characters, written without the dot, leaves an empty
   mock file, with exit 0 and no message.
3. In analysis code, compare with codes written without the dot.

Elsewhere, list both spellings in a filter where `validate` warns
`filter_spelling_unstated`.

## After 0.123.0: category columns are text

The catalog typed some columns `integer` or `decimal` although their codes are not numbers, so
`reg-mock` refused them (`code_invalid`). If a source binds one of the columns below, run
`reg-mock fetch`, `reg-mock compile` and `reg-mock generate` again and apply what its group says.
Some of these changes cover only some years; the catalog's segments say which.

Now `text`. Remove a numeric `"type"` from the binding, and change pipeline code that reads the
column as a number:

- `scb/aku/alssyk2`, `scb/aku/bissyk2-aku-aldre` (1996)
- `scb/fordonsreg/karosserikod` (1997–1998)
- `scb/frida/objektsform`, `scb/frida/sru-blankett-schema`
- `scb/kust-strander-oar/storasjostrand` (2019)
- `scb/livsmedelsforsaljning/registerstatus` (2012–2014)
- `scb/ombyggnad-och-rivning/hustyp` (the demolition table)
- `scb/personalutbildningsstatistik/h-region`
- `scb/tjansteforetagens-forbrukning/registerstatus`,
  `scb/tjansteforetagens-forbrukning/uppgiftstatus` (2010–2011)
- `scb/ulf/sy4364`, `scb/ulf/yrkeskod-enligt-fob80-foretagare`,
  `scb/ulf/yrkeskod-fob80-nyk-arbetslosa-pof`, `scb/ulf/yrkeskod-for-ovriga`
- `sos/thr/transtyp` (2013 on)

Shorter code list, and `integer` where it was `decimal`. Remove the dropped codes from a `filter`
on the binding and from `codes`, `map` and `weights` in `mock_rules.json`:

| Column                                            | Dropped codes                        |
| ------------------------------------------------- | ------------------------------------ |
| `scb/frida/finns-i-rtb-31-12-undersokningsaret`   | `J`, `N`                             |
| `scb/hut/ubkoen`, `scb/linda/kon`                  | `K`, `M`                             |
| `scb/larare-utanfor-yrket/kon` (2022)             | `K`, `M`                             |
| `scb/utbildningsanalyser/kon` (2014, 2016)        | `K`, `M`                             |
| `scb/stuv/fodelseland-varldsdel` (2021)           | the country names (`AFGHANISTAN`, …) |
| `scb/bylbbs/hustyp-5092` (2009)                   | `F`, `S`; `11`–`40` replace them     |

No code list any more (`coded` is `no`): the value set only says what some values stand for. Remove
a `filter` on the binding and `weights` in `mock_rules.json`; the mock draws the column from its
type:

- `scb/kommunalekonomisk-utjamning/` `ba`, `bf`, `ee`, `ek`, `es`, `ft`, `ha`, `ht`, `hu`, `hv`,
  `im`, `in`, `na`, `nb`, `rl`, `sa`, `te`, `vf`, `vo`
- `scb/ksju/fallk`, `scb/ksju/fallm`, `scb/ksju/falltot`
- `scb/fou/utgifter-fou-kommande-ar`
- `scb/frida/alder-31-12` (2000–2006), `scb/gyst/alder` (2011–2012)

Nothing to edit where a code became a missing-value code, which the mock now draws as an empty
cell: `scb/arbetsorsakade-besvar/kontaktl`, `scb/gyst/insamlingsmetod`,
`scb/intradet-pa-arbetsmarknaden/utlandsk-bakgrund`.

## After 0.124.0: project 11.0.0

`project_data.json` is read at `11.0.0` only.

1. Check that the serving catalog answers `meta.project_schema_version` `11.0.0`. If it
   does not, stop and tell the user, and change nothing: a steward's server on an older
   toolkit reads `10.1.0` only. For a project older than `10.1.0`, also make the file
   edits of "After 0.120.0: project 10.1.0", without its server check, and leave its
   `reg-mock` runs to step 5 here.
2. Set `schema_version` to `11.0.0`. Delete every `follow_successor` and `display_name`,
   on catalog columns and on columns entered by hand. The site wrote
   `follow_successor: false` on every column it added, so nearly every project made there
   has it. The project's hash changes.
3. Where `follow_successor` was `true`, the order no longer runs on into the variable's
   successor. `validate` warns `variable_replaced` and names it: order the successor as
   its own column, in a source on the successor's table. **Report the added column to the
   researcher**: it changes the order.
4. A `{from, to}` period that runs backward and a `window` year outside 1900–2099 are now
   refused: put `from` first, and correct a mistyped year.
5. Run `reg-mock fetch` again, then `reg-mock compile` and `reg-mock generate`, as in the
   [mock-data](skills/mock-data/SKILL.md) skill. Commit the answers and `mock_spec.json`.
   A school-year table's mock files (the order lists it in `school_year_tables`) now run
   from 1 July: `_2019` is 2019/20, so their names and content change.
   In `delivery`, the year of such a file is the school year's first: key the 2019/20 file
   `2019` in `files` (a year with no key falls back to `file`, or the standard name, without a
   warning) and check what `{year}` in `file` now names. A period in calendar years can now
   reach one school year more. Generate `describe_data.R` again.

## After 0.124.0: mock codes under a prefix

A mock column under a `filter` prefix, with no codes of its own, now draws the linked
classification's codes under the prefix (`F320`, `F321`) instead of the prefix itself
(`F32`). Run `reg-mock fetch`, `compile` and `generate` again. `weights` in
`mock_rules.json` that name a prefix are refused (`weights_code_unknown`), and a refused
`compile` writes no spec: take the column's `weights` out, run `compile`, read the codes
now drawn in `mock_spec.json`, and put `weights` back naming those (or state `codes`
beside the old weights). Analysis code that matched the
prefix exactly (`code == "F32"`) now matches nothing on the mock, as on real data: match
the start of the code.

## After 0.124.0: quantiles stop at 0

A numeric column whose `quantiles` are all 0 or more no longer draws negative values. Run
`reg-mock compile` and `generate` again. For a variable that does go below 0, add `"min"`
to its column rule, no greater than `p10`.

## After 0.124.0: corrected code lists

The catalog listed some codes no column holds: totals, ranges, junk and duplicate items, and a
second coding the column's type cannot store. If a source binds a column below, run
`reg-mock fetch`, `reg-mock compile` and `reg-mock generate` again, and remove the dropped codes
from a `filter` on the binding and from `codes`, `map` and `weights` in `mock_rules.json`. Some
of these changes cover only some years; the catalog's segments say which.

| Column                                                                 | Dropped codes                 |
| ---------------------------------------------------------------------- | ----------------------------- |
| `scb/aes/antal-datoraktiviteter`, `scb/aes/antal-internetaktiviteter`  | `1-6`                         |
| `scb/aes/feduseb`, `nfeuseb` and `kunskapsanvandning-*`                | `4 Ingen alls`                |
| `scb/arbetsmiljoundersokningen/annatyrk`                               | `9 Bortfall`; `9` replaces it |
| `scb/arbetsorsakade-besvar/` `anmano*` and `ej-anmalt-*`               | `0 Nej ej skäl`               |
| `scb/ep-val-deltagande/rostratt`                                       | `1+2+3`                       |
| `scb/fasit/lokala-arbetsmarknader-bla03reg`                            | `LA0301`–`LA0406`             |
| `scb/fastighetspriser/typ-av-smahusbebyggelse` (1999–2005)             | `F`, `K`, `O`, `R`            |
| `scb/fastighetspriser/typ-av-smahusbebyggelse-typbebyggnsma` (2008–2012) | `F`, `K`, `O`, `R`          |
| `scb/hut/pkoen` and `pkoen3`–`pkoen8`                                  | `K`, `M`                      |
| `scb/isen/statuskod-scb-granskning`                                    | `11-13`                       |
| `scb/lbr/kod-for-undergroda` (2025)                                    | `172,`                        |
| `scb/livsmedelsforsaljning/emv` (2014)                                 | `15830:A _`                   |

A column whose remaining codes are all whole numbers is now `integer`, where it was `decimal`
or, for `rostratt` (2019, 2024), `text`. Apply "After 0.121.0: integer codes are integers, not
decimals" to it, and change pipeline code that reads `rostratt` as text.

## After 0.124.0: `char` values arrive without padding

For a project with data delivered by a steward's MONA extract. The runner no longer pads
a `char` or `nchar` value with blanks to the column's length: `0180` arrives as `0180`,
not `0180 `, as the mock already had it, and a value of blanks only is `""`. This holds
for files extracted by the newer runner, so ask the data manager if unsure.

1. Change pipeline code written for padded values (`code == "0180 "`, a fixed width):
   match the code itself.
2. In `mock_rules.json`, remove trailing blanks from the codes of `char` and `nchar`
   columns, such as codes calibrated from a describe package of a padded delivery, then run
   `reg-mock compile` and `generate`.
3. Before stacking or merging files from an earlier delivery with newer ones, strip the
   trailing blanks of the earlier ones' `char` and `nchar` columns only (the order file
   names each column's `storage.type`): `sub(" +$", "", x)`. Keep leading blanks, and leave
   other columns as they are: `trimws()` can make two different keys one.
4. If the cell key is drawn from a `char` id that is not a löpnummer and had padding, its
   keys change with the next delivery. Tell the human before results from it are exported
   over cells that were exported before.

## After 0.124.0: whole numbers beyond 32 bits

`read_source()` in a project's `src/inputs.R` stacked a year arrow reads as `integer`
with one it reads as `integer64` into meaningless tiny decimals, without a warning, when
only one year's values were beyond 32 bits (a large income or id in a `bigint` column).
The mock run does not show it. In `read_source()`, after `d <- setNames(...)`, add the
loop over `integer64` columns from
[the template's `inputs.R`](skills/project-setup/template/src/inputs.R), which makes each
a double and stops at 2^53. Do the same where other code of the project reads delivered
Parquet with arrow and stacks the years. Then run the pipeline again: results from real
data read the old way can be wrong.

## After 0.124.0: partial filter columns

A code filter is now refused (`filter_column_missing`) where a file's column holds the
filtered variable over only some of the years it delivers: it dropped every row of the
other years, in all columns. Run `order` again. Where it blocks, either narrow the
source's `period` to the years the message leaves, or remove the `filter` and select the
rows in the analysis. A file extracted before this has no rows for those years.

## After 0.124.0: describe values

A `describe_data.R` from 0.124.0 or older can get delivered data wrong in three ways. Run
`reg-mock describe` again, and run the new script where a package is still to be used:

- Person ids written both with and without leading zeros or a trailing `.0` (`00000001`,
  `1.0` and `1`) counted one person twice, so a group under the floor could be published.
  If a delivery may spell its ids in two ways, do not use or pass on the figures of the
  earlier package, and tell the user. The new script withholds such a source
  (`unit_key_spellings`).
- Text that reads as no number, a decimal comma the script had not detected among it,
  counted as `missing` in `describe_present`, so `null_rate` in `mock_rules.json` can be
  too high and quantiles too low. It is now counted as `unread`.
- `delivery.layout`'s `separator`, `decimal` and `encoding` did not reach the script. It
  now holds a text file to each: a separator or encoding that does not fit the delivered
  file leaves it `undetermined`, and under a decimal comma a number with a dot is `unread`.
  Check them against the files; take out what nobody has confirmed.

## After 0.124.0: mock keys and ids

`reg-mock compile` and `generate` handle keys and ids differently. Compile again, commit
`mock_spec.json`, and generate the mock data again. What changes:

- No part of a row key is missing unless its rule states `null_rate`: the spec gains
  `"null_rate": 0.0` on such columns.
- A `null_rate` stated on an identifier, key or pool column now applies. It was ignored:
  check that each one in `mock_rules.json` is meant.
- Random ids do not repeat within a file while the column holds enough, and a column too
  narrow for nine digits gets shorter ids: before, the run stopped or wrote ids wider
  than the column. The ids of a column that drew a repeated or too wide one change.
- A `unit_key` that the catalog renames between years now marks the id in every year, so
  the years join. Where this applies, also make `describe_data.R` again before its next
  run: those years got no figures.

`compile` now warns `row_key_repeats` where the mock can still repeat a row key. Let
`src/` assert that key on real data only, and remove any dedup added to get a mock run
through: on real data it would hide real duplicates.

## After 0.124.0: check bindings against their columns

More variables held two different things, or one thing under two ids. For every source using a
register in the tables below, compare its bindings with the catalog's columns and years. A
successful validation does not show that the project still requests the intended data.

These `binding.variable` suffixes were removed. Replace one with the new suffix for the column
and years the source orders.

| Register | Removed suffix | Column | New suffix | Years |
| --- | --- | --- | --- | --- |
| `scb/aku` | `anknytningsgrad-aku` | `Grad` | `anknytningsgrad` | 2013–2015 |
| `scb/aku` | `grad` | `GRAD` | `anknytningsgrad` | 2005–2012 |
| `scb/arbetsmiljoundersokningen` | `annatarb05-3851` | `AnnatArb05` | `annatarb05` | 2005 |
| `scb/arbetsmiljoundersokningen` | `besvar-byte-av-yrke` | `BESVABYT` | `besvar-orsak-yrkesbyte` | 1997 |
| `scb/arbetsmiljoundersokningen` | `besvar-i-tidigare-yrke` | `BESVARAV` | `arbetsbesvar-tidigare-yrke` | 1997 |
| `scb/arbetsmiljoundersokningen` | `fortfarande-besvar-tidigare-yrke` | `FORTFARA` | `fortfarande-dessa-besvar` | 1997 |
| `scb/arbetsmiljoundersokningen` | `kvallsarbete-halvdag-hs` | `kvallant` | `kvallsarbete-minst-halvdag` | 2021 |
| `scb/arbetsmiljoundersokningen` | `lan-enligt-folkbokforingen` | `Lan` | `lan` | 2024 |
| `scb/arbetsmiljoundersokningen` | `nattarbete-halvdag-hs` | `nattant` | `nattarbete-minst-halften` | 2021 |
| `scb/arbetsmiljoundersokningen` | `vridenmy` | `VRIDENMY` | `vriden-arbetsstallning` | 1997, 1999, 2001 |
| `scb/arlig-energistatistik` | `kontrollnr` | `knr` | `foretagets-id-nummer` | 2023–2025 |
| `scb/arlig-energistatistik` | `sammanlagd-generatoreffekt-max-netto-knr` | `KNr` | `foretagets-id-nummer` | 2022 |
| `scb/branslestatistik` | `bransleslag-maxi` | `Maxi` | `bransleslag-maxi-kvbr` | 2006 |
| `scb/branslestatistik` | `bransleslag-mini` | `Mini` | `bransleslag-mini-kvbr` | 2006 |
| `scb/branslestatistik` | `ovriga-branslen` | `BBen` | `ovriga-branslen-i-klartext` | 2006 |
| `scb/branslestatistik` | `text1-2581` | `Text1` | `text1` | 2026 |
| `scb/esk` | `namn` | `namn` | `firmanamn-scbidnamn` | 2026 |
| `scb/fasit` | `bbrnvx` | `BBRNVX` | `vaxelvist-boende-barn` | 2024 |
| `scb/fasit` | `ietabe` | `IETABE` | `etableringstillagg` | 2024 |
| `scb/frida` | `aavkastf` | `AAVKASTF` | `underlag-avkastningsskatt-15-pens` | 2024 |
| `scb/frida` | `aavkastf2` | `AAVKASTF2` | `underlag-avkastningsskatt-30-forsak` | 2024 |
| `scb/frida` | `avdr-for-skatt-pa-kraft-som-forbr-eller-salts-for-v701-13` | `V701_13` | `elkraftavdrag-kemisk-reduktion-volymer` | 2014–2023 |
| `scb/frida` | `avdr-for-skatt-pa-kraft-som-forbr-framstallning-av-v701-17` | `V701_17` | `elkraftavdrag-framstallning-volymer` | 2014–2023 |
| `scb/frida` | `avdr-for-skatt-pa-kraft-som-forbr-overforing-av-v701-19` | `V701_19` | `elkraftavdrag-overforing-elnatet-volymer` | 2014–2023 |
| `scb/frida` | `avdr-for-skatt-pa-kraft-som-forbr-v701-15` | `V701_15` | `elkraftavdrag-energieffektivisering-vol` | 2014–2017 |
| `scb/frida` | `avdr-for-skatt-pa-ratallolja-export-v736-11` | `V736_11` | `avdrag-ratallolja-export-volym` | 2014–2022 |
| `scb/frida` | `avsattning-periodiseringsfond-2-ar` | `NSKPERU` | `avsattning-till-periodiseringsfond` | 2016 |
| `scb/frida` | `fastighetsskatt-hyreshus-04-ht` | `AFSKHT` | `underlag-fastighetsskatt-tomt-hyreshus` | 2024 |
| `scb/frida` | `handelbolagets-rakenskapsar-fr-o-m` | `V7015` | `rakenskapsarets-borjan` | 2024 |
| `scb/frida` | `handelbolagets-rakenskapsar-t-o-m` | `V7016` | `rakenskapsarets-slut-v7016` | 2024 |
| `scb/frida` | `ovriga-forandringar-2` | `VG51` | `ovriga-forandringar` | 2017–2020, 2022–2024 |
| `scb/frida` | `v4505` | `V4505` | `utdelning-beskattats-tjanst-forenkl` | 2024 |
| `scb/frida` | `v7500` | `V7500` | `varor-och-legoarbeten` | 2024 |
| `scb/frida` | `v7706` | `V7706` | `skogsavdrag-substansminskningsavdrag` | 2024 |
| `scb/frida` | `v7761` | `V7761` | `skogsavdrag-substansminskningsavdrag` | 2024 |
| `scb/gymnasieskola-betyg` | `inriktninggr` | `InriktningGr` | `inriktning-fristaende-grundskola-inriktning` | 2024–2025 |
| `scb/hek` | `allmanna-avdrag-samt-forlustavdrag-aallmfl` | `AALLMFL` | `aallmfl` | 1995 |
| `scb/hek` | `antal-objekt-i-ram` | `BSTORAN` | `stora-n-per-stratum` | 1995, 2001–2002 |
| `scb/hek` | `bostadsratt-typ-av-overlatelse` | `BBSTYP` | `typ-overlatelse-arv-gava` | 1995 |
| `scb/hek` | `bvikt-2` | `BVIKT` | `hushallsvikt-okalibrerad` | 1995 |
| `scb/hek` | `marginalskatt-total` | `SMSKTOT` | `marginalskatt-procent-total` | 1975 |
| `scb/hek` | `marginalskatt` | `SMSKS` | `marginalskatt-i-procent` | 1975 |
| `scb/intradet-pa-arbetsmarknaden` | `sysselsattningsstatus-november-2` | `SyssStat_Far` | `sysselsattningsstatus-november-far` | 2006 |
| `scb/intradet-pa-arbetsmarknaden` | `sysselsattningsstatus-november-3` | `SyssStat_Mor` | `sysselsattningsstatus-november-mor` | 2006 |
| `scb/iot` | `ags-sarskild-loneskatt-individ` | `PAGSFT` | `pagsft` | 2025 |
| `scb/iot` | `clonf` | `CLONF` | `summa-lon-och-formaner-enligt-kontrolluppgifter-ckulonf-2` | 2025 |
| `scb/iot` | `nedsattning-avkastningsskatt-pga-avtal` | `BAAVK` | `nedsattning-avkastningsskatt-avtal` | 2010–2015 |
| `scb/iot` | `papens` | `PAPENS` | `summa-pension-enligt-kontrolluppgift-kupenst-2` | 2025 |
| `scb/iot` | `pssp` | `PSSP` | `summa-allman-pension-tjanstepension-tjanst-kuapens-2` | 2025 |
| `scb/iot` | `tlonf` | `TLONF` | `summa-vissa-skattepliktiga-formaner-kulonf-2` | 2025 |
| `scb/iot` | `underlag-efterlevandepensionsavgift` | `AEPAVGX` | `underlag-efterlevande-pension-forar` | 2009 |
| `scb/it-anvandning` | `ai-hinder-brist-expertis` | `E_AI_BLE` | `ai-ej-brist-expertis` | 2021 |
| `scb/it-anvandning` | `ai-hinder-dataskydd` | `E_AI_BCDP` | `ai-ej-dataskydd` | 2021 |
| `scb/it-anvandning` | `ai-hinder-datatillgang` | `E_AI_BDDT` | `ai-ej-datatillgang` | 2021 |
| `scb/it-anvandning` | `ai-hinder-ej-anvandbar` | `E_AI_BNU` | `ai-ej-anvandbar` | 2021 |
| `scb/it-anvandning` | `ai-hinder-etik` | `E_AI_BEC` | `ai-ej-etik` | 2021 |
| `scb/it-anvandning` | `ai-hinder-hog-kostnad` | `E_AI_BCST` | `ai-ej-hog-kostnad` | 2021 |
| `scb/it-anvandning` | `ai-hinder-inkompabilitet` | `E_AI_BINC` | `ai-ej-inkompabilitet` | 2021 |
| `scb/it-anvandning` | `ai-hinder-rattslig-klarhet` | `E_AI_BLEG` | `ai-ej-rattslig-klarhet` | 2021 |
| `scb/it-anvandning` | `edi-bestallningar-fran-ovriga-eu` | `AXSEU` | `tog-emot-edi-bestallningar-eu` | 2026 |
| `scb/it-anvandning` | `edi-bestallningar-fran-resten-varlden` | `AXSWW` | `tog-emot-edi-bestallningar-varlden` | 2026 |
| `scb/it-anvandning` | `edi-bestallningar-fran-sverige` | `AXSHM` | `tog-emot-edi-bestallningar-sverige` | 2026 |
| `scb/it-anvandning` | `foretaget-anvander-erp-system` | `ITERP1` | `anvander-erp-affarssystem` | 2026 |
| `scb/it-anvandning` | `spelat-eller-laddat-ner-spel` | `B3m` | `spela-ladda-ner-spel` | 2026 |
| `scb/ivp` | `antanst` | `AntAnst` | `antal-anstallda` | 2025 |
| `scb/ivp` | `metlev` | `MetLev` | `imputeringsmetod-lev` | 2002–2015 |
| `scb/ivp` | `metlev2` | `MetLev2` | `imputeringsmetod-lev-enhet2` | 2002–2015 |
| `scb/ivp` | `mettot` | `MetTot` | `imputeringsmetod-tot` | 2002–2015 |
| `scb/ivp` | `mettot2` | `MetTot2` | `imputeringsmetod-tot-enhet2` | 2002–2015 |
| `scb/kkv` | `fodelseland-varldsdel-flergen` | `FodelseLand_Varldsdel_Flergen` | `fodelseland-varldsdel` | 2025 |
| `scb/kommunalekonomisk-utjamning` | `utjamning-kommuner-utfall-kr-inv` | `Utfall` | `utjamning-utfall-kr-per-inv` | 2023 |
| `scb/lararreg` | `nivakodtjl` | `NivaKodTjl` | `tjanstgoringsniva-tjanstlediga` | 2025–2026 |
| `scb/lararreg` | `tjanstledig-prtjledig` | `PrTjLedig` | `tjanstledig-hosttermin` | 2025–2026 |
| `scb/linda` | `fastighetsskattereduktion-hushall` | `SREDBOH` | `underlag-skattereduktion-fastighetsskatt` | 2001–2004 |
| `scb/linda` | `underlag-efterlevandepensionsavgift` | `AEPAVGX` | `underlag-efterlevande-pension-forar` | 2009 |
| `scb/lokal-demokrati` | `politisk-majoritet-annat-parti-fritext` | `Fr1a_9_text` | `politisk-majoritet-annat-parti` | 2024 |
| `scb/mabra` | `scbid` | `ScbId` | `scb-nummer` | 2026 |
| `scb/moms` | `redovisningsmanad-momsregistret` | `RedMan` | `redovisningsmanad` | 1999–2003 |
| `scb/rams` | `antal-sysselsatta-foretaget` | `AntalSyss` | `antal-sysselsatta-foretag-syssreg` | 1985 |
| `scb/rams` | `etableringsgrans` | `RAKS_EtablGrans` | `etableringsgrans-arbmark` | 2019–2021 |
| `scb/slk` | `sjuklon-andra-period` | `sjuk2` | `sjuklon-2` | 2016–2017 |
| `scb/slk` | `sjuklon-forsta-period` | `sjuk1` | `sjuklon-1` | 2016–2017 |
| `scb/slp` | `manadsforman` | `MFormaner` | `manadslon-formaner` | 2014 |
| `scb/slr` | `overenskommen-sysselsattningsgrad` | `anform` | `anstallningsform-hel-del-ovrig` | 2025 |
| `scb/slr` | `sjuklon-andra-period` | `sjab` | `sjuklon-2` | 2016–2017 |
| `scb/slr` | `sjuklon-forsta-period` | `sjukl` | `sjuklon-1` | 2016–2017 |
| `scb/stativ` | `belagenhet-gy-avgangen` | `DeSOgyAvg` | `belagenhet-gy-avg` | 2022–2024 |
| `scb/stativ` | `belagenhet-gy-elev` | `DeSOGy` | `belagenhet-gy` | 2022–2024 |
| `scb/stativ` | `desobostad` | `DeSOBostad` | `belagenhet-for-bostad` | 2022–2024 |
| `scb/stativ` | `desogrund` | `DeSOGrund` | `belagenhet-grundskola` | 2022–2024 |
| `scb/stativ` | `grund-for-bosattning-klassgrupp` | `GFB_KlassGrupp` | `grund-for-bosattning-grupperad` | 2022–2024 |
| `scb/ulf` | `am0040a` | `AM0040A` | `am0040` | 2008–2013, 2016–2017, 2020 |
| `scb/ulf` | `am0254` | `AM0254`, `PLAM0254A` | `stillasittande-arbete` | 2002–2007, 2022, 2025 |
| `scb/ulf` | `am0360a` | `AM0360A` | `otillracklig-ventilation-direkt-intervjuade` | 2010–2011 |
| `scb/ulf` | `annan-nedskarning-inskrankning-make-maka-sambo-2010-2011` | `SM0806A` | `annan-nedskarning-inskrankning-make-maka` | 2010–2011 |
| `scb/ulf` | `antal-invanare-i-kommun-1-jan` | `BA0099` | `antal-invanare-1-jan` | 2002–2005 |
| `scb/ulf` | `antal-invanare-kommun-31-dec` | `BA0098` | `antal-invanare-31-dec` | 2002–2005 |
| `scb/ulf` | `arbetstider-passar-eller-onskas-andra-tider` | `AT0703A` | `forlaggning-av-arbetstid` | 2010–2011 |
| `scb/ulf` | `at0716a` | `AT0716A` | `orsak-vill-ha-andra-tider` | 2010–2011 |
| `scb/ulf` | `civilstand-enligt-rtb` | `BA0021` | `civilstand-ba0021` | 1990–1991, 1993–1995 |
| `scb/ulf` | `faders-nationalitet-2003` | `BA0077` | `faders-nationalitet-2002` | 2003–2007 |
| `scb/ulf` | `fu2112` | `FU2112` | `vardnad-barn-1` | 1993 |
| `scb/ulf` | `inflytande-arbetstempo` | `AM0030A` | `arbetstempo` | 2008–2013, 2016–2017, 2020 |
| `scb/ulf` | `inflytande-over-forlaggning-av-plats-for-arbete` | `AM0072A` | `forlaggning-av-plats-for-arbete` | 2008–2013 |
| `scb/ulf` | `inflytande-over-forlaggning-av-semester` | `AM0070A` | `forlaggning-av-semester` | 2008–2013 |
| `scb/ulf` | `inflytande-planering-av-arbetet` | `AM0020A` | `planering-av-arbete` | 2008–2013, 2016–2017, 2020 |
| `scb/ulf` | `moders-nationalitet-2003` | `BA0078` | `moders-nationalitet-2002` | 2003–2007 |
| `scb/ulf` | `mycket-ensamarbete-pa-arbetsplats` | `AM0390A` | `mycket-ensamarbete` | 2010–2011 |
| `scb/ulf` | `omorganisation-make-maka-sambo-2010-2011` | `SM0807A` | `omorganisation-make-maka` | 2010–2011 |
| `scb/ulf` | `pagaende-studier-3` | `UT2340` | `typ-av-pagaende-studier` | 1980–1985, 1990–1991, 1993–2001 |
| `scb/ulf` | `poststratum` | `poststratum` | `stratum-tidsjamforelse` | 1990–1991, 1993–1995 |
| `scb/ulf` | `sjuknarvaro-senaste-aret` | `AM1023A` | `sjuknarvaro` | 2010–2011 |
| `scb/ulf` | `tk0195` | `TK0195` | `tillgang-till-postombud-1-tk0195` | 1990–1991 |
| `scb/ulf` | `uppsagning-personal-make-maka-sambo-2010-2011` | `SM0802A` | `sm0802` | 2010–2011 |
| `scb/ulf` | `utflyttning-annan-ort-make-maka-sambo-2010-2011` | `SM0803A` | `sm0803` | 2010–2011 |
| `scb/utrikeshandel` | `produktgrupp-spin-2007` | `SPIN2007` | `spin` | 2001–2003, 2005–2008, 2017–2018 |

These suffixes remain but lost the columns or years below. A binding that orders them now belongs
under the new suffix.

| Register | Retained suffix | Column (table) | New suffix | Years |
| --- | --- | --- | --- | --- |
| `scb/aku` | `alnyk83` | `AlYrkStall` (`aku-1987-mars-2005`) | `yrkesstallning-senaste-arbetet` | 1996–2005 |
| `scb/arbetsmiljoundersokningen` | `vriden-arbetsstallning` | `VRIDEROF` (`arbetsmiljoundersokningen`) | `vriderof` | 1997 |
| `scb/hek` | `sarskilt-bostadstillagg-pensionarer` | `IBTPSZ` (`kosthushall`) | `sarskilt-bostadstillagg-pensionarer-hushall` | 1995 |
| `scb/iot` | `familjetyp-bfamtyp` | `Famtyp` (`individer-och-dodsbon`) | `familjetyp-famtyp` | 2025 |
| `scb/rtb` | `lan` | `Lan` (`inrikes-flyttningar-kvartal`) | `lan-efter-inrikes-flytt` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`civilstandsandringar-skilda`) | `lan-vid-civilstandsandring` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`doda-kvartal`) | `lan-vid-dodsfall` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`fodda-kvartal`) | `lan-vid-fodelse` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`invandringar-kvartal`) | `lan-vid-invandring` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`medborgarskapsandringar-kvartal`) | `lan-vid-medborgarskapsandring` | 2026 |
| `scb/rtb` | `lan` | `Lan` (`utvandringar-kvartal`) | `lan-vid-utvandring` | 2026 |
| `scb/slh` | `ssyk3` | `ssyk12_3` (`lonestrukturstatistik-hela-ekonomin`) | `ssyk12-3` | 2014–2015 |
| `scb/slh` | `ssyk4-huvud` | `ssyk12_4` (`lonestrukturstatistik-hela-ekonomin`) | `ssyk12-4` | 2014–2015 |
| `scb/taxeringsutfallet` | `ulagforaldraforsavg-220` | `UlagForaldraForsAvg` (`taxeringsutfallet`) | `ulagforaldraforsavg-tot` | 2014–2020 |
| `scb/yrkesreg` | `ssyk3-nast` | `KU2Ssyk3_2012` (`grundregister-yrkesreg`) | `ku2ssyk3-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk3-ovrigt` | `OvrSsyk3_2012` (`grundregister-yrkesreg`) | `ovrssyk3-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk3-storsta` | `KU1Ssyk3_2012` (`grundregister-yrkesreg`, `yrkesverksamma`) | `yrke-ssyk3-storsta` | 2014–2015 |
| `scb/yrkesreg` | `ssyk3` | `Ssyk3_2012` (`forvarvsarbetande`, `grundregister-yrkesreg`) | `ssyk3-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk4-nast` | `KU2Ssyk4_2012` (`grundregister-yrkesreg`) | `ku2ssyk4-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk4-nov2` | `Nov2Ssyk4_2012` (`forvarvsarbetande`, `grundregister-yrkesreg`) | `nov2ssyk4-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk4-ovrigt` | `OvrSsyk4_2012` (`grundregister-yrkesreg`) | `ovrssyk4-2012` | 2014–2015 |
| `scb/yrkesreg` | `ssyk4-storsta` | `KU1Ssyk4_2012` (`grundregister-yrkesreg`, `yrkesverksamma`) | `yrke-ssyk4-storsta` | 2014–2015 |
| `scb/yrkesreg` | `ssyk4` | `Ssyk4_2012` (`forvarvsarbetande`, `grundregister-yrkesreg`) | `ssyk4-2012` | 2014–2015 |

A merged variable can list other codes and years than the one removed: check filters, recodes and
mock rules on the column.

## After 0.125.0: the run records the versions behind each result

**MONA (`run.R`).** `targets` keeps a step's result when R or a package changes, and
`run_manifest.json` named only the installed versions. The new `run.R` records them per
result (`built_with`) and names at the end of `run.Rout` the results made with other ones;
it does not stop on them.

1. Note `DATA_DIR`, `PACKAGES`, any `MEMORY_GIB` or `TEMP_DIR`, and a `SCHEMA` or
   `POLICY` line of the project's own with its `PINS` entry, copy the `project-setup`
   skill's `template/run.R` over `run.R` and put them back. If its other `PINS` differ
   from the old file's, do "Re-pin the gate files" too.
2. `Rscript run.R` (a mock run).
3. Tell the researcher to upload `run.R`. Results already in `.regkit\targets\` on MONA
   have no record, so their versions are `"unknown"` until a step is built again; to
   record all of them, delete `.regkit\targets\` (never `.regkit\keys\`) before the run.

## After 0.125.0: export gate 0.16.0

Gate 0.16.0 reads `aggregates` schema 6 and policy `aggregates-min10` version 8. It suppresses
a mean, a standard deviation or a control mean on 1 or 2 units with a non-zero value
(`contributors_too_small`), and a count whose cell key is 0. Change the pipeline when the
project takes that gate ("Re-pin the gate files"), with the helpers the plugin ships with
it; a runner server gets the gate with `reg-run update`, and a run awaiting review under
the old gate is submitted again.

1. In `statistics.parquet`, `statistic` is `mean` or `sd`, and `variable` names what it is
   of: `statistic = "mean_income"` becomes `statistic = "mean"`, `variable = "income"`. Any
   other figure staged as a statistic is refused (`design_invalid`): a share or a count
   belongs in `counts.parquet`, a model's figure in the model files.
2. Every `value`, and the `estimate` of an intercept-only row (a control mean or a weighted
   share, `params_true` 1), needs `nonzero_true`: the persons whose weighted sum of the raw
   variable is not zero (a weight of 0 counts for none), and where the row counts a second
   unit, the fewer of the two. Without it the run is refused (`unsupported_statistic`).
   Merge `dominance_shares(rows, by, value)` on the rows, which now returns it beside the
   shares; pass `shares = FALSE` only for a variable that can be negative. On a control
   mean, merge all its columns. Other coefficient rows are staged as before.
3. A project with its own policy and the shipped schema adds `"min_contributors": 3`, and
   names schema version 6 (`policy_schema_mismatch` otherwise). A project with its own
   schema that names `dominance` also names `nonzero`, a check-only count, on those columns
   (`schema_invalid` otherwise), and its policy then needs `min_contributors` too.
4. `reg-mock calibrate` reads a describe package of schema 6 only, and a `describe_data.R`
   generated from now on stops at the start on an older pinned schema: re-pin the gate
   first, then generate it again with `reg-mock describe`.
5. `reg-run local pipeline`, then read what the mock run suppressed.

## After 0.125.0: last year on every file

An order that asked for a steward's whole delivery of a table with a period column got a
file with no row filter, so rows of a later year in the table came with it. Its
`row_filter` now ends at the delivery's last stated day and keeps earlier rows and rows
without a readable period (`keep_undated`). A narrower order, a table without a period
column and a delivery with no stated end are as before.

**MONA.** Upload the new `extract.R` before running such an order: an older one refuses it
(`row_filter has unknown field(s): keep_undated`). An order file made earlier has no filter
and still delivers the later years: make it again and replace it in `orders/`.

1. Remove `delivery.period` from a catalog source whose order file has a `row_filter`:
   `validate`, `order`, `materialize_order` and `reg-mock` refuse it
   (`delivery_in_manifest`). It stays on a source whose order file has none.
2. In `mock_rules.json`, remove `attribute`, `key`, `key_attribute`, `weights`,
   `quantiles` or `zero_rate` from the period column (and spell end column, if any) of
   such a file: the mock draws the row's dates there, as it already did for a narrower
   order. `null_rate` on the period column has no effect there either: the mock draws no
   missing date, while the extract keeps rows without one, so the pipeline must handle a
   missing date itself.
3. Save the order file again (`reg-mock fetch`), then `compile` and `generate`.

## After 0.125.0: FoU company form columns

The business-sector R&D survey (`scb/fou`, `foretagssektorn`) held eleven columns twice: zero-padded
under a labelled variable for 2001 and 2003 (`V0200`), and unpadded under a variable named after the
column (`V200`). For 2005–2015 the unpadded column is now the labelled variable. A binding to the old
id keeps only the other years (2017, and 1999 for `v531`, `v551`, `v552` and `v561`): split it by year.

| Column | Old `binding.variable` suffix | New suffix for 2005–2015 |
| --- | --- | --- |
| `V200` | `v200` | `arbetskraftskostnader` |
| `V203` | `v203` | `konsultarvoden` |
| `V531` | `v531` | `finansieringskalla-sjalvfinansiering-aven-krediter-for-fou` |
| `V536` | `v536` | `finansieringskalla-militara-myndigheter` |
| `V537` | `v537` | `finansieringskalla-svenska-foretag-foretag-inom-egen-koncern` |
| `V551` | `v551` | `finansieringskalla-europeiska-unionen-ramprogram-for-fou` |
| `V552` | `v552` | `finansieringskalla-europeiska-unionen-ovriga-medel-fran-eu` |
| `V554` | `v554` | `finansieringskalla-utlandska-statliga-enheter` |
| `V555` | `v555` | `finansieringskalla-utlandska-enheter-foretag-inom-egen` |
| `V561` | `v561` | `summa-fou-utgifter` |
| `V565` | `v565` | `finansieringskalla-ovriga-internationella-organisationer` |

## Smaller plugin install (optional)

A marketplace added without `--sparse` is a clone of the whole repository (about 760 MB in
Claude Code, 1.5 GB in Codex). It keeps working, and updating keeps it whole. To shrink
it, add the marketplace again. These are the user's to run, in a terminal.

Claude Code:

```sh
claude plugin marketplace remove regkit
claude plugin marketplace add adamaltmejd/regkit --sparse .claude-plugin plugins/regkit
claude plugin install regkit@regkit
```

The removal uninstalls the plugin, so the last line installs it again, and it takes the
marketplace's own settings with it: turn auto-update on again if you had it on. The plugin
has no options of its own to set. Where a project enables the plugin in its
`.claude/settings.json`, run these in that folder with `--scope project` on the last two
lines and commit the file; its other settings stay.

Codex, where the plugin stays installed and enabled:

```sh
codex plugin marketplace remove regkit
codex plugin marketplace add adamaltmejd/regkit --sparse .agents/plugins --sparse plugins/regkit
```
