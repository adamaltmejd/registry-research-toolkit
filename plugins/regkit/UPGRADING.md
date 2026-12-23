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

| The project has                                                         | Apply                                    |
| ----------------------------------------------------------------------- | ---------------------------------------- |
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

Validate and review the order, then run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Review the column rules in `mock_rules.json` where the
compiled columns change. Do not change the project's cell keys or epoch.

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

Validate and review the order, then run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Review the column rules in `mock_rules.json` where the
compiled columns change. Do not change the project's cell keys or epoch.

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

Then validate and review the order and run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Do not change the project's cell keys or epoch.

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
   running, and deletes the old folders it no longer names:
   [runner-human.md](skills/research/references/runner-human.md), "Moving to one store per
   cache name". Without the move the next run computes everything again.
2. A branch's run now replaces what the others reuse. Before trying a change to an
   expensive step that may be thrown away, submit with `--cache <name>`
   (`reg-run submit <project> <ref> <job> --cache <name>`), which starts empty.
3. A job can't leave a process running: what it leaves is stopped when the job ends. A
   process the runner cannot read (an `ssh-agent`, say) is not stopped; the server's log
   names it, and after a job that ended by itself the run goes on.
4. A store that only `--cache` runs have used is removed once none has used it for the
   server's `retention_days`. To keep a trial's results, name the store in `runner.toml`
   (`cache = "<name>"`) and run the job. A human sees every store's size and date, and
   deletes stores, on the project's stores page
   ([runner-human.md](skills/research/references/runner-human.md), "Stores").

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

Validate and review the order, then run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Review the column rules in `mock_rules.json` where the
compiled columns change. Do not change the project's cell keys or epoch.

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

Validate and review the order, then run `reg-mock fetch`, `reg-mock compile` and
`reg-mock generate` again. Review the column rules in `mock_rules.json` where the
compiled columns change. Do not change the project's cell keys or epoch.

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
