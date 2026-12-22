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

| The project has                                                               | Apply                        |
| ----------------------------------------------------------------------------- | ---------------------------- |
| `reg_meta_version` in `project_data.json` (schema `8.1.0` or older)           | 0.106.0, then 0.118.0        |
| `RRT_*` job variables in its code                                             | "What changed", "Plugin 0.20" |
| a `.regmeta/` folder                                                          | 0.107.0                      |
| `"schema_version"` below `10.0.0`, or `"version": 2` in `mock_rules.json`     | 0.118.0                      |
| pins in `run.R` or `[gate]` unlike [export-gate.md][gate]'s "Pinned version"  | 0.111.0 to 0.117.0           |
| `CELL_KEY_VERSION` below `0.8.0` in `src/cell_key.R`                          | After 0.119.0: cell key 0.8.0 |
| `REG_OUTPUT` as the staging folder in its code                                | 0.116.0                      |
| `runner.toml` (check on each machine)                                         | After 0.119.0                |
| `"weights"` in `mock_rules.json`                                              | After 0.119.0                |
| no `fetched_project.json` in `.regkit/mock/answers/`                         | After 0.119.0: saved answers |
| a `describe_data.R` made by `reg-mock` 0.119.0 or older                       | After 0.119.0: describe again |

Apply the entries that match, oldest first. A heading names the first release that needs
the change; "After X" means a change newer than release X. The gate's own notes are in
[export-gate.md][gate], under "What changed" and "Schema migrations", and go further back
than this file. Read every entry there that is newer than the project's pins.

A `schema_version` below `8.1.0` has no entry here: draft the project again with the
[project-data](skills/project-data/SKILL.md) skill.

[gate]: skills/research/references/export-gate.md

## 0.106.0: `reg_meta_version` is `regkit_version`

In `project_data.json`, rename the key and write the release as plain `X.Y.Z` (not
`reg_meta/vX.Y.Z`). Do not stop at schema `9.0.0`: continue with 0.118.0.

## 0.107.0: `.regmeta/` is `.regkit/`

Follow "What changed", "Plugin 0.23". On MONA its order matters: rename the folder
before the new `run.R` runs, or the run makes new cell keys.

## 0.108.0: the server's gate left the server config

Only for a server on reg-run 0.107 or older, and only its human: "What changed",
"Plugin 0.28". The project's files stay as they are.

## 0.111.0: `aggregates` version 5

The project's code changes too: follow "Schema migrations", "`aggregates` version 4 →
5", and "What changed", "Plugin 0.30.8". Then re-pin (below).

## 0.115.0: export gate 0.14.0

"What changed", "Plugin 0.32.6". Re-pin (below); no code changes.

## 0.116.0: staging is `$REG_EXPORT`

"What changed", "Plugin 0.32". Rename every staging use of `REG_OUTPUT` before any
`runner.toml` declares `output = true`: old staging code empties the folder it is given.

## 0.117.0: export gate 0.15.0, policy version 7

"What changed", "Plugin 0.32.11". Re-pin (below). A custom policy file must add
`r_squared_min_rank`.

## Re-pin the gate files

First read the "What changed" entries for the other files to replace (`cell_key.R`,
`src/disclosure.R` and so on). Keep the project's own functions out of files you replace.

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
2. Note `DATA_DIR` and `PACKAGES` in the project's `run.R`, copy the skill's
   `template/run.R` over it and put both back. Its `PINS` match the copied files. A
   project with its own schema or policy also keeps its `SCHEMA` or `POLICY` line and
   that file's `PINS` entry.
3. `Rscript run.R` (a mock run).
4. Tell the researcher to upload `run.R` and every file in `src/`.

## 0.118.0: `project_data.json` 10.0.0, mock rules version 3

Delivery facts moved from `mock_rules.json` to `project_data.json`. A steward's project
needs a steward whose catalog answers `meta.project_schema_version` `10.0.0`; if it does
not, stop and tell the user.

**`project_data.json`** ([project-data](skills/project-data/SKILL.md), "Recording
delivery facts"):

1. Set `"schema_version": "10.0.0"` and `regkit_version` to the serving catalog's
   `meta.catalog_version`.
2. Give **every** source, manual ones too, `"unit": "person"` or `"firm"`: move it from
   `sources.<name>.unit` in the rules. Mock data does not compile without it.
3. Where a column rule marked the row's own id (`"attribute": "person_key"` or
   `"firm_key"`), put that column's name in the source's `unit_key` and delete the rule.

**`mock_rules.json`** ([mock-data](skills/mock-data/SKILL.md), step 2):

1. Set `"version": 3` and delete each `sources.<name>.unit`. The `unit` of a key pool
   under `keys` stays.
2. Move `rename` and `layout`, which the rules no longer have:

| Version 2 rules                              | `project_data.json`, on the source                        |
| -------------------------------------------- | --------------------------------------------------------- |
| `rename`: `{"<compiled file>": "<name>"}`    | `delivery.files`: `{"<year>": "<name>"}`                  |
| `rename` of a `_default` or multi-year file  | `delivery.file`: `"<name>"`                               |
| `sources.<name>.layout.file`                 | `delivery.file`: the same pattern, with `{year}`          |
| the other fields of `sources.<name>.layout`  | `delivery.layout`: the same fields                        |

On a steward's catalog source, delete `rename` and `layout` without moving them: the
order file names the files (`delivery_in_manifest`). Manual sources keep theirs.

**Then** save the answers again (the project changed), compile, delete
`.regkit/mock-data/` and generate ([mock-data](skills/mock-data/SKILL.md), steps 1 to 3).
Outside a steward's catalog the moves keep file and column names, so `SOURCES` in
`src/inputs.R` stays.

**Only to describe delivered data** (`describe_data.R`,
[project-data](skills/project-data/SKILL.md), "Delivered data"), a set-up project also
needs, from the `project-setup` skill's `template/`:

- `src/inputs.R`: take `MOCK_DTA_LABEL`, `check_input_files()` and `check_inputs()`, and
  keep the project's `SOURCES` and readers;
- the packages `duckdb`, `data.table` and `haven` (`rv add`), on MONA also in `PACKAGES`
  in `run.R`;
- on a runner server, `[jobs.describe]` in `runner.toml`, and a human runs
  `reg-run packages <server> <project> <ref>` for the new lockfile.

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
   ([project-data](skills/project-data/SKILL.md), "Delivered data").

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
   ([project-data](skills/project-data/SKILL.md), "Delivered data"), and have the old copy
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
