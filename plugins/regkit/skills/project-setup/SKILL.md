---
name: project-setup
description: Set up a Swedish register research project folder so an agent can work in
  it, in a new folder or around an existing project. Writes the research spec, the
  run script and pipeline layout, the pinned export gate and the agent instructions,
  then hands over to the data order and mock data. Use when the user starts a register
  project, or wants an existing one organized for mock runs, batches and gated exports.
---

# Project setup

Setup prepares the folder. It does no research: it proposes no research questions,
writes no analysis and runs no pipeline. The `research` skill does that work afterwards,
and the first mock run happens there.

The row-level data is on a server no agent runs on: MONA, or a private server with the
toolkit's runner (`reg-run`). The agent works in the project folder, on code, catalog
metadata and mock data. Read only the project folder and the sources the user names.
Never ask for or use the user's server access.

## 1. Look, then ask

Look at the folder first: is it a Git repository and is it clean, and which of
`AGENTS.md` or `CLAUDE.md`, `RESEARCH.md`, `project_data.json`, `run.R`, `runner.toml`,
`_targets.R`, `src/` and other code exist. Then ask only for what the folder does not
answer, in one round:

1. Is this a new project or an existing one? The folder the agent was started in is the
   project folder.
2. What is the research about, in a few sentences? Skip it if `RESEARCH.md` says.
3. Where does it run: on MONA, or on a server with the toolkit's runner?
   - **MONA:** the project number (`P` and four digits) and the full path of the folder
     the project's code goes in. MONA normally gives a project `P<nnnn>_Data`
     (read-only; delivered files, often in a subfolder) and `P<nnnn>_Gem` (shared space
     for the code). Offer these defaults, with forward slashes, and let the user correct
     them (some projects use another layout; never assume the path):
     `//micro.intra/projekt/P<nnnn>$/P<nnnn>_Gem/<project>` for the code.
   - **A runner server:** the project's name on the runner (a slug, which the server's
     human sets up), the server's R minor (its `toolchain` label, such as `4.5`) and the
     job's `cpus` and `memory` within the server's budget. The server's config holds its
     paths and data.
4. Is the data delivered? On a runner server that is all to ask (the server's config holds
   the folder). On MONA, if so, the full path of the folder the files are
   in, and their format. Offer `//micro.intra/projekt/P<nnnn>$/P<nnnn>_Data/<subfolder>`.
   Accept only an absolute path: `D:/...` or `//server/share/...` on Windows (`/delivery`
   and `D:delivery` are not absolute there). `run.R` changes to the code folder, so a
   relative path would look for the data beneath it. Ask again rather than write a
   relative one. The folder is never the project's `data/` or a folder in it (`run.R`
   stops on that): `data/` holds the project's own reference files.
5. Which catalog: the global one, or a data steward's host?

Do not ask about populations, estimands, outcomes or outputs. Those belong to a
question, later.

## 2. Git

- **An empty folder**: `git init`, and one commit when setup is done.
- **A clean Git repository**: work in it, one commit per step below.
- **Uncommitted changes**: stop. Ask the user to commit or set them aside first.
- **Files but no Git**: stop and ask the user how to proceed.

Add no remote and push nothing unless the user asks. A runner project's remote, the
runner's own repository, comes with the first batch (`research` skill).

## 3. What setup writes

```text
AGENTS.md  RESEARCH.md  project_data.json
run.R                 MONA: the batch script
runner.toml           a runner server: the jobs and the gate pins
rproject.toml  rv/  rv.lock  .Rprofile  air.toml  jarl.toml    R tooling
src/       flat, text only: what runs on the server
data/      flat, text only: reference files the project writes (when it has one)
tests/     local tests on small fixtures
output/    MONA: a run's export, review copies, manifest and diagnostics (ignored)
results/   approved exports: MONA by date, committed; runner by run, ignored but for
           manifest.json
.regkit/   mock rules (committed); mock data, keys, staging, output, cache, exports (ignored)
```

1. **`RESEARCH.md`**, from [template/RESEARCH.md](template/RESEARCH.md): the user's
   answers, half a page. Leave what is not known as "not decided".
2. **The catalog.** For a data steward's host, follow the `catalog-search` skill's
   `references/data-stewards.md`. The global catalog needs nothing.
3. **The pipeline**, copied unchanged from [template/src/](template/src/):
   `src/pipeline.R`, `src/inputs.R`, `src/disclosure.R`, `src/staging.R`. Then, by where
   the project runs:
   - **MONA:** [template/run.R](template/run.R) and `src/review.R`. Set `DATA_DIR` in
     `run.R` to the absolute folder from question 4, with forward slashes (never a
     relative path), or leave it empty until the data is delivered. Later only
     `PACKAGES` changes, when the project adds a package.
   - **A runner server:** [template/runner.toml](template/runner.toml) and
     `src/make.R`, the job. No `run.R`, no `src/review.R`, no `export_gate.R` and no
     `src/approved.txt`: the runner runs the gate itself and keeps the approvals.
4. **The pinned files**, in `src/`, copied byte for byte from [pinned/](pinned/), which
   ships them with this plugin: `cell_key.R`, `aggregates.schema.json` and
   `aggregates-min10.policy.json` always, and on MONA `export_gate.R` too. Never fetch
   them from the network, and never edit one. On MONA, check each file's SHA-256 against
   `PINS` in `run.R`; on a runner server, the schema's and the policy's against `[gate]`
   in `runner.toml`. If one differs, stop and report it: never edit a pin to match. The
   gate's version is the plugin's, not the catalog release's. A gate reads only the schema
   version these pins have: when a plugin update changes it, an older project is refused
   until it moves ([export-gate.md](../research/references/export-gate.md), "Schema
   migrations"; [UPGRADING.md](../../UPGRADING.md) for the steps). A project's
   `regkit_version` records the release its order was written against; the local tools
   are always the latest release ([references/local-tools.md](references/local-tools.md)).
5. **R tooling.** None of it goes to MONA; on a runner server the lockfile is what the
   server's environment is built from.
   - Packages with [rv](https://github.com/A2-ai/rv): in the project folder,
     `rv init --add targets --add arrow --add jsonlite --add openssl --add data.table --add haven --add duckdb`,
     then `rv sync`.
     `rv init` takes its repositories from R's `repos` option; when that is empty it
     writes `repositories = []` and the sync fails. Then set one repository in
     `rproject.toml` before the sync:
     `repositories = [{ alias = "PPM", url = "https://packagemanager.posit.co/cran/latest" }]`.
     On a runner server, list only repositories the server config's `hosts` allow (ask
     the user): another one fails the server's sync. Commit `rproject.toml`, `rv.lock`, `rv/scripts/` and the `.Rprofile` rv writes. On
     MONA the names are also `PACKAGES` in `run.R`, and a mock run stops if the two lists
     differ. On a runner server `runner.toml`'s `[environment]` names `rv.lock` and the
     library `rv/library`.
   - On a runner server, rv writes the R minor in use into `rproject.toml` and `rv.lock`,
     and the server's sync needs an installed R of that minor. Set `r_version` in
     `rproject.toml` to the server's R minor (question 3). The laptop needs that minor for
     mock runs (rig or the platform's installer) and `rv` on its `PATH`; the server
     config's `path` must include rv's folder. Set the job's `cpus` and `memory` in
     `runner.toml` from question 3: the template's are refused `over_budget` by a
     smaller server. The server's human also installs the system libraries the packages
     need (the `research` skill's `references/runner.md`).
   - A run is a mock run unless it is told otherwise: `Rscript run.R` locally on MONA's
     template, `reg-run local pipeline` on a runner's. Add no mode line to `.Rprofile`.
   - Formatting with [air](https://posit-dev.github.io/air/) and linting with
     [jarl](https://jarl.etiennebacher.com/): copy [template/air.toml](template/air.toml)
     and [template/jarl.toml](template/jarl.toml). Both leave the pinned files,
     `describe_data.R` and `rv/` alone.

   If `rv`, `air` or `jarl` is not installed, say which and give the user the install
   command to run; do not install them yourself. A runner project also needs `reg-run`
   and `reg-export-gate`: [references/local-tools.md](references/local-tools.md) has the
   check and the install command. A project that already has a package manager (renv,
   its own `.Rprofile`) keeps it.
6. **`.gitignore`**, from [template/gitignore](template/gitignore), and the empty
   `tests/` and `.regkit/` folders, keeping its last block (`results/*/`) only for a
   runner project. Add to an existing `.gitignore`; do not replace it. Everything
   in `.regkit/` but `mock/` stays out of Git: mock data, mock keys (`keys/`) and their
   marker `cell_keys.made`, which `reg-run local` and `run.R` write into the working tree.
   A project that writes its own `.gitignore` must cover all of them, the marker too.
   On a runner project also copy [template/gitattributes](template/gitattributes) to
   `.gitattributes` (add to an existing one): the runner leaves `export-ignore` paths out
   of a run, so `.regkit/mock/answers/` stays out of the start review.
7. **`AGENTS.md`**, from [template/AGENTS.md](template/AGENTS.md), with the project's
   values filled in and only the batch section for where it runs (MONA's with its
   project number and code folder, or the runner's with the project's name). It holds
   pointers, not explanations: keep it that short. If the project already has an
   instructions file (`AGENTS.md` or `CLAUDE.md`), add to it; do not replace it or
   write a second one.
8. **The runner session stays with the human** (a runner project only). Each `reg-run
   connect` run holds one session with the server, minted at its ssh login and ended
   when it stops; while it runs, its tokens sit in reg-run's folder: one opens the
   human socket (the pages and logs, and a browser's login), the other the human git
   remote. An agent never reads or sends them; `submit`, `wait` and git use the agent
   address with no token. Approvals take a logged-in browser only. The folder holds
   those tokens (while `connect` runs), the laptop's id, the address file and
   `connect`'s locks, not a connection to the server; tell the human not to sync it to
   another machine. `connect` needs a login ssh
   completes without typing; tell the human that one needing no human at all (a plain
   key in the ssh agent, a key file without a passphrase) gives any of their processes
   a shell on the server, so a data server is better reached with a login that asks on
   each use: a security key, a Secure Enclave / Touch ID agent key set to ask every
   time, or `ssh-add -c`. If an `sk-ecdsa` key held in the macOS Secure Enclave is not
   offered over IAP, adding `SecurityKeyProvider /usr/lib/ssh-keychain.dylib` and
   `IdentityAgent none` to that host's `~/.ssh/config` block worked in one tested setup;
   `IdentityAgent none` stops ssh using any agent key for that host. The folder is what
   `reg-run config-dir` prints:
   `$XDG_CONFIG_HOME/reg-run` when that is set to an absolute folder, else
   `~/.config/reg-run`. Write `.claude/settings.json` (merge into an existing one) so
   Claude Code refuses the default folder, for every collaborator on it:

   ```json
   {
     "permissions": {
       "deny": [
         "Read(~/.config/reg-run/**)",
         "Bash(*.config/reg-run*)"
       ]
     }
   }
   ```

   `reg-run submit`, `wait`, `cancel` and git's `runner` remote take the runner's address
   from `REG_RUN_URL` alone: never from reg-run's folder, which the deny rules above close to
   the agent. The address belongs to a machine, not to the project, so it never goes in
   the committed file, and each collaborator does this step on their own machine. Run
   `printenv REG_RUN_URL`. If it prints an address, keep it (a sandbox's route sets it) and
   write nothing. If it is empty, merge
   `{"env": {"REG_RUN_URL": "http://127.0.0.1:7651"}}` into `.claude/settings.local.json`,
   which must be in `.gitignore`. That is the agent address of `reg-run connect`, which
   needs no token; a user who runs `connect --agent <address>` gets that address instead.
   Codex: when `printenv` is empty, tell its user to put `[shell_environment_policy]` with
   `set = { REG_RUN_URL = "http://127.0.0.1:7651" }` in their own Codex config
   (`~/.codex/config.toml`). The running session does not have a newly set variable: have
   the user restart the agent before `git remote add` or `reg-run submit`, `wait` or `cancel`.

   Your own environment may differ from the shell the human runs `connect` in, so do
   not resolve the folder yourself: ask the human to run `reg-run config-dir` in that
   shell (in Claude Code, `! reg-run config-dir`, which puts its output here). It prints
   the folder, and on a second line the folder's real path when a symlink leads there
   (a `~/.config` linked into a dotfiles repository). For each printed path that is not
   the default folder, write its pair to `.claude/settings.local.json` (per user: merge
   into an existing one, and keep it in `.gitignore`): `Read(/<path>/**)`, where a
   leading `//` is the filesystem root to Claude Code, and `Bash(*<its last two path
   parts>*)`. For `/x/conf/reg-run` that is `Read(//x/conf/reg-run/**)` and
   `Bash(*conf/reg-run*)`. The committed file cannot follow one user's setup: tell the
   human that each collaborator with another folder or a linked one does the same on
   their own machine. When `reg-run` is not installed yet, write the default pair only
   and tell the user to rerun this step after installing it.

   The `Read` rule also covers Grep, Glob and the file commands Claude Code can parse.
   The `Bash` pattern matches the command text only, so it stops an accident (reaching
   for a token after a 401), not a deliberate one: a path built another way (`cd` into
   the folder, a variable) evades it. The `Read` rule and this skill's rule are the main guard; both were
   checked to hold in bypass mode. Codex has no per-project
   equivalent: its path read-deny (`deny_read`) is set in the human's own
   `requirements.toml`, not in the project, so say so to a Codex user and tell them not
   to give the agent that folder.

   Tell the human, too, to approve in a browser profile of its own for the runner, with
   no extension that reads all sites and no AI agent mode: such an extension reads the
   review pages and could approve while the human browses. `connect` opens the default
   browser, so for that profile run `reg-run connect <server> --no-open`, then
   `reg-run open <server> --no-open`, and open the login page it prints in that profile,
   within a minute. An agent outside a sandbox runs as the human and reaches
   what the human does while `connect` runs (the folder, both local ports, the
   browser): these rules stop accidents, not a determined agent; the sandbox is the
   boundary.

### A project whose product is row-level files

On a runner server a project can build row-level files that stay there, a dataset other
projects read, rather than export aggregates. Its build job declares `export = false` in
`runner.toml` and writes into `$REG_OUTPUT`, the project's output folder, kept across
runs; it gets no `$REG_EXPORT` or `$REG_KEYS`, no gate runs, and a job that succeeds ends `finished`.
`runner.toml` declares `output = true` at its top level (before any table): without it
no run gets `$REG_OUTPUT`. In a mock run `$REG_OUTPUT` is `.regkit/output/`.

Steps 3 to 5 then change:

- **The pipeline.** The build job has its own targets script, `src/build.R`, laid out as
  `src/pipeline.R` but sourcing only `inputs.R` and the project's own files, with no key
  step, no `release` and no `staged`: its last target writes the new version into
  `$REG_OUTPUT` (below), with `cue = targets::tar_cue(mode = "always")`. The job runs
  it through the template's runner: `run = "Rscript src/make.R src/build.R"`, `validate`
  naming `src/build.R` in place of `src/pipeline.R`, and `export = false`.
- **The gate, only for an exporting job.** `[gate]`, the pinned `cell_key.R`, schema and
  policy, `src/pipeline.R` with `disclosure.R` and `staging.R`, and `reg-export-gate` on
  the laptop are needed only when a job of the project still exports (the default
  `export = true`). A project whose every job has `export = false` leaves them all out.

The server's human sets `output` for the project in the server config and, for each
project that reads the files, links an entry of that project's data folder to the output
folder (or to a subfolder in it), then reloads the runner; the runner then never runs the
two projects at once.

The runner keeps no versions of the output folder: the project does. Build each version
into a new subfolder, compare it with the previous one, then point a `current` link at it
in one step (`ln -s <new> current.tmp && mv -T current.tmp current`), never overwriting
files a reader may be reading, and remove old versions. A second job with the default
`export = true` may send the comparison's statistics through the gate.

Projects use R: the template is R, and reads Parquet files. The toolkit supports no
other language. If the user's analysis is in another language, say so before writing
anything.

## 4. An existing project

Do the same steps around the code that is there, in dialogue with the user:

1. List the code files and what each does. Propose where each goes: what runs on the
   server into `src/` (flat, no subfolders; one file per question, a few shared area
   files, each listed in `SRC_FILES` in `src/pipeline.R`), reference files the project
   wrote into `data/`, tests into `tests/`, the rest left alone.
2. Agree on the plan before moving anything. Move one group at a time, fix the paths the
   move breaks, and commit each step.
3. Do not rewrite an analysis. Wiring existing code into `src/pipeline.R` and the
   disclosure stage is work for the `research` skill, one analysis at a time.

An existing `targets` project moving to a runner server need not move at all:
[references/porting-targets.md](references/porting-targets.md) says how `runner.toml`
points at its `_targets.R`, its `_targets.yaml` projects, shared caches and
mock inputs for another project's output. Submodules do not move: the runner leaves them
out, so the reference says to vendor them.

Never delete a file the user has not agreed to delete.

## 5. Hand over

Setup ends with the data, in this order:

1. The `project-data` skill writes `project_data.json`. If the data is delivered, it
   starts from `describe_data.R` run through the export gate on the server; if
   not, from the first order.
2. The `mock-data` skill writes mock files shaped like the delivery, in
   `.regkit/mock-data/` laid out as the server's input folder is.

Then report: what was written, what is still missing (an empty `DATA_DIR`, an undecided
part of `RESEARCH.md`), and that the `research` skill takes the first question. Nothing
has run yet, and nothing in the folder has been checked against real data.
