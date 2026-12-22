# A project on a runner server

A runner server is a private research server that holds register data and runs the
toolkit's runner, `reg-run serve`. The agent never reaches the server itself: it works
in the project folder, in its box, and talks to the runner only through the agent
route, which carries git and the runner's agent API. A human on the laptop reviews and
approves through the runner's own page. The runner's design is
`crates/reg-run/DESIGN.md` in the toolkit repository.

## What the runner does with a run

A run is a project, a branch and a job from `runner.toml`. The runner resolves the
branch to a commit, waits for a human to approve the start, runs the job on a
read-only copy of that commit, then runs the export gate itself (the `reg-export-gate`
binary, with the server's own schema and policy, which must match `[gate]`), seals the
gate's export by its receipt and waits for a human's review. Only an approved run's
package leaves, and the bytes released are the bytes reviewed.

The job's contract, the variables it gets:

| Variable        | What                                                                   |
| --------------- | ---------------------------------------------------------------------- |
| `REG_DATA`      | the input folder, read-only: the server's data folder, which `.regkit/mock-data/` mirrors |
| `REG_EXPORT`    | an empty staging folder, new each run: the schema's files, truths and keys; only an exporting job gets it |
| `REG_OUTPUT`    | the project's output folder, kept across runs, where `runner.toml` declares `output = true` and the server's human gives the project one (else unset); `.regkit/output/` in a mock run |
| `REG_CACHE`     | the job's cache (the `targets` store), kept per branch                 |
| `REG_KEYS`      | the project's cell-key file, kept by the runner                        |
| `REG_NEW_EPOCH` | `1` for the one run that starts a new key epoch, armed by a human      |
| `REG_CPUS`      | the job's `cpus` from `runner.toml`; size workers from it, never `parallel::detectCores()` (NA in a macOS sandbox) |
| `REG_MODE`      | `real` on the server; unset in a mock run, which is then mock          |

The template's `src/make.R` builds the pipeline into `$REG_CACHE` and exits non-zero
when a step failed; `staged`, the last target, always runs and writes `$REG_EXPORT`.

A job with `export = false` in `runner.toml` exports nothing: no gate, no `$REG_EXPORT`, no
`$REG_KEYS`. It is for a project whose product is row-level files that stay on the
server (a built dataset other projects read): it writes them into `$REG_OUTPUT`, and exit
0 ends `finished`. The runner never reads, lists or serves that folder, and `wait` never
fetches it. A run gets `$REG_OUTPUT` only when `runner.toml` declares `output = true` at its
top level. A project with no exporting job needs no `[gate]`; an exporting job without
`[gate]`, or on a server that gives the project no schema and policy, ends
`gate_config_mismatch`. `finished` means the run succeeded and released nothing; `wait`
prints a human's note on it, if any.

## Setting up the remote

The agent route's address is `$REG_RUN_URL`; the project's repository on the runner is
`$REG_RUN_URL/git/<project>.git`. `reg-run submit`, `wait` and `cancel` read the address
from it alone. In the box the route sets it. On a researcher's laptop it is the agent
address of `reg-run connect <server>`, `http://127.0.0.1:7651` unless `--agent <address>`
changes it (the researcher keeps `connect` running), and each collaborator sets it on their
own machine, never in the committed `.claude/settings.json`. When `printenv REG_RUN_URL` is
empty, merge `{"env": {"REG_RUN_URL": "http://127.0.0.1:7651"}}` into
`.claude/settings.local.json`, which must be in `.gitignore`, and have the user restart the
agent before `git remote add` or `reg-run submit`, `wait` or `cancel`. Keep an address
already set, and never read reg-run's folder for it. The agent address needs no token.
Never use the human address, `http://127.0.0.1:7650`, or a remote pointed at it: it asks
for a password. Once per project folder:

```bash
git remote add runner "$REG_RUN_URL/git/<project>.git"
```

Everything pushed there is visible to every agent of the project, so only code goes
there. An agent pushes only to `agent/*` branches; `main` is a human's.

## Commands

| Command                                   | What it does                                                 |
| ----------------------------------------- | ------------------------------------------------------------ |
| `reg-run local pipeline`                  | the mock run, with the server's contract and the gate        |
| `git push runner HEAD:agent/<name>`       | the code to the runner                                       |
| `reg-run submit <project> agent/<name> pipeline` | a run; prints its id (exit 10 and why on stderr when it is already final) |
| `reg-run wait <id>`                       | waits; installs an approved package in `results/<id>/`       |
| `reg-run cancel <id>`                     | stops a run you submitted, while it is queued, awaiting its start or running |

`reg-run wait` exits 0 when the package is installed or the run is `finished`, 10 for a final status with no
release (the status and a human's note, if any, are printed), 11 when the run awaits
review (rerun `wait` after telling the researcher), 12 when the runner has not answered
for ten minutes, 13 when the package failed verification (nothing installed), and 14
when the runner's answer is not valid (nothing shown or installed: tell the researcher).
A `message:` line, printed as soon as the job has ended, is the server's message for the
job's exit code ("Job messages").
`wait` waits through `awaiting_start_approval`, printing a line on stderr with the
run page at first and again every 5 minutes: when the server approves starts, tell the researcher to approve it before
you call `wait`. While a run is `queued`, `wait` (on stderr), the run page, and the agent
API report why the scheduler has not started it yet (e.g. an earlier run of the same
project, folder overlap with another run, CPU/memory budget, a package hold, or its
environment still building).
The agent route needs the runner protocol's headers, which `submit`, `wait` and `cancel` send: a
plain `curl` to `$REG_RUN_URL` is refused `version_mismatch`. Use the commands.
`submit`, `wait` and `cancel` stop at once with `version_mismatch` when the box's `reg-run` and the
server's speak different runner protocols (different releases with the same protocol
work); the message says which side to update. Tell the researcher: the server is
updated with `reg-run update <server>` (see "A human's commands on the laptop"), the box
with `brew upgrade regkit`, or the plugin's installer without Homebrew.
`reg-run local` exits 0 for `awaiting_review` and `finished`, 10 for any other status (printed as its
last line; a pin that differs is `gate_config_mismatch`) and 2 when it cannot start
(no `.regkit/mock-data/`). Its exit status is its own, not the job's code ("Job
messages" below): a job that exits 20 makes it exit 10, and one that exits 10 and goes on
to a passing gate makes it exit 0. Read the printed status; a 10-29 job code is on the
`reg-run: the job exited` line on stderr.

Each mock run starts with an empty `REG_CACHE`. `reg-run local <job> --keep-cache`
instead keeps it in `.regkit/mock-cache/` for the next `--keep-cache` run, one per cache
name as on the server: run it twice to check that the second run skips finished targets.
It holds mock results only, stays out of Git by itself and no server run reads it. Delete
the folder to start over, and do not run two such jobs on one cache at once.

`reg-run local` runs `validate` and the job in the server's environment: only `PATH`
and the locale of yours, and a scratch `HOME`, so your R user library, `R_LIBS` and
`~/.Rprofile` are out of reach. Two warnings on stderr need acting on before a push:

- **A package in R's own or site libraries that the lockfile lacks** (`R's own and site
  libraries on this machine hold packages rv.lock does not list: ...`). The mock run finds it, but the
  server builds only the lockfile's packages. Add each one the pipeline uses to the
  lockfile (`rv add <name>`).
- **A file near the gate's caps** (`<file> is near the gate's caps for real data: ...`),
  printed once a file passes a tenth of the policy's byte or row cap. Mock data can
  hold a tenth of the real combinations, so the real file may be refused `too_large`.
  Split the file, or ask the researcher about raising the cap in the project's policy.

## A human's commands on the laptop

For the researcher, never the agent. `reg-run connect <server>` keeps one plain ssh
session to the server (one login a session) running `reg-run tunnel` there, and relays
the two local addresses through it; no master and no socket another process could use
for a shell. `~/.config/reg-run/` holds the token, the address files and `connect`'s
lock, not a connection. It names the token's file, never prints the token, and opens
the UI logged in (`--no-open` does not). The login must be one ssh completes without
typing: a key in the ssh agent, a security key, or a Secure Enclave / Touch ID agent
key. A server that asks for a password
or code is refused: "<server> asks for a password or code; reg-run connect needs a login
ssh can complete without typing: a key in your ssh agent, a security key, or a Secure
Enclave / Touch ID agent key". A key waiting for a confirmation on the laptop is
announced ("confirm the login to <server> on your laptop"); one that does not sign
within 60 s leaves `connect` "waiting for your key", and Enter there tries again.
A login that needs no human (a plain key in the ssh agent, a key file without a
passphrase, a Kerberos ticket) gives any process of the user a shell on the server,
whatever reg-run does. For a data server, use a login that asks on each use: a security
key, a Secure Enclave / Touch ID agent (Secretive, 1Password's SSH agent) set to ask on
every use, or `ssh-add -c`; and set no `ControlPersist` or `ForwardAgent` for it.
`reg-run packages <server> <project> <ref>` shows its preview through `connect` when it
runs, then opens its own session for the install (one login after the yes); without
`connect` it opens that session first (`submit`, `wait` and `cancel` need `connect` running).
If no run is running, it holds the queue until the sync finishes; if runs are running, it
lists them and asks whether to **continue now** (no queue hold: live runs keep running and
queued runs start as usual, while a run needing the environment being built waits for the
sync), **wait** until they finish, or **stop** (a non-interactive call waits).
Once per project folder, `reg-run remote <server> <project>` adds the human's git
remote, named after the server, whose credential comes from reg-run. A push to it needs
`connect` running: without it git says `Failed to connect to 127.0.0.1 port 7650`.

**Git dependencies.** A package the lockfile pins to a git commit
(`source = { git = ..., sha = ... }` in `rv.lock`) is never fetched from its URL on the
server: the sync reads it from the runner's own repository of that URL, which the
server's admin names in the server config (`[git_dependencies.<name>]` with the URL as
`rv.lock` writes it). `reg-run packages` lists each git source (package, URL, commit)
with the package changes and checks that the server holds each commit before it asks. A
commit the server lacks is pushed from a local clone that holds it, after a y/N: the one
`--git-source <package>=<path>` names, or a folder beside the project named after the
package or the repository. Without one it stops with the command to run. A URL the
server config does not name stops it too: the server's admin adds it.

A dated package-manager snapshot (a repository URL with a date, such as
`.../cran/2025-06-01`) makes `rv upgrade` change nothing until that date in
`rproject.toml` moves.

`reg-run update <server>` moves the server's reg-run and gate to the latest release, after
one y/N at a terminal (an agent cannot run it). It pins the new gate on the server and
restarts or reloads the runner, checks which reg-run runs, then prints the undo command
(`reg-run update <server> --rollback`, which puts back the reg-run and gate that update
replaced) and `connect`. A run awaiting review under the old gate can then not be
approved (`gate_changed`): resubmit it. The server's gate is pinned by
`reg-run gate pin <binary>` on the server, never in its config; `reg-run gate` there
prints the pin. A server human who installs a gate by hand uses the same command.

**A server on reg-run 0.107 or older** has the gate in a `[gate]` table in its config,
which the new runner refuses. Once, before its first `update`, the human deletes
`[gate]` from the server config; `update` then pins the gate. A server updated by hand
instead runs `reg-run gate pin <path to reg-export-gate>` once after installing the new
reg-run, before starting it.

**Update the server before connecting.** `connect`, `packages` and `submit` stop with
`version_mismatch` while the server's reg-run speaks an older runner protocol than the
laptop's. After a toolkit release (once per server) the order is: `reg-run update
<server>`, then `reg-run connect <server>`. Never
tell the researcher to `connect` before the server is on the current release: when the
laptop's reg-run is newer than the server's, name `update` first.

## What the server needs

A human on the server provides these; tell the researcher what is missing.

- **R version.** `rv.lock` and `rproject.toml` carry the R minor (`r_version = "4.5"`),
  and the server's sync needs an installed R of that minor.
- **Linger on the runner's account.** A runner kept up by a `systemd --user` unit stops
  at logout without it (`inactive (dead)`); `reg-run serve` warns at start. The server's
  human runs `loginctl enable-linger` once.
- **`rv` on the server config's `path`.** Without it R warns "rv is not installed!" and
  finds no packages. The laptop's `PATH` needs it too, for `reg-run local`.
- **System libraries.** `reg-run packages` refuses `sync_failed` when a built package
  needs a system library the server lacks (or a newer glibc); its log names each one
  (`igraph` needs `libglpk.so.40`, Ubuntu's `libglpk40`). The server's human installs
  it and runs packages again. The check runs `R CMD ldd`: `ldd` must be on the server
  config's `path`.
- **Package `hosts`** in the server config list every host the repository redirects a
  download to, not only its own (Posit Package Manager sends downloads to
  `rspm-sync.rstudio.com`); a missing one fails the sync. The project's `rproject.toml`
  repository (`https://packagemanager.posit.co/cran/latest` in the reference) must be on
  the list.
- **Job size.** `cpus` and `memory` in `runner.toml` must fit the server's budget, or
  `reg-run submit` is refused `over_budget`.

## Job messages

A job can tell the agent how it went, before any review, by its exit status. The server's
admin lists a short message per code, per project, in the server config:

```toml
[projects.<project>.messages]
10 = "promoted"
20 = "input-missing"
```

- 10-19: the job completed, and says this. It goes on to the gate and review as after
  exit 0, or ends `finished` when it exports nothing.
- 20-29: the job stopped, for this reason. The run ends `code_error`; nothing is gated
  or exported.
- Any other code but 0, and a code the server does not list, is `code_error` with no
  message.

`reg-run wait` prints `message: <slug>`, and the run page shows it, as soon as the job
ends, also while the run waits for review. The agent may act on it, for example submit
another run. It does not release anything: the package still needs approval.

A message says what the job did or why it stopped, never what the data showed: agree
with the researcher on the codes and their words with that rule. The runner never tells
the agent the list: ask the researcher which code means what, and keep no copy of the
list in `runner.toml` or elsewhere in the project. Exit with the
code from the script that `run` starts, after the pipeline has finished
(`quit(save = "no", status = 10)` in R), never from inside a target, which runs in a
child process. `reg-run local` has no list: it prints a 10-29 code and goes on after a
10-19, so a mock run can test the export.

R errors exit 1, so they never read as a message, but other tools use codes from 10 to
29 (`rsync` 10-14 and 20-25, `curl` 22 and 28, `reg-export-gate check` 10-14). A `run`
that ends in such a tool must turn its failure into 1: `rsync ... || exit 1`.

## Start approval

A server approves each start by default, whoever submits it, in the web app (`start_approval` in its config). Turn it
off when nobody reads the code before a start: what still guards the data is the gate,
the human review of every export before it leaves, logs that are never released and, on
the next server, a VM per run. Keep it on for a server shared with others, or a project
whose code a steward checks.

## Status codes

- **In progress:** `queued`, `running`.
- **A human's turn:** `awaiting_start_approval`, `awaiting_review`.
- **Before the code read data:** `ref_not_found` (the branch is not on the runner: push
  first), `job_not_found` (no such job, or `runner.toml` does not parse), `env_missing`
  (the server has no packages for this lockfile; `reg-run submit` and `wait` print an
  `env_missing:` line with the command: a human runs `reg-run packages <server> <project>
  <ref>` on the laptop, then submit again),
  `gate_config_mismatch` (`[gate]` differs from the server's files; `reg-run submit`
  prints it at once and exits 10, `reg-run wait` prints it too: a `gate_config_mismatch:` line naming
  the file and both SHA-256s. The server's file is authoritative: a human runs
  `reg-run update <server>` if the server is behind, or the project re-pins `[gate]` to
  the server's file; never copy the project's file to the server),
  `pipeline_invalid` (`validate` failed: the pipeline does not load; reproduce with
  `reg-run local`),
  `start_rejected`, `cancelled`.
- **After:** `code_error` (the job exited non-zero, other than a listed 10-19; a
`message:` line when the server lists the code), `finished` (a job with `export = false`
succeeded: nothing to review or release), `timeout`, `gate_refused:<category>`
  (as on MONA: `setup` is a human's; any other is the pipeline's bug, which the mock run
  shows too but for a backstop finding on a real value; `reg-run wait` prints its
  findings, one `finding:` line each: the rule, and the file and column where the schema
  declares them, else a `position`; beside a `too_large`, a `size:` line per declared
  file with its staged bytes, rows and written bytes), `approved`, `rejected`,
  `expired`.
- **The runner's own:** `interrupted`, `runner_error`. Tell the researcher.

A `code_error` without a message comes with no text: the agent never sees logs. Ask the researcher to read
the log on the run page and write a note there (`wait` prints it; the note says what,
never a value). Meanwhile, reproduce it on mock data, shaped to provoke what the real
data might hold (missing values, duplicate keys, an empty subset).

## Results

`reg-run wait` installs an approved package into `results/<id>/`: the gate's Parquet
files and `receipt.json`, each checked against the receipt and the receipt against the
SHA-256 the human approved. `results/` is Git-ignored but for `results/manifest.json`,
which `wait` writes as it installs (run, job, commit, receipt SHA-256): commit it, never
edit it (the `research` skill, "Results"). The receipt lists the gate's suppressions:
report those cells as suppressed by the gate.

Approved packages are never edited. A fresh clone gets them back with `reg-run wait
<id>` for each run in the manifest, which checks them again.

## Keys

The runner keeps the project's key file and gives its path in `REG_KEYS`. The pipeline's
key step makes it on the first real run and extends it; nobody opens it. A new key epoch
is a human's decision, armed on the server (`reg-run keys new-epoch <project>`); the
next exporting real run starts it (`REG_NEW_EPOCH=1`; a job with `export = false` leaves it armed), and every count then has new noise. A mock
run's keys are separate, in `.regkit/keys/`.

## The review

The human sees the gate's rewritten tables, what changed since the last approved run of
the same job (on the run's branch, else on `main`), the suppressions, the review flags,
the commit's diff and the log. The agent sees none of it. Never point a browser-driving
agent at the review page.
