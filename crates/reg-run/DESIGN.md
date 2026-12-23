# Design: `reg-run`, the runner for private research servers

Item 1 of "Scope and order" is built. "Settled while building" records what the build
decided.

`reg-run` (working name) runs a toolkit project's pipeline on a private research server:
a server reached over ssh that holds register data and has little or no internet. It
replaces the shell scripts each project writes for itself today (rsync up, a tmux window
per job, marker files, a hand-run disclosure check, copying results back). It gives:

- a run queue on the server;
- the export gate as a fixed step after the job, outside it;
- a human disclosure review before anything leaves the server;
- an agent API: agents push code, start runs, read status codes and receive approved
  results.

The gate it runs is [reg-export-gate](../reg-export-gate/DESIGN.md); the gate's side of the
runner (the gate applying the disclosure control itself, `aggregates` version 3, review
flags, the review renderer, binaries for every platform, deleting server mode) is in that
note and in
[reg_export_gate/DESIGN.md](../../reg_export_gate/DESIGN.md). Cross-package topology is in
[ARCHITECTURE.md](../../ARCHITECTURE.md).

## Boundaries

- **General toolkit code.** One server's setup (accounts, volumes, service files,
  firewall, the project list, data paths, gate files) lives on that server, never here:
  in the runner account's config folder, optionally under a local git repository there
  for history (a private remote only when a second server or administrator needs one).
  This note writes `<server>` and `<data-root>` for them.
- **MONA is unchanged.** No agent runs on MONA; its flow (`run.R` with the R gate,
  upload, export by hand) stays as it is. Everything below applies to servers the runner
  manages.
- **Agents never run on a data server.** They run in the agent box on the researcher's
  laptop and reach the server only through the agent API. No shell, ssh or file access.
- **Unreviewed output never reaches an agent or an external service**: no output file,
  log, error message, true figure or screenshot. A human approves every release, and
  the bytes released are the bytes reviewed. A refused run's gate findings are the one
  exception, and they name no value: each is a gate rule, and the file and column where
  the pinned schema declares them, an undeclared one only by its position (maintainer,
  2026-12-15, ruling G3). The log can hold a value, so it stays human-only. A job's
  message also leaves without review, and is the server admin's words ("Job messages").
- **Threat model: accidents and steering, not a hostile agent.** Nothing an agent
  receives automatically can carry a value. A run's status is a few bits an agent could
  in principle steer; there is no defence against deliberate extraction through them.
- **The disclosure guards are load-bearing**: the gate step, sealing, human approval and
  start approval are never simplified away.

## Shape

- **One crate, library and binary,** in the workspace like `reg-mock`. It moves to its
  own repository only if it starts serving projects that do not use the toolkit. Its
  contracts (`runner.toml`, the server config, run and approval records, the agent API)
  are closed serde types (`deny_unknown_fields`); the small leaves they need already
  live in `reg-core` (`is_slug` for project and job names, `sha256_hex` and
  `is_sha256_hex` for digests) and are reused, not retyped. `toml` becomes a runtime
  dependency of this crate, a deliberate addition: `runner.toml` and the server config
  are TOML.
- **Stateful.** Unlike `reg-meta serve`, the runner owns state on disk: repositories,
  runs, caches, keys, approvals, packages. The repo-wide "stateless server" rule covers
  `reg-meta serve` only (ARCHITECTURE.md).
- **One long-running process on the server** (`reg-run serve`). Jobs and the queue never
  depend on a laptop being open.
- **The gate is a child process, never linked.** The gate installs a process-wide panic
  hook and aborts when out of memory; neither may reach the runner. The gate must ship
  for every platform the runner ships for (the gate's note).
- **Release binaries:** macOS arm64 (the laptop: `connect`, `packages`), Linux x86_64
  and arm64 (the server; the box, which is Linux arm64: `wait`, `local`, `submit`), as
  `reg-mock` ships. No unsafe code (the workspace forbids it): signals go through `kill`
  or the `nix` crate.

### Two execution backends

One narrow interface: start, state, exit status, cancel.

- **Process backend, built first.** It serves the trial server (no egress, no sudo, one
  user), `reg-run local` and the tests. Each run gets a **supervisor**, `reg-run`
  re-executed for that run, which outlives the runner: it starts the job in its own
  process group (`Command::process_group(0)`), enforces the timeout (`TERM` to the
  group, then `KILL`), waits until no process of the group is left, and writes the exit
  status to a file in the run's folder through a temporary file and a rename. Each
  process id (supervisor and job) is recorded with its start time, since ids are reused.
  On the server, the end of a job, a cancel or a timeout then also kills what left the
  group, by the step's `REG_RUN_STEP` entry ("Settled with `reg-run serve`").
- **Apple Container backend, later.** Each job in a throwaway Linux VM: `--network
  none`, `--read-only`, data and snapshot mounted read-only, hard `--cpus` and
  `--memory` limits. For a future multi-user Mac server. Only this backend reports
  `out_of_memory`. Not built now; the interface is shaped so it fits.

**Variable names.** A tool's own settings are `REG_<TOOL>_*` (`REG_RUN_URL`, `REG_META_DB`).
A job variable never starts with a tool name: the job's are `REG_DATA`, `REG_EXPORT`,
`REG_OUTPUT`, `REG_CACHE`, `REG_KEYS`, `REG_MODE`, `REG_NEW_EPOCH` and `REG_CPUS`, and the runner
refuses a `library_var` that is one of them. `REG_RUN_STEP` is the runner's own mark, not
a job variable.

**The process backend has no isolation.** A job runs as the runner's account, so it
could write the runner's config, approvals, key store and sockets, or leave a process
outside its group. Start approval (below) is the real guard on this backend. The cheap
guards against accidents:

- a scrubbed environment: only the job variables below (`REG_DATA`, `REG_EXPORT`, `REG_OUTPUT`, `REG_CACHE`, `REG_KEYS`, `REG_MODE`, `REG_NEW_EPOCH`, `REG_CPUS`), a fixed `PATH` from the
  server config, the locale, the environment's library variable, and `REG_RUN_STEP`,
  the runner's mark for cleaning up after a lost or stopped step (a reserved name);
- `HOME` and `TMPDIR` in a scratch folder for the run, the latter removed when the job
  ends ("Retention"); the working directory is the read-only snapshot, where the job
  finds its code (its store is `$REG_CACHE`);
- the snapshot made read-only with `chmod`;
- no socket path and no ssh agent in the job's environment.

Approval and release bind to sealed digests ("Sealing"), so a job that changes files
after the gate is detected, not released.

## Code in: git, never GitHub

- **One bare repository per project**, served over git's smart HTTP protocol: the runner
  runs `git http-backend` for requests under `/git/<project>.git/`, on both sockets.
  Push needs `http.receivepack` enabled, since there is no `REMOTE_USER`. The runner
  sets an environment variable naming the socket's role (agent or human) for each
  request, and its own pre-receive hook (`reg-run` itself) reads it. Hooks and repository
  config are the runner's (`core.hooksPath` in a runner folder), never anything pushed.
  Hook replies are fixed text.
- **Branch rules:** an agent may push only `refs/heads/agent/*`; a human anywhere.
- **Fetch is allowed, so everything in the runner's repositories is visible to agents.**
  Only code goes there. Results never do, the runner never commits, and nobody commits
  from a working tree on the server.
- **Never GitHub.** Whether a project also lives on GitHub is its own choice. A git
  dependency (such as an R package the researcher maintains) is pushed to the runner as
  its own repository, pinned by commit in the lockfile, so building an environment never
  needs GitHub.
- **Git speaks HTTP over TCP,** not over a Unix socket. Each client reaches the git
  endpoint through a local TCP address: on the laptop, `reg-run
  connect`'s port; in the box, the agent route's address. The same address carries the
  agent API.

### A run

A run is `(project, ref, job)`. At submission the runner resolves the ref to a commit
and records both. Cache, baseline and start approval bind to that record.

- **Runs are bound to the commit, not the branch.** The runner keeps a hidden ref per
  run (hidden from fetch with `uploadpack.hideRefs`), so a force-push or deleted branch
  never loses the commit. A queued, awaiting-start-approval or awaiting-review run goes
  on with its recorded commit; the UI shows that its branch has moved or is gone, so
  the human can reject or cancel it. The alternative, cancelling such runs, is simpler
  but throws away a review in progress for a branch rename.
- **A run executes on a fresh `git archive` of its commit,** unpacked into the run's
  folder and made read-only. `git archive` honours `export-ignore` (and
  `export-subst`) attributes in the commit's `.gitattributes`, so a file so marked is in
  the diff a human approves but not in what runs. The start-approval page lists such
  paths. The archive leaves submodules out, so `reg-run local` warns (stderr, not an
  error) when the project has a `.gitmodules`: vendor the code, or use a package from
  the runner's own repository.

## Projects declare environment and jobs

Like a Containerfile's build steps against its run command, these are separate.

**Environment.** Built once per key (toolchain version, platform, lockfile SHA-256) and
kept.

- Process backend: an `rv` library, synced through the package tunnel ("Package
  installs"). A run finds it read-only at the project's own library path in its
  snapshot (a link into the built environment, placed before `validate`), where the
  project's own activation (rv's `.Rprofile`) looks, and through a library-path
  variable the server config names for the project's toolchain. The runner itself
  stays toolchain-blind (maintainer, 2026-12-11).
- Container backend: an image built from the project's Containerfile on a machine with
  no data, copied over and pinned by digest.
- A run whose commit has no environment ends `env_missing` before any data is read.

Settled with the trial project (2026-12-09): `runner.toml`'s `[environment]` table
names the lockfile (`lockfile = "rv.lock"` for an `rv` project) and the library
folder the sync writes (`library = "rv/library"`; settled 2026-12-11, so that
`reg-run local`, which has no server config, knows it too), and the toolchain
version is the server config's `toolchain` label, which the server's human writes, so
the runner reads no R.

Three things the end-to-end rehearsal (2026-12-12, Ubuntu 24.04, R 4.6.2, no egress)
showed about the `rv` environment:

- **The R version is the server's.** `rv` writes the R minor in use into `rproject.toml`
  (`r_version`) and `rv.lock`, and `rv sync --locked` needs an installed R of that
  minor: on an R 4.6 server a 4.5 lockfile failed with "Could not find an R version
  matching 4.5". A runner project sets `r_version` to the server's R minor (the
  `toolchain` label), and the laptop needs that minor for mock runs.
- **`rv` must be on the path.** rv's `.Rprofile` calls the `rv` binary when R starts;
  without it R warns "rv is not installed!" and finds no packages. The server config's
  `path` includes the folder holding `rv`, and so does the caller's `PATH` for
  `reg-run local`. rv's library is nested (`rv/library/<R x.y>/<arch>/<codename>`) and
  its activation finds it. `library` names the root, which the runner links, and
  `library_var` is set to that root (`Engine::library`, `engine.rs`), never to the
  nested folder: the run worked with `R_LIBS` set so, and rv's activation is what puts
  the nested library on R's path.
- **System libraries are the server's.** Prebuilt Linux packages need system libraries
  (`igraph`, a dependency of `targets`, needs `libglpk.so.40`, Ubuntu's `libglpk40`).
  The sync itself succeeds without them, so after it the runner runs `R CMD ldd` (R's
  own loader path: a Posit or rig build's `libR.so` is found only there; `R` and `ldd`
  on the config's `path`) on every `.so` in the built library and refuses the
  environment `sync_failed` when a library or a symbol version (a prebuilt binary for a
  newer glibc) is `not found`. The log names each one once, with the first object that
  needs it; without the check the run would fail later, at `validate`, with a
  `dyn.load` error.
  The server's human installs what is missing (`rv sysdeps` needs network: run it where
  there is network for the same OS release) and runs packages again.

A job's `cpus` and `memory` must fit the server config's `[budget]`, or submit is
refused `over_budget`, by design: the template's `cpus = 4`, `memory = "32G"` is refused
by a smaller server.

**Jobs** are in a committed `runner.toml`:

```toml
[gate]
schema = { name = "aggregates", version = 5, sha256 = "…" }
policy = { name = "aggregates-min10", version = 6, sha256 = "…" }

[environment]
lockfile = "rv.lock"
library = "rv/library"

[jobs.pipeline]
run = "Rscript -e 'targets::tar_make(callr_function = NULL, store = Sys.getenv(\"REG_CACHE\"))'"
validate = "Rscript -e 'cat(targets::tar_manifest()$name, sep = \"\\n\")'"
cpus = 8
memory = "64G"
timeout = "12h"

[jobs.check-dates]
run = "Rscript -e 'targets::tar_make(check_dates, callr_function = NULL, store = Sys.getenv(\"REG_CACHE\"))'"
cache = "pipeline"
cpus = 2
memory = "16G"
timeout = "1h"
```

`check-dates` is a quick check: it shares `pipeline`'s cache, so it reuses the targets
the pipeline built and builds only what it needs. It has no `validate`.

Agents write `runner.toml`, so nothing in it grants anything. What grants lives only in
the server config: hints, start approval, reviewers, budgets, data paths and the gate
files that are authoritative. `[gate]` only states what the project expects; the runner
checks it against the server's files ("The gate").

**The job's contract.** The runner knows nothing about `targets` or R:

- `$REG_DATA`: input data, read-only: the project's one data folder, the server
  config's `data` (`<data-root>/<project>`) itself, which the project organises as it
  likes (`raw/` and `processed/`, say). `reg-run local` gives `.regkit/mock-data` the
  same way, so a project reads the same paths in both (maintainer, 2026-12-11). The
  path is fixed when the run starts, so a reload does not move it under a started run.
  Read-only on the process backend is the server setup's job: the runner does not own
  the data.
- `$REG_CPUS`: the job's `cpus` from `runner.toml`, for `validate` and the job (`reg-run local`
  too). A job sizes its workers from it, never from `parallel::detectCores()`, which is
  NA in a macOS sandbox (maintainer, 2026-12-11).
- `$REG_MODE`: `real` on the server, for `validate` and the job; unset is mock, and
  `reg-run local` sets nothing (maintainer, 2026-12-11). Only the runner makes a run
  real.
- `$REG_EXPORT`: an exporting job's empty staging folder, new for each run, for the files the
  declared schema describes, less the counts the gate writes. For each published
  count the job writes its true count and its cell key (check-only columns), never
  the published count: the gate adds the noise, suppresses what falls below the floor
  of 10, rounds, and derives nothing. The job publishes the schema's minimal set
  (no residual degrees of freedom, adjusted R², model F, Wald p-value, or normal-
  or t-reference p-value or interval from `estimate` and `std_error`; those are
  derived after release), and supplies only inference that cannot be derived from it
  (robust bias-corrected, bootstrap, wild-cluster), labelled `normal` or `resampling`
  (maintainer, 2026-12-09). A clustered model also writes its true cluster count and
  its cell key (`clusters_true`, `clusters_key`); the gate writes `clusters` from them
  like any count and suppresses it below the floor or where it would give N. It
  may also write a `review_flag` column, one closed code per row, for the reviewer
  ("Review").
- `$REG_OUTPUT`: the project's output folder, the server config's `output`, where it gives
  one and `runner.toml` declares `output = true`; unset otherwise ("Output folders").
  Fixed when the run starts, as `$REG_DATA` is.
- `$REG_CACHE`: a persistent, opaque cache for each (project, cache name), shared by
  every branch ("Caches"). A job's `cache` (a slug) names it; without one the cache
  name is the job's own. Jobs naming the same cache share it (maintainer, 2026-12-10).
  Reusable file targets go here, never in staging.
- `$REG_KEYS`: the project's cell-key store ("Cell keys"), for an exporting job only.
- **`export`** (default `true`): whether the job exports through the gate. A job with
  `export = false` gets no `$REG_EXPORT` or `$REG_KEYS`, no gate, seal, review or
  package; a job that succeeds ends `finished`. `[gate]` is needed only by a project
  with an exporting job: an exporting job without it, or on a project the server config
  gives no `schema` and `policy`, ends `gate_config_mismatch` (with no mismatch detail
  when `[gate]` is missing; the server's missing file is `unreadable`).
- **Exit status:** 0 is success. Any other is `code_error`, except a 10-19 the server
  config names ("Job messages").
- **`validate`** (optional, maintainer 2026-12-10) runs before the job, in the snapshot,
  with `REG_MODE=real`, `REG_DATA` unset and no output, cache or keys. Non-zero is
  `pipeline_invalid`. On success its stdout is the job's step list, one name per line,
  which the runner stores. A job without `validate` goes straight to its job: no dry
  run, no step list, never `pipeline_invalid`, and a hint can never name a step for it.
- **Hint file (optional):** names one step. Passed to the agent only if the server config
  enables hints for the project and the name is in the stored step list; nothing else in
  the file is read. After the trial; where the job writes it is settled then.

Read the data, use the cache and keys, write the declared output with its truths and
cell keys to staging, succeed (exit 0, or a listed 10-19): that is the whole contract.
A job that exports nothing reads the data, uses the cache and writes its output folder.

### Job messages

A job says how it went by its exit status, and the server config says what each code
means (maintainer, 2026-12-21, from the trial): the agent learns it without waiting for
a human, also when the export waits for review, and can submit another run because of
it. It applies to every job, exporting or not.

```toml
[projects.p.messages]
10 = "promoted"        # 10-19: the job completed, and says this
20 = "input-missing"   # 20-29: the job stopped, for this reason
```

- A message is a slug of at most 40 characters. A project without any works as above.
- A listed 10-19 is success: an exporting job goes on to the gate and review as usual,
  another ends `finished`. A listed 20-29 ends `code_error`; nothing is gated or
  exported. Every other code is `code_error` with no message, and its number is on the
  run page only. R exits 1 on an error, and shell errors and signals give 2 or 126 and
  up, so none of these reads as a message. Other tools do use codes from 10 to 29
  (`rsync` 10-14 and 20-25, `curl` 22 and 28, `reg-export-gate check` 10-14): a `run`
  that can end in one must turn its failure into 1 (`rsync ... || exit 1`).
- The list is read when the job ends, so a reload while it runs applies to it. The
  message is kept with the run and shown from then on: on the run page, in the agent
  API's `message` and by `reg-run wait`, also while the run is `awaiting_review` and
  whatever the gate and the review decide. The package still needs approval.
- The list is in the server config, never `runner.toml`: a project's starts can be
  unapproved, so nobody may see a list an agent committed. `reg-run local` has no server
  config and no second list: it prints a 10-29 code, says the server names it, and goes
  on to the gate after a 10-19 as a server that lists it would.

**Why a message may leave without review.** The admin writes the words, so an agent
cannot put a result in them by accident. A job that chooses its code from the data on
purpose is a hostile agent, outside the threat model (maintainer, 2026-12-15); success
against `code_error` already tells such an agent one bit per run. Messages say what the
job did or why it stopped, never what the data showed.

## Caches, keys, output folders

**Caches.** One per (project, cache name), at `<state>/stores/<project>/<name>`, shared
by every branch, `main` included (maintainer, 2026-12-23). A runner project builds one
pipeline of some 30 hours as a series of runs, on a filesystem that cannot clone: with a
cache per branch, each new `agent/*` branch computed everything again, and a merged
branch's results never reached `main`. Caches can hold person-level intermediates and
never leave the server.

- **The name** is `submit --cache <name>`, for that run alone, else the job's `cache`,
  else its own name. It is fixed at submission; a `--cache` that is not a slug is
  refused `bad_cache`, and one that is the job's own name counts as not set. A new name
  is empty, which is how to compute everything again without a commit.
  `reg-run local` has no `--cache`.
- **Runs that share a cache are serialized:** in v1 every real run of a project is
  ("Cell keys"). What a job left running is stopped before its run ends ("Settled while
  building", which has the exception), so it cannot write into the next run's cache.
  `simplify:` per-project serialization is now also what protects the cache; running
  branches of one project in parallel would need separate caches again.
- **One cache across branches costs computing, not results**, as far as the job checks
  what it reuses: `targets` compares each step with its code and data, so another
  branch's result is built again. It does not notice a changed package, or a file a step
  reads without tracking it: the cache then keeps the other branch's result. A trial of
  an expensive step takes `--cache`, or it replaces the shared result.
- **A store is a folder of its own.** A run whose `stores/<project>` or
  `stores/<project>/<cache>` is a symlink ends `runner_error` before the job gets the
  store, and the job's log says why, so no two names share one store through either. To
  keep a project's stores on another disk, mount it at `stores/<project>`.
- **Who had it last** is shown to the humans who decide and to the agent ("cache
  `pipeline`, last used by agent/x (run 41)", or "no earlier run"): on the run page, the
  start-approval page, the review page and in `reg-run wait`. It is the last run of the
  project, by when it started, whose job had a cache of that name, from the run records
  alone, so a cache a human copied in under a new name has "no earlier run". So has a
  folder the runner is about to make, whatever ran under the name before. The job's log
  does not say it. Only the run before is named: an earlier branch's part in a result is
  not traced.
- **Only the human copies a cache.** A new name starts from existing results when a
  human copies a folder on the server; the run page gives the path. A `format = "file"`
  target under `$REG_CACHE` records an absolute path, so a copy's such targets still
  point at the original: they read its files, and are built again when those change or
  go.
- **The old per-branch folders** (`<state>/caches/`, through 0.121.0) are never read or
  written again, so none is taken for a cache; a human moves the one to keep
  (`plugins/regkit/UPGRADING.md`).

**The stores page and cleanup** (maintainer, 2026-12-23). `/projects/<project>/stores`,
on the human socket, lists each store: a folder under `stores/<project>/` with a cache
name, reached through no link. Anything else there is neither listed nor removed. It
gives each store's size, the last run that had its folder with its branch and date, how
it is removed, a Delete, and the free disk space.

- **A folder, not a name, is what the page and removal go by.** A run that gets a store
  records the folder's identity (inode and birth time) and whether the runner made it
  just then. Last use, size, automatic removal and in-use come from every run record
  that names that identity, under whatever project and cache name, so a human's rename
  or move takes the history along.
- **Sizes** are the disk blocks under the folder, links not followed, walked once a run
  that had the store has ended, on a thread of its own and never under the run list's
  lock (a store can be 44 GB); the page gives the date. A store no run has ended with
  has no size. A size that cannot be recorded is measured again a minute later.
- **Delete** takes a browser session and a confirmation page. It is refused while a
  queued, awaiting-start or running run names the store or has its folder
  (`store_in_use`), and when a run has had it since the confirmation was shown
  (`store_changed`).
- **Automatic removal** is for trial stores only, once no run has had one for
  `retention_days`, checked with the environments ("Retention"); the page shows the
  date. No store a queued, awaiting-start or running run names is removed.
- **A trial store** is one a run made and that only `submit --cache` runs of its present
  project and cache name have had. Every other store is removed by hand only:
  - one a run had through `runner.toml` or the job's name, so naming a merged trial's
    store in `runner.toml` (`cache = "trial"`) keeps it once a run has had it;
  - one with a run that names another project or cache: a folder a human renamed or
    moved, or one that had another name when a run used it, even if it is back;
  - one no run made: there before its first run, copied or moved into the runner's
    place, or deleted and made again by a job;
  - any store on a filesystem that keeps no birth time (NFS, say).
- **Removal** is one rename to `stores/<project>/.gone-<inode>-<birth time>` under the
  run list's lock, so the name is free at once. The files are then deleted off the lock,
  after a restart too. Only a folder whose name carries its own identity is deleted, so
  a human's `.gone-backup` stays. So does a folder a human put at the store's name
  between the check and the rename: it keeps the `.gone-` name, the log says where, and
  it is the human's to move back. The server's log says which store is removed and why.
- **No automatic `tar_prune()`:** it would delete other branches' steps.

**Cell keys.** One store per project, owned by the runner. It sits outside the cache, the
snapshot and retention, is never copied, and is left out of any archive. A branch never
gets its own keys, or one cell would get different noise on each branch.

The job's only person-level step in disclosure control is summing keys: the template's
key-sum helper returns each cell's true count and cell key (the sum of its persons'
record keys modulo 2^26), and the gate looks both up in the policy's p-table and writes
the published count. The job never perturbs a count, and the runner never reads a key.

- **Key writes are serialized across all real runs of a project.** The job writes keys
  (the template's cell-key helper creates them as persons appear), and the runner
  cannot see when, so in v1 it serializes whole real runs per project. That makes
  "different branches run in parallel" true across projects only. The finer option,
  the key helper taking a lock on the store only while it writes, lets branches of
  one project overlap; it is a template change and waits for a project that needs it
  (`simplify:` per-project serialization, until branches of one project queue behind
  each other).
- **The store keeps the template's layout.** `$REG_KEYS` is the key file's path,
  as `run.R` sets it today (`<project store>/keys/cell_keys.csv`), so the helper's
  "keys were made" marker one folder up (`<project store>/cell_keys.made`) still lives
  in the runner's store and a lost key file still stops the run. The epoch stays inside
  the key file, where the helper writes it.
- **Epochs.** `reg-run keys new-epoch <project>` (on the server, a human, no real run
  of the project in flight) arms the project's next exporting real run to start a new
  epoch (a run with `export = false` neither reads nor clears it): the
  runner starts that run with `REG_NEW_EPOCH=1`, which makes the helper call its
  new-epoch path (`ck_keys_create(..., new_epoch = TRUE)`), and disarms it once the run starts. Who
  may do so and when follows the gate's rules for key epochs: a table released under
  two epochs loses its protection. The run records the epoch the helper used, which the
  helper reports in a file `epoch` beside `$REG_KEYS` (`<project store>/keys/epoch`)
  that the runner reads and never releases. The template change adopts both names.
- Mock runs use separate mock keys (`reg-run local`).
- Later: cell keys stored with the input data, one key store per data source, shared
  by the projects that read it and backed up with the data, so one cell gets the same
  noise in every project. Open: who may start an epoch, and how key writes from
  several projects are serialized (maintainer, 2026-12-11).

**Output folders** (STEER 2, maintainer 2026-12-18). A project whose product is row-level
files that stay on the server, a dataset other projects read, writes them into its output
folder.

- The server config gives a project an optional `output`, an absolute path the server's
  human makes, as with `data`. A real run of the project gets it as `$REG_OUTPUT`,
  writable and kept across runs, when the commit's `runner.toml` also declares
  `output = true` (top level, off by default): a branch from before output folders,
  whose staging code empties `$REG_OUTPUT` before writing (the old meaning), never gets
  it (review round 1, 2026-12-18). The runner never reads, lists, cleans or serves it;
  the agent API never names it except as a configured folder path inside a queued run's
  `wait_reason` when two runs overlap on folders (maintainer, 2026-12-21: folder paths
  are config, not data). Only the server config sets the path, so an agent cannot.
- Checks. The server config's own paths are plain: `state`, every `data` and `output`,
  and a schema or policy given by path name their folders and files directly, with no
  control characters, no link in any part, no `.` or `..` and no doubled or trailing `/` (a part that does not
  exist yet is fine); anything else is refused, naming the field and, where it can, the
  path to write instead (review round 2). So every overlap is a comparison of the paths
  as written. `Config::validate` (pure, also run by `update` on the laptop) checks the
  form and refuses an `output` that is, holds or lies inside `state` or the project's
  own `data`. Every server command that loads the config checks on disk that no part
  of `state` is a link, before anything writes through it; at start and reload the
  runner checks the same for every other path, also for the folders a still-running
  run recorded, and refuses a schema or policy
  given by path that lies in any output folder, where a job could rewrite it
  (`folders::Folders::scan`). `reg-run gate pin` makes the same checks before it installs
  a pin, so an `update` is refused before the reload would refuse it.
- The runner knows nothing of versions. The project keeps them: it builds each version
  into a new subfolder, compares it with the previous one, swaps a `current` link in one
  step and prunes old versions. A second, exporting job may send the comparison's
  statistics through the gate.
- A consumer reads a producer's output through its own data folder: the server's human
  links an entry of it to the producer's output folder (or to the `current` link inside
  it). This needs no field: the scheduler finds the link ("Scheduler").
- The gate stays the only export path: `/release` serves only an approved sealed
  package, and a `finished` run has neither.

## Scheduler

Small and our own: Slurm does not run on macOS, and HTCondor and Nomad do not isolate on
macOS and would still need a wrapper.

- **Trial:** one first-in-first-out queue within a CPU and memory budget from the server
  config. A request bigger than the whole budget is refused at submission. Runs sharing a
  cache or a key store are serialized; nothing starts while a package install holds the
  queue (an idle install, or a human choosing to wait), whereas a human choosing to
  continue beside live runs leaves the queue running and only a run whose environment that
  sync is building waits for it ("Package installs"). So are runs whose folders overlap: one's output folder is, holds or lies inside
  the other's output folder, its data folder, or what a link directly inside its data
  folder leads to (one level: the links passed and where it ends). Two data folders that overlap are no pair (both only read).
  A queued run waits while a run of its own project, or one it shares with, runs or
  waits ahead of it in the queue: a waiting writer holds its place against later
  readers, so alternating consumers cannot starve a producer, while unrelated projects
  still start (review round 1). A running run is compared by the folders it recorded at
  start, whatever a reload or a restart since says, until it ends; a queued one by the
  config's; a queued run of a project a reload removed ends at the reload with
  `gate_config_mismatch`, as its start would, whatever holds the queue. The runner
  works the folders out when it loads or reloads the config
  (`folders.rs`), under the runs lock, and the tick reads the config and the folders
  under that lock too, so the two always belong together. The config's paths are plain
  ("Output folders"), so only the links directly inside a data folder are resolved:
  walked part by part with each link followed, `..` and a trailing `/` taken only from
  a folder the walk can search (a file or a folder it may not search is refused). Each
  link passed counts as read too, so `data/input -> /out/current -> /import/v0` pairs
  with the writer of `/out`. Once a part is confirmed absent, the rest is taken as
  written, so a link to a producer's `current` made before the first
  build counts. A link added later counts from the next reload. Each project is also
  held in its read-only form, for a run whose branch does not set `output = true`. The
  scan fails closed: a data folder, entry or link it cannot read or resolve (permissions,
  I/O, a link loop) refuses the start or reload, naming it (a data folder that does not
  exist yet has no links). A data folder that
  lies inside an output folder is not listed, since the runner never lists an output;
  it is paired with every project that has an output folder. The process backend enforces the timeout only; `cpus` and `memory` are budget
  bookkeeping, since it has no hard limits.
  - **Why a queued run waits** (maintainer ruling, 2026-12-21): for every `queued` run,
    the runner exposes the exact reason the scheduler computed — folder overlap with run N
    (project and configured folder path; paths are config, not data), an earlier run of
    the same project (shared cache/key store or earlier queued run), CPU/memory budget
    with numbers (or waiting FIFO behind a budget-blocked run ahead), a package install
    hold, or its environment currently being built — on the run page, in the run list, in
    `reg-run wait` (stderr, on change and every 5 minutes), and in the agent API's
    `RunStatus.wait_reason` (a closed struct with no data values; `STATUS_VERSION` 5).
    `GET /runs/<id>?wait=` wakes when either the status or `wait_reason` changes.
- **Later, designed for, not built:** round-robin across users, per-user and per-project
  caps, priority, `over_quota`, backfill.

## A run, start to end

1. **Submission** (`POST /runs`). An unknown project, or a request bigger than the
   whole budget, is an HTTP refusal and no run (nothing to record it under). Otherwise
   a run is recorded and checked in order: the ref resolves (`ref_not_found`); the
   commit's `runner.toml` parses and names the job (`job_not_found`; an unreadable
   `runner.toml` names no job, so it is this code too); `[gate]` matches the
   server's files and the pinned gate loads them, for an exporting job
   (`gate_config_mismatch`, "The gate");
   an environment exists for the commit (`env_missing`).
2. **Start approval.** Where the project asks, every run on an unisolated backend waits
   for a human, `awaiting_start_approval`, approved for its commit and job, whoever
   submitted it and through whichever socket. A per-project server setting, on by
   default for unisolated backends; approval is given only in the web app.
   Rejected: `start_rejected`. `validate` runs after this step, because it is the
   agent's code running on the server.
3. **Queue.** `queued` until the scheduler starts it. The gate pins are checked again
   (the server config may have been reloaded), and the gate loads the run's copies of
   the files before `validate`.
4. **Snapshot and validate.** `git archive`, read-only; `validate` if the job has one
   (`pipeline_invalid`).
5. **Job.** `running`. Ends `code_error`, `finished` (a job with `export = false`
   succeeded: nothing to gate, steps 6 and 7 do not apply), `timeout`, `out_of_memory` (container only) or
   `cancelled` (a human, or the agent that submitted the run, at any point before here
   too; "Cancel").
6. **Gate.** After the job and all its processes have exited ("The gate").
   `gate_refused:<setup|inventory|structure|disclosure|backstop>`, or sealed and
   `awaiting_review`.
7. **Review.** `approved`, `rejected`, or `expired` past the retention window.

The status is written by the runner from exit statuses and its own state only, never by
reading a log.

### Restarts

State survives the runner. At start the runner unlinks stale sockets and looks at each
run it left running: an exit-status file means the job ended, and the run goes on to the
gate; a live supervisor (pid and start time both match) is watched again; anything else
is `interrupted`, and the run says whether its job had started and that it must be
submitted again. A gate step cut short is run again into a fresh gate folder: the gate
is deterministic.

State writes are durable: a record is written to a temporary file, flushed, renamed and
its folder flushed, and the sealed export, its receipt and a built environment are on
disk before anything records them, so a power loss leaves the old state or the new. A
folder flush that fails after its change is visible ends the process at once (exit 3),
with no further save or answer; a restart reads the state on disk. A damaged `sessions.json` (not
the JSON the runner writes, an empty file after a power loss say, a record that is not
a JSON object, or a record with a
bad id, a missing or bad digest or a creation time in the future) stops the runner
with the file named; removing it ends every laptop session, and each laptop runs `connect`
again.

## Status codes

A closed, versioned contract (the version, `status_version`, is in every agent API
response; 2 since a status answer may carry file sizes and a gate-file mismatch, 3 since
a mismatch names its source and which side is behind, with both versions, 4 since
`finished`, 5 since a `queued` status may carry `wait_reason`, 6 since a status may
carry the job's `message`, 7 since it may carry the job's `cache` and, on
`interrupted`, `job_started`).

- **Decided before the code reads data:** `queued`, `awaiting_start_approval`,
  `running`, `ref_not_found`, `job_not_found`, `env_missing`, `gate_config_mismatch`,
  `pipeline_invalid`, `start_rejected`, `cancelled`.
- **Decided after:** `code_error`, `finished` (a job that exports nothing succeeded),
  `timeout`, `out_of_memory` (container backend only),
  `gate_refused:<setup|inventory|structure|disclosure|backstop>`, `awaiting_review`,
  `approved`, `rejected`, `expired`.
- **Operational:** `interrupted`, `runner_error`.

`awaiting_start_approval` and `awaiting_review` need a human. `queued` and `running` are
in progress. Every other code is final. `cancelled` is listed before data as the brief
lists it, though a running job may be cancelled too (by a human, or by the agent that
submitted it). Only `awaiting_review` expires; a queued or awaiting-start-approval run
waits until a human acts.

## The gate

After the job ends and all its processes have exited, the runner runs the gate on the
host, into a new gate folder per run that the runner owns and the job never sees:

```text
reg-export-gate check --staging <run staging> --output <run gate folder>/export
  --schema <server schema> --policy <server policy> --source <run commit>
```

`--source` is the full commit the runner checked out and the human approved to start,
which the gate records in the receipt (from gate 0.10.0); the job cannot change it. The
gate writes `export/` and, beside it, `.diagnostics/` (report and review), so the
whole gate folder is the run's and concurrent runs never share one.

From gate 0.9.0 the check rewrites, not only checks: it writes every published count
from its truth and cell key, nulls every figure below the floor of 10 (a truth, a
support, a group, a model's true N less its rank, or a cluster count, which is also
suppressed where it would give N) with what rests on it, recording each suppression in
the receipt, and rounds every non-null `double` statistic. Value rules suppress and
pass; only structural rules refuse. There is one count method, so every policy has a
cell key, and a small cell never refuses a run.

- **The schema and policy files come from the server config,** never from the commit.
  The config names each per project, with no default: a **stock** file by its name
  (`policy = "aggregates-min10"`), one of the files the pinned gate ships ("The gate
  pin"), or a hand-written file by its absolute **path**. Stock files are the
  toolkit's, so a schema or policy release reaches a server with its gate, by `reg-run
  update`, with no hand copy and no config edit; a path is the admin's own file
  (maintainer, 2026-12-18, plan `gate-files`, Q2 to Q5). A config that names a stock
  file the pinned gate does not ship is refused at start and reload, and `gate pin`
  refuses to pin such a gate.
- **Only the stock versions the pinned gate ships are accepted** (maintainer,
  2026-12-18, Q1): a disclosure fix can live in a policy, and accepting the old version
  would keep the leak; and the gate usually cannot read an older schema anyway. A
  project pinned to an older version stops with `project_behind` until it re-pins.
  `simplify:` one version per stock name; ship the older versions the gate still
  accepts (retired at once when a new version tightens disclosure) if a server holds
  several projects that cannot re-pin together.
- **The check.** Before the job starts the runner checks each file against
  `runner.toml`'s `[gate]`: the file's own `name` and `version`, and the SHA-256 of its
  bytes; a stock file is read from its installed copy, checked the same way. Any
  difference is `gate_config_mismatch`. The gate pin (below) names the gate binary by
  SHA-256, checked before each gate run. The gate version, the two file hashes and each
  file's source, name and version are recorded with the run; the run page says "schema
  stock aggregates version 5 (gate 0.14.0)" or "the server's file", so a later reader
  knows whose policy applied ("Gated by" once the gate gave a seal or a refusal, "Gate selected
  for this run" before). The receipt is unchanged: it records the files' names,
  versions and hashes, and the gate cannot know the source.
- **A mismatch** is kept with the run (`project::Mismatch`): which file, `schema` or
  `policy`; its `source`, `stock` or `path`; why; its SHA-256 and the pin's. The reason
  is `unreadable`, `name_version` (the pinned bytes under another name or version),
  `sha256` (other bytes under the pinned name and version, or a file without them), or,
  when the server's file is a gate file of that role (its `format`, a slug `name`, an
  integer `version`) with another name or version, `project_behind` (the server's is
  newer), `server_behind` (older) or `name` (another file), each with both names and
  versions; any other file gets hashes only. Hashes, a closed role and toolkit names
  and versions, never a path or a
  value, so the run page and the agent's status show it (trial round 4: "which file,
  and what hash?"). `Mismatch::explain` is the one text for the run page, `submit` and
  `wait`: `project_behind` says to re-pin to the server's version; `server_behind` says
  a human runs `reg-run update <server>` (a stock file) or replaces the server's file
  (a path); every other reason is the researcher's, never a pin edited to match. At
  each start the runner drops one that is not well-formed or whose run is no longer
  `gate_config_mismatch` (a record from before sources has none, so it is dropped).
- **The pinned gate must load them.** A pin match does not show that this gate can check
  under the files (a policy field newer than the gate, say), so the runner runs
  `reg-export-gate check-config --schema <file> --policy <file>` at submission, after
  the pin check and outside the run list's lock, and again at the start, on the run's
  `pins/` copies, before `validate`. As before every gate call, the binary's SHA-256 is
  checked against the pin first; it runs with the scrubbed environment (`PATH` only)
  and stops after 10 s. Only exit 10 (`setup`) is `gate_config_mismatch`; a binary not
  the pinned one, a timeout or any other end is `runner_error`, the runner's own
  failure. The start's check runs on the scheduler's pass, which holds the run list:
  `simplify:` at most 10 s per started run, move it off the lock if requests are seen
  waiting.
- **No baseline at check time.** The review page compares against the baseline current
  when it is shown (Review), so the gate-time review in `.diagnostics/` is a record and
  the source of the review flags ("Sealing"), never the page's comparison.
- **Exit status to status code,** nothing read from stdout; the report only for a
  refusal's findings (below):

  | Gate exit                         | Status                    |
  | --------------------------------- | ------------------------- |
  | 0 pass                            | sealed, `awaiting_review` |
  | 10 setup                          | `gate_refused:setup`      |
  | 11 inventory                      | `gate_refused:inventory`  |
  | 12 structure                      | `gate_refused:structure`  |
  | 13 disclosure                     | `gate_refused:disclosure` |
  | 14 backstop                       | `gate_refused:backstop`   |
  | 2 usage, any other code, a signal | `runner_error`            |

  A usage error is the runner's own call and an abort is not a refusal, so both are
  `runner_error`. The gate's `internal_error` is a setup finding (exit 10). `check`
  never exits 15. The mapping is unchanged by gate 0.9.0; what the categories mean
  moves:

  - `gate_refused:disclosure` no longer means a small cell (those are suppressed): it
    means a NaN, or a figure without its truth.
  - `gate_refused:structure` also covers the pipeline's evidence bugs: an invalid cell
    key (`cell_key_invalid`), an impossible truth (`truth_invalid`: a negative truth, or
    a group above its total, which through 0.8.0 was `gate_refused:disclosure`), an
    invalid design row (`design_invalid`) and an unknown review flag
    (`review_flag_invalid`).
  - `gate_refused:setup` is nearly always the server's files or the gate itself, a
    human's to look at, not the project's code.

  Every other refusal is a bug in the pipeline, never a cell size. A mock run shows all
  of them too, except a backstop finding on a value only the real data holds.

- **A refusal's findings** (maintainer, 2026-12-15, ruling G3). On a `gate_refused:*`
  the runner reads the gate's report once and keeps its findings with the run: each a
  rule, a file, a column and a position, the fields the gate's report gives (the gate's
  note, "Receipt"). The run page shows them and the agent's status carries them. Each
  check below withholds them all when it fails (`gate::relay`, its corpus
  `tests/relay_cases.json`):

  - **Provenance.** The report is read only from the gate folder the runner made new
    for this gate run (any folder of that name is removed first), as a regular file in
    a real `.diagnostics` folder, never through a link, at most 1 MiB; and the run's
    pinned schema must still have the bytes its gate record names.
  - **The refusal it names.** The pinned gate version's refusal in the status's
    category, with at least one finding.
  - **Closed codes.** Every rule of the whole list, not only the first 100, is a
    lowercase code.
  - **Declared names.** A file or column the pinned schema does not declare loses its
    name (the gate never writes one; this is the backstop for a report the gate did
    not write). Names are short and plain.
  - **Possible positions.** A position is 1-based, at most 10,000, and never beside a
    named column.

  At most 100 are kept (`simplify:`, the rest dropped unsaid; count them if a refusal
  ever lists more). Beside a `too_large` finding the report's `files` come too: each
  declared file's name, staged bytes, rows and written bytes, an undeclared file's
  dropped, at most 100, so the agent sees how far over the caps it is (trial round 4).
  Sizes and counts of whole files, never a value. Any other field of the report (the
  caps) is not read. A run
  without findings on a refusal says so on its page. At each start the runner checks
  stored findings again (`gate::verify`: kept with the category they were relayed for,
  which must still be the status's; the count, the codes, the positions, every name
  declared by the run's pinned schema, whose digest still matches) and serves none that
  fail; retention keeps a refused run's `pins/` for that. `reg-run wait` reads the
  status answer as the closed contract (its `status_version`, no other field, findings
  only on a refusal, each a JSON object of the shape above, file sizes only beside a
  `too_large`, a mismatch only on `gate_config_mismatch`, `wait_reason` only on `queued`) and on any other answer
  stops at once, whatever the status, with a fixed line and exit 14, never the payload.

**The check is now the guard.** In the gate's server mode `check` was advisory, because
the pipeline ran it and owned its output, and `export` re-checked. Here the runner runs
`check` with files the job cannot name, after the job, and seals at once; `export` is
deleted (the gate's note). On the process backend one gap remains: a process that
escaped the job's group could still write staging, the gate folder or the server's gate
files between the job's end and the seal. Start approval is the only guard against
that on this backend; the container backend closes it.

### The gate pin

Which gate binary the runner runs is not in the server config. It is `<state>/gate.json`
(`binary`, an absolute path; `sha256`; `version`; `stock`, the list below), and only
`reg-run gate pin <binary>` writes it: the binary's absolute path, its SHA-256, and the
version its `--version` prints (`reg-export-gate <version>`; anything else is refused).
`reg-run gate` prints the pin. `serve` reads it with the config, at start and on reload,
and does not start without one. The state folder holds it because it is the runner's own
state, which the config already names: `serve`, `gate pin` and `update` find it with no
second path, and two runners on one account never share a pin. A config that still has
a `[gate]` table is refused: "the gate is managed by `reg-run gate pin`; remove [gate]".

The pin also installs the gate's **stock files**. `gate pin` runs `<binary> stock --out`
into a scratch folder of the system's temporary folder (the scrubbed environment, 10 s,
as `check-config`) and reads each file back as a gate file (JSON; its `format` tells a
schema from a policy; `name` a slug; `version` an integer; no role and name twice). It
then loads the config and refuses a gate that does not ship a stock file a project
names ("projects.p.policy names stock aggregates-min10, which gate X does not ship"),
before it opens the state folder, so a refusal writes nothing: a refused reload keeps
the old config and pin, which `update`'s check would not see, so the refusal stops
`update` before its restart or reload. Only then is each file installed as
`<state>/gate-files/<sha256>.json`, read-only (an existing file is kept only when it is
a regular file with those bytes and no write bits; anything else at the name is
replaced), and listed in `gate.json` as `stock: [{file, name, version, sha256}]`, the
schema first. It prints the list, each version change shown ("stock: schema aggregates
5, policy aggregates-min10 6 → 7"). The files come inside the binary (`reg-export-gate
stock`), so they arrive with the gate `update` already checks against the release's
digests and attestation, a hand-installed gate brings its own, and a gate never comes
with files it cannot load. A stock file is read at submission and start only while its
installed copy still has the digest, role, name and version the pin lists, so another
file put under that name never passes as stock (it is `unreadable`).

A pin without a `stock` list (written by a reg-run before the stock files, or by hand
with one) is invalid to `serve`. `update` reads it and, as for a list that lacks a stock name
the config uses, pins again and restarts the runner even when the gate is already the
release's; a malformed list (an empty or `null` one included) stops `update` before any
switch. Tying the list to the pin makes rollback free: pinning the old gate brings back
its list, and the content-addressed files stay. `simplify:` never pruned (a few KB a
release); prune the files no pin lists if the folder grows past a few hundred.

There is one way to pin: `update` runs `reg-run gate pin` on the server, and a human who
installs a gate by hand runs the same command (maintainer, 2026-12-16). Writing a pin
changes nothing until the next start or reload, so a pin and its reload are one step
in `update`. `update --rollback` pins the old gate with the same command, run by the old
reg-run; both binaries stay in `~/.local/lib/regkit/<version>/`.

## Sealing

On a pass the runner hashes `export/receipt.json` at once and records that SHA-256.
Review, approval and release all refer to it.

- It checks the receipt against the pins: its gate version against the pinned binary's,
  its schema and policy name, version and SHA-256 against the server's files. A
  difference is `runner_error`.
- It copies the receipt and **exactly the files the receipt lists** into the run's
  sealed folder, checking each against the receipt, and makes them read-only. Nothing
  from `.diagnostics/` goes into it, and it is never a folder that can still change. The
  receipt is `format_version` 4: beside the hashes it lists the gate's suppressions
  (file, column, rule, row numbers, and for `cell_too_small` the support cell), so the
  package says which of its nulls are the gate's. Hashing and verification are as before.
- It also keeps the gate-time review (`.diagnostics/export_gate_review.json`,
  `format_version` 3) with the run: copied read-only beside the sealed folder, never into
  it, and recorded by SHA-256. It is a run record, never part of the package: it carries
  the review flags, which the receipt and the package never hold, and the render needs it
  for them ("Review"). The runner checks it against its recorded hash before each render.
- Review renders from the sealed copy, and approval names its digest.
- The package is built only from the sealed copy. Before it is served the runner hashes
  the sealed `receipt.json` against the approved digest and every file against the
  receipt, on the server. The bytes served are the bytes reviewed; a mismatch is a
  fixed error for the request, never a served package.

## Review

A static HTML UI on the human socket (plain HTML for the trial; a Solid app, a second
app in `reg_webapp/frontend` built at release and embedded, after it).

- **It shows** the gate's rewritten tables (what would be released, perturbed and
  suppressed by the gate, with no true figures); the change review against the baseline
  with before and after values; the commit and its diff; the logs, served with
  `Cache-Control: no-store`.
- **A list of tables.** Each file lists its tables (the rows of one `table` value, in
  first-appearance order; the whole file without the column), each with its counts over
  every row: rows, changed, new (and removed, when there are any), flagged and
  suppressed, a flagged table marked. Every table starts collapsed (maintainer,
  2026-12-16); "flagged only" lists the flagged tables. No JavaScript.
- **One open table.** A table's name links to its first page (`?file=&table=`): at most
  200 rows, flagged rows first, then changed, new and removed, then the rest, each in
  file order, with "rows a–b of M" and links to the rows before and after (`&start=`).
  "Flagged only" pages its flagged rows the same way. The gate groups, counts, ranks and
  cuts the page (`reg_export_gate/DESIGN.md`, "The rendered review"), so the runner
  shows what it gets, and a view costs the page, not the file. A link carries the
  baseline it was made against (`baseline=`: its receipt and whether it verified); when
  either has changed since, no table opens and a notice says to open it again from the
  list. Measured at the gate's ceiling (one synthetic file of 1,000,000 rows in 20
  tables, against a baseline of the same shape; 2026-12-17): a view takes 1.3 s, almost
  all of it the gate's (907 MiB peak); the page is 9.7 KB with every table collapsed and
  42 KB with a table open; the runner stays at 62 MB RSS. Render format 2 printed every
  row (265 MB of JSON at 1,000,000 rows), which the runner read whole on each view, and
  the unpaged page took a browser 14–49 s to lay out at 100,000–150,000 rows
  (2026-12-15). One render runs at a time, so several tabs or quick reloads do not start
  several gates (`simplify:` one render at a time; a per-run lock if two reviewers wait
  on each other).
- **Suppressions are marked.** The render gives each file's count of suppressed cells
  and each row's suppressed columns and rules (and a `cell_too_small` row's support
  cell, as its place in the open table's list of named cells), from the sealed
  receipt; the page marks those cells, the rule and the cell's number in the mark's
  title, and lists the named cells under the table, so the reviewer tells the gate's
  nulls from the pipeline's.
- **Review flags.** A rendered row may carry `flags`, a list of closed codes: the
  pipeline's (`small_group`, `nested_sample`, `sensitive_outcome`, `few_clusters`,
  `discrete_outcome`, `dominance`), then the gate's own (`dominance`, `balanced_panel`;
  gate 0.10.0). The page shows a warning pill per code on a flagged row, a stronger one
  when a flagged row is `changed` or `new` against the baseline, and a "flagged only"
  filter. A removed row has no flag: flags are the current export's.
- **Reviewer guidance:** watch for figures that pin a group's exact N, especially across
  repeated exports and partitions (a Total row beside all group means). The review page
  carries this reminder.
- **It never shows** staging, true figures or cell keys. The page is viewed on the
  reviewer's laptop, where browser extensions and in-browser AI can read it, so no view
  and no command reveals a true figure, and the render takes no staging; a human with
  server access reads staging over ssh (maintainer, 2026-12-17). The whole raw logs are
  also read on the server: `reg-run log <run>` over ssh.
- **The renderer is the gate's.** The review JSON holds row numbers, not values, and the
  gate's Parquet reader is its own, so the page comes from `reg-export-gate review`
  (the gate's note):

  ```text
  reg-export-gate review --export <sealed folder> --receipt <sealed receipt SHA-256>
    --schema <server schema> --flags <sealed gate-time review>
    [--baseline <approved package> --baseline-receipt <approved SHA-256>]
    [--flagged] [--table <file>:<table> [--start <row>]]
  ```

  Every table's counts and the open table's page, each row with its values,
  suppressions and flags, come out (`reg-export-gate/review-render`, format 3). It takes
  no staging folder, so no true figure can reach it, and it checks that the flags file
  names the export's receipt. The runner writes no second reader.
- **A render refusal is the runner's own error, not a run status.** `review` refuses
  an export that does not match its receipt hash, or a flags file that names another
  receipt (`receipt_mismatch`, exit 15), and a schema the receipt does not name
  (`receipt_schema_mismatch`, exit 10). Each means the runner's sealed state or server
  config is wrong, not the project's code: the page shows a fixed error and offers no
  approval, the run stays `awaiting_review`, and the agent sees nothing new.
- **The baseline** is the most recent approved release of the same job on the run's
  branch, else on `main`, else none (maintainer, 2026-12-11): a branch's review shows
  what the branch changed, not what another branch approved since. It is the release's
  kept package, which is exactly a gate export, and the approved receipt SHA-256.
  With none, the review is in full. The render runs when the page is shown, so a
  baseline another approval moved during a review is compared afresh.
- **Approval:** reviewers are set per project in the server config. A submitter may
  approve their own run; no four-eyes rule. The whole package or nothing. The approval
  record holds who, when and the receipt SHA-256. Every approved package is kept (each
  file is at most the gate's ceiling, 64 MiB).
- **Rejection** may carry a note.
- **Rule in the docs:** never point a browser-driving agent at the review UI.
- **Later:** the full review UI (the Solid app) on the same table list and open table,
  with the keyboard (`n`: the next item) (maintainer, 2026-12-11).

### The gate changed

A reload can move the gate pin while a run awaits review (`update` pins and reloads after
its y/N, which says so). An export is reviewed and approved only under the gate that
gated it (installer plan, round 8; Neon's design review, finding 1):

- `approve` refuses `gate_changed` when the run's recorded gate (`run.gate`: binary
  SHA-256 and version) differs from the live pin. `render` refuses the same, only
  while the run awaits review: an approved run stays viewable after a gate upgrade,
  as long as the new gate reads its sealed receipt and schema. One that does not (a
  format 3 receipt under gate 0.13.0) refuses the view (`receipt_mismatch`); that is
  not the same as an old baseline, which the new gate compares as unverified, so every
  row shows as new. Pre-v1, nothing converts old receipts. Each reads one config
  snapshot, so a reload between its checks cannot slip a run
  past.
- The run page and the review page name both gates and say to resubmit; the approve
  form's refusal has its own text. There is no re-gate, by button or on reload: the
  researcher resubmits.
- The review page offers Reject whatever the render gives: rejecting needs no render,
  so a run under a changed gate need not wait for retention to expire it (trial
  round 4).
- Pinning the old gate again (`reg-run gate pin <old binary>`, then a reload) makes the
  run reviewable again.
- A reload during a gate step: on a pass, sealing checks the receipt's gate version
  against the live pin, so a new version ends the run `runner_error`, while a new
  binary under the same version seals and the run awaits review with `gate_changed`.
  A refusal is reported as the gate gave it. Either way the researcher resubmits.

## Release

The sealed package (the gate's Parquet files plus `receipt.json`) as one archive: an
uncompressed tar with entries in receipt order, fixed mode and no times, so the same
package gives the same bytes. Results never travel through git and the runner never
commits them. In a project the installed packages, `results/<run>/`, are git-ignored;
`results/manifest.json`, the record of which runs they are, is committed
(`reg-run wait`).

## Agents

**Their own socket.** The role comes from the socket. The agent route forwards only to
it. Per-agent tokens come with a server several people's agents share.

**The agent API** is a committed contract, like `reg-meta`'s OpenAPI snapshot
(`openapi.json` in the crate, a snapshot test):

| Request                                | Answer                                                                                             |
| -------------------------------------- | -------------------------------------------------------------------------------------------------- |
| git under `/git/<project>.git/`        | fetch; push to `refs/heads/agent/*` only                                                           |
| `POST /runs {project, ref, job, cache?}` | the run id and the resolved commit (null if the ref did not resolve)                             |
| `GET /runs/<id>?wait=<≤60>`            | one status code, the job's `message` if the server config names its exit code, a queued run's `wait_reason`, a refusal's gate findings (with file sizes beside a `too_large`), a gate-file mismatch, the job's `cache` (its name, never its path, and the branch and id of the run that had it last) once the job has it or when `--cache` named it, or an interrupted run's `job_started`; held up to `wait` seconds and answered as soon as it changes |
| `POST /runs/<id>/cancel`               | cancel a run this account submitted on the agent socket while it is queued, awaiting start approval or running (204); `not_your_run` for any other run, `not_cancellable` from `awaiting_review` on |
| `GET /runs/<id>/release`               | the package archive, only once `approved`; the approved receipt SHA-256, job and commit in headers |
| `GET /runs/<id>/note`                  | the human's note on a failed or rejected run, if there is one                                      |
| `GET /projects/<p>/releases`           | approved releases of the project: run, job, commit, receipt SHA-256, in approval order             |

Before approval `/release` serves no package: a fixed refusal. Errors are fixed codes,
never text from a run.

**Cancel** only stops work and grants nothing, so it does not touch start approval,
which only a human gives (#2955). An agent cancels only a run submitted on the agent
socket by the same account (the socket's peer, as the run's `submitter` records it), and
only before `awaiting_review`: from there the output is the reviewer's. It is the human
cancel, the same engine call: a running job's processes are stopped and then the run ends
`cancelled`. A human cancels any run, in the web app or with the human token on the human
socket (`$REG_RUN_URL` and `$REG_RUN_TOKEN_FILE` for `reg-run cancel`). The cancel of a
running job is recorded before its supervisor is asked to stop, and while the step runs
the runner writes a missing request again on every pass: a runner that died in between, or
a request it could not write (`runner_error`), does not leave the job running.

**It never serves** logs, timings, counts, exit codes, text from a run, unapproved files, or step names
unless hints are enabled. The release index leaves out approval times for that reason.
It serves no review content either, so the review flags and the rendered review never
reach an agent; the suppression record reaches it only inside an approved package's
receipt. A refused run's gate findings are part of its status ("The gate").


**Feedback to the agent** is the status code (with a refusal's gate findings), the
server config's message for the job's exit code ("Job messages"), an
optional hint (off in the trial), or a human's note on a failed or rejected run. The note form shows the rule "no values" and a
confirm step, and flags anything shaped like a personal identity number with
`reg_core::identifier_shape`, the gate's backstop scan. The gate is never linked (it
would bring its Parquet stack for one pure function); the function lives in `reg-core`,
which the gate depends on, so both use the one implementation.
Later: a small local model also checks a note for personal data, beside
`identifier_shape` (maintainer, 2026-12-11).

## Humans

**Their own socket.** Identity is the connecting user (the socket's peer credentials),
which through ssh is the ssh account. Logins come with a multi-user server.

**A laptop session's credential on every request** to the human socket: UI, decisions,
git and CLI ("Sessions" below; maintainer ruling 2026-12-18). There is no runner token.

- The CLI reaches the socket through the same local TCP port as the browser and the
  human git remote, with the session's **human token** as `Authorization: Bearer`.
- The human git remote carries the session's **git token** as the password of
  `Authorization: Basic` (user `reg-run`), from git's credential helper `reg-run
  credential <server>`, which `reg-run remote` sets as the remote URL's only helper (an
  empty helper first clears any other, so no keychain stores it), and which prints the
  git token only. `/git/*` takes that and nothing else, and answers anything else `401`
  with `WWW-Authenticate: Basic` so git asks the helper. The git token reaches no page,
  log or decision (`403 git_only`), and a page never takes `Basic` either, since a
  browser may cache a `Basic` credential (maintainer, 2026-12-15).
- The browser holds a **browser session** of the laptop session (below), as a
  `SameSite=Strict`, `HttpOnly` cookie on `http://reg-run.localhost:<port>`.
- **Decisions** (start approval and its rejection, approve, reject, the note) take a
  browser session with its exact Origin only; the human token is
  `403 browser_session_required` and the git token `403 git_only`. An accident guard, not a wall: whoever holds the human
  token can log a browser in. Cancel grants nothing, it only stops work: a browser
  session or the human token (and, per #2955, an agent for its own run).
- **401 and 403 stay apart.** `401 unauthorized` means no live session and stops
  `connect`; a live credential outside its scope is `403` with a fixed code, which does
  not.
- Host is checked on every request; Origin on every request that sends one, and a
  browser's write must send its own. An `Origin` or `Sec-Fetch-Site` sent twice, or not
  as text, is `403 bad_origin`. A write that sends `Sec-Fetch-Site` must say
  `same-origin` (port-sensitive, unlike SameSite: another local port's page is
  `same-site`). The CLI and git send neither header.
- **Headers on every answer:** `Content-Security-Policy: default-src 'self'; style-src
  'self' 'unsafe-inline'; script-src 'none'; frame-ancestors 'none'` (the pages use an
  inline `<style>` and style attributes, among them the review's flag highlighting),
  `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` and `Cache-Control:
  no-store` (nothing from a revoked session stays in the disk cache; set over git's
  own `no-cache` too). A raw log is
  `text/plain` with `default-src 'none'`; the login answer allows its one script by
  hash.
- The runner's startup prints the human and agent socket paths, never a credential:
  under systemd its output goes to the journal, which keeps it, and on a shared server
  the `adm` group reads the journal (maintainer, 2026-12-12).

**The run page,** `/runs/<id>` on the human socket (a browser's request, by its
`Accept`; the CLI gets the status there): the run's job, project, commit, branch and
submitter, the job's message and an exit code other than 0, its cache ("Caches") with
its path on the server, which nothing on the agent socket gives, a link to the project's
stores (the run list links them too), each status it has had
with its time (UTC), links to the start's diff, the
review, a refusal's gate findings, the note to the agent as one section (on a final
run that is not approved), and a link to the logs (the raw-log route, plain text) with
one line saying a log can hold values and the command that prints it on the server
(`reg-run log <id>`, or `reg-run log -f <id>` while the run is queued, running or
awaiting its start). The page inlines no log text, so a browser extension reading
the page does not get log content with it (auth plan gap 6). The run list links each run
to it, and `reg-run submit` prints its address beside the id (trial feedback,
2026-12-15). A page opened in a browser that is not logged in says how to log in
(`reg-run open <server>` while `connect` runs, and the `reg-run.localhost` address when
opened at another) instead of the bare `unauthorized` that git and the CLI get.

**Server config:**
 TOML on the server, owned by the runner's account, in its config
folder (optionally a local git repository there; never in this repository). Closed
types, validated at start and on reload (`SIGHUP`;
an invalid file leaves the running config in place). It holds projects, data paths,
gate files, budgets, reviewers, job messages, the hint and start-approval
settings, the retention window and the package repository's hosts. The gate binary's
pin is not in it ("The gate pin").

### Sessions

One **laptop session** per `connect` run (maintainer ruling 2026-12-18; the plan is
`.local/plan-reg-run-auth/PLAN.md` in the main checkout, sections 2 to 4).

- **Minted over ssh.** `connect` takes its per-server lock, opens the tunnel and sends
  `session new <laptop id> connect` on it, once per run: so at the human's login and
  touch. A reconnect never mints; it keeps the run's tokens. The answer is the session
  id (not a secret; `connect` keeps it in memory) and two 256-bit tokens, human and
  git. A second `connect` to the same server on the laptop refuses at the lock, before
  it mints, so it never ends the live session.
- **`serve` alone owns sessions**, in `<state>/sessions.json` (0600, written by temp
  file and rename): per session its id, laptop id, kind (`connect` or `packages`),
  creation time, its tokens' SHA-256 and its browser sessions' SHA-256, never a token,
  so a runner restart (`update`) logs no browser out. No account (one account per
  runner) and no "last used" (it would rewrite the file per request for a field no
  decision reads). `reg-run tunnel` and `reg-run session` ask it over a third Unix
  socket, `control`, in the same 0700 folder, which nothing forwards (the tunnel's
  streams name only `human` and `agent`): one writer, and a revocation takes effect at
  once. Not over the human socket: the tunnel relays it, so its peer account says
  nothing about where a request came from. The protocol is one line each way: `id`
  (the runner's stable 128-bit id, kept in `<state>/runner-id`, 0600, made once), `new
  <laptop> <kind>`, `end <id>`, `list`, `revoke-all`. The tunnel passes on `id`, `new`
  and `end` only. The runner starts only when that folder is its account's and no other
  account can enter it, and refuses a control peer of any other account. Token
  digests are compared to the end, with no early exit.
- **The laptop id** is a random 128-bit value in `<folder>/laptop-id`, made at the
  first session. Not a secret: it only selects which sessions a new one ends, and only
  an ssh login can send it. A config folder synced to a second laptop makes the two log
  each other out at each `connect`: visible, not unsafe. Do not sync the folder.
- **A new session ends this laptop's older ones of its kind** in the same request, so
  a crashed `connect` leaves a session that the next `connect` on that laptop ends. No
  expiry timer and no weekly cap. A `connect` never ends a `packages` session, nor the
  reverse.
- **Backstop: 30 days from creation**, for a session nobody ended (a laptop that never
  runs `connect` again); a `connect` still running then is refused like a revoked one.
  `simplify:` fixed in code; a server setting if someone asks.
- **Clean exit.** `connect` sends `session end <id>` on its tunnel (idempotent, best
  effort), then deletes `<folder>/<server>.token` and the login page, still holding its
  lock. Over ssh, not HTTP: ending needs no token. If the tunnel is down at the stop,
  the files still go and the next `connect` ends the session.
- **A refused session stops `connect`.** Its 30 s poll carries the human token, so a
  connected laptop sees a revocation within 30 s (and at once after a reconnect: the
  first `401`, from the reconnect's first look or a login code's request, stops it).
  `401` says the session ended and to run `connect` again, deletes the token file and
  the login page, and never mints: a revocation works against a laptop that is still
  connected. The agent port relays in that window, which grants nothing a revoked
  session had (the agent route approves nothing).
- **On the laptop** the tokens live in `<folder>/<server>.token` (0600, written by
  temp file and rename; JSON `{"session", "human", "git"}`, each checked as it is
  read) while `connect` runs, and nowhere else. A laptop command hands a token only to
  the listener that file belongs to: it reads the file before and after the address
  and the ready lock, and a client that sends it through `connect` (`packages`, and
  `$REG_RUN_URL` with `$REG_RUN_TOKEN_FILE`) checks the address and the session id again
  before every request, retries and downloads included, so a `connect` restarted
  meanwhile, on another port or the same one, gets nothing. `$REG_RUN_TOKEN_FILE` must
  name that file and `$REG_RUN_URL` that `connect`'s address.
- **Records are JSON objects.** `sessions.json`, the token file, the mint answer and the
  `list` answer are read only as objects (serde alone would also read a record from a
  positional array, so `[[]]` would load as no sessions); a field given twice is
  refused.
- **Mint answers.** The tunnel shows only a `refused:` answer's words; any other answer
  it cannot read (it may hold the tokens) is a fixed error, and the session it names
  is ended.
- **`packages`** uses `connect`'s session when `connect` answers. Its install needs a
  tunnel of its own, so it mints a session of kind `packages` on it (both tokens: a git
  source's pinned commit is pushed with the git token), keeps it in memory, ends it at
  exit, and a new `packages` session ends this laptop's older `packages` sessions. It
  reads the runner's stable id over the tunnel (`session id`) and takes its lock on it
  (`<runner id>.packages-lock`) before minting, held until its session is ended, so a
  second `packages` (even under another ssh name for the same runner) refuses while one
  installs and only a crashed one's session is replaced.
- **Revocation from anywhere:** `reg-run session list` (id, kind, laptop id, created)
  and `reg-run session revoke --all` on the server, over ssh from any machine. Lost
  laptop: `revoke --all`; end that account's other ssh sessions (OpenSSH 9.8 and later
  name them `sshd-session`; keep your own); have the institution revoke the laptop's ssh
  key, which is the real credential. No per-id revoke: one human revokes everything
  when a laptop is lost, and a new `connect` covers the rest.
- **Browser login: a one-time code.** `connect` at its first answer, and `reg-run open
  <server>` (a second browser, a `connect --no-open`, a browser that lost its cookie;
  it needs `connect` running), ask `POST /login/code` with the human token for a
  single-use code (256 bits, 60 s; at most 16 unused per session, in memory only). The
  laptop writes `<folder>/<server>.login.html` (0600, overwritten each time, removed at
  `connect`'s exit; inert once its code is used or expired), a form that **POSTs** the
  code to `/login`, submitted by a line of script, with a Log in button without
  script, and opens it (`open --no-open` prints its path instead). No token in any URL
  or history (the old `/login?token=` link sat in browser history, which syncs).
- **`/login`** burns the code and sets a new browser session id (256 bits; never a
  token, never a value a page chose) as the cookie, `Max-Age` the laptop session's
  backstop life left. It answers 200 with a page that replaces itself with `/`
  (`location.replace`, so Back does not post again; a `<noscript>` refresh without
  script), not a redirect: a redirect that follows the cross-site `file://` POST is
  still cross-site, so the browser would withhold the Strict cookie from the first `/`
  (reproduced in Chromium 156 with the old GET login). A used or expired code answers
  an error page and leaves an existing cookie alone. `/login` takes Origin `null` (a
  `file://` page) or its own, and skips the `Sec-Fetch-Site` check (a `file://` POST is
  cross-site): the single-use code guards it. A laptop session holds any number of
  browser sessions, which all end with it. A cookie that outlives its session gets the
  logged-out page, which names `reg-run open <server>`.
- **The browser's name, `reg-run.localhost`** (`serve::BROWSER_HOST`). Cookies ignore
  the port (RFC 6265 §8.5), so a cookie on `127.0.0.1` went to every local server on
  `127.0.0.1` (a Shiny app, Jupyter), which could log and replay it. A host-only cookie
  on `reg-run.localhost` goes to no `127.0.0.1` server, and `*.localhost` is loopback
  in the browsers. `/login` and the cookie work on that name only; `127.0.0.1` stays
  for the CLI and git. The name is the human socket's only: the agent socket answers
  `400 bad_host` to it. Since the name may resolve to `::1` first, `connect` holds its
  human port on `::1` as well as `127.0.0.1` (where the laptop has IPv6) and refuses
  to start when either is taken. The cookie's name keeps the port (`reg_run_session_<port>`), so
  two runners on one laptop never overwrite each other. **Unverified in Safari:** the
  Mac check before merge decides. If Safari does not resolve it or keep its cookie,
  set `BROWSER_HOST` to `"127.0.0.1"` (one constant; the laptop's pages and printed
  addresses follow it) and the port-wide cookie stays a stated gap, bounded by the
  session's life.
- **Cookie lifetime.** As long as the session. Every use of the cookie needs a live
  forward, which needs `connect`, which needs the human's ssh login. Someone at an
  unlocked laptop with `connect` running also has the token file, so a short cookie
  does not protect a shared or stolen laptop; an idle limit of hours brings back
  "logged out again" (#2939) for no protection. CSRF: SameSite, the Origin check and
  `Sec-Fetch-Site`.
- **No fresh login before an approval:** it proves nothing a session does not.
  Step-up approval (a key touch out of the browser) comes later, opt-in per server.
- **What a browser extension reaches.** An extension with access to all sites, or an
  in-browser AI agent, reads the pages and can approve while the user browses, inside
  any cookie's life. The docs advise a browser profile for the runner with no such
  extension and no AI agent mode.

### The config folder

One rule, `config::dir`, for every path reg-run keeps (the laptop's session tokens while
`connect` runs, its laptop id, addresses, login page and locks; the server's default
config, `server.toml` in it; the path `update` reads over ssh), on every OS (maintainer, 2026-12-18):

- `$XDG_CONFIG_HOME/reg-run` when `XDG_CONFIG_HOME` is set, non-empty and absolute (the
  XDG spec says to ignore a relative value), macOS included;
- else `~/.config/reg-run`.
- Windows, should the crate ever build there (it is Unix-only through `nix` and Unix
  sockets): `%LOCALAPPDATA%\reg-run`, not `%APPDATA%`, since the folder holds secrets
  that must not roam with a domain profile. No code.

`reg-run config-dir` prints the absolute folder, and on a second line its real path
when a symlinked ancestor makes that differ (the deepest existing ancestor canonical,
the rest joined): a `~/.config` linked into a dotfiles repository puts the tokens in that
repository too, where an agent could browse it by accident. The project-setup skill
writes a deny pair for each line; the human runs the command in the shell that runs
`connect`, since the agent's environment may differ. The folder is normalized by its
text alone (repeated slashes, `.` and `..`; `update` checks another machine's paths)
and must be a plain path: UTF-8, two parts or more, no whitespace and none of
`* ? [ ] { }`. The deny rules name it literally and by its last two parts, so anything
else is refused, with the fix, rather than leaving a rule that misses (Codex and Neon,
#2959 review). `~/.config` on macOS, not `~/Library/Application
Support`: it is what comparable CLIs do (`gh`, git's `~/.config/git`), and a space in
the path makes deny patterns and copied shell lines fragile. One folder, not split by
XDG kind (config, state, runtime): one deny rule, one 0700 check, one place to explain.
`simplify:` one folder; split if a platform cleans `~/.config`. The tokens are a file,
not the Keychain (maintainer, 2026-12-18): with sessions nothing valid is at rest once
`connect` stops cleanly.

**The server checks the runner's config.** The runner (a `systemd --user` unit), an ssh
command (`session`, `gate`, `update`'s) and an interactive shell can see different
environments: an `XDG_CONFIG_HOME` exported after `.bashrc`'s interactive guard reaches
a typed `reg-run gate pin` but not `serve`. So every server command but `serve` (`session`,
`tunnel`, `log`, `keys`, `gate`)
whose config comes from the environment (no `--config`) compares
it with the config of each `reg-run serve` the account runs, read from `/proc`
(`runners.rs`): its `--config` from `cmdline`, else `REG_RUN_CONFIG`, `XDG_CONFIG_HOME`
and `HOME` from `environ` (read only for a runner with no `--config`), by the same rule;
a relative path is taken against the runner's `cwd`, and both are compared absolute
and canonical. When no runner reads it,
the command refuses with both paths and the fix (`--config`, or the variable set the
same for the unit, ssh commands and the shell). No runner running: no check (a first
`gate pin` before the first start). A `--config` names its file, so it is not compared:
a human or `update` naming a config is not drift, and a host may run several runners.
Not via a file in the state folder: the state folder is named inside the config, so a
command reading the wrong config could not find it. `connect` refuses to run where a
runner of the account runs, from the same scan.

## Commands

| Command                              | Where         | What                                                                                     |
| ------------------------------------ | ------------- | ---------------------------------------------------------------------------------------- |
| `reg-run serve`                      | server        | the runner                                                                               |
| `reg-run session list`, `session revoke --all` | server (ssh, from any machine) | the laptop sessions, or end them all ("Sessions") |
| `reg-run tunnel`                     | server (ssh, internal) | what `connect` and `packages` run over ssh: the tunnel's streams on stdin and stdout ("The tunnel") |
| `reg-run log [-f] <run>`             | server (ssh)  | a run's raw logs, for a human; `-f` follows them while the run is in flight           |
| `reg-run keys new-epoch <project>`   | server (ssh)  | start the next key epoch                                                                 |
| `reg-run gate [pin <binary>]`        | server (ssh)  | print the gate pin, or pin `binary` ("The gate pin")                                     |
| `reg-run connect <server>`           | laptop        | own the tunnel to the server and the two local listeners; hold one laptop session; say so in the terminal and ring its bell when a run needs a human |
| `reg-run open <server> [--no-open]`  | laptop        | while `connect` runs: a one-time login page for a browser ("Sessions")                  |
| `reg-run packages <server> <project> <ref>` | laptop | the package install ("Package installs")                                                |
| `reg-run remote <server> <project>`  | laptop        | the human git remote, with its credential helper                                         |
| `reg-run update <server> [--rollback]` | laptop      | move the server's reg-run and gate to the latest release, or back ("Updating the server") |
| `reg-run submit <project> <ref> <job> [--cache <name>]` | box, laptop | `POST /runs`; print the run id, its page on stderr, and a run final at submission (exit 10) |
| `reg-run wait <run>`                | box, laptop agent | wait for a run at `$REG_RUN_URL`, its status on stderr at first and at each change; install an approved package |
| `reg-run cancel <run>`              | box, laptop agent | cancel a run the agent submitted, before it awaits review, at `$REG_RUN_URL` |
| `reg-run local <job> [--keep-cache]` | box, laptop   | a mock run with the server's contract                                                    |
| `reg-run config-dir`                 | laptop, server | print reg-run's folder ("The config folder")                                          |

`submit` is a thin client added here so the skill text has a command, not a `curl` line.
The page address it prints is the human socket's at the browser's name,
`reg-run.localhost`: at `connect`'s port when the client holds `connect`'s token (`$REG_RUN_TOKEN_FILE`);
else at `connect`'s default port, since the box has no route to the page. A `$REG_RUN_URL` with a user, password,
query or fragment is refused.
`supervise`, `credential` (git's) and the git hook are internal subcommands.

**`reg-run connect <server>`** reads the ssh host from the laptop's own config, never
from a file the box's shells load. It relays one local TCP port to the human socket for
the browser, the CLI and the human git remote, and the address the agent route
forwards into the box to the agent socket, both over its tunnel ("The tunnel"). It
restores the tunnel after sleep, and when a run needs a human it says so in the
terminal and rings its bell when stdout is a terminal (osascript notifications open
Script Editor on click, and no native macOS notification works without an `.app`
bundle).

**A connection that stays up** (trial item U2, maintainer 2026-12-17; the measurements
and options are in the private-server notes, `connection-plan.md`). Before, a network
change cost about 50 seconds of refused requests and a new login: ssh's keepalive took
about 44 s to give up, then the first backoff step. ssh cannot keep a session across a
new address, so every reconnect is still a login (a key touch, two through a jump host);
what `connect` controls is how soon it notices, what clients see meanwhile, and when it
asks for a touch.

- **A dead path in seconds, and no reconnect that is not needed** (H1). Every reconnect
  is a login, a touch (two through a jump host), so `connect` closes a live tunnel only
  when its path cannot work any more (maintainer 2026-12-17). ssh's keepalive is
  `ServerAliveInterval=5`, `ServerAliveCountMax=3` (15 to 20 s with no other signal).
  `connect` also looks once a second for a wake (the wall clock stepped more than 10 s
  between looks, whatever the monotonic clock does across a sleep) and a network change
  (the source address the kernel picks for the default route, per family, read by a UDP
  `connect()` that sends nothing). When the laptop has a network from another address
  than the connection was opened on, it pings the tunnel (a `ping` stream, 3 s,
  twice): an answer keeps the connection, none closes it and connects again at once. On the same
  address (a sleep on one network, Wi-Fi still rejoining after a wake) it asks nothing
  and leaves the decision to ssh's keepalive, so that sleep costs no touch.
- **Requests wait instead of failing** (H2, `hold.rs`). `connect` binds the human port
  and the agent address itself, for its whole run (one tokio runtime owns both
  listeners, `tunnel::Mux`), and relays each connection into a stream of whichever
  tunnel is up: no Unix socket and no second TCP port on the laptop. While no tunnel is
  up, a new connection is held for up to a minute, waiting on the tunnel coming up, so the browser loads slowly, `git push` and
  `submit` wait, and the box's `wait` sees a slow answer, not a refused one. A request in
  flight when the connection closes still fails, and a held client that gives up (a
  timeout, Ctrl-C, the browser's Stop) is dropped, its request never relayed: an
  aborted `POST` never runs later. A held request is read into memory as it comes, which
  is how a close behind it is seen; one over 64 MiB (a very large `git push`) is refused
  while held rather than risked. The minute also bounds the stream's open (yamux holds
  an open back while 256 streams are unacknowledged), and before any relay the client's
  socket is read once more by a plain non-blocking read (tokio's can say "nothing yet"
  before its reactor has seen a close), up to its receive buffer: more than that is a
  live upload, relayed as it comes, beside the answer. The laptop's `submit` and `wait` use the agent listener, so they wait through a
  reconnect and need `connect` running. The relay is
  the transport's one seam: another transport (a WireGuard class tunnel where a server
  allows one) changes only what is behind it. The listeners are loopback-only (a
  `--port` or `--agent` elsewhere is refused) and the session stays where it was.
- **One rule for unattended reconnects** (H3). A connection that closed is opened again
  at once. Backoff (5 s doubling to 5 minutes, stop after 10 in a row) counts only
  failures while the laptop has a network; with none (no default route) `connect` says
  so and tries again at a network event or after 5 s, uncounted: such a try reaches no
  login, so it asks for no touch, and a laptop that reaches its server with no default
  route still connects. The first failure once the network is back is not counted
  either (5 s; the network may still be settling). A refused login or host key stops it,
  as before. A key that did not sign does not: `connect` says "waiting for your key" in the terminal (and rings its bell), and tries again only on an event: Enter in its terminal, a
  wake or a network change (maintainer 2026-12-17: events only, never a timer, so a
  laptop left on one network is not asked all night). A login after the first is never
  on a timer unless it follows a failure with a network. A key did not sign when ssh
  says so (`signing failed for`, `agent refused operation`), and an untouched security
  key is read from `-v`, not from ssh's wording, which differs by platform and key: the
  server accepted a `-SK` key (`Server accepts key:`) and the attempt ended with no
  login step after it (`Authenticated to`, `… with partial success`),
  whatever ssh said (through a jump host it said "Connection timed out during banner
  exchange", Mac trial 2026-12-18; after ssh's other keys, `Permission denied`), unless
  the host key was refused or the path itself failed (`Connection reset by`,
  `Broken pipe`, `Network is unreachable`, `No route to host`, `… assign requested
  address`: a network failure). Any other key ssh could not use (one not in the agent,
  under `BatchMode`) is a refused login, which stops `connect`. The message never
  quotes ssh's line, which names the key's file. An agent key that never answers (a
  prompt left up on the laptop) is the same state after 60 s: the key state, not a
  network retry. A login that needs typing (`password` or `keyboard-interactive` in
  `Permission denied (<methods>)`, and no key accepted without a login after it) is refused with a plain message, not "check that
  `ssh <server>` works": "<server> asks for a password or code; reg-run connect needs a
  login ssh can complete without typing: a key in your ssh agent, a security key, or a
  Secure Enclave / Touch ID agent key". reg-run does not decide the user's login policy,
  so its messages name "your key" and "your login", not a product. A key accepted and
  never used (a passphrase key not in the agent) keeps the ordinary refusal, since the
  password in ssh's list is not what the user's login needs.
- **A connect timeout that never cuts a touch** (Mac trial 2026-12-18). ssh's
  `ConnectTimeout` also bounds the banner exchange, and through a `ProxyJump` that
  exchange waits on the jump host's login, so it cut the jump host's touch at 10 s
  and counted it as a network failure. The login runs without it; reg-run gives up an
  attempt whose ssh printed nothing for 10 s while no signature is awaited, one whose
  accepted key did not sign within a minute (any key, a touch or an agent's prompt; the
  key usually gives up sooner on its own), and any attempt after 30 s plus a minute per
  accepted key, however much ssh or a
  `ProxyCommand` prints. A given-up attempt's whole process group is killed, so a
  `ProxyJump`'s ssh or a `ProxyCommand` does not outlive it.
- **One status line** (H4). Each state is printed once, when it changes:
  `connecting to <server>…`, `connected to <server>: <address>` (the remote command and
  the agent route only the first time), `reconnecting to <server>: <why>` (ssh's
  reason, or "the network changed, and the connection to <server> stopped answering"),
  `reconnecting to <server> in <n> s: <why>`, `offline: waiting for a network` (ssh's
  reason left out: with no network it is noise, also when a connection closes),
  `the server closed the connection (<why>): connecting to <server> again` (the
  server's `reg-run tunnel` ended or was stopped: its exit status or signal reached
  ssh, so the path works whatever the laptop's route says),
  `the network is back: connecting to <server> again in 5 s`,
  `waiting for your key: <why>`, and on a stop `stopped: <why>` with the
  command that starts it again. A tunnel that ended silently says "the connection to
  <server> stopped answering (no reply for 15 s)", not "ssh said nothing". Each time ssh
  waits for a key to sign (a `-SK` key at once, an agent's key after 2 s of silence, so a
  plain agent key raises nothing), `connect` says "confirm the login to <server> on your
  laptop" and rings its bell (`packages` and `update` say it too). ssh
  prompts only on a terminal, so every ssh of reg-run's runs with `-v` (which ssh passes on to a
  `ProxyJump`'s ssh) for the line that shows it: the server accepted a key
  (`Server accepts key: …`); `-v`'s other lines are kept out of the reason.

No touch-free reconnect: there is no `authorized_keys` control on the trial host or its
jump host (maintainer 2026-12-17), so H5's restricted session key or certificate is
dropped; there is no WireGuard code until a server allows UDP or is ours.

**The tunnel** (`tunnel.rs`, `ssh.rs`; maintainer 2026-12-18). Before it, `connect` ran
one ssh master of its own (`~/.config/reg-run/<server>.ssh`, trial 2026-12-14, after
per-command logins and a user's `ControlMaster auto` made the layer "too unstable and
cryptic"), and `reg-run token`, the `-L` and `-R` forwards and `update`'s scripts were
its mux clients. While a master ran, `ssh -S <path> <server> sh` from any process of the
user was a shell on the data server with no login: OpenSSH has no access control on mux
clients, the folder's mode is the only check, and the path was in `ps` and beside the
token. `ControlMaster=ask` does not fix it: it asks before a new session, a forward or
`-O exit`, but `ssh -O proxy` passes a client's channel opens through with no question
(OpenSSH 9.6p1, `mux.c`, `channels.c`). Now reg-run leaves no standing, discoverable path
to a shell on the server that needs no human.

- **One plain ssh per session.** Every ssh of reg-run's is `ssh -T -v -o … -- <server>
  <command>`, its stdin and stdout piped to reg-run, its stderr read for the login's
  steps. Options on the command line, where the first value wins over the user's
  config:
  - `ControlMaster=no`, `ControlPath=none`, `ControlPersist=no`: no master and no
    control socket, the user's sharing settings included, so nothing another process
    can join.
  - `ClearAllForwardings=yes`, `ForwardAgent=no`, `ForwardX11=no`, `Tunnel=no`: no
    forward from the user's config, and no laptop agent or display on the data server
    (a user's `Host *` with `ForwardAgent` would put the agent there).
  - `PermitLocalCommand=no` (a `LocalCommand` printing to stdout would corrupt the
    stream), `RemoteCommand=none` (ssh refuses a command beside a configured one),
    `RequestTTY=no`, `EscapeChar=none`: the pipe carries only what runs on the server.
  - `BatchMode=yes`: ssh never prompts; a login that needs typing is refused ("A
    connection that stays up").
  - `ServerAliveInterval=5`, `ServerAliveCountMax=3`: a dead path ends in 15 to 20 s.

  Nothing newer than these (`SessionType`, `StdinNull`, `ForkAfterAuthentication` are
  left out): an older ssh on a laptop refuses an option it does not know. Host, user,
  port, keys and `ProxyJump` come from the user's config. Each ssh runs in its own
  process group, and the whole group is killed (`SIGKILL`) when the session ends or a
  login is given up, so a `ProxyJump`'s ssh or a `ProxyCommand` never outlives it
  holding the pipes.
- **`connect` and `packages` run `reg-run tunnel`** (`[--config FILE]`, internal). It
  connects to the runner's two sockets and `packages`' listener only: no command, no
  path from the laptop.
- **A preamble.** The command runs through the account's login shell, whose startup
  files may print (conda, module init). `reg-run tunnel` first writes one line,
  `reg-run-tunnel <RUNNER_PROTOCOL> <release>`, after a line end of its own (startup
  output need not end its last line). The laptop reads stdout byte by byte (no
  buffered byte of the first frame is lost) up to 8 KiB, skipping other lines. No
  preamble within 8 KiB is refused with the last line quoted; another protocol is
  refused as a version mismatch ("Versions").
- **yamux** (0.14) over stdin and stdout after it: per-stream windows, half-close,
  reset, and streams opened from either side. Own framing was rejected: flow control
  and half-close (`hold.rs` relies on `shutdown(Write)`) are where a small mux goes
  wrong, and `packages` needs streams opened from the server.
- **Streams by name.** Each laptop stream's first line names it: `human` or `agent`
  (relayed to that runner socket, resolved from the server's own config, so the
  laptop never names a path; the runner's peer check still sees the account; the two
  directions end on their own, so a runner's early refusal reaches the laptop while
  an upload is still being written), `session id`, `session new <laptop> <kind>` and
  `session end <id>` (the runner's stable id and a laptop session's start and end,
  passed to the runner's control socket, which answers the id, the session or `refused:
  <why>`; an answer cut short, the connection lost, is a reconnect, not a refusal;
  "Sessions"), `ping`, and `listen` (`packages`' proxy,
  below). One stream per request: there is no long-lived control stream; `connect` is
  up once the preamble is read and, at its first login, its session minted.
- **Ping and orphan.** The laptop pings every 15 s. `reg-run tunnel` ends at stdin EOF,
  and, only while `packages`' listener is open, after 45 s with no stream, so a tunnel
  orphaned by a dead path on a server whose sshd has no `ClientAliveInterval` closes
  that listener. Otherwise it waits: a laptop asleep longer than 45 s keeps its session
  (no new login) when ssh's connection survives the sleep, as H1 promises; a timer
  always on would cost a login after every sleep. So a server-side `reg-run tunnel`
  can outlive its laptop behind IAP or a proxy that keeps sshd's connection open (seen
  on the rehearsal VM: ten minutes after `packages` ended); it holds no listener and
  no streams, so it exposes nothing.
- **Exit status before the preamble.** 255 is ssh's own failure, read from its lines as
  before (a refused login or host key stops `connect`; a key that did not sign is the
  key state; anything else, a drop mid-login included, a counted retry). Ended by a
  signal: a counted retry. 126 or 127: refused, no `reg-run` on the `PATH` an ssh
  command gets ("Hosting on the trial server"). 2: refused, a server `reg-run` with no
  `tunnel` command, "run `reg-run update <server>`". Any other status: refused, with
  the remote's stderr. A refusal is never a retry that asks for another touch. After
  the preamble, any end is a reconnect, also when the remote printed the preamble and
  ended before `connect` looked again: the preamble is read before the exit is judged.
- **One `connect` per server.** A second `connect` to the same server is refused while
  the first runs (a lock on `<server>.lock`). The laptop folder holds the session's
  tokens, the address file and that lock; no socket and no connection. It must be the user's own
  and closed to others (mode 0700). Once the runner first answers through the tunnel
  (a login made), `connect` writes the address file and takes a second lock,
  `<server>.ready`, for its whole run. Other commands (`packages`' previews and push,
  git's credential helper) send a token to the address file's port only while that
  lock is held, read twice around the lock check, with no default port: an address
  file from an earlier `connect` may name a port another program holds now. A command
  that borrows `connect` checks again before each request with the token (after
  `packages`' y/N too) and stops, sending nothing, if `connect` stopped or moved.
  A `git push` needs `connect` running: git asks its
  credential helper only after a refusal, so nothing of reg-run runs before git
  connects, and with no listener git says `Failed to connect to 127.0.0.1 port 7650`
  (COS, 2026-12-15: no push wrapper).
- A command's failure over ssh says what ssh or the command printed, never only that
  it failed.
- `connect` refuses to start where a server config is found or a `reg-run serve` of the
  user's runs: "connect is the laptop's command" (run on the server it tried to ssh to
  itself).

What dropping the master buys depends on the login:

| Login | Can a local process get a shell with no human, master or not? | What dropping the master buys |
| --- | --- | --- |
| Plain key in ssh-agent, or a key file with no passphrase | Yes (`SSH_AUTH_SOCK`) | Little: the footgun goes |
| Kerberos ticket, short-lived certificate | Yes, while valid | No shell after it expires or is removed (a master outlived both) |
| Agent key added with `ssh-add -c` | No: each signature asks | The door closes |
| Secure Enclave / Touch ID agent (Secretive; 1Password's SSH agent) | No, if the agent asks on each use | The door closes, as for `ssh-add -c` |
| FIDO security key (touch) | No: each login asks | The door closes |
| Password, one-time code, push, PIN | No: each login asks | Not supported: `connect` refuses such a login |

And what each supported login costs:

| Login | Per connect or reconnect (twice through a jump host that asks too) | Reconnect with nobody at the laptop |
| --- | --- | --- |
| Key in ssh-agent | nothing | yes |
| Kerberos, short-lived certificate | nothing while valid | yes while valid |
| Agent key with `ssh-add -c` | one confirmation (the agent's prompt) | tried on Enter, a wake or a network change |
| Touch ID agent (Secretive, 1Password) | one Touch ID | tried on Enter, a wake or a network change |
| Security key, touch | one touch | tried on Enter, a wake or a network change |

**The no-touch limit** (maintainer 2026-12-18). A login that needs no human (a plain key
in ssh-agent, a key file without a passphrase, a Kerberos ticket, a short-lived
certificate) gives any process of the user a shell on the data server, whatever reg-run
does. A hostile process of the user can also change `~/.ssh/config` or replace `ssh` on
`PATH` and ride the human's next login; the threat model is accidents and opportunistic
agents (maintainer 2026-12-15). For a data server the docs recommend a login that asks
on each use:

- a FIDO security key (touch);
- a macOS Secure Enclave / Touch ID agent, Secretive or 1Password's SSH agent, set to
  ask on every use (Secretive chooses per key at creation; 1Password by default lets an
  approved application use the key until it locks, so other processes of the same
  terminal may sign with no prompt);
- `ssh-add -c` for a key in ssh-agent.

They also say not to set `ControlPersist` (with `ControlMaster auto`) or `ForwardAgent`
for the data server, which recreate the problem outside reg-run, and to keep agents
inside the box. A `ProxyJump` hop's own ssh reads the user's config for the jump host,
sharing included: a master there is one to the jump host, not to the data server.
Optional hardening where a server allows it: `reg-run tunnel` as the forced command of a
restricted key or certificate (`authorized_keys` or a CA, which the trial host does not
offer).

**`reg-run wait <run>`** polls with short requests and reconnects after a dropped connection
or laptop sleep. Exit codes:

- 0: `approved`, and the package is installed; or `finished`, with nothing to install
  (the manifest is left alone);
- 10: any other final status (printed);
- 11: the run awaits review (printed); rerun `wait` to go on waiting;
- 12: no answer from the runner for ten minutes (transport);
- 13: the package failed verification; nothing installed.
- 14: the runner's status answer is not the contract; nothing shown or installed.

A runner of another protocol ("Versions") stops it at once with exit 2, never after
ten minutes of retries.

On `approved` it downloads the package, checks each file against `receipt.json` and the
receipt against the approved SHA-256, then installs it atomically into `results/<run>/`
(a temporary folder and a rename). Rerunning it installs anything missed; an installed
package that verifies is left alone. The installed receipt carries the gate's
suppression record, by which the research skill reports the gate's nulls as suppressed
("Docs this changes").

It then records the run in `results/manifest.json`, which the project commits: the
record of which approved runs its results come from, holding no value (maintainer,
2026-12-11). The file is `{"format": "reg-run/results-manifest", "format_version": 1,
"runs": [...]}`, each run its `run`, `job`, `commit` and `receipt_sha256` as the
release gives them (the release's `Reg-Run-Job` and `Reg-Run-Commit` headers, beside
the receipt's), sorted by run, one entry each. It is made when missing, written through
a rename, and left as it is when it already holds the run, so a rerun changes nothing.
Two `wait`s take turns on a lock, `results/.lock/manifest`, from the read to the
rename; the lock and the temporary file live in that folder, which a project's
`results/*/` ignores. A manifest that is not valid stops `wait` before it waits (exit
2), and a run installed but not recorded is recorded by a rerun.

**`reg-run local <job>`** is the mock run:

- it refuses to start without `.regkit/mock-data/`, pointing to the `mock-data` skill;
- it runs on a read-only copy of the files git would commit (tracked and untracked, not
  ignored), so a job that writes into its own source fails here as on the server; the
  working tree's library (`[environment] library`, git-ignored) is linked at its own
  path in that copy, as the server places the built one; the library itself stays
  writable, so a job that writes into its library passes here and fails on the server
  (`simplify:`, a copy each run costs too much); a copy that already holds something
  at that path (a committed library) is refused, as on the server;
- `validate` with no data if the job has one, then the job with
  `REG_DATA=.regkit/mock-data`, no `REG_MODE` (unset is mock), an empty temporary cache
  folder (a kept one with `--keep-cache`, below),
  `REG_OUTPUT=.regkit/output/` where `runner.toml` declares `output = true` (made if
  missing, kept between runs, git-ignored) and, for
  an exporting job, a temporary staging folder and the mock keys in `.regkit/keys/`; a
  job with `export = false` gets no staging or keys, needs no `reg-export-gate` on
  `PATH` (the lookup comes after reading `runner.toml`), skips the checks and the gate
  below, and ends `finished`;
- with `--keep-cache`, `REG_CACHE` is `.regkit/mock-cache/<cache name>/` (the job's
  `cache`, else its own name, as on the server), made if missing and left after the run,
  so a mock run can test that a second run skips finished targets. The default stays
  empty. The kept cache holds mock results and serves only mock runs: every
  `reg-run local` run is mock, a server run's cache is in the runner's state folder, and
  `run.R` keeps its stores in `.regkit/targets/`. `.regkit/mock-cache/` holds its own
  `.gitignore` (`*`), so the cache stays out of the snapshot and of commits even where
  the project's `.gitignore` does not cover it. Unlike the server's it is not kept per
  branch, and nothing locks it: two runs at once on one cache can damage it
  (`simplify:`). Deleting the folder starts over;
- before anything runs, `reg-export-gate check-config` on the pinned schema and policy
  (below), so a stale gate stops in seconds, not after the job: a refusal (exit 10)
  shows the gate's findings and is `gate_config_mismatch`; a gate older than the
  command (its usage error, exit 2) or any other end cannot start (exit 2). Both name
  the gate's executable path and say where to update it;
- after that check, the gate's `stock --out` into the run's scratch folder: when
  `[gate]` pins a stock file of an older version than the gate on `PATH` ships, a
  warning on stderr ("runner.toml pins policy aggregates-min10 version 6; the gate on
  PATH ships version 7: re-pin before submitting"), the `project_behind` an updated
  server would give, seen at mock time; a gate that cannot write its stock files is
  left unsaid;
- then the gate: `reg-export-gate` from `PATH`, with the project's pinned copies of the
  schema and policy at `src/<name>.schema.json` and `src/<name>.policy.json` (the names
  `[gate]` gives), each checked against `[gate]` as the server checks its own files,
  and `HEAD` as its source: the copy may hold uncommitted files, so a mock run's
  receipt names the commit the work stands on, not exactly its files (it is never
  released), and a project with no commit yet cannot start;
- it prints the status the server would give as its last stdout line and exits 0 for
  `awaiting_review` and `finished`, 10 for any other status, 2 when it cannot start; the job's and the
  gate's output show on the terminal (it is mock), and the gate folder is kept in the
  system's temporary folder, its path on stderr;
- `validate` and the job get the environment the server gives (`engine::base_env`):
  nothing of the caller's but `PATH` (the server's is its config's) and the locale,
  `HOME` and `TMPDIR` in the run's scratch folder, and `REG_CPUS` (trial, 2026-12-15:
  a package found through the caller's environment passed here and failed on the
  server). The caller's R user library, `R_LIBS*`, `~/.Renviron` and `~/.Rprofile`
  are then out of reach, as on the server. R's own and site libraries cannot be
  hidden by the environment (CRAN's R on macOS installs a package in its own for an
  admin account; Debian's R names a site library in its startup files), so a project
  with a lockfile is warned, before the job, of each package in them that is neither
  base, recommended nor in the lockfile; the server builds only the lockfile's. Ctrl-C stops the job's process group and the run is `cancelled`;
- after the gate it reads the gate's report (`caps`, and each file's `staged_bytes`,
  `rows` and `written_bytes`) and warns of each file past a tenth of the byte or row
  cap in effect, with its share of the cap: mock data can hold a tenth of the real
  combinations, so a mock file at a tenth of a cap can be refused `too_large` on the
  server (trial, 2026-12-15). A report with no caps or no files gives none.

Since value rules suppress and only structural rules refuse, a mock run that passes
predicts a real run that passes; which cells are suppressed differs between the two, by
design, since it depends on the real cell sizes. Mock keys give mock noise.

### Versions

Every tool runs at the latest release, and `reg-run` refuses on a runner-protocol
mismatch (rulings R2 and "always latest", installer plan round 8).

- **`RUNNER_PROTOCOL`** (`protocol.rs`) is one number for everything the laptop's or
  box's `reg-run` and the server's must agree on: the human and agent APIs, the release
  package, `reg-run tunnel`'s preamble and streams, and `packages`. It is bumped on
  any change the other side would misread. The agent route's cancel bumped it to 5;
  laptop sessions (the tunnel's `session` stream in place of `token`, the human API's
  browser-only decisions) shipped in the same release under 5. Reading the runner's
  stable id (`session id`) for `packages`' lock bumped it to 6. `packages` asking instead
  of always draining (`GET /hold`, `POST /hold` modes and running-run list) and queued
  runs' `wait_reason` (`STATUS_VERSION` 5) shipped together under 7. The status
  answer's job `message` (`STATUS_VERSION` 6) bumped it to 8. `submit --cache` and the
  status answer's `cache` and `job_started` (`STATUS_VERSION` 7) bumped it to 9.
- **The tunnel's preamble** (`reg-run-tunnel <protocol> <release>`) carries the
  server's protocol and release. `connect` and `packages`' own tunnel check it before
  any relay and stop at once: no git, UI or agent route over a mismatched runner. One
  release bumped the protocol to 4 for both the tunnel and the output folder's new
  `finished` status and `$REG_EXPORT` rename (`STATUS_VERSION` 4 with it). A new
  laptop against an old server gets exit 2 (no `tunnel` command), which says to run
  `reg-run update <server>`. The laptop sessions bumped it to 5 (the `token` stream,
  the runner token and its `/login?token=` went): a laptop and a server on either side
  of it refuse at the preamble. A laptop from before the tunnel runs `reg-run token`,
  which the server no longer has: update reg-run there.
- **Headers both ways.** Every `reg-run` request carries `Reg-Run-Protocol` and
  `Reg-Run-Version`; every answer, a refusal included, carries the server's. The agent
  socket requires the request header on every route but `/git/*`, so a client from
  before the check is refused, not served. The human socket refuses a request that
  names another protocol; a browser and git send none. The refusal is the closed
  `{"error": "version_mismatch"}` (409), with the server's release only in the header.
- **The client** treats an answer that names another protocol, or none, as fatal, and
  so the closed `version_mismatch` refusal even under matching headers (a relay
  dropped the request's header): `submit`, `packages` and `wait` stop at once (`wait`'s
  last note request too), and `connect`'s probes stop it; only
  transport errors are retried. `submit` makes a read-only request
  first, so a runner of another protocol never records a run the client then refuses
  to read. The message names both releases and which side to update.
- **Exempt:** `reg-run update`, which reads the server with shell commands alone.
- **Not checked:** the preamble names the protocol of the executable ssh finds, not of the
  runner that owns the sockets. They differ only between a switch and a restart, which
  `update` does itself with a unit, and says to do by hand without one (Codex review
  of #2864, declined).
  The same holds for a second, older `reg-run` ahead of `~/.local/bin` on the ssh
  `PATH` (a shell startup file adding another folder first): `connect`'s
  check would see that binary's protocol, not the runner's. Keep one `reg-run` on the
  server's ssh `PATH` (update rehearsal, 0.106.0).

### Updating the server

`reg-run update <server>`, on the laptop, over one ssh session of its own running `sh`
on the server (one login for the whole update, the question included; never
`connect`'s tunnel, since it must work when the server's `reg-run` is missing or
broken). A server update needs a human (ruling R1): it refuses unless stdin is a
terminal, has no `--yes`, and needs `gh`.

The shell (`ssh.rs` `Shell`, the tunnel's ssh options) first prints a start mark on
stdout and stderr, read past up to 8 KiB of the account's startup output each (on
stdout up to the mark's offset, on stderr the bytes read before it, as read, but for
ssh's own `-v` lines and the mark with the line end before it). stderr is read as
bytes, a line that is not UTF-8 shown lossily; a step's stdout that is not UTF-8 is
an error naming the byte, never read lossily (it is parsed and hashed: the server
config). Each step then runs as `sh -c '<script>' </dev/null` (its own `set -e`,
`exit`, `trap`; never reading the command stream), its stdout and stderr in `mktemp` files on the
server, then prints a random mark of the step's own with its status on stdout and a
mark on stderr; a step ends when both are read. A file that cannot be read back ends
the shell before the step's mark, so no status is read for output lost. Since a step writes to files, a
dropped connection does not stop it halfway. Rejected: one login per script (up to
12), and a short-lived master during the update (a socket again, while it runs).

1. **Both sides.** The latest release from `gh release view --repo …`. From the server
   (shell only): `uname -sm` (Linux x86_64 or aarch64), `~/.local/bin/reg-run
   --version`, where that path links, the rollback record (step 5), the `systemd --user` unit (`LoadState`,
   `KillMode`, `ExecStart`, `Environment`, `EnvironmentFiles`, with `XDG_RUNTIME_DIR` defaulted as systemd
   does, since a non-interactive ssh command may lack it), and the config `serve`
   reads, without guessing from environments (#2959 review). A running unit: the config
   its main process (`MainPID`) runs with, read from `/proc` as the server commands read
   it ("The config folder"); an `ExecStart` `--config` that names another (a
   `daemon-reload` without a restart) stops it. A stopped unit: its absolute `--config`,
   else the default the account's ssh commands resolve (`REG_RUN_CONFIG`, else the
   folder rule); a stopped unit whose `Environment=` names `REG_RUN_CONFIG` or
   `XDG_CONFIG_HOME`, or that has an `EnvironmentFile`, stops it, and so does a runner
   started by hand beside the stopped unit. So a stopped runner with a non-default
   folder that is not set in the ssh environment needs `--config` in its `ExecStart`.
   With no unit: the running runner's (runners that read different configs stop it),
   else that default. A relative `--config` stops it. The account's variables are
   refused with a line break in them; the `/proc` fields travel as hex.
   The config is parsed and validated as `serve` does (an
   error never quotes the file). Only a host without systemd or a unit systemd does
   not find (`LoadState=not-found`) is run by hand; a failed inspection or any other
   state stops it. A unit that runs another binary than `~/.local/bin/reg-run`, or
   whose `KillMode` is not `process` (a restart would kill running jobs), stops it, as
   does a systemd host whose ssh `PATH` has no `systemctl`, and a `~/.local/bin/reg-run`
   that is missing or does not run (`--rollback` accepts it). A server whose reg-run is
   already on the latest release still has the release's gate downloaded and verified
   (alone) before the pin is compared with it; only when they differ does it ask, copy
   and pin the gate and reload (step 6), else the server is left alone. The pin is
   read from the config's state folder; a server with none yet (a first pin) shows
   gate `none`.
2. **Download and verify.** The target's `reg-run`, the gate (its version read from the
   asset name) and `SHA256SUMS` with `gh release download --repo …`, into a temporary
   folder; each checked against `SHA256SUMS` and with `gh attestation verify`. A missing
   asset means the release is still uploading. The check reaches the Sigstore TUF hosts
   and GitHub's attestation storage, `tmaproduction.blob.core.windows.net`; a laptop
   behind an egress allowlist must allow them all (the plugin README names the hosts).
3. **Confirm.** One line, "reg-run A → B, gate X → Y" (a part that stays has no
   arrow), the package warning below when the runner restarts, and when the gate moves
   one line that a run awaiting review under the old gate is then `gate_changed` and one
   that a project pinned to another stock version than the new gate ships must re-pin
   (`project_behind` at its next start; `update` cannot list the new stock files first,
   since the server's gate does not run on the laptop). Then one y/N; nothing changes before the yes, and Ctrl-C is a no. Nothing else is printed before the question.
4. **Copy.** The binaries that change to `~/.local/lib/regkit/<version>/`, sent as
   base64 here-documents of 1 MiB each (delimiter `_REG_RUN_`, outside base64's
   alphabet) appended to a temporary file of the copy's own (`mktemp` in that folder,
   so two updates never share one), so neither the shell's stdin buffering nor a small
   `/tmp` matters; the server checks it against its SHA-256 (`sha256sum -c`) before
   the `chmod` and the rename, and a failed copy removes only its own file (a dropped
   connection may leave it).
5. **Record, switch, pin and restart.** The server is read again: the config path, its
   SHA-256, the pin, the unit, the binary and the rollback record must be what was
   validated before the question, else it stops and asks for a rerun. On a first update
   the binary in place is copied to its release's folder (staged beside it, renamed and
   compared; an earlier copy is reused only when it is an executable file with the same
   bytes). Then, before any switch, what the update replaces is written to
   `~/.local/lib/regkit/previous` through a rename: the reg-run target and its release
   when reg-run moves, the old gate's binary and version when the gate moves and one
   was pinned. An update that replaces neither (a first pin) removes the file, so no
   older record outlives it. A failed write stops it with nothing switched. The switch,
   the pin and the restart (or reload) with its check are then one step, so a dropped
   connection cannot stop between them; each action prints `step=<n>` first, so a
   failure names its action. A guard runs in the same step before the switch, and again
   before the restart: the unit still runs `~/.local/bin/reg-run` with
   `KillMode=process`. A package install in
   progress is not checked for, but see below. `~/.local/bin/reg-run` is pointed at
   the new binary with a temporary link and `mv -f -T` (one rename), refused unless
   the target is an executable file, so neither the switch nor the rollback leaves a
   broken link; the switch runs in a subshell (its `cd` stays there) checked whole
   (`set -e` does not stop inside an `&&` chain), so a failed link stops the step.
   When the gate moves, the new reg-run pins the new gate (`reg-run gate
   pin`), which installs its stock files; `update` prints the pin's stock line, each
   version change shown. Then `systemctl --user restart reg-run`, which reads the pin, and under `set
   -e` (a failed restart stops there, with systemctl's error), a second later, the
   check: the unit is still active, has a main process, and that process's executable
   (`/proc/<pid>/exe --version`, printed as a `running=` line) is the release switched
   to. It prints "running reg-run B, gate Y", or fails. Without a unit it says to restart by
   hand. Any failure after the record says what may have changed and ends with `To
   undo: reg-run update <server> --rollback`.
6. **Gate only.** On a server already on the latest release whose pin differs from the
   release's gate, the same steps with the gate alone: the record names the old gate,
   the runner is reloaded (`systemctl --user kill -s HUP --kill-who=main reg-run`) and
   checked, or started when there was no pin, since `serve` does not start without
   one; without a unit it says to do so by hand. The gate move is part of every
   update, not an option: a runner is built for its release's gate (0.106.0 calls
   `check-config`, which 0.11.0 lacks).
7. **Undo, then connect.** On success `To undo: reg-run update <server> --rollback`
   (when there is a record), then `reg-run connect <server>` after a restart, which the
   old runner refused (`version_mismatch`).

**Rollback.** `reg-run update <server> --rollback` puts back what the record names, as
step 5 makes a change: the same reads, y/N and warnings, the reread, the guarded switch
to the recorded target, the old gate pinned by the reg-run then in place (the previous
one, known to run; the new one may not), the restart (a reload when only the gate
moved) and the check. It needs no working reg-run in place (an update that broke it is
what it is for) unless only the gate moved, since that reg-run pins it; the recorded
gate binary is checked to be there before the switch. The record is read fail-closed:
an unreadable file, an unknown, repeated or empty key, a path without its version or a
record naming nothing stops it as damaged, never as "nothing to roll back to". Only
after the check is the record removed, so a failed rollback is rerun and a second one
says there is nothing to roll back to. One previous release is enough: an update
overwrites the record, and there is no `--to` mode. The old reg-run writes its own pin
and stock list; the old stock files are still installed.

**Rolling back to 0.121.0, the last release with per-branch caches** (steps, no
compatibility code). That reg-run refuses the run-record fields `cache_at_submit`,
`cache_folder`, `earlier` and `job_started`, which this release writes into every record
it saves. With no run queued or running and the runner stopped, remove them (`jq`
needed) before `update <server> --rollback`:

```sh
for f in <state>/runs/*/run.json; do
  jq 'del(.cache_at_submit, .cache_folder, .earlier, .job_started)' "$f" > "$f.new" && mv "$f.new" "$f"
done
```

It then uses `<state>/caches/` again, not `stores/`.

**Rolling back to the last release before output folders** (0.115.0; steps, no
compatibility code). Rollback goes one release back, so this applies to that release alone. That reg-run refuses unknown fields in the server
config (a project's `output`) and in run records (`output` and `export`, which this
release writes into every record it saves, a record of an older run that retention
rewrote included), and needs `schema` and `policy` on every project; one such record or
project stops its start. Before `update <server> --rollback`, on the server, in this
order:

1. Pause submissions: stop the agents, and keep one human `reg-run connect` open for
   the run list.
2. Cancel every queued or running run, or wait for it, until a refreshed run list
   shows none queued or running, cancelled ones included: a cancel returns while the
   job may still write for up to 5 s before it is killed. Stopping the unit does not
   stop a running job (`KillMode=process`), and step 5 would move its folder from under
   it. Then close the connection.
3. Check that `jq` is installed (`command -v jq`; step 5 needs it), then stop the
   runner: `systemctl --user stop reg-run`.
4. In the server config, remove every project's `output` line, and give every project
   both `schema` and `policy` (or remove a project that has none: it has no exporting
   job). The output folders stay on disk, untouched. 0.115.0 ignores `XDG_CONFIG_HOME`
   and looks for `~/.config/reg-run/server.toml`: a server whose config is found
   through `XDG_CONFIG_HOME` gets an absolute `--config <path>` in the unit's
   `ExecStart` (then `systemctl --user daemon-reload`), and `REG_RUN_CONFIG=<path>` for
   the older server commands (`reg-run gate pin` and the rest, in the ssh environment).
5. Move aside every run this release wrote. The loop skips folders without a
   `run.json` and stops at a `jq` error or a failed `mv`:

   ```sh
   cd <state>/runs && mkdir -p ../runs-aside && for d in */; do
     d=${d%/}; [ -f "$d/run.json" ] || continue
     jq -e 'has("output") or has("export")' "$d/run.json" >/dev/null
     rc=$?
     if [ "$rc" -eq 0 ]; then mv "$d" ../runs-aside/ || break
     elif [ "$rc" -ne 1 ]; then echo "jq failed on $d (exit $rc)" >&2; break; fi
   done
   ```

   Those runs are gone for the old runner (their exports can no longer be approved or
   released there); keep the folder until the server moves forward again, and do not
   move it back under a runner that has made runs since (run ids are reused).

Then `update <server> --rollback` starts the old runner. The laptop and each agent need
the matching older client too: `update` works across versions, `connect` does not (the
runner protocol differs), so do not `connect` with the newer client. A project branch
that uses `export = false`, `output = true` or no `[gate]` ends `job_not_found` there.

`update --rollback` checks none of this. Without step 4, the old reg-run refuses the
config (`unknown field output`, or a missing `schema`) and `update` returns before the
restart; without step 5, the restart fails (`unknown field output`) and the unit stops.
Either way it ends with `To retry`, which succeeds once the steps are done. `simplify:`
not rehearsed on a test VM; rehearse it before a rollback on a server with users.

**Moving a server to stock files** (once, no shim). After the update that brings them,
the existing path config keeps working. By hand, in the server config, replace
`schema = "<data-root>/gate/aggregates.schema.json"` with `schema = "aggregates"` and the
policy path with `policy = "aggregates-min10"`, reload (`systemctl --user kill -s HUP
--kill-who=main reg-run`), check with a submission, and remove the hand-copied files in
`<data-root>/gate/` once a run passes.

**No package install across an update.** The package hold lives in the runner's
memory, so a restart forgets it. The open package listener holds the queue of the new
runner ("Package installs"), but two cases escape it: a `reg-run packages` that received
an idle hold and has not yet opened its listener, and a rollback to a runner older than the
listener check. Both commands are typed by one human on one laptop, so `update` and
`--rollback` say, before the question, to start no install until they finish, rather
than carrying the hold across the restart (#2864 review, round 3).

## Package installs (process backend)

The per-project package tunnels are replaced by `reg-run packages`, run by a human
on the laptop:

1. It shows the packages of the lockfile that changed since the last synced environment,
   and each git source (package, URL, pinned commit), and asks for approval. Before
   that, a commit the runner's repository lacks is pushed from a local clone, after its
   own approval.
2. If no run is running, it takes the queue hold as before and proceeds at once. If
   runs are running, it lists them (id, project, state), states that installing now opens
   a route from the server to the package hosts while they run, and asks: **continue
   now**, **wait** until they finish (taking the queue hold until idle), or **stop**. A
   non-interactive call (no TTY) waits. On **continue now**, no queue hold is taken: live
   runs keep running and queued runs start as usual, while any run whose environment this
   sync is building waits for it (at submission and in the queue, so there is no
   `env_missing` race).
3. It starts a proxy on the laptop that allows CONNECT only to the package repository's
   hosts (server config) on port 443. Its tunnel's `listen` stream makes `reg-run
   tunnel` listen on the server's `127.0.0.1:7652`, each connection there a stream to
   that proxy, and the runner runs one `rv sync --locked` for the commit's lockfile with
   that proxy. Only `rv sync` gets the proxy, and the listener lives only for the sync.
   No GitHub route: git dependencies come from the runner's own repositories.
4. It records the environment key and releases its install slot (and queue hold, if one
   was taken), also if any step fails. Closing the `listen` stream closes the listener
   and its connections, and the server answers `closed`; the slot is released only after
   that answer (with none it is not released, and the listener ends with the tunnel).

**Accepted risk of installing beside live runs** (maintainer ruling, 2026-12-21).
Environments are per key, read-only and kept, so an install cannot disturb a running
job's environment; the only risk of continuing while runs are live is that the loopback
listener on `127.0.0.1:7652` opens a route from the server to the configured package
repository hosts while a job has access to row-level data. Under the accident threat
model (2026-12-15) — where jobs are not hostile and only `rv sync` receives
`HTTPS_PROXY`, the listener lives only for the sync, and the proxy allows `CONNECT` only
to read-only package repository hosts (never upload-capable hosts) — the maintainer ruled
that this risk is accepted when the human explicitly chooses to continue after seeing
which runs are running.

**Preview first, then a login of its own** (maintainer 2026-12-18). While `connect`
runs, `packages` runs the read-only preview (and the git-source checks and push) over
`connect`'s human port and asks y/N; only after a yes does it open its own tunnel (one
login), with a human listener on a free loopback port of its own, so a `connect`
reconnecting mid-sync does not touch it. Hold and sync go over that tunnel. Without
`connect` it opens its tunnel first. "Already built" and a no cost no login; an install
costs one login, also while `connect` runs. Rejected for now: opening the listener
through `connect`'s tunnel with no login, via a laptop socket. Unguarded, any local
process could open a server listener relayed to an endpoint of its choosing while a
job runs: a path for row data around the gate. The guarded form is a socket and a
server check to save one login on a rare command.

Install scripts can still reach the package hosts, with no data read (and no job running
on a queue-holding install; on a continue-mode install, live jobs keep running under the
accepted risk above); that is accepted. The listener's port is on the server's loopback, which other
users of the machine could use for as long as the sync runs; it reaches only the
package hosts. The stronger option, building the environment on a machine with no data
and copying it over, is the container backend's plan.

A git dependency (settled with the trial project, 2026-12-09) keeps its URL and commit
in the project's files, so a mock run in the box fetches it from that URL. On the
server a human pushes it to the runner's repository of the same name
(`git_dependencies` in the server config), and the sync runs with a per-command
`url.<that repository>.insteadOf <URL>` (`GIT_CONFIG_COUNT`, `GIT_CONFIG_KEY_n`,
`GIT_CONFIG_VALUE_n`), never a global config. `rv` runs the system `git` for every git
operation (`init`, `fetch`, `ls-remote`; checked in the `rv` 0.23 source), so the
rewrite applies, and the commit is fetched from the runner's repository.
Never github.com, nor any host that accepts uploads, on a project's package `hosts`, and
no GitHub credential on the server (maintainer, 2026-12-18): the `CONNECT` proxy cannot
tell a fetch from a push, so an upload-capable host would open a way out for data.

`packages` checks each git source before its approval (#2952): the laptop reads the
lockfile's git sources (rv's `source = { git, sha }`), the environment answer names the
config's `git_dependencies` (name and URL), and `GET
/git-dependencies/<name>/commits/<commit>` (human socket) answers 204 when the runner's
repository holds the commit, else 404 `commit_not_found`; the runner reads no lockfile
for it, so it stays toolchain-blind. A source whose URL the config does not name stops
`packages` with what the server's admin adds. A missing commit is pushed, after a y/N,
from the clone `--git-source <package>=<path>` names, or a git clone beside the project
named after the package, the repository or the URL's last part, as
`refs/pins/<commit>` (which keeps it reachable for the sync's fetch), with the session's git token as
a per-command `Basic` header; with no clone, `packages` stops with that command. The new
answer field and route bumped `RUNNER_PROTOCOL` to 3.

## Hosting on the trial server (no sudo)

- The runner runs under the researcher's account. On the trial server it is kept up
  by a `systemd --user` unit with linger on, or an `@reboot` crontab entry as the
  fallback ("Open questions", 1); otherwise it is restarted by hand, and the state
  survives.
- It listens on Unix sockets in a 0700 folder, since other users share the machine.
  Socket paths stay under about 108 bytes. Stale sockets are unlinked at start.
- It is reached over the tunnel that `reg-run connect` owns ("The tunnel"): no sshd
  forwarding is needed. Review happens on the laptop.
- `connect` and `packages` run `reg-run tunnel` over a non-interactive ssh command,
  whose PATH is the system's: `~/.local/bin` and other user folders are not on it on a usual
  Linux server (Ubuntu's `~/.profile` adds them only for login shells, and `~/.bashrc`
  returns early unless the shell is interactive). Without sudo, put an
  `export PATH="$HOME/.local/bin:$PATH"` line at the top of `~/.bashrc`, before the
  interactive check: bash reads `~/.bashrc` for a command that comes over ssh. A
  `reg-run` missing from that PATH stops `connect` (exit 126 or 127). Steps, the
  environment sync included, run with the server config's `path`, never the
  account's.
- A project environment's `hosts` lists every host its package repository sends
  downloads to, not only its own. Posit Package Manager (`p3m.dev`,
  `packagemanager.posit.co`) answers a package download with a 307 to
  `rspm-sync.rstudio.com`.
- The `systemd --user` unit, with `loginctl enable-linger` (no sudo needed on a stock
  Ubuntu 24.04; the runner came back after a reboot in the 2026-12-12 rehearsal), in
  `~/.config/systemd/user/reg-run.service`, then
  `systemctl --user enable --now reg-run`. Without Linger the user's systemd manager
  stops the runner at logout, as `inactive (dead)`, which `Restart=on-failure` does not
  catch (trial feedback, 2026-12-15); `reg-run serve` warns at start where systemd runs
  and `/var/lib/systemd/linger/<account>` is missing:

  ```ini
  [Service]
  ExecStart=%h/.local/bin/reg-run serve
  Restart=on-failure
  # Stop the runner only: its supervisors and jobs outlive it, as by design.
  KillMode=process

  [Install]
  WantedBy=default.target
  ```

## Retention

- **Kept forever:** run records, receipts, approvals, every approved package, the key
  store.
- **Deleted after N days** (server config): snapshots, logs, staging and gate folders
  (an approved run keeps its sealed package and its sealed gate-time review, and a run
  with a refusal's findings its `pins/`, small, which the findings are checked against
  at each start). A run awaiting review past N days becomes `expired`.
- **A run's `tmp`** (its `TMPDIR`) does not wait for N days: it goes once `validate` and
  the job can no longer be running, however they ended, since what a killed job leaves
  there may be row-level (`describe_data.R` writes Parquet there). Nothing after the job
  reads it: the gate reads staging and the pins, and refuses a link in staging. The pass
  works from the run records, so the first one after a restart or reboot covers jobs that
  are no longer running (a lost step's `tmp` once its processes are stopped). Only `tmp`
  goes, and a link in it is removed, never followed. A removal that fails is logged and
  tried again, and the run's status is unchanged.
- **Caches:** only trial stores are removed, checked once a minute as environments are
  ("Caches").
- **Environments** (maintainer, 2026-12-11), checked once a minute under the run list's
  lock, so no run starts or fixes its environment meanwhile: a built environment goes
  when no run
  that keeps its folders uses it, no run waiting to start needs it, it is not the one
  main's commit needs, and it is older than N days (so one a human just built for a
  branch outlives the wait for its run). No environment goes while a package install holds
  the queue, nor any of a project whose need cannot be read (a waiting run's or main's
  `runner.toml` or lockfile, or main itself): a failed lookup never deletes one. An
  environment is set aside by a rename before it is removed, and a removal that fails
  is tried again, as a run's are.
- **Later:** an archive action that bundles a finished project's packages, receipts and
  approvals.

State is plain files under the runner's state folder: one JSON record per run, written
through a temporary file and a rename, and the approvals beside them. The run list
is read by scanning at start (`simplify:` an index, SQLite say, once a server holds
thousands of runs).

## Scope and order

1. **Built for the trial,** in parallel with the gate change: the core, the process
   backend, the git endpoint, the agent API, the plain HTML review, `connect`, `wait`,
   `local`, `submit`, `log`, `keys new-epoch` and `packages`. The gate change
   must land first or with it: gate 0.9.0 applying the disclosure control, `aggregates`
   version 3 and `aggregates-min10`, review flags, the `review` renderer, gate binaries
   for every platform the runner ships for, and server mode deleted (the gate's note).
   The template's key-sum helper, in its own PR, lands before the trial.
2. **The trial:** one regression-discontinuity project moves onto the toolkit's setup:
   `aggregates` version 3, truths and cell keys from the runner's key store with the
   gate's noise, staging as a target, `runner.toml`, its git dependency pushed to the
   runner, no committed results.
3. **After the trial:** the Solid review UI, hints, the multi-user scheduler features,
   the archive action, and the container backend once a Mac server
   exists.

## Decisions

Points this note decided where the spec left them open, each stated where it is made.
The maintainer delegated them, and they are accepted as stated (2026-12-09). None is one
of the open questions below.

- Runs bound to the commit through a hidden ref; a force-push or deleted branch leaves
  them running ("A run").
- One cache per (project, cache name), shared by all branches, under `stores/`; no
  choice of cache, no copying, automatic removal of trial stores only (maintainer,
  2026-12-23).
- Whole real runs serialized per project because of key writes.
- The key store layout and `keys new-epoch` arming the next run ("Cell keys").
- A new final status, `finished`, for a job with `export = false` (STEER 2, 2026-12-18).
- An unreadable `runner.toml` is `job_not_found`; an unknown project or an over-budget
  request is an HTTP refusal with no run.
- `validate` after start approval, not before.
- Only `awaiting_review` expires.
- The approved receipt SHA-256 in a response header of `/release`.
- `reg-run submit` and `reg-run packages` as command names; `wait`'s exit codes.
- Plain JSON files for state, not SQLite.
- `reg-run local` on a read-only copy of the files git would commit.
- A `review` refusal (`receipt_mismatch`, `receipt_schema_mismatch`) is the runner's own
  error on the review page, not a run status ("Review").
- The sealed gate-time review is checked against its recorded hash before each render,
  and an approved run keeps it.

Settled with the trial project: which file is the lockfile and how the toolchain
version is read ("Projects declare environment and jobs"), and how a git dependency's
URL resolves in the box and on the server ("Package installs").

## Settled while building

Accepted by the Operator with the build plan (2026-12-09), each stated where it applies:

- `reg-run local` takes the gate from `PATH` and the pinned schema and policy from
  `src/<name>.schema.json` and `src/<name>.policy.json`, checked against `[gate]`.
- The CLI shares the browser's TCP port; there is no Unix socket on the laptop.
- The `env_missing` check lands with `reg-run packages`, once the trial names the
  lockfile; until then a run needs no environment.
- The new-epoch variable is `REG_NEW_EPOCH=1` and the epoch file is `epoch` beside
  `$REG_KEYS`.
- Output folders (`$REG_OUTPUT`) and `export = false` replace the deferred upstream
  producers and `published` (STEER 2, 2026-12-18; "Output folders"). The staging
  variable is `$REG_EXPORT`, and `$REG_OUTPUT` is unset without an `output` (maintainer
  naming ruling, 2026-12-18) and, server or mock, without `output = true` in
  `runner.toml`, so an old branch's staging code, which empties the folder it is given,
  never reaches a product (review round 1).
- The job's working directory is the read-only snapshot, not a scratch folder.

Settled with `reg-run serve` (human socket, queue, gate, sealing):

- Every step runs under a supervisor: `validate`, the job and the gate. A restart
  watches each one the same way, and a lost gate step runs again into a fresh
  `gate-<n>` folder.
- The gate pin names the binary's `version` beside its path and
  SHA-256 (`reg-export-gate --version` prints it), and sealing checks every receipt
  against the pinned version.
- A submission's `ref` is a branch name, resolved as `refs/heads/<ref>`. The run
  records the branch for the UI, the review's baseline and "last used by".
- The queue: a run held back by its project's running run does not hold back other
  projects. A run that does not fit the budget holds back every later run.
- Server commands take `--config FILE`, else `$REG_RUN_CONFIG`, else `server.toml` in
  the config folder ("The config folder"). The browser logs in with a one-time code
  ("Sessions").
- One runner per state folder: `serve` holds an exclusive lock on `<state>/lock`.
  A second runner on the same state would schedule from its own copy of the runs.
- A run's record names each step before the step's supervisor starts. A restart
  in between finds the step lost, never a supervisor that no record watches. A
  lost gate step runs again at most three times in all.
- Every step the runner launches (`validate`, the job, each gate attempt) carries
  `REG_RUN_STEP=<step folder>` in its environment, which whatever it starts inherits.
  The step's `spec.json` records the entry as launched and the boot's id
  (`/proc/sys/kernel/random/boot_id`). The runner stops what a job step left, however it
  ended, since the next run of the project gets the same cache, and what a lost, cancelled
  or timed-out step of another kind left. It is found by that entry, not by process group,
  since a job's background worker outlives its shell. On Linux the runner reads the
  environment of each of its own account's processes (never another account's) and kills
  those holding the entry. The step's log then says how many it stopped, and nothing else
  about them.
  - A process it cannot read (one that made itself non-dumpable, as `ssh-agent` and
    an ssh login's `sshd` session do) is named in the log. After a job that ended by
    itself it holds nothing; after a cancel, a timeout or a loss it counts as left
    (ruled 2026-12-23: the runner's account may be a human's, whose `ssh-agent`, started
    during a long job, must not hold the run). Two are neither named nor counted: one
    that started before the step, or whose parent is another account's process other
    than pid 1, as a login's session under the root `sshd` is. A step's processes have
    the step's own, pid 1 or the account's subreaper as parent.
  - A step launched in another boot left nothing; a missing boot id proves nothing.
    With no `spec.json` and no `supervisor.json` nothing was launched: the spec is
    written before the supervisor starts. A spec that cannot be read or parsed, or a
    `/proc` listing that fails, counts as left, named with the error. A process whose
    owner, `stat` or environment cannot be read for another reason than its exit is one
    the runner cannot read (above).
  - "Nothing left" takes one full pass that finds no marked process and sees none
    vanish before it is classified (a marked process may fork and exit between the
    listing and the read). An environment read without the marker counts only if
    the process is still there afterwards, alive with the same start time: one read
    as it exits can come back empty. Passes repeat while processes vanish, up to ten
    a tick.
  - A job step, and any cancelled or timed-out step, is scanned the same way after its
    supervisor wrote its end. The supervisor waits for the step's process group, so what
    is left by then has left the group (`targets`' `callr` child does). So a job
    cannot leave a process running, on purpose or not, one it made unreadable apart.
  - The run stays `running`, so its project and budget stay taken, until then, also for
    a job that exited 0, which then goes on as usual. A cancelled or timed-out run then
    ends as such. A lost gate attempt runs again and anything else lost is `interrupted`.
  - A job that clears its environment for a child escapes this; the container backend
    is the stronger guard. Elsewhere, where no server runs, the job's process group
    is killed if its leader still runs.
- A submission is acknowledged only once its record is written.
- A reload is refused when a queued run needs more than the new budget, since that
  run would hold back the queue forever.
- Git requests and responses are held in memory, capped at 256 MiB
  (`simplify:`; stream them if a project's repository nears the cap).

The server config, in the shape it is validated against:

```toml
state = "<data-root>/reg-run"       # absolute; fixed while the runner runs
path = "/usr/local/bin:/usr/bin:/bin"
retention_days = 90

[budget]
cpus = 32
memory = "200G"

[projects.<name>]
schema = "aggregates"                # a stock name, or an absolute path to the admin's file;
policy = "aggregates-min10"          #   both or neither (neither: no job exports)
data = "<data-root>/<name>"         # the one data folder, $REG_DATA
output = "<data-root>/<name>-output" # optional: the output folder, $REG_OUTPUT where
                                    #   runner.toml declares output = true
start_approval = true               # the default
reviewers = ["<account>"]

[projects.<name>.environment]       # where the project has one
toolchain = "R 4.4.2"
sync = ["rv", "sync", "--locked"]
library_var = "R_LIBS"
hosts = ["p3m.dev", "rspm-sync.rstudio.com"]  # and every host it redirects to
```

Settled with the agent socket and start approval:

- The agent socket serves `POST /runs`, `GET /runs/<id>`, `POST /runs/<id>/cancel` (its
  own run, before `awaiting_review`; "Cancel") and git. It has no page or approval.
  It refuses any request that carries an Origin or a Host that is not loopback, so
  the agent route must present a loopback address.
- `start_approval` is set per project in the server config and is on unless the
  config turns it off. Turn it off when nobody reads the code before a start: an
  approval nobody reads guards nothing. What stays without it is the gate, the human
  review of the export before anything leaves, logs that are never released and, on
  the next server, a VM per run. Keep it on for a server shared with others, or a
  project whose code a steward checks (trial round 4).
- The start-approval page diffs the run's commit against the commit of the
  project's run that started last (the whole tree for a project's first run), up to
  2 MiB. It lists the paths `export-ignore` leaves out, folders included, read with
  `git check-attr --source`, which needs git 2.40 or later on the server. A file that
  an `export-ignore` change lets in since that base is shown whole, since the diff
  would show only the attribute change. When git cannot give the diff or the list,
  there is no page and so no start.
- `reg-run submit` and `reg-run wait` read the runner's address from `$REG_RUN_URL` (the
  box, or an agent on the laptop; `$REG_RUN_TOKEN_FILE` beside it names `connect`'s token file, whose human token it
  sends only while that `connect` listens at `$REG_RUN_URL`).
  Unset, they fail saying what to set: on the laptop `connect`'s agent address,
  `http://127.0.0.1:7651` by default (`--agent` changes it). The address belongs to a
  machine, so each one sets it for its agent in the user's own `~/.claude/settings.json`, or
  for one project in its git-ignored `.claude/settings.local.json`, never in the committed
  settings (maintainer, 2026-12-21; the user's own file first, 2026-12-23). No file in the config folder is read: it
  holds the session's tokens, which the agent's deny rule keeps it out of, and the agent
  address needs no token (maintainer, 2026-12-21; supersedes 2026-12-18, #2938). The
  session's tokens (`.token`)
  are for the web app, the human git remote (`remote`, `credential`) and `packages`
  (`/projects/<p>/environment`) alone; only `packages` opens reg-run's own connection when
  `connect` is not running. A 401 or 403 (the human address) stops `wait` at once, saying
  so. It prints one line when it starts retrying.
- `submit` reports a run that is final at submission (exit 10, as `wait`): for
  `gate_config_mismatch`, the same `Mismatch::explain` text as the run page and `wait`
  (which file, where the server takes it from, both SHA-256s or both versions, which side is
  behind and what to do: re-pin `runner.toml` `[gate]`, or `reg-run update <server>`); for `env_missing`, that the lockfile
  changed or no environment is built yet, and `reg-run packages <server> <project> <ref>`
  then a new submission (#2953). One function, `project::explain`, gives both texts to all
  three, each printed as a `<status>:` line (`wait` has no project or ref in the status
  answer, so it prints them as placeholders).
- Every human decision (start, reject, cancel) is answered only once recorded.

Settled with review, approval and release:

- The server config names each project's `reviewers` (accounts) and a top-level
  `retention_days`.
- The review page is `/runs/<id>/review`, rendered by `reg-export-gate review` each
  time it is shown. `?flagged=1` shows flagged rows only. The page links the commit
  and diff (the start page) and the logs (`/runs/<id>/log`, `no-store`): `validate`'s
  stderr and the steps it listed (`validate/steps.txt`), the job's and each gate
  attempt's. A run with none says why in one line: retention removed them, it ended at
  its status before a step ran, or it has not reached one yet.
- An approval names the receipt SHA-256 the page showed; another one is refused
  (`stale_receipt`). The sealed files are checked before it is recorded. Approvals
  are numbered in the order they are made, which gives the baseline and the release
  index.
- `GET /runs/<id>/release` answers `not_approved` (409) before approval, and
  `package_mismatch` (500) when the sealed bytes are not the approved ones. Otherwise
  it serves `application/x-tar`, with the approved receipt's SHA-256 in
  `Reg-Run-Receipt-Sha256` and the run's job and commit in `Reg-Run-Job` and
  `Reg-Run-Commit` (what the release index already lists). The package is ustar,
  entries in receipt order then `receipt.json`, mode 0444, owner 0, time 0, written by
  the runner itself (no tar dependency). Sealing refuses a receipt listing a name the
  package cannot hold.
- Retention keeps `run.json` for every run, plus `sealed/`, `gate-review.json` and
  the pinned schema the render needs for an approved one; everything else in a run's
  folder goes, and a removal that fails is tried again. The window counts from the
  run's last status change.
- A rejection may carry a note for the agent (below).

Settled with the agent API and `wait`:

- The agent API's types and its OpenAPI document are `src/api.rs`, committed as
  `openapi.json` (`scripts/gate.sh regen` blesses it). Request → answer goldens are
  `tests/runner/agent_api.json`. A malformed run id or `wait` answers a fixed code,
  never the framework's text.
- `?wait=` is answered as soon as the status changes, checked every 200 ms
  (`simplify:` a notification if many agents wait).
- A note can be written on any final run but an approved one, and on a rejection.
  It must be confirmed ("no values"), is at most 2000 characters, and an empty note
  removes it. The human writes it on the run page, `/runs/<id>`. A note holding a
  number shaped like a personal identity number (`reg_core::identifier_shape`, the
  gate's own scan) is refused (`note_identifier_shape`) unless a second box
  confirms the number is not one.
- `reg-run wait` holds its requests only while a run is in progress, prints a
  final run's note, and reinstalls an install that no longer verifies.
- `reg-run wait` waits through `awaiting_start_approval`, with a stderr line that names the
  run page at first and again every 5 minutes, so a long wait never reads as a hang
  (maintainer, 2026-12-18) (trial round 4: an agent stopped there and could not go
  on). Its ten minutes without an answer are the runner's, not the run's. The agent
  tells the human to approve the start before it calls `wait`.

Settled with `keys new-epoch` and `connect`:

- `reg-run keys new-epoch <project>` writes `<state>/keys/<project>/new-epoch` under the
  project's queue lock (`queue.lock` beside it), which the runner also holds while a
  run of the project becomes queued or starts its job. That
  file sits beside the key store, not in it. The command is refused while a run of
  the project is queued or running. The next exporting run to start its job takes the request
  (`REG_NEW_EPOCH=1`) and removes it once the job has started; a run with
  `export = false` neither reads nor removes it. Every exporting run records the first
  line of `epoch` beside `$REG_KEYS` after its job as `key_epoch`.
- `reg-run session list` and `reg-run session revoke --all` ask the running runner over
  its control socket ("Sessions"); with no runner they say so. `revoke --all` says how
  many it ended.
- `reg-run connect <server>` relays `127.0.0.1:7650` to the human socket and
  `127.0.0.1:7651` to the agent socket (`--port <number>` and `--agent <address>`
  change them), both over its own tunnel. It mints its session at the first login and
  keeps its tokens in `<server>.token` in the config folder (0600, folder 0700) and the
  address in `<server>.url` beside it, which the laptop commands and `reg-run remote`
  read. It refuses addresses already taken (the human port on `127.0.0.1` and `::1`), says it is connected only once the runner
  answers through the tunnel: the UI's address (`http://reg-run.localhost:<port>`),
  opened logged in (else `reg-run open <server>` named), the `reg-run remote` command
  while the working folder has no remote named after the server, and the agent route
  (trial round 4: four lines became two or three), and opens the connection again
  after it closes ("A connection that stays up": at once, then backoff only while the
  laptop has a network; a stop on a refused login or host key, a wait for a human on a
  key that did not sign). Every 30 seconds it reads the human socket's `GET /runs` (the
  runs that need a human) and says so in the terminal (and rings its bell) once per
  run and status. A 401 there stops it:
  the session ended ("Sessions"). A token file it cannot write stops `connect`, its
  tunnel with it.
- `connect` stops promptly on SIGINT, SIGTERM or SIGHUP (a launchd stop or a logout
  signals `connect` alone, not the terminal's group): no wait of it is longer than
  a few seconds, and it stops its ssh children whenever it exits, on a signal, an
  error or a panic.
- A run whose commit's environment is not built ends `env_missing`, at submission
  and again at the start (a project the server config gives no `environment` needs
  none). The environment's key is the SHA-256 of the project, the platform, the
  `toolchain` label, the sync command, the library path (`runner.toml`'s) and the
  lockfile's SHA-256. A built environment is `<state>/envs/<key>/`: the commit's
  snapshot as the sync left it, made read-only, and `env.json` (written last). A sync
  whose snapshot has no library folder builds nothing. A run fixes its library when
  it starts, links it at the project's library path in its snapshot before
  `validate`, and gives `validate` and the job `library_var` set to it. The server
  config refuses a `library_var` that is a job variable, `PATH`, `HOME`, `TMPDIR` or
  `REG_RUN_STEP`, which it would replace; `runner.toml` refuses a `lockfile` or
  `library` that is not plain names joined by `/`. A project never commits its
  library: before the sync, and before a run links the built one, anything the
  commit holds at the library's path, or a symlink on the way to it, is refused (`library_committed` for the sync), so neither the
  sync, the build nor the link reaches outside its snapshot or replaces the commit's
  files; after the sync the path must be a real folder. The sync's output goes to
  `<state>/envs/<key>.log`.
- `reg-run packages <server> <project> <ref>` (the server name is the laptop's ssh
  host, as for `connect`, over whose port and session it runs the preview, then a tunnel
  of its own, "Package installs"). It shows the lockfile's change
  since the project's last built environment (as `name version` lines) and asks; it then
  takes the server's install slot (`POST /hold`, with `mode`: `if_idle` when interactive
  so an idle server takes the queue hold at once and a busy one lists its running runs
  without holding, `now` when the human chooses to continue beside live runs with no queue
  hold, or `wait` when waiting or non-interactive, answering once idle or after 55
  seconds, renewed by id until idle, expiring after 30 minutes unrenewed; another
  install's slot is refused `held` with the account that holds it and the seconds it lasts
  unrenewed, which `packages` prints; `GET /hold` lets `packages` check for live runs over
  `connect` before opening its own tunnel so choosing stop costs no extra login). The slot
  records the `(project, key)` being built so a run needing it waits instead of ending
  `env_missing`. It starts the
  `CONNECT`-only proxy on the laptop behind the tunnel's listener on the server's
  `127.0.0.1:7652`, and the runner
  runs the sync (`POST /projects/<p>/environment`, naming the hold and the commit and
  key the human saw; a key that is no longer the commit's is `stale_preview`) with
  `HTTPS_PROXY` at that port. The laptop's proxy reaches each allowed host straight,
  or, when the laptop sets `https_proxy` or `HTTPS_PROXY` to an `http://[user:password@]host:port`
  proxy and the host is not in `no_proxy` or `NO_PROXY`, through that proxy with
  `CONNECT` (credentials as `Proxy-Authorization: Basic`): many company laptops have
  no other way out. The allowlist is checked first, so the upstream proxy is a route,
  never a widening. A host it cannot reach, or the upstream proxy's refusal, is
  printed on the laptop with the host and the status code (the reason phrase with
  the credential redacted; a malformed answer is not shown), and the sync gets a 502.
  The proxy tries a host twice, 2 seconds apart (a first lookup or connect fails now and
  then); a second failure ends the install: `packages` releases the hold, which stops
  the sync, and says the laptop could not reach a package host (trial, 2026-12-14: on a
  phone's connection the sync went on without an end). Ctrl-C does the same: a hold
  released while its sync runs stops the sync (`sync_cancelled`), so the next
  `packages` is not refused `held` by the one stopped. A sync stopped this way, or at its
  time limit, may have left a process outside its group: the sync carries
  `REG_RUN_STEP=<its temporary folder>`, what holds that entry is killed as for a run's
  step, and only then are the folder removed and the hold given up. A
  proxy URL with a path, a bad port or an unencoded `/` in its password is refused
  before the approval, never echoed.
  A `sync_failed` answer carries the last 40 lines (at most 4 KiB) of the sync's log,
  read from the file the runner created for that sync, never what the path holds
  after it, and `packages` prints them: package-install text from a snapshot with no data in
  it. The hold lasts through the sync and until the laptop,
  its listener closed, releases it (`DELETE /hold/<id>`, also on a failure), or two
  minutes after the sync. A git dependency's repository
  is a human's: the agent socket does not serve it.
- **A restart during an install.** The install slot lives in the runner's memory, so a
  runner restarted during an install (by `reg-run update`, a crash or a human) has none.
  With no slot in memory, the package listener itself holds the queue: no run starts while
  its port (7652) listens on the server's loopback (127.0.0.1 or 0.0.0.0), and the queue
  goes on once it closes. When a continue-mode install is in memory (`hold_queue =
  false`), its open listener does not hold the queue. On Linux the runner reads the IPv4
  socket table, and an unreadable table counts as open (logged once on entering that
  state); elsewhere it probes the port by binding it (#2864 review, round 2).

## Open questions

Open until answered on a real server; the design does not assume an answer.

1. **Lingering services on the trial server.** Answered (2026-12-09).
   `loginctl enable-linger` ran without error (the maintainer is confirming
   `Linger=yes`), so a `systemd --user` unit is the expected way to keep the runner up;
   a user crontab is usable, so `@reboot` is the fallback. Its Unix-socket
   forwarding question is closed as no longer needed: the tunnel needs no sshd
   forwarding ("The tunnel").
2. **Whether the agent route passes long-held responses and large or chunked POST
   bodies.** `?wait=` long polls depend on the first; if it does not, `reg-run wait`
   uses `wait=0` and polls. `git push` depends on the second; git's `http.postBuffer`
   avoids chunked bodies up to its size. Proved with a synthetic push before relying on
   it.
3. **The trial server's glibc against the release builds.** Answered (2026-12-09):
   glibc 2.39, so the Ubuntu 24.04 builds fit, and the server is x86_64: the existing
   Linux x86_64 builds of the gate and the runner.
4. **Interactive sessions for co-authors.** Out of v1; nothing here provides them.
5. **Policy for agent-started runs, phone review and push notifications on a future
   server.** It belongs to whoever governs that server's data. It decides the defaults
   of start approval beyond the trial and whether review stays laptop-only; in v1
   `connect` only says so in the terminal and rings its bell.

### Not checked

- `--network none` in a released `container` version (seen only on its `main`); arm64
  Linux coverage of the package repository's binaries. The container backend depends on
  both, and an arm64 server's environments on the second.
- Whether `tar_make()` exits non-zero under its default `error = "stop"`. The runner
  reads only the exit status, so the template's own exit check is required either way.
- Whether a project's `rv sync` fails offline today. If it does, that is the evidence
  the package tunnel is needed; the design does not depend on the answer.
- Claude Code's matching of a `//` path and a glob in `.claude/settings.local.json`
  for a config folder other than the default (project-setup step 8): from its
  documentation, not run.
- The browser login (the maintainer's Mac check): Chromium and Safari
  storing a `SameSite=Strict` cookie set on the answer to a cross-site POST from
  `file://` and sending it on the next same-site navigation; Safari's Origin on that
  POST (`null` is what `/login` takes); a `file://` page's script running in Safari's
  defaults; Safari resolving `reg-run.localhost` and keeping its cookie
  (`BROWSER_HOST`).

## Docs this changes

- **ARCHITECTURE.md** (this change): the runner is stateful and the stateless rule
  covers `reg-meta serve`; a runner release is a second path by which results reach an
  agent, beside MONA's manual export, both through the gate; the runner boundary in
  "Boundaries and oracles" and its tier.
- **Skill and template text** (described here, changed with the code):
  - `project-setup` writes `runner.toml` for a project on a runner-managed server, with
    the `[gate]` pins (`aggregates` version 3, `aggregates-min10`). Runner and skill text
    for `aggregates` cites its floor of 10, not 5. `aggregates` is the only pair it
    offers: the gate deletes `trial` and `mock-stats` (the gate's note, "One method").
  - The template: staging becomes the pipeline's last target, writing to
    `$REG_EXPORT`; the store is `$REG_CACHE`; a few lines exit non-zero if any
    target failed; the hint file is written from the store's metadata. A run is mock
    unless `REG_MODE=real`, which only the runner sets (on MONA, where a batch sets
    no variable, `run.R` is real when its data folder exists), never from `.Rprofile`
    (project-setup stops writing that line); the inputs are read from `$REG_DATA`,
    one folder, in both modes (maintainer, 2026-12-11). `run.R` stays MONA's entry
    point. The cell-key helper takes its epoch from the runner. `ck_perturb()` becomes
    the key-sum helper (each cell's true count and cell key); the p-table lookup
    moves to the gate and its policy. Staging writes truths, keys and an optional
    `review_flag`, and the minimal set: no degrees of freedom, adjusted R², model F or
    standard p-values and intervals.
  - `research`: the mock run becomes `reg-run local`; the batch on a runner server
    becomes push to `agent/<name>`, `reg-run submit`, `reg-run wait`; results arrive
    in `results/<run>/`, git-ignored, and the runner's approval records replace
    `src/approved.txt` as the baseline. A `code_error` is debugged on mock data or from
    a human's note. A `gate_refused:*` other than `setup` is the pipeline's bug, which
    the mock run shows too (a backstop finding on a real value aside), never a cell
    size; `gate_refused:setup` is a human's to look at. A null in an approved package
    that the receipt records is "suppressed by the gate", the pipeline's own nulls
    "not applicable". Standard p-values, intervals, degrees of freedom, adjusted R²
    and model F are derived after install by the skill's reporting helper, from the
    perturbed N and labelled so, and a clustered model's few-cluster t reference from
    its published `clusters`. The skill says what the agent may do (push, submit, read
    codes, a refusal's gate findings and notes, fetch released packages) and must
    never do (ask for logs, error text, screenshots or unapproved output, or drive a
    browser to the review UI). A `gate_config_mismatch` is handled by its reason:
    `project_behind` re-pins per "What changed"; `server_behind` tells the human to run
    `reg-run update <server>`; `name`, `sha256` and `unreadable` are the human's (the
    server config), never a pin edited to match.
  - Its "Other servers" text (rsync, the gate's server mode) is replaced by the runner.
  - The template's `AGENTS.md` gets a runner section beside the MONA one.
  - MONA's flow is unchanged, but its skill and template text takes the same gate
    changes: the floor of 10, suppression, the key-sum helper, the minimal set and the
    reporting helper on imported packages.

## Tests

The runner's boundary is in ARCHITECTURE.md, "Boundaries and oracles": a synthetic
project in a real local git repository, a fake job run as a real subprocess, and the
real gate.

- **Status sequences:** a `runner.toml` plus a fake job (exits with a given code, or
  writes a given staging folder) gives an expected status sequence, as data.
- **Agent API goldens:** request → response files, plus the OpenAPI snapshot.
- **Stock files:** the harness's project `p` names the stock schema and policy, so every
  status sequence runs through `gate pin`'s extraction and stock resolution against the
  real workspace gate; the expected bytes are `reg_export_gate/schemas/`, the source
  fixture.
- **The one decisive behavior at the agent socket:** before approval it serves no
  package; after approval it serves exactly the reviewed bytes. The oracle is the gate's
  own receipt for the run, not the runner's record. Fetched twice, the archive is the
  same bytes, which is the release's determinism check.
- **The tunnel:** one case runs `reg-run connect` with a stand-in for ssh that prints
  startup text with no line end and runs `reg-run tunnel` against the suite's runner;
  each port must reach its own socket (the human port asks for a session, the agent
  port answers the protocol header). The suite's runners run under another program
  name, since `connect` refuses beside a `reg-run serve`.
- **Sessions:** the guard, each credential beside the routes it is refused on (a
  decision refused to the human token and passed to the browser session, the git token
  refused on a page and taken by git through the helper, a login code used twice), and
  a new session ending the laptop's older one but not another laptop's, then
  `session revoke --all` ending both. The harness mints on the control socket and logs
  in by code, as `connect` does.

Git, socket and subprocess tests exceed the 10 s `crates/` budget, so they are their own
suite with their own tier row. The crate is a workspace member, so `cargo test
--workspace` would run them; they are an integration test target the workspace run
leaves out (`test = false`, as `reg-conformance` does), run by name in its own
`scripts/gate.sh` step inside the `rust` CI job and its 9-minute timeout.
