---
name: build-db
description: >-
  Register Research Toolkit real-seed build workflow with `reg-build`. Use for full
  real-corpus builds, curation locks, catalog and holdings diffs, verification and build
  reports. Routine TOML curation and focused tests do not require a full rebuild.
---

# Build DB

`reg-build` (`crates/reg-build`)
is the only builder; its design is in `crates/DESIGN.md`, "The catalog builder". The
release skill's step 8 holds the canonical release commands; this skill is the same
toolchain for verification outside a release.

Real-seed runs (`lock`, `build`, steward `holdings`) run on the build VM, never in the
box: the box has too little memory, and the host reclaims what it frees. The VM is an
ephemeral GCP machine made from a cache snapshot and deleted after each run. The script
lives outside the repository, `/work/regkit/.local/regkit-buildvm/buildvm.sh`; its header
is the full usage. The sections after "Run on the build VM" are the commands the VM's job
runs: read them to understand the evidence, not to run them in the box.

## Run on the build VM

```sh
bash /work/regkit/.local/regkit-buildvm/buildvm.sh run <out-dir> <worktree> \
  [lock <register…>|all] [build] [holdings <steward>[=<clone>]…] [--fetch-db] [--keep-on-fail]
```

- OPS gives the go: one run at a time, and it costs money. Run it in the background
  (`run_in_background`); a run takes 15–40 minutes.
- `<worktree>` must be clean. The VM builds its HEAD commit (pushed from the box, so it
  may be unpushed) at the inputs pin in `curation/inputs.toml`. Commit before the run.
- `<out-dir>` must not exist: `/work/regkit/.local/<task>/buildvm-<UTC>`, new each run.
- `build` is a `--release` build at the crate's version, then `verify --previous` and
  `diff` against the newest published release. A `lock` in the same run comes first.
- `holdings` needs `build` in the same run and runs `scripts/holdings-check.sh` against
  its base. The steward clone defaults to `/work/stewards/<steward>` and must be clean;
  `=<clone>` names another checkout of it.
- `--fetch-db` copies the base catalog `reg_meta.db` back (about 1 GB), for a query.

Exit status: 0 every step ran and passed (the catalog or holdings diff may still need
review), 1 a check failed, 2 a setup or build error or a lost spot VM (rerun), 3 busy (another
run holds the lock) or no capacity.

The out-dir holds `summary.txt` (read it first), `job.log`, one log per step
(`cargo.log`, `lock.log`, `build.log`, `verify.log`, `holdings-<steward>.log`),
`timings.tsv`, `build-report.json`, `findings.jsonl`, `base.sha256`,
`catalog-diff.{txt,json}` and `holdings-<steward>/`. All of it is private evidence: keep it
in `.local`, never in a PR.

Locks: when the worktree is still clean at the run's commit, the script writes the changed
`curation.lock` files into it (`changed-locks.txt` lists them). It never commits: review
the lock diff and commit it on your branch. If HEAD moved or the worktree
changed, the locks stay in `locks.tar` and the run exits 2.

If the box script is killed after the job started, the VM keeps running (a 3-hour limit
deletes it): resume with `buildvm.sh attach <out-dir>`. `buildvm.sh status` lists the VM
and `buildvm.sh down` deletes it. If the VM is unavailable (exit 3 again, or a script
error), report to OPS; do not run the build in the box.

## Select inputs

Every input lives in the private repository `adamaltmejd/registry-catalog-inputs`; the
public repository holds code and authored curation (`curation/`) only.
`curation/inputs.toml` pins the inputs repository, its commit, and each input with its
reader. Run every build against a checkout of the inputs repository at exactly that
commit, never its default branch, and never edit it in place. Make it a `--shared`
clone of `/work/inputs` under `/tmp/<name>` (an explicit path, not `$TMPDIR`): it borrows that repository's objects, so it downloads
nothing and its `.git` is a few hundred KB.

```sh
git clone --shared --no-checkout /work/inputs /tmp/<name>/inputs
git -C /tmp/<name>/inputs cat-file -e <commit>^{commit}
git -C /tmp/<name>/inputs fetch https://github.com/<inputs-repo>.git <commit>
git -C /tmp/<name>/inputs checkout --detach <commit>
git -C /tmp/<name>/inputs status --porcelain --untracked-files=all
```

Run the `fetch` only if `cat-file` fails (the pin is not in the local checkout).
`<inputs-repo>` and `<commit>` are the `repo` and `commit` in
`curation/inputs.toml`. Without a local inputs checkout, clone `https://github.com/<inputs-repo>.git` with
`--filter=blob:none --no-checkout` instead (about 1.1 GB more).
The working tree is about 6.4 GB. The clone reads the source checkout's objects: while
it exists, don't gc or prune the source, and fetch there only as
`git -c gc.auto=0 fetch`. Delete the clone after the last `build`, `lock`
or `read`, the only commands that read `$inputs`.

For every input with a `release` field, download its pinned asset to
`<assets>/<release>/<path>` first
(`gh release download <input-release> --repo <inputs-repo> --pattern <input-path> --dir <assets>/<input-release>`);
the reader verifies the manifest's SHA-256.

## Build

```sh
target/release/reg-build build --inputs "$inputs" --assets "$assets" \
  --curation curation --out "$run_dir/reg_meta.db" --report "$run_dir/build-report.json" \
  --findings "$run_dir/findings.jsonl"
```

`--out` is a database filename. The catalog carries no findings (F1–F9, V1, F3
proposals, source notices); `--findings` writes them, one sorted JSON object per line,
for curation review. Without `--release` the build is a dev build: refused curation
statements (changed premises, empty or ambiguous selectors, conflicts) are skipped and
reported, so it completes as a diagnostic. `--release` (with `--catalog-version`)
refuses them, and also unplaced or split ledger ids and variables without a ledger id.
Read the report's warnings and confirm all expected providers and inputs are present.

`reg-build read --inputs … --curation … --out DIR` dumps the source frames as JSONL (and
each input's warnings) without resolving: use it to inspect what a reader produced.

## Curation locks

Builds check `curation.lock` premises and never accept a changed premise automatically.
After an intended curation or input change, regenerate the locks for the affected
registers and review the lock diff:

```sh
target/release/reg-build lock [REGISTER...] --inputs "$inputs" --assets "$assets" --curation curation
```

It refuses invalid statements before writing any lock; with no registers it relocks all.

## Verify and compare

`reg-build verify` is the single structural validation authority. Against a previous
catalog it also reports id changes:

```sh
target/release/reg-build verify "$run_dir/reg_meta.db" --previous "$prev/reg_meta.db"
target/release/reg-build diff "$prev/reg_meta.db" "$run_dir/reg_meta.db" [--json]
```

`diff` exits 0 for no changes, 1 for differences to review, 2 for an error. It compares
reader-visible facts by natural identity, never raw ids. Inspect the report before
accepting a claimed bounded change: row counts alone are insufficient. A strict build
that passes but changes committed content (register owners, slugs, classification books,
edition splits) is a content change: read the diff.

For deterministic replay, build the same pinned inputs and curation twice in fresh
processes and compare database bytes. Overlapping builds are not performance benchmarks.

## Steward holdings

Holdings releases run in the steward repository (swecov-steward's `steward-release`
skill), not here. The pre-merge pair check is `holdings <steward>` in a VM run: it runs
`scripts/holdings-check.sh` (holdings, the pair `verify`, and a `diff --holdings` against the
steward's latest published holdings, which the box downloads and passes in). Its core:

```sh
target/release/reg-build holdings --base "$run_dir/reg_meta.db" --steward <id> \
  --steward-repo <checkout> --config steward.toml \
  --out "$run_dir/reg_meta_<id>.db" --report "$run_dir/holdings-report.json"
```

The holdings report and log are private evidence: do not paste their contents anywhere
public.

## Report

Report the code revision, exact input and steward pins, output/report/log paths, actual
exit status, the report's warnings, verification and diff results, and timings. Separate
engineering verification from unresolved curation. Preserve the pinned inputs and the
active catalog. Clean only task-owned scratch artifacts after their required evidence
has been retained.
