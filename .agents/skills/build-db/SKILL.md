---
name: build-db
description: >-
  Register Research Toolkit real-seed build workflow with `reg-build`. Use for full
  real-corpus builds, curation locks, catalog and holdings diffs, verification and build
  reports. Routine TOML curation and focused tests do not require a full rebuild.
---

# Build DB

`reg-build` (`crates/reg-build`)
is the only builder; its design is in `crates/DESIGN.md`, "The catalog builder".
`scripts/release-build.sh` holds the canonical release commands; this skill is the same
toolchain for verification outside a release.

Real-seed runs (`lock`, `build`, steward `holdings`) run on the build VM, never in the
box: the box has too little memory, and the host reclaims what it frees. The VM is an
ephemeral GCP machine made from a cache snapshot and deleted after each run. The script
lives outside the repository, `/work/regkit/.local/regkit-buildvm/buildvm.sh`; its header
is the full usage.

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
- `build` is a `--release` build at the crate's version, then `reg-build compare` and
  `diff` against the newest published release. A `lock` in the same run comes first.
- `holdings` needs `build` in the same run and runs `scripts/holdings-check.sh` against
  its base. The steward clone defaults to `/work/stewards/<steward>` and must be clean;
  `=<clone>` names another checkout of it.
- `--fetch-db` copies the base catalog `reg_meta.db` back (about 1 GB), for a query.

Exit status: 0 every step ran and passed (the catalog or holdings diff may still need
review), 1 a check failed, 2 a setup or build error or a lost spot VM (rerun), 3 busy (another
run holds the lock) or no capacity.

The out-dir holds `summary.txt` (read it first), `job.log`, one log per step
(`cargo.log`, `lock.log`, `build.log`, `compare.log`, `holdings-<steward>.log`),
`timings.tsv`, `build-report.json`, `findings.jsonl`, `base.sha256`,
`catalog-diff.{txt,json}` and `holdings-<steward>/`. All of it is private evidence: keep it
in `.local`, never in a PR.

Locks: when the worktree is still clean at the run's commit, the script writes the changed
`curation.lock` files and `curation.<x>.lock` parts into it (`changed-locks.txt`) and removes
those the lock dropped (`deleted-locks.txt`). It never commits: review the lock diff and
commit it, deletions included, on your branch. If HEAD moved or the worktree
changed, the locks stay in `locks.tar` and the run exits 2.

If the box script is killed after the job started, the VM keeps running (a 3-hour limit
deletes it): resume with `buildvm.sh attach <out-dir>`. `buildvm.sh status` lists the VM
and `buildvm.sh down` deletes it. If the VM is unavailable (exit 3 again, or a script
error), report to OPS; do not run the build in the box.

## Reading the evidence

- **Inputs.** Every input lives in the private repository
  `adamaltmejd/registry-catalog-inputs`; the public repository holds code and authored
  curation (`curation/`) only. `curation/inputs.toml` pins that repository, its commit and
  each input with its reader. Read raw inputs at exactly that commit, never its default
  branch, and never edit them in place.
- **Build.** The catalog carries no findings (F1–F9, V1, F3 proposals, source notices);
  `findings.jsonl` (`reg-build build --findings`) has them, one sorted JSON object per
  line, for curation review. A dev
  build (no `--release`) skips and reports refused curation statements (changed premises,
  empty or ambiguous selectors, conflicts), so it completes as a diagnostic. `--release`
  refuses them, and also unplaced or split ledger ids and variables without a ledger id.
  Read the report's warnings and confirm all expected providers and inputs are present.
  `reg-build read` dumps the source frames as JSONL without resolving, to inspect what a
  reader produced.
- **Locks.** Builds check `curation.lock` premises and never accept a changed premise
  automatically. After an intended curation or input change, `lock` the affected registers
  and review the lock diff. It refuses invalid statements before writing any lock.
- **Verify and compare.** `reg-build verify` is the single structural validation
  authority, and `build` runs it on every file it writes. `compare --previous` reports id
  changes without verifying (`verify --previous` does both). `diff` exits 0 for no changes,
  1 for differences to review, 2 for an error. It compares reader-visible facts by natural
  identity, never raw ids. Inspect the report before accepting a claimed bounded change:
  row counts alone are insufficient. A strict build that passes but changes committed
  content (register owners, slugs, classification books, edition splits) is a content
  change: read the diff.
- **Determinism.** The same pinned inputs and curation built twice in fresh processes give
  equal database bytes. Overlapping builds are not performance benchmarks.

## Steward holdings

Holdings releases run in the steward repository (swecov-steward's `steward-release`
skill), not here. The pre-merge pair check is `holdings <steward>` in a VM run: it runs
`scripts/holdings-check.sh` (holdings, which runs the pair `verify` before writing, then a
`diff --holdings` against the steward's latest published holdings, which the box
downloads and passes in).

The holdings report and log are private evidence: do not paste their contents anywhere
public.

## Report

Report the code revision, exact input and steward pins, output/report/log paths, actual
exit status, the report's warnings, verification and diff results, and timings. Separate
engineering verification from unresolved curation. Preserve the pinned inputs and the
active catalog. Clean only task-owned scratch artifacts after their required evidence
has been retained.
