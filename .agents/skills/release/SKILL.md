---
name: release
description: >-
  Registry Research Toolkit release workflow. Use when the user explicitly asks to run
  the release workflow, bump and release the toolkit (the `reg-meta` crate version and
  the catalog DB asset), create the tag and release, upload the catalog DB asset, or
  monitor the release workflows. Usage: /release (patch|minor|major)
---

# Release pipeline

**Never start a release unless the user explicitly asks for one.**

Run in a task-owned worktree, from the verified source revision, with one writer
advancing main at a time. A requested dependency upgrade goes through
[upgrade-deps](../upgrade-deps/SKILL.md) first; consume its integrated head. Blocking
packaging or workflow fixes land as separate reviewed commits before the bump; if a
draft or tag already exists, follow Error recovery first.

The maintainer's go covers the whole release, from the bump to the steward deploys.

## The release

The version lives in `crates/reg-meta/Cargo.toml` (and `Cargo.lock`). The release is
tagged `vX.Y.Z`, and `publish.yml` runs on `release: published` (CI, artifact
conformance, deploy, binaries).

**First `v*` release only** (the tag rename, 2026-12-15): the previous release is
`reg_meta/v0.105.0`, so use that tag wherever this skill says `vA.B.C`. Every lookup of
the previous or newest release also matches `reg_meta/v*` for this one release. The
stewards don't bump themselves to it: step 10, "First `v*` release". Once it has
published and both stewards are on it, delete those arms (each says "delete in the next
release's PR") in a PR, and this note and step 10's with them.

A release carries one DB asset, `reg_meta.db.zst` (step 8), the
`reg-meta`, `reg-build`, `reg-export-gate` and `reg-mock` binaries and the SPA bundle
(step 10; the gate's is named by its own crate version).

## Validation

1. **Bump level**: one of `patch`, `minor`, `major`. If none is given, stop and ask.

2. **Unreleased commits**: check for commits since the last release tag. The release
   sources are `crates/`, `reg_webapp/` and `conformance/`:

   ```sh
   git fetch --tags origin
   # `reg_meta/` is the pre-`v*` tag form: delete in the next release's PR.
   tag="$(git tag --list --sort=-v:refname | grep -E '^(reg_meta/)?v[0-9]' | head -n 1)"
   if [ -n "$tag" ]; then git log --oneline "$tag"..HEAD -- <paths>; else git log --oneline -- <paths>; fi
   ```

   - **Also compare the builder and inputs since the last release tag**: catalog
     content or schema changes under `crates/reg-build/`, `crates/reg-resolve/`,
     `crates/reg-readers/`, `crates/reg-frame/` and `curation/` (including the inputs
     pin) need a release to refresh the assets. Steward repository commits do
     not: a steward builds from its own checkout.
   - Nothing changed: say there is nothing to release.

3. Anything still ambiguous: stop and ask. **A major bump needs explicit confirmation**
   after showing current and planned versions.

## Steps

### 1–2. Version and release notes

Apply the semver bump to the version file's current version. Notes: a brief grouped
bullet list of `git log --oneline <prev-tag>..HEAD -- <paths>`, no merges, PRs
linked inline; append `(HT @username)` to a non-owner's bullet
(`gh pr list --search "is:merged merged:>=<last tag date>" --json number,author,title`).
**Show the draft notes to the user before proceeding.**

### 3. Bump version

The `version` line in `crates/reg-meta/Cargo.toml`, then
`cargo update -p reg-meta --offline` to refresh `Cargo.lock`.

The export gate too: bump `version` in `crates/reg-export-gate/Cargo.toml` (then
`cargo update -p reg-export-gate --offline`) when its sources or its `Cargo.lock`
dependency closure changed since the previous release
(`cargo tree -p reg-export-gate` against that tag's lock). Its asset is named by that
version, receipts record it and `export` relies on byte identity per version, so two
different binaries must never ship under one version. Unchanged: leave it, and the
release ships the same version again.

If `reg_export_gate/export_gate.R` changed since the previous release, the gate
changed: bump `crates/reg-export-gate` too even when its sources did not, and set
`EXPORT_GATE_VERSION` to that new version, so neither gate ships a version it already carried.

**Schema version check.** Compare the DDL and the single version authority with the
previous release:

```sh
git diff <prev-tag>..HEAD -- crates/reg-build/src/schema.sql crates/reg-build/src/holdings/schema.sql crates/reg-core/src/lib.rs
```

If `schema.sql` changed, `reg_core::CATALOG_SCHEMA_VERSION` must have changed in the
same release, and vice versa. **The holdings DDL pairs the same way:**
`holdings/schema.sql` and `reg_core::HOLDINGS_SCHEMA_VERSION` change together. The
reader admits on exact equality, without a major/minor compatibility rule. If a paired
change is missing, stop and land it through a reviewed PR first. A catalog schema bump's
PR and subsequent main pushes are expected to be red at `schema-guard` (which compares
`CATALOG_SCHEMA_VERSION`) until the matching release publishes; that check is not
required on main. Merge first, then release when the maintainer runs it. A gap is
allowed; the guard blocks deployment throughout it.

### 4. Gate the committed bump in CI

The bump commit, `Bump version to X.Y.Z`, contains **only** the version files
(and `Cargo.lock`). Commit it on `origin/main` and push it to a PR branch; CI is the
gate, so there is no local `gate.sh all`. `ci.yml` runs every step `gate.sh all` runs
(lint, the scripts suite, `rust` with the synthetic release admission, and, because the
`webapp` filter matches `Cargo.toml`, the frontend and flows jobs):

```sh
git push origin HEAD:refs/heads/release/vX.Y.Z
gh pr create --base main --head release/vX.Y.Z \
  --title "Bump version to X.Y.Z" --body "Release bump; CI gates it."
```

Do not wait: create the draft at this commit (step 6) and dispatch the release build
(step 8) while CI runs. CI and the build then name the same revision.

### 5. Fast-forward main

Once `ci.yml` is green on the bump (only `ci.yml`: a schema bump's PR is red at
`container-build.yml`'s `schema-guard` until the release publishes, step 3),
fast-forward `main` to the bump (GitHub then shows the PR as merged) and **verify the
bump is `origin/main`** before tagging:

```sh
run=$(gh run list --workflow ci.yml --commit "$(git rev-parse HEAD)" --limit 1 \
  --json databaseId -q '.[0].databaseId')
gh run watch "$run" --exit-status || { echo "ci.yml is not green on the bump" >&2; exit 1; }
git push origin HEAD:main
git fetch origin main
if [ "$(git rev-parse HEAD)" != "$(git rev-parse origin/main)" ]; then
  echo "bump is not origin/main; resolve before tagging" >&2; exit 1
fi
```

A red `ci.yml` on the bump stops the release: delete the draft and its tag
(`gh release delete vX.Y.Z --cleanup-tag --yes`), fix the cause on main and
restart from step 3.

The push starts a `container-build.yml` run that is **expected to be red** at
`schema-guard`'s release guard, as is every later main push until step 9: the crate
version has no published release yet, so nothing deploys (a deploy here would ship the
new server on the previous catalog). The run that step 9's publication dispatches does
the deploy.

`git push` refuses a non-fast-forward. If `main` moved meanwhile, rebase the bump onto
it, push the branch again and wait for CI on the new commit. Move the draft to the new
commit (`gh release edit vX.Y.Z --target <new bump>`) and dispatch the release
build again; in the box, the base build made at the old bump commit is reused or rebuilt
by the rule in 8a.

### 6. Create draft GitHub release

`publish.yml` fires on `release: published`, so a release stays a
**draft** until all its assets are uploaded. Create it at the bump commit during step 4,
so the release build (step 8) can start while CI runs. The release build reads the
draft's target, not a tag (a draft's tag may not exist until it publishes). Do not tag
separately:

```sh
target="$(git rev-parse HEAD)"  # the bump commit
gh release create vX.Y.Z --draft --target "$target" --title "vX.Y.Z" --notes-file <notes-file>
```

### 8. Build and upload release assets

There is no step 7. The numbers stay because `cargo xtask release-base-reuse` and each
evidence directory's `passed` marks name steps 8a–8c.

Every release uploads its own `reg_meta.db.zst` (the reference catalog, documents
inside); there is no separate docs asset. 8a either carries the previous published
release's catalog forward, restamped to this version, when the builder's inputs are
unchanged since that release (maintainer decision 2026-12-15; 8a, "Carrying the catalog
forward"), or builds it, normally at the release commit (in the box, an earlier evidence
build of this release can be reused: 8a, "Reusing an earlier build"). Either way 8b–8e run
against the previous release. Steward holdings are not built here: each steward
repository builds its own against the release it pins (step 10).

`scripts/release-build.sh` runs 8a–8e: the carry or the build, then 8b, 8c and 8d in
parallel, then 8e's compression and checksum only when all three pass. It writes the evidence records
below and appends `8b` to `passed`; it uploads nothing. The subsections below are what
it does and what to read.

**In GitHub Actions (the default).** `release-build.yml` runs the script on a
GitHub-hosted runner at the draft's target commit. It fetches the previous published
release's tag and DB (digest checked), runs the carry check and, only when 8a must build,
the pinned inputs and their release assets with the `INPUTS_TOKEN` secret (read access to
the inputs repository). It uploads the evidence as the
workflow artifact `release-evidence-X.Y.Z` on success and failure (kept 7 days, without
the catalog, which is the draft's asset), and uploads `reg_meta.db.zst` to the draft only
when every check passed and the draft is still a draft, still targets the built commit
and has no asset yet; then it checks 8e's admission. The output of `reg-build build` and
`verify` and the build report (`RELEASE_BUILD_PRIVATE`) stay on the runner, since they
can quote the private inputs: the log gets the steps, exit codes, the report's warning
and refusal counts and `generation_id`, and verify's id-change and cross-schema lines. A
red step names the check that failed. One run per version: a new dispatch cancels a
running one. Dispatch it on main as soon as the draft exists (step 4), wait for the new
run (a plain `--limit 1` right after the dispatch can return the previous run), then
fetch the evidence:

```sh
last=$(gh run list --workflow release-build.yml --limit 1 --json databaseId -q '.[0].databaseId // 0')
gh workflow run release-build.yml --ref main -f version=X.Y.Z
run=$last
while [ "$run" = "$last" ]; do
  sleep 5
  run=$(gh run list --workflow release-build.yml --limit 1 --json databaseId -q '.[0].databaseId // 0')
done
gh run watch "$run" --exit-status
gh run download "$run" --name release-evidence-X.Y.Z \
  --dir /work/regkit/.local/release-X.Y.Z/evidence-<short sha>
```

Read 8a's line in the job summary (`carried vA.B.C <commit>` or `built`, with
the report's counts and `generation_id` for a build), the diff (8c, then
append its mark to `passed`) and the release order line (8d). If the release commit
moves, delete the draft's asset (`gh release delete-asset`) and dispatch again: a rebuild
on the runner costs no box time.

**In the box (the fallback).** Fetch the previous release's tag and DB (8b), and the
inputs clone and assets (8a) unless `cargo xtask release-base-reuse --previous` says
carry, then run the same script from the release worktree root and upload the asset by
hand (8e):

```sh
bash scripts/release-build.sh X.Y.Z vA.B.C "$prev/reg_meta.db" "$evidence" ["$inputs" "$assets"]
```

Reusing an earlier build (8a) applies to the box route, whose evidence keeps
`catalog/reg_meta.db`.

Variables used below (absolute paths, as in 8a):

```sh
prev=/absolute/path/to/previous-release-dir  # reg_meta.db, decompressed (8b)
```

#### 8a. Carry or build the catalog

**Carrying the catalog forward** (maintainer decision 2026-12-15). First, from the clean
release checkout with the previous release's tag fetched
(`git fetch origin tag vA.B.C --no-tags`):

```sh
cargo xtask release-base-reuse --previous vA.B.C "$prev/reg_meta.db"
```

It diffs the previous release's commit and the release commit over the builder's inputs
(the same set as "Reusing an earlier build" below, plus `scripts/release-build.sh`),
ignoring a change that only moves the version of a member outside the builder's closure
(every bump moves `reg-meta`'s), and checks the previous DB records that release's
version and the current schema. Exit 0 (`base: carry`): write the catalog with

```sh
target/release/reg-build restamp "$prev/reg_meta.db" --catalog-version "$version" --out "$evidence/catalog/reg_meta.db"
```

which writes the bytes a fresh build at this version would (it changes
`meta.catalog_version` and refuses another SQLite or builder version), record
`carried-from`, and go on to `base.sha256` and 8b. Exit 1 or 2: build, below. A carried
catalog still goes through 8b–8e against the previous release; a published release's
asset is never re-uploaded or edited, the carry writes a new asset for the new draft.

**Building.**
Build from a shared clone of the inputs repository at the exact repository and commit in
`curation/inputs.toml` (build-db skill, "Select inputs"). Check its HEAD and clean
status before building; never edit the pinned inputs in place or mix files from
different revisions. For every input with a `release` field, fetch its
pinned asset beforehand to `<assets>/<release>/<path>`:

```sh
gh release download <input-release> --repo <inputs-repo> --pattern <input-path> --dir <assets>/<input-release>
```

The reader verifies the manifest's SHA-256. Keep the source revision, inputs commit,
manifest, build report and subsequent check outputs in the release evidence directory.
Use the full manifest: no register subset or diagnostic artifact. Build optimized
(`target/release`): the real build is long and the verifiers and conformance run the
same binaries. The evidence directory goes under `/work/regkit/.local/release-X.Y.Z/`.

```sh
set -euo pipefail
inputs=/absolute/path/to/pinned-inputs-clone
assets=/absolute/path/to/pinned-release-assets
evidence=/absolute/path/to/release-evidence
version=X.Y.Z
mkdir "$evidence"  # a new directory per build: refuses an existing one
mkdir "$evidence/catalog"
test -z "$(git status --porcelain)"
git rev-parse HEAD > "$evidence/source-revision"
rustc -vV > "$evidence/rustc.txt"
cargo build --release --workspace --locked
args=(build --inputs "$inputs" --assets "$assets" \
  --curation curation --out "$evidence/catalog/reg_meta.db" \
  --catalog-version "$version" --report "$evidence/build-report.json" --release)
printf '%s\n' "${args[@]}" > "$evidence/build-args.txt"
target/release/reg-build "${args[@]}"
shasum -a 256 "$evidence/catalog/reg_meta.db" > "$evidence/base.sha256"
base_sha=$(cut -d' ' -f1 "$evidence/base.sha256")
```

`source-revision`, `rustc.txt`, `build-args.txt` and `base.sha256` are the records a
later reuse is checked against (below). Every build gets a new evidence directory, so an
interrupted build leaves no `base.sha256` and an older one's records and pass marks
never describe a newer base. `--out` is a database filename, not a directory.
`--release` refuses unplaced or split ledger ids and variables without a ledger id. Read
the report's warnings and confirm all expected providers and inputs are present.
`base_sha` is the digest every later step re-checks: the base uploaded in 8e must still
equal it.

**Reusing an earlier build** (maintainer ruling 2026-11-04). When the release commit is
not the commit an evidence build of this release ran at (`main` moved under the bump, a
re-pin, a reader-only fix), do not rebuild by default. From a clean checkout at the
release commit, run:

```sh
cargo xtask release-base-reuse "$earlier_evidence"
```

It diffs the two commits over the builder's dependency closure, read from
`cargo metadata` (the workspace crates `reg-build` depends on), every workspace member's
`Cargo.toml` (a `--workspace` build unifies features), plus `curation/` (including the
inputs pin), `Cargo.toml`, `Cargo.lock`, `.cargo/`, any `rust-toolchain*` and
`scripts/release-build.sh`, less version-only bumps of members outside the closure. It also
checks the recorded toolchain, `--release`, `--catalog-version` and that the base still
hashes to `base.sha256`. A missing or inconsistent record fails closed (exit 2). Follow
what it prints:

- `base: rebuild` (exit 1 or 2): build again at the release commit, from 8a.
- `base: reuse` with exit 0 (a later error can follow a printed `reuse`; any non-zero
  exit means rebuild): keep `$earlier_evidence` as `$evidence` and set
  `base_sha=$(cut -d' ' -f1 "$evidence/base.sha256")`.
- A step carries over only when `$evidence/passed` lists it; otherwise the command says
  `run it`. 8b and 8c append `<step> <base sha>` to `passed` once they pass, so a build
  whose checks never finished carries nothing over, and a mark made against another base
  does not count.
- Always run 8d and the 8e `base_sha` check at the release commit: conformance runs the
  release commit's server.

The release notes record both commits, the built one and the release one, and the
command's output, including when the built commit is a squash-merged PR head that is not
on `main`. Merging reader-only fixes before the bump avoids the question altogether.

#### 8b. Verify the base

Download the immediately previous published release's `reg_meta.db.zst`, verify its
compressed SHA-256 against GitHub's asset digest, and decompress it into a separate
directory (`$prev`). Never substitute an older release or a synthetic artifact. Run the
single validation authority:

```sh
target/release/reg-build verify "$evidence/catalog/reg_meta.db" --previous "$prev/reg_meta.db" > "$evidence/catalog-verify.txt"
```

Retain stdout in `catalog-verify.txt` beside `catalog-diff.json`, including the pre-v1
id-change report when the previous release is pre-v1. `--previous` is required. A
verification failure stops publication. The verifier compares across a catalog schema
bump: the previous DB's schema version must be present and no newer than the current
one, and when it is older stdout carries a
`cross-schema comparison: previous schema N, current schema M` line that the evidence
keeps. If the id queries cannot run on the older schema (a dropped table or column),
verify refuses with `previous release: schema N is not comparable: <sqlite error>`; that
refusal needs a reviewed procedure change before release, not an unrecorded skip.

#### 8c. Review the catalog diff

Compare with that same previous DB and retain the full JSON output in the evidence
directory:

```sh
target/release/reg-build diff "$prev/reg_meta.db" "$evidence/catalog/reg_meta.db"
target/release/reg-build diff "$prev/reg_meta.db" "$evidence/catalog/reg_meta.db" --json > "$evidence/catalog-diff.json"
```

Exit 0 means no changes, 1 means differences to review, and 2 means an error that stops
the release. Handle exit 1 explicitly if running under `set -e`. Across a catalog schema
bump the diff accepts a previous DB on an older schema (never a newer one): the text
starts with `cross-schema comparison: previous schema N, current schema M` (JSON
`cross_schema`), and a `schema changes` section (JSON `schema_changes`) names each table
and column on one side only, without diffing their rows. Review that section against the
bump's PR. A query the older schema cannot answer exits 2 with
`schema N is not comparable: <sqlite error>`, which needs the same reviewed procedure
change as 8b. The builder agent reads the diff, confirms only intended changes, and puts
its summary in the release notes. The script records 8b when verify passes
(`echo "8b $base_sha" >> "$evidence/passed"`); record 8c after the diff review:
`echo "8c $base_sha" >> "$evidence/passed"`.

#### 8d. Run conformance against the catalog

Run the release checks (`crates/reg-conformance`, `--test release`) on the new catalog
directory with the release server:

```sh
export REG_META_BIN=target/release/reg-meta REG_ARTIFACT_DIR="$evidence/catalog"
cargo test -p reg-conformance --test release --locked -- --nocapture
```

`gate.sh rust` runs the same target on a synthetic artifact; that run does not validate
the release DB. A red artifact run stops publication. Do not change tests to get a pass.
If admission times out at server start, raise `SERVER_READY_SECONDS` (120) in
`crates/reg-conformance/tests/common/server.rs` through a reviewed PR, not in place.

The run prints `release order: N tables sampled, M blocked`; record it in the notes. A
sample where most tables are blocked covers little: report it to the maintainer, do not
wave it through. Any census/server disagreement fails the run and stops the release for
the maintainer's call. Never adjust the census to get a pass.

#### 8e. Compress, checksum and upload the asset to the draft

After verification, diff review and conformance:

```sh
[ "$(shasum -a 256 "$evidence/catalog/reg_meta.db" | cut -d' ' -f1)" = "$base_sha" ]
zstd -19 "$evidence/catalog/reg_meta.db" -o "$evidence/reg_meta.db.zst"
shasum -a 256 "$evidence/reg_meta.db.zst" > "$evidence/assets.sha256"
gh release upload vX.Y.Z "$evidence/reg_meta.db.zst"
gh release view vX.Y.Z --json assets --jq '.assets[] | [.name, .digest] | @tsv'
```

Admission: the draft must hold exactly that one DB asset, with a SHA-256 digest equal to
the local compressed file (`assets.sha256`). Only then publish (step 9). Keep the
checksums with the evidence; the binaries are uploaded by step 10.
Remove disposable downloads after the release. Keep this release's evidence; when it
publishes, the COS deletes the evidence of older releases (chief-of-staff,
"Housekeeping").

**Publish ordering.** Publishing a release fires `publish.yml`, which
dispatches `container-build.yml`. That workflow resolves the release's asset when it
runs, so the asset is on the draft before step 9, and **a published release's assets are
never re-uploaded**; a missing or wrong asset after publication is a new patch release.

### 9. Publish the draft release

Only after 8e's admission shows the DB asset, the diff review (8c) is done and the
draft's target is the bump step 5 put on `origin/main`. This fires
`publish.yml`:

```sh
git fetch origin main
[ "$(gh release view vX.Y.Z --json targetCommitish -q .targetCommitish)" = "$(git rev-parse HEAD)" ]
git merge-base --is-ancestor HEAD origin/main
gh release edit vX.Y.Z --draft=false
```

### 10. Monitor the release workflow

`publish.yml` checks that `ci.yml` is green on the tagged commit (the bump's CI
from step 4, not a re-run), then runs artifact conformance (`integration.yml`, on the
global asset), and dispatches `container-build.yml`, which bakes and deploys the
catalog. Integration and deployment dispatch both depend on that check, not on each
other. The deploy guard passes only when the released `CATALOG_SCHEMA_VERSION` equals
main's and the newest published release is the one of main's `reg-meta` crate version;
a missing constant or a mismatch blocks deployment. Scope the run lookup to this
release; an unfiltered `--limit 1` can match a stale run:

```sh
git fetch --tags origin
target="$(git rev-list -n 1 vX.Y.Z)"
run_id=""
while [ -z "$run_id" ]; do
  run_id="$(gh run list --workflow=publish.yml --event release --commit "$target" --json databaseId --jq '.[0].databaseId // ""')"
  [ -n "$run_id" ] || sleep 10
done
gh run watch "$run_id" --exit-status
```

Share the run URL, then watch the dispatched `container-build.yml` (event
`workflow_dispatch`, not the bump's red push run from step 5) through its deploys.
A red `integration` job, a missing or wrong or duplicated asset, or failing artifact
conformance means a fixed build and a new patch release: a published release's assets
are never re-uploaded (step 8e, publish ordering). Re-validate a transient failure with
`gh workflow run integration.yml --ref main`. Do **not** re-release a working version
over a stale check.

**Stewards bump themselves.** Each steward repository's daily bump PR
(`steward-bump.yml`) moves it to this release, rebuilds its holdings and deploys after
review; the release does not touch them. The release notes must name any change to the
reusable workflows' inputs (`steward-build.yml`, `steward-deploy.yml`,
`steward-bump.yml`) or to `HOLDINGS_SCHEMA_VERSION`: a steward meets it at that PR.
The bump runs `steward-bump.yml` at the steward's current pin against the newest
release's assets, so a release that renames or drops an asset the old pin downloads
breaks that bump. Name it in the notes and bump each steward by hand: push a branch
whose `bump.yml` calls `steward-bump.yml` at the new tag, then
`gh workflow run Bump --repo <steward repo> --ref <branch>`.

**First `v*` release** (delete in the next release's PR): every steward is bumped by hand.
Its daily `bump.yml` calls `steward-bump.yml@reg_meta/v0.105.0`, which sees no `v*`
release and exits green. First merge the steward's rename patch
(`.local/briefs/patches/regkit-rename-<steward>.patch`: its workflows read both tag
forms). Then, per steward, push a temporary dispatch branch (any name but
`bump/vX.Y.Z`, which the job reserves for its own PR) that changes **only** `bump.yml`'s
`uses:` ref to `steward-bump.yml@vX.Y.Z`. This is the one exception to the one-pin rule:
leave `toolkit.toml` at `reg_meta/v0.105.0`, or the job reads the new release as already
pinned and exits green without a PR. Dispatch it as above. That run moves the pin and
every other `steward-*.yml@` ref to `vX.Y.Z` and opens the bump PR. Merge only that
generated PR, never the dispatch branch, and delete the dispatch branch afterwards.
Keep the toolkit's `reg_meta/` arms until both bump PRs have merged.

**Steward holdings check.** Gates each steward's bump PR (it consumes the published
release's assets), before you merge it. Clone the steward to `/work/stewards/<name>` if
absent, check out the bump PR's head branch (not `main`), and run, from the repository root:

```sh
bash scripts/holdings-check.sh "$evidence/catalog/reg_meta.db" <steward> /work/stewards/<name> \
  "$evidence/holdings-<steward>"
```

It builds the holdings, verifies the pair and diffs them against the steward's latest
published holdings (exit 0 same, 1 differences to review, 2 any failure). Put the diff summary
in the release notes. The holdings report is private: don't paste its contents anywhere
public.

**Binaries.** Each leg of the `binaries` job builds, smoke-tests and attests (build
provenance) its binaries and keeps them as a workflow artifact: `reg-meta-<target>` for
`x86_64-unknown-linux-gnu`, `reg-build-<target>` for that and `aarch64-apple-darwin`,
`reg-export-gate-<gate version>-<target>` for both and `aarch64-unknown-linux-gnu`,
`reg-mock-<target>` for those three and `x86_64-pc-windows-msvc` (`.exe`), `reg-run-<target>`
for the same three as the gate, and from the Linux leg the SPA bundle
`reg-webapp-spa-X.Y.Z.tar.zst`. The `checksums` job then writes `SHA256SUMS` over them and
the plugin's `install.sh`, and uploads thirteen binaries, the bundle, `install.sh` and,
last, `SHA256SUMS` (crates/DESIGN.md, "Distribution"): `install.sh` treats a release
without `SHA256SUMS` as still uploading. A
steward repository downloads `reg-build`, `reg-meta` and the SPA bundle at its pinned
tag; the MONA runner `extract.R` is read from the source at the tag. A binary added to
the job's matrix needs its own case in the job's smoke test in the same change: a binary
without one fails its leg, the matrix cancels the others and the release ships no
binaries (0.100.1). Test the job with `gh workflow run publish.yml --ref
<branch>` before the release: its `checksums` artifact holds `SHA256SUMS`, and
`gh attestation verify <binary> --repo adamaltmejd/registry-research-toolkit` passes on
a leg's artifact. Confirm all sixteen:

```sh
gh release view vX.Y.Z --json assets --jq '.assets[].name' |
  grep -E '^(reg-(meta|build|export-gate|mock|run|webapp-spa)-|install\.sh$|SHA256SUMS$)'
```

If a leg failed for a passing reason (a runner fault), `gh run rerun <run> --failed`
reruns it and `checksums`. A failure that needs a code fix gets a patch release: a
binary uploaded by hand carries no attestation, so `install.sh` refuses it wherever `gh`
is signed in.

`gh workflow run publish.yml --ref <branch>` tests the job without a release.

### 11. Verify the deployed artifact

The global catalog has no public `/api`. Over `https://reg-meta.vqv.uk/mcp`, call `show`
with no `ref`: it must answer and its `meta.catalog_version` must equal the version
passed in step 8a. Compare `meta.generation` with the build report's `generation_id` (the
release build's job summary carries it). A carried release (8a) has no build report: its
`meta.generation` is the previous release's, which the carry keeps.
Record what the check exercised in the release notes.

Then move the plugin's worked example to the release, in a PR: its pin is set by hand,
and its saved answers can only be fetched once the release serves the catalog. In
`plugins/regmeta/skills/research/example/`, set `regkit_version` in
`project_data.json`. The version enters the project hash, so don't edit `mock/answers/`
by hand: from `example/`, refresh them and confirm the project compiles with this
release's `reg-mock`:

```sh
reg-mock fetch --catalog https://reg-meta.vqv.uk/mcp --project project_data.json \
  --mode order --out mock/answers
reg-mock compile --project project_data.json --rules mock/mock_rules.json \
  --answers mock/answers --out mock/mock_spec.json
```

If the release changed `export_gate.R` or the `aggregates` schema or policy, copy them
from `reg_export_gate/` into `plugins/regmeta/skills/project-setup/pinned/` under the same
names in the same PR, and set their hashes in `PINS` in
`plugins/regmeta/skills/project-setup/template/run.R`, `[gate]` in its `runner.toml`
(each pin's `name`, `version` and `sha256`, the first two from the file's own `name` and
`version`), and the table in the `research` skill's `references/export-gate.md`, with a
"What changed" entry there (`plugin_gate_pins` in `crates/xtask` checks all three).
The same goes for the plugin's own `pinned/cell_key.R` whenever it changes.

The plugin ships the gate files itself, so projects never fetch them from a tag. Its
gate moves only here, after the release that ships the same gate version as the
`reg-export-gate` binary, which runner servers and `reg-run local` run beside it.

## Error recovery

- Commit pushed but `gh release create` failed, or an upload to a draft failed: retry.
- Draft exists and something fails before publication: delete the draft and tag, fix,
  and restart from the verified bump (step 5).
- Source changed after draft/tag creation: recreate release and tag from the repaired
  `origin/main` (steps 5--6), refresh the notes, replace invalidated assets and re-run
  the checks at that revision.
- Tag already exists for the target version: investigate before proceeding.
- A `reg-build` build, verification or conformance failure stops the release: fix it,
  rerun 8a (it carries the previous release's catalog again only when
  `cargo xtask release-base-reuse --previous` still says carry; in the box, reuse the
  earlier base when `cargo xtask release-base-reuse` says the fix cannot move it), and
  repeat steps 8b--8e; never copy an older release's asset forward except by 8a's carry,
  which restamps it and checks it again.
- **Once published, never delete, re-cut or re-upload a release's assets.** Deploys and
  release consumers reference the tag and digests. An asset that was published wrong is
  recovered by a new patch release. Fix downstream failures in place, or cut a new patch
  version.
- Never force-push or amend commits already on main.
