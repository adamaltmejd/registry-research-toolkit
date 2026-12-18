---
name: release
description: >-
  Register Research Toolkit release workflow. Use when the user explicitly asks to run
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

A release carries one DB asset, `reg_meta.db.zst` (step 8), the
`reg-meta`, `reg-build`, `reg-export-gate` and `reg-mock` binaries and the SPA bundle
(step 10; the gate's is named by its own crate version).

## Validation

1. **Bump level**: one of `patch`, `minor`, `major`. If none is given, stop and ask.

2. **Unreleased commits**: check for commits since the last release tag. The release
   sources are `crates/`, `reg_webapp/` and `conformance/`:

   ```sh
   git fetch --tags origin
   tag="$(git tag --list --sort=-v:refname | grep -E '^v[0-9]' | head -n 1)"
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

The export gate's version and the schema versions are not judged here: PR CI checks
them against the previous release (`crates/xtask/tests/release_versions.rs`). A gate
change bumps `crates/reg-export-gate` (and `EXPORT_GATE_VERSION` when `export_gate.R`
changed) in its own PR; `schema.sql` and `reg_core::CATALOG_SCHEMA_VERSION`, and
`holdings/schema.sql` and `reg_core::HOLDINGS_SCHEMA_VERSION`, move together. So main
is ready to release as it stands. A catalog schema bump's PR and subsequent main pushes
are expected to be red at `schema-guard` (which compares `CATALOG_SCHEMA_VERSION`)
until the matching release publishes; that check is not required on main. A gap is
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
build again.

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

There is no step 7. The numbers stay because `scripts/release-build.sh` and its
evidence name steps 8a–8e.

Every release uploads its own `reg_meta.db.zst` (the reference catalog, documents
inside); there is no separate docs asset. `release-build.yml` runs
`scripts/release-build.sh` on a GitHub-hosted runner at the draft's target commit: 8a
carries the previous published release's catalog forward, restamped to this version,
when the builder's inputs are unchanged since that release (maintainer decision
2026-12-15), or builds it; then 8b, 8c and 8d run in parallel against the previous
release, and 8e compresses and checksums only when all three pass. Steward holdings are
not built here: each steward repository builds its own against the release it pins
(step 10).

The workflow fetches the previous published release's tag and DB (digest checked), runs
the carry check and, only when 8a must build, the pinned inputs and their release assets
with the `INPUTS_TOKEN` secret (read access to the inputs repository). It uploads
`reg_meta.db.zst` to the draft only when every check passed and the draft is still a
draft, still targets the built commit and has no asset yet; then it checks 8e's
admission. The output of `reg-build build` and `verify` and the build report
(`RELEASE_BUILD_PRIVATE`) stay on the runner, since they can quote the private inputs:
the log gets the steps, exit codes, the report's warning and refusal counts and
`generation_id`, and verify's id-change and cross-schema lines. A red step names the
check that failed. One run per version: a new dispatch cancels a running one. Dispatch
it on main as soon as the draft exists (step 4) and wait for the new run (a plain
`--limit 1` right after the dispatch can return the previous run):

```sh
last=$(gh run list --workflow release-build.yml --limit 1 --json databaseId -q '.[0].databaseId // 0')
gh workflow run release-build.yml --ref main -f version=X.Y.Z
run=$last
while [ "$run" = "$last" ]; do
  sleep 5
  run=$(gh run list --workflow release-build.yml --limit 1 --json databaseId -q '.[0].databaseId // 0')
done
gh run watch "$run" --exit-status
```

Read the job summary: 8a's line (`carried vA.B.C <commit>` or `built`, with the report's
counts and `generation_id` for a build), the diff (8c) and the release order line (8d).
The summary holds the diff's first 200 lines; a longer diff is in the run's
`release-evidence-X.Y.Z` artifact. If the release commit moves, delete the draft's asset
(`gh release delete-asset`) and dispatch again.

#### 8a. Carry or build

`cargo xtask release-base-reuse --previous` diffs the previous release's commit and the
release commit over the builder's inputs (the workspace crates `reg-build` depends on,
every member's `Cargo.toml`, `curation/` including the inputs pin, `Cargo.toml`,
`Cargo.lock`, `.cargo/`, any `rust-toolchain*` and `scripts/release-build.sh`), ignoring
a change that only moves the version of a member outside the builder's closure (every
bump moves `reg-meta`'s), and checks the previous DB records that release's version and
the current schema. Carry: `reg-build restamp` writes the bytes a fresh build at this
version would (it changes `meta.catalog_version` and refuses another SQLite or builder
version). Otherwise the script builds from the inputs repository at the commit in
`curation/inputs.toml`, with the full manifest and `--release` (which refuses unplaced
or split ledger ids and variables without a ledger id). A carried catalog still goes
through 8b–8e against the previous release; a published release's asset is never
re-uploaded or edited, the carry writes a new asset for the new draft.

#### 8b. Verify

`reg-build verify --previous` against the immediately previous published release's
catalog, never an older release or a synthetic artifact. A verification failure stops
publication. The verifier compares across a catalog schema bump: the previous DB's
schema version must be present and no newer than the current one, and when it is older
the output carries a `cross-schema comparison: previous schema N, current schema M`
line. If the id queries cannot run on the older schema (a dropped table or column),
verify refuses with `previous release: schema N is not comparable: <sqlite error>`; that
refusal needs a reviewed procedure change before release, not an unrecorded skip.

#### 8c. Review the catalog diff

`reg-build diff` against that same previous DB, text and JSON. Exit 0 means no changes,
1 means differences to review, and 2 means an error that stops the release. Across a
catalog schema bump the diff starts with `cross-schema comparison: previous schema N,
current schema M`, and a `schema changes` section names each table and column on one
side only, without diffing their rows. Review that section against the bump's PR. A
query the older schema cannot answer exits 2 with `schema N is not comparable: <sqlite
error>`, which needs the same reviewed procedure change as 8b. The release agent reads
the diff, confirms only intended changes, and puts its summary in the release notes.

#### 8d. Conformance against the catalog

The release checks (`crates/reg-conformance`, `--test release`) on the new catalog with
the release server. `gate.sh rust` runs the same target on a synthetic artifact; that run
does not validate the release DB. A red artifact run stops publication. Do not change
tests to get a pass. If admission times out at server start, raise
`SERVER_READY_SECONDS` (120) in `crates/reg-conformance/tests/common/server.rs` through
a reviewed PR, not in place.

The run prints `release order: N tables sampled, M blocked`; record it in the notes. A
sample where most tables are blocked covers little: report it to the maintainer, do not
wave it through. Any census/server disagreement fails the run and stops the release for
the maintainer's call. Never adjust the census to get a pass.

#### 8e. Compress, checksum and upload

`zstd -19 -T0` (multithreaded output does not depend on the thread count, so every
runner writes the same bytes), then `assets.sha256`. Admission: the draft must hold
exactly that one DB asset, with a SHA-256 digest equal to `assets.sha256`. Only then
publish (step 9). The binaries are uploaded by step 10.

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
from step 4, not a re-run), then dispatches `container-build.yml`, which bakes and deploys
the catalog. Artifact conformance ran in 8d on the same bytes. The deploy guard passes
only when the released `CATALOG_SCHEMA_VERSION` equals main's and the newest published
release is the one of main's `reg-meta` crate version; a missing constant or a mismatch
blocks deployment. Scope the run lookup to this release; an unfiltered `--limit 1` can
match a stale run:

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
A missing, wrong or duplicated asset means a fixed build and a new patch release: a
published release's assets are never re-uploaded (step 8e, publish ordering). Do **not**
re-release a working version over a stale check.

**Stewards bump themselves.** Once `checksums` has uploaded `SHA256SUMS`, the
`stewards` job dispatches `bump.yml` in each repository named by the variable
`STEWARD_REPOS`. The bump (`steward-bump.yml`) re-locks, opens its PR, merges it when
the pin check is green and dispatches the steward's `main.yml`, which builds, verifies
and diffs the holdings and publishes and deploys only on a pass. The release does not
wait: report the Bump run URLs with "release done". A red `stewards` job, a red Bump
run, a bump PR left open or a red Main run is a steward task of its own and never holds
up the toolkit. The release notes must name any change to the reusable workflows'
inputs (`steward-build.yml`, `steward-deploy.yml`, `steward-bump.yml`) or to
`HOLDINGS_SCHEMA_VERSION`. The bump runs `steward-bump.yml` at the steward's current
pin against the newest release's assets, so a release that renames or drops an asset
the old pin downloads breaks that bump. Name it in the notes and bump each steward by
hand: push a branch whose `bump.yml` calls `steward-bump.yml` at the new tag and run
`gh workflow run Bump --repo <steward repo> --ref <branch>`. That bump merges into the
branch and dispatches no release (only the default branch and `rehearse/*` do); merge the
branch's PR into `main`, then `gh workflow run main.yml --repo <steward repo> --ref main`
(nothing while the steward's `STEWARD_RELEASE` is `auto`: the merge push releases).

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

Over `https://regkit.se/mcp`, call `show` with no `ref`: it must answer and its `meta.catalog_version` must equal the version
passed in step 8a. Compare `meta.generation` with the build report's `generation_id` (the
release build's job summary carries it). A carried release (8a) has no build report: its
`meta.generation` is the previous release's, which the carry keeps.
Record what the check exercised in the release notes.
Then move the plugin's worked example to the release, in a PR: its pin is set by hand,
and its saved answers can only be fetched once the release serves the catalog. In
`plugins/regkit/skills/research/example/`, set `regkit_version` in
`project_data.json`. The version enters the project hash, so don't edit `mock/answers/`
by hand: from `example/`, refresh them and confirm the project compiles with this
release's `reg-mock`:

```sh
reg-mock fetch --catalog https://regkit.se/mcp --project project_data.json \
  --mode order --out mock/answers
reg-mock compile --project project_data.json --rules mock/mock_rules.json \
  --answers mock/answers --out mock/mock_spec.json
```

If the release changed `export_gate.R` or the `aggregates` schema or policy, copy them
from `reg_export_gate/` into `plugins/regkit/skills/project-setup/pinned/` under the same
names in the same PR, and set their hashes in `PINS` in
`plugins/regkit/skills/project-setup/template/run.R`, `[gate]` in its `runner.toml`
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
- A `reg-build` build, verification or conformance failure stops the release: fix it
  and dispatch the release build again (8a carries the previous release's catalog only
  when `cargo xtask release-base-reuse --previous` still says carry); never copy an
  older release's asset forward except by 8a's carry, which restamps it and checks it
  again.
- **Once published, never delete, re-cut or re-upload a release's assets.** Deploys and
  release consumers reference the tag and digests. An asset that was published wrong is
  recovered by a new patch release. Fix downstream failures in place, or cut a new patch
  version.
- Never force-push or amend commits already on main.
