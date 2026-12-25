---
name: release
description: >-
  Register Research Toolkit release workflow. Use when the user explicitly asks to
  release the toolkit: dispatch `release.yml`, read a red release run, review the
  catalog diff and re-pin the plugin after publish, deploy an older release by hand, or
  recover a release.
  Usage: /release
---

# Release

**Never dispatch a release unless the maintainer or the user explicitly asks for one.**

One dispatch of `.github/workflows/release.yml` makes a release. Main is versionless
(`crates/reg-meta/Cargo.toml` says `0.0.0-dev`); the workflow sets the version in its
own tree (`scripts/set-version.sh`): the newest `vX.Y.Z` tag plus one minor. The export
gate and the plugin keep their own committed versions, which PR CI checks against the
previous release (`crates/xtask/tests/release_versions.rs`, `plugin_gate_pins`). Every
release publishes on its own; nothing waits for a reader. The workflow header has the
job graph; `scripts/release-build.sh` has steps 8a–8e.

## Upgrade notes

`plugins/regkit/UPGRADING.md` says what an existing project must change, per release. A
breaking change to a project's files needs its entry in the same PR, at the end, headed
"After X.Y.Z" (the newest release tag when it is written, so nothing is renamed at
release). Link the gate's "What changed" in `research/references/export-gate.md` rather
than repeating it. Before dispatch, check the merged PRs since the previous release for a
breaking change without an entry.

## Dispatch

Release when a change should reach users. Not while a multi-PR change is half merged:
check for an open stack first. List open PR numbers only
(`gh pr list --state open --json number --jq '.[].number'`) and read any of them
through `cargo xtask gh-issue view <n>`, never their raw titles or bodies. Then dispatch
on main; the run releases main's head at the dispatch:

```sh
gh workflow run release.yml --ref main
```

That commit must be strictly ahead of the previous release and its `ci.yml` green (the
`wait-ci` job). Its catalog must be one the stewards have checked: carried from the
previous release (no builder input changed since it), or the catalog candidate
(crates/DESIGN.md, "Catalog candidates") nearest on its history, whose commit status
`steward-checks` is green for that very artifact (the status links the candidate's run
and names its artifact id). `candidate.yml` runs after a merge that changes the
catalog, or only the code the stewards' check runs (`reg-meta`, `reg-catalog`,
`reg-conformance`): wait for that run and its steward checks
(`gh api repos/adamaltmejd/regkit/commits/<sha>/status`) before
dispatching. A candidate artifact lives 30 days. `-f steward_override=true` releases
anyway (it carries a candidate with a red check, or builds) and needs the maintainer's
go. Watch the run in the background (`gh run watch <id> --exit-status`) and report its
URL. Main keeps moving during the run; a later merge goes into the next release.

**Server code.** A release that carries the previous release's catalog reads no steward
status, so until `release.yml` refuses it itself: when server code changed since the
previous release, do not dispatch unless the head's Candidate, or the passed candidate it
stands on for that code, has a green `steward-checks`. Check it in a clean checkout of
main's head, with the previous release's tag fetched:

```sh
# Exit 0: nothing the builder or the stewards' check runs changed since <ref>.
cargo xtask release-base-reuse --since <ref>
gh api repos/adamaltmejd/regkit/commits/<c>/status \
  --jq '.statuses[] | select(.context == "steward-checks") | "\(.state) \(.target_url)"'
```

The rule is met when `--since <previous tag>` exits 0. Otherwise one commit `<c>`, the
head or the passed candidate that the head's `decide` job names in its notice, must show
`success` and `--since <c>` must exit 0.

`-f stop_at_draft=true` stops after the draft holds every asset: a rehearsal. Read the
draft, then delete it (`gh release delete vX.Y.Z --yes`; a draft has no tag).

## A red run

- `resolve`: not dispatched on main, the commit is not strictly ahead of the previous
  release, or the version (from the tags) disagrees with the newest published release.
- `wait-ci`: `ci.yml` is red or missing on the commit. Fix main and dispatch again.
- `binaries`: a leg failed. A runner fault: `gh run rerun <run> --failed`. A binary
  added to the matrix needs its own smoke case and its name in `publish`'s set.
- `catalog`: the summary names the step. It refuses first when the catalog has no green
  steward check and no `steward_override` (above). 8a carries the previous catalog when
  `cargo xtask release-base-reuse --previous` finds the builder's inputs unchanged, else
  a checked candidate (`--candidate`), else builds from the pinned inputs (output in
  the runner's private folder only). 8b `reg-build compare` (8a's build or restamp has
  verified the file), 8c `reg-build diff` (exit 2 is an error), 8d release conformance,
  8e `zstd -19 -T0` (a candidate, never published, `-3`). A compare refusal across a
  schema bump (`schema N is not comparable`) needs a reviewed procedure change. If
  server admission times out in 8d, raise `SERVER_READY_SECONDS` in a reviewed PR. The
  job first re-runs the version lints (`release_versions`) against the previous release:
  a red one means a gate or schema change merged without its version bump; fix it on
  main.
- `publish`: a draft for the version exists at another commit, an upload found a
  different digest, or the draft changed before publication. See Recovery.
- `image` (beside `publish`: builds, smoke-tests and pushes the server image from the
  run's catalog; `deploy` ships it later): a red one holds back only `deploy`. Re-run
  it with `gh run rerun <run> --failed`; `deploy` follows.
- `deploy`, `stewards` or `homebrew`: the release is out. Re-run the failed job
  (`gh run rerun <run> --failed`), or deploy by hand (Recovery). `deploy` waits for
  green CI on the tag's commit and ships the image `image` smoke-tested. `homebrew`
  rewrites `Formula/regkit.rb` in the tap `adamaltmejd/homebrew-tap` (secret
  `HOMEBREW_TAP_TOKEN`) and only for the newest release. A red steward
  Bump or Main run is a steward task and never holds up the toolkit.

Never: re-upload, delete or edit a published asset; edit tests to get a pass; adjust
the census; publish a draft by hand (the deploy and steward jobs would not run).

8d prints `release order: N tables sampled, M blocked` in the summary. A sample where
most tables are blocked covers little: tell the maintainer. A census/server
disagreement fails 8d and needs the maintainer's call.

## After publish: the catalog diff review

When 8c found changes (the `catalog` summary; the run's `release-evidence-X.Y.Z` artifact
holds the whole text diff), start a fresh review agent on the diff. Its brief:
id changes (verify's count), removed tables or columns, cross-schema lines, description
churn, anything the merged PRs do not explain. It appends a `Catalog review: ok` or
`Catalog review: fix` section, with the lines it questions, to the release notes
of that same tag, never the latest: `gh release view vX.Y.Z --json body --jq .body >
notes.md`, append, then `gh release edit vX.Y.Z --notes-file notes.md`. A `fix`
verdict becomes an OPS task whose PR ships in the next release. An empty diff needs no
review; the notes already say the catalog is unchanged.

The notes are the merged PR titles since the previous release plus the 8a, verify and
diff lines. Add a line by hand when the release changes a reusable steward workflow's
inputs (`steward-build.yml`, `steward-deploy.yml`, `steward-bump.yml`) or
`HOLDINGS_SCHEMA_VERSION`. Notes stay editable; assets do not.

## After publish: re-pin the plugin

This step runs after `vX.Y.Z` publishes, reading from the tag `vX.Y.Z` rather than
`main`: pinned files never name an unreleased gate, so a new project always matches a
server's gate.

Compare the tag's `EXPORT_GATE_VERSION` (`git show vX.Y.Z:reg_export_gate/export_gate.R`)
with the plugin's pinned copy (`plugins/regkit/skills/project-setup/pinned/export_gate.R`).
When they differ, open a PR on a branch from `main` that re-pins the plugin to `vX.Y.Z`:

1. Copy `export_gate.R` and the stock schema and policy byte for byte from the tag
   (`git show vX.Y.Z:reg_export_gate/export_gate.R` and
   `vX.Y.Z:reg_export_gate/schemas/*`) into
   `plugins/regkit/skills/project-setup/pinned/`. Leave `cell_key.R` alone unless it
   moved too.
2. Update the pins: `PINS` in `template/run.R`, `[gate]` in `template/runner.toml`
   (when the schema or policy changed) and the table in
   `research/references/export-gate.md`. `cargo test -p xtask` (`plugin_gate_pins`) names
   every one that disagrees with `pinned/`. It does not read prose: update the
   pinned-version line and add a "What changed" entry (plus a schema migration entry if
   the schema version moved) in `export-gate.md`, and update `template/AGENTS.md` and any
   other plugin text naming the gate version.
3. Bump `version` in both `plugins/regkit/.claude-plugin/plugin.json` and
   `plugins/regkit/.codex-plugin/plugin.json` by one patch (or minor if the schema or
   template changed materially), verify with `cargo test -p xtask`, and merge the PR.

## A red steward check

`candidate.yml` records the stewards' `check.yml` results as one commit status,
`steward-checks` (`steward-checks/pr` on a PR labelled `check-stewards`, which is
advice: no release carries a PR's catalog); each steward's own run (private) has the
result, and its runner kept the details. A failure that the toolkit caused is fixed on
main, which makes a new candidate (a failed candidate never blocks one). A change the
steward must make to work with the next toolkit (a re-lock conflict, a holdings
refusal, a renamed asset or workflow input) goes on the steward's `next-toolkit` branch,
by a PR into that branch. Then re-run the candidate's failed steward job
(`gh run rerun <run> --failed`): the check tests the same artifact against
`next-toolkit`, merged with `main`. After the release that carries that candidate (or a
later one that carries its catalog forward), the steward's bump applies the pin and
re-lock onto `next-toolkit` merged with `main` and opens its PR into `main`: the pair
lands as one PR, and `next-toolkit` is deleted. A release that carries another catalog,
or this one under `steward_override`, bumps the steward without it. Every release bumps
every steward.

A candidate for a server change alone, with the builder's inputs unchanged since the
previous release, is not what a release carries (it carries that release's catalog), so
the bump does not land `next-toolkit`. Make the steward change work with both the pinned
toolkit and the next one, and merge it to the steward's `main` before the release.

### A stuck steward bump

A steward's `bump.yml` runs the `steward-bump.yml` of the release it pins. When a caller
cannot take its successor at all (its bump fails to download or read the new release's
assets, or a renamed workflow input breaks it), update it by hand: one PR in the steward
that moves `toolkit.toml` and every
`steward-*.yml@v…` ref together (the pin check refuses a partial move), re-locked
against the new base with that release's `reg-build`
(`reg-build lock` then `reg-build pin`, as the bump does); merge it, then
`gh workflow run main.yml --ref main` in the steward.

## Recovery

- A bad published release is fixed forward: the fix merges and the next release ships
  it.
- Put an older release back on regkit.se:
  `gh workflow run container-build.yml --ref main -f tag=vX.Y.Z` (server, SPA and edge
  worker from that tag's commit, its catalog baked). Releases from v0.113.0 on; don't
  dispatch an older one.
- `publish` failed before publication: a draft may exist (a failure before
  `Create the draft` leaves none). Retry first with `gh run rerun <run> --failed`: it
  reuses the run's artifacts, so every digest matches. A fresh dispatch rebuilds the
  binaries, and its upload of one that differs by a byte refuses the earlier draft's
  asset. Only when the draft is unusable, delete it, and
  only after `gh release view vX.Y.Z --json isDraft --jq .isDraft` says `true` for that
  explicit tag (a draft has no git tag, so nothing points at it):
  `gh release delete vX.Y.Z --yes`. Never delete a published release.
- `publish` failed after it published (its tag check, or a lost response): there is no
  resume, since a re-run refuses the published tag and `deploy`, `stewards` and
  `homebrew` never ran. First confirm the tag is the run's commit:
  `gh api repos/adamaltmejd/regkit/commits/tags/vX.Y.Z --jq .sha`
  must equal the SHA in the run's `resolve` summary. If it differs, stop: deploy
  nothing, bump nothing, and fix forward with the next release. If it matches, deploy
  with the break-glass dispatch above (`-f tag=vX.Y.Z`), then dispatch each steward's
  bump by hand: `gh workflow run bump.yml --repo <owner/repo> --ref main` for every
  repository in the variable `STEWARD_REPOS`. If `vX.Y.Z` is still the newest
  release (`gh release view --json tagName --jq .tagName`), update the tap by hand:
  download `SHA256SUMS`, check it against the asset digest
  `gh release view vX.Y.Z --json assets` lists, run
  `bash scripts/homebrew-formula.sh vX.Y.Z SHA256SUMS <tap clone>` in a clone of
  `adamaltmejd/homebrew-tap`, and commit and push only `Formula/regkit.rb`.
