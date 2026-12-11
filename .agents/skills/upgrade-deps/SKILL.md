---
name: upgrade-deps
description: >-
  Repair Registry Research Toolkit dependency upgrades in an isolated worktree,
  including necessary compatibility fixes and verification. Routine updates come from
  Renovate; use this to fix a red Renovate PR or for a manual, larger upgrade (a major
  version, a toolchain or runtime move). Publishing is handled separately by the release
  skill.
---

# Upgrade dependencies

Own the requested upgrade through a verified candidate, following
[AGENTS.md](../../../AGENTS.md). It includes the compatibility fixes required by the
selected versions; unrelated product features remain outside this task. Do not publish
packages or deploy merely because an upgrade is complete.

Renovate (`renovate.json`) opens the routine dependency PRs: tools, CI and dev deps
nightly; every Cargo manifest weekly, plus a separate weekly lockfile-maintenance PR
(the weekly ones are proven by the next curation real-seed build). This skill is for an
Operator session repairing a red Renovate PR locally, on its branch, and for manual,
larger upgrades.

## Establish the candidate

Inspect dirty work, the current branch and origin/main. Preserve unrelated changes and
create a task-owned branch in an isolated worktree from an agreed base. Coordinate final
integration so only one writer advances main at a time.

Resolve the requested scope before updating. A named dependency stays a named upgrade
with its necessary dependency closure. For a complete refresh, audit these surfaces
together, reading actual files rather than a saved version list:

- Runtime/tool/image pins in `.github/workflows/`, `reg_webapp/Dockerfile`, the Rust
  toolchain (`rust-toolchain.toml`, equal to the Dockerfile's `rust:` image) and
  `Cargo.toml`/`Cargo.lock` dependencies. A toolchain move needs the maintainer to run
  `rustup toolchain install` locally: agents cannot install toolchains.
- The SPA: `reg_webapp/frontend/package.json` and `bun.lock` (exact pins, including
  `agent-browser` and React Aria), the wrangler pin (`bunx wrangler@<pin> deploy`) in
  `.github/workflows/container-build.yml` and `.github/workflows/steward-deploy.yml`,
  which must stay equal (one Renovate regex manager moves both), and the `wasm-bindgen`
  CLI pin in `.github/workflows/ci.yml`, which must equal the exact `wasm-bindgen`
  version in `crates/reg-core-wasm/Cargo.toml`.

Verify current stable versions and compatibility from package registries and upstream
release documentation. Distinguish latest stable, latest compatible and a requested LTS
line. Record held-back packages and the specific constraint; do not force every
transitive package to its newest version through overrides. Docker tag/digest pairs must
identify the same exact multi-architecture image.

Read the repository's release-age policy: no version younger than 7 days, in every
source. Cargo enforces it from `.cargo/config.toml` (`registry.global-min-publish-age`),
bun from `reg_webapp/frontend/bunfig.toml` (`minimumReleaseAge`, seconds; explicit, since
an absent key inherits a host setting), Renovate from `renovate.json`. A requirement
whose every match is too new fails resolution: wait for it to age, do not lower it.
Existing lock entries stay valid for `--locked` and `--frozen-lockfile`: locked versions
are kept when the policy changes or an entry is young, so do not run `cargo update` just
to age the lock (plain `cargo update` downgrades younger entries). Check the publish
date of Actions, Docker and tool pins yourself. Prefer task-local tooling to modifying
shared host installations, and verify the tool actually invoked by a gate step or image
rather than relying on the shell's PATH.

## Update and repair in one worktree

Use the repository's package managers: `cargo update` and `bun update` for resolution;
`cargo add`/`bun add` only when a new dependency is necessary. An existing declared
constraint may be edited to admit the chosen version, then regenerated through its
package manager. For a scoped upgrade, use targeted resolution and avoid unrelated
lockfile churn.

Update all homes of a selected runtime together. Check the actual runtime and shared
libraries in each affected environment. Test a changed image early with its actual
runtime (Docker for production publishing/deployment), before expensive review. Keep
task-owned images/containers identifiable; no shared-cache pruning.

Fix resulting API, typing, build and test incompatibilities directly. Extend focused
regression tests for behavior changes and preserve the repository's
contract/disclosure/determinism guards. A failed build or test returns to repair in this
worktree.

## Verify and review

Run focused checks during repair. On the resulting candidate, execute the relevant
existing checks once; read their current commands and checker pins from
`scripts/gate.sh` and CI instead of duplicating version pins in this skill:

- Rust and the SPA: frozen installation, lint/format/types and the relevant full test
  suite (`scripts/gate.sh all` covers both; the SPA's steps are
  `gate.sh frontend flows`).
- Images/toolchains: build affected stages and exercise the existing affected gate
  commands directly in the candidate image, including their documented offline
  environment. A host test pass alone does not verify Linux image tools.

CI remains in force. Reuse successful evidence when the tested source, dependency lock,
environment and inputs are unchanged; rerun checks invalidated by a repair or
integration change. Do not add repeated full audits merely to repeat a passing result.

Once checks pass, use one independent review of the candidate diff, selected version
constraints and verification evidence. Repair actionable findings and recheck the
affected behavior. Ask for a focused follow-up only if the repair leaves a material
concern. No mandatory multi-agent simplification round on every edit. If independent
review is unavailable, record that remaining check for the maintainer rather than
claiming it happened.

Real-corpus verification uses the existing [build-db skill](../build-db/SKILL.md) when
required by the change or requested; synthetic tests alone establish no real-corpus
result. Preserve seed inputs and keep row-level data on MONA.

## Integrate or hand off to release

Commit only this upgrade and its required fixes. Prepare a PR with the tested head,
version changes, compatibility constraints and verification limits. A manual PR requires
green CI and, when the COS judges it needs one, an independent review with the
[review](../review/SKILL.md) skill (AGENTS.md, "Git"). A skill does not grant publication authority.
Coordinate the merge so only one writer advances main at a time, then verify the
integrated source.

Keep detailed, temporary evidence in ignored `.local/`; the PR carries the concise
durable result. Report the branch/PR, checks and unresolved holds. If release was also
requested, hand the integrated revision and relevant asset rebuild implications to
[release](../release/SKILL.md). That skill determines package versions, builds or reuses
assets, publishes in dependency order and checks deployment. Do not start another
dependency refresh during that handoff.
