---
name: upgrade-deps
description: >-
  Repair Register Research Toolkit dependency upgrades in an isolated worktree,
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

Renovate (`renovate.json`, which has its schedule) opens the routine dependency PRs; the
next curation real-seed build proves the weekly Cargo ones. This skill repairs a red
Renovate PR locally, on its branch, and runs manual, larger upgrades.

## Establish the candidate

Resolve the requested scope before updating. A named dependency stays a named upgrade
with its necessary dependency closure. For a complete refresh, audit these surfaces
together, reading actual files rather than a saved version list:

- Runtime/tool/image pins in `.github/workflows/`, `reg_webapp/Dockerfile`, the Rust
  toolchain (`rust-toolchain.toml`, equal to the Dockerfile's `rust:` image) and
  `Cargo.toml`/`Cargo.lock` dependencies.
- The SPA: `reg_webapp/frontend/package.json` and `bun.lock` (exact pins, including
  `agent-browser`, `solid-js` with `@solidjs/web`, and `@ui-sdk/core` with
  `@ui-sdk/solid`; the two of a pair move together, and a move checks each row of
  `reg_webapp/DESIGN.md` → "Workarounds"), the wrangler pin (`bunx wrangler@<pin> deploy`) in
  `.github/workflows/container-build.yml` and `.github/workflows/steward-deploy.yml`,
  which must stay equal (one Renovate regex manager moves both), and the `wasm-bindgen`
  CLI pins in `.github/workflows/ci.yml`, `container-build.yml` and `release.yml`, which
  must all equal the exact `wasm-bindgen` version in
  `crates/reg-core-wasm/Cargo.toml`; neither Renovate nor a lint moves them.

Record held-back packages and the constraint that holds them. Docker tag/digest pairs
must identify the same exact multi-architecture image.

Read the repository's release-age policy: no version younger than 7 days, in every
source. Cargo enforces it from `.cargo/config.toml` (`registry.global-min-publish-age`),
bun from `reg_webapp/frontend/bunfig.toml` (`minimumReleaseAge`, seconds; explicit, since
an absent key inherits a host setting), Renovate from `renovate.json`. A requirement
whose every match is too new fails resolution: wait for it to age, do not lower it.
Existing lock entries stay valid for `--locked` and `--frozen-lockfile`: locked versions
are kept when the policy changes or an entry is young, so do not run `cargo update` just
to age the lock (plain `cargo update` downgrades younger entries). Check the publish
date of Actions, Docker and tool pins yourself. Verify the tool a gate step or image
actually invokes rather than relying on the shell's PATH.

## Update and repair

Use the repository's package managers: `cargo update` and `bun update` for resolution;
`cargo add`/`bun add` only when a new dependency is necessary. For a scoped upgrade, use
targeted resolution and avoid unrelated lockfile churn.

Update all homes of a selected runtime together. Test a changed image early with its
actual runtime (Docker for production publishing/deployment), before expensive review,
and do no shared-cache pruning. Fix the resulting incompatibilities and preserve the
repository's contract, disclosure and determinism guards.

## Verify

Run the existing checks the change touches, with their commands and checker pins from
`scripts/gate.sh` and CI: frozen installation and `scripts/gate.sh all` for Rust and the
SPA (with OPS's go), and for images and toolchains the affected build stages and gate
commands directly in the candidate image, including their documented offline
environment. A host test pass alone does not verify Linux image tools.

Real-corpus verification uses the [build-db skill](../build-db/SKILL.md) when the change
requires it or it was requested; synthetic tests alone establish no real-corpus result.
Preserve seed inputs and keep row-level data on MONA.

## Integrate or hand off to release

The PR states the tested head, version changes, compatibility constraints and what was
not verified. It merges as any other (AGENTS.md, "Git"); this skill grants no
publication authority. If a release was also requested, hand it to the
[release](../release/SKILL.md) skill.
