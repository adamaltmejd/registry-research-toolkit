---
name: test-audit
description: >-
  Register Research Toolkit test audit. Use to gate a change that adds or changes a
  test, and to sweep a package's test tree for assertion blocks that fail the Testing
  policy, deleting by default. Load when a change touches a test, or when asked to
  audit, prune or review tests.
---

# Test audit

AGENTS.md → "Testing policy" says whether to write a test and what one must never be.
ARCHITECTURE.md → "Testing strategy" lists the boundaries ("Boundaries and oracles"),
their oracles and each package's time budget ("Tiers"). This file has the rules for
writing a test and applies all of them at two moments. The unit is the assertion block:
each block is a claim about one boundary.

## Writing a test

- **End-to-end and integration first.** A test drives the real pipeline, reader or
  server from a boundary and observes its output. A unit test is the exception: allowed
  only where it pins behavior a boundary case cannot reach well (a grammar, interval
  algebra, a pure fold), stated as input → expected output, and it must survive a
  rewrite of the code behind it.
- **Oracles are data.** Expected behavior lives in golden corpora and snapshot files
  (`input → expected`) as readable data. Derive expected values from the spec or fixture
  before implementing.
- **Fixtures come from readable source** (TOML/JSON/CSV run through the real pipeline),
  never from literals of database rows in test code. The synthetic artifact is the unit.
- **At most one case per behavior, at its hardest case, and only where no existing case
  covers it**: a second run, reordered input, an interval edge, a refusal beside its
  allowed twin. Not the first case that passes. Named by behavior; no integration test
  file over 800 lines, split by contract surface.
- **Every test can fail.** A new or changed test's comment names the regression that
  makes it fail. A refusal asserts the located error code, not only that something
  failed. A contract is asserted once, at the outermost boundary that reaches it; a twin
  is deleted. A bug fix that earns a case gets at most one, in the owning corpus.
- **A refactor that changes no boundary changes no test**; if it does, the boundary moved
  and the design note says so. A test of deleted behavior is deleted, not retargeted.
- **Structural validation has one authority.** `reg-build verify` owns the published
  catalog's invariants; tests run it on the synthetic artifact, they do not re-derive
  its checks.
- **Within budget.** Each package's suite stays inside its time budget. A check that
  costs more than its behavior is worth moves to a slower tier (real-seed or release
  gate) or goes.

## At review: the change touches a test

Five answers, from the diff and the PR body, each checked against its policy rule. A
missing one sends the change back.

1. Which boundary (from the table) and which stated behavior.
2. Which change to the product makes it fail, named in the test's comment.
3. Why the boundary's existing cases do not already catch that failure, and whether this
   is the behavior's hardest case.
4. Where each expected value comes from.
5. Why running the code, or the release's `reg-build verify` and `reg-build diff`, would
   not show the failure anyway. A test that exists only because a bug was fixed fails
   this question.

Do not run the sabotage by hand. Review the named change as the failure proof.

## The sweep

Read-only. The test trees are each package's, plus `conformance/`, the SPA's vitest
files under `reg_webapp/frontend/src` and the user journeys `reg_webapp/dev/journeys.sh`.
Split them between read-only subagents where that saves time. Each prompt carries
AGENTS.md, the "Testing strategy" section, the tree's shared helpers, a scratchpad file
name unique to the tree, and the "Writing a test" and "The sweep" sections verbatim.

A tree too large to read whole gets file-level triage instead. Per file: `keep` (already
at a boundary), `delete` (name the boundary case that covers it), or `gap` (no corpus
exists yet; name the corpus to build).

One line per block that fails the bar, no hedging:

`<file>:L<a>-<b>: <tag> <what>. <disposition>. [boundary: <name>]`

- `taut:` expected value from the code under test's own output or a copy of its logic,
  including a golden regenerated without review.
- `easy:` the behavior's simplest case. Name the harder one.
- `unrelated:` a refusal that passes for another reason: a different error code, another
  guard, a missing fixture.
- `twin:` the same contract asserted in another block. Name the survivor, preferring the
  conformance case or golden.
- `detector:` wording, layout, CSS, incidental ordering or a count that is not the
  stated behavior.
- `promise:` the name or comment claims more than the scenario exercises.
- `obvious:` the failure would show on any run of the code or in the release's
  `verify`/`diff`, or the block only pins a bug that was fixed.
- `seam:` asserts the implementation's shape instead of a boundary's output: a private
  function, an object's internals, a call, a SQL string, a mock of an internal module, a
  component's props or state. Also a helper or product hook that only this block needs
  and that exposes internals; a readable fixture dedicated to one boundary case is not a
  seam.

Disposition is `delete`, or `rewrite` (name the corpus) when the block is the only proof
of a stated behavior. Never `delete` the only proof of a load-bearing guard (AGENTS.md →
"Reuse first, build last"); mark it `rewrite`. Report the tree's test count and slowest
files, then end with `<N> blocks, <M> to delete.` or `Lean already.`

## Judge and land

Deleting the only proof of a behavior is the maintainer's call: the behavior leaves the
package's DESIGN.md, or the block is rewritten into a corpus. Everything else: delete
the block and the helpers it orphans, one commit per test file or package. A kept block
that fails on main is a product bug: reproduce it at the boundary and file it (search
first; read through `cargo xtask gh-issue`), never delete it.

Before pushing, always run conformance, which runs against the Rust server
(`bash scripts/gate.sh rust`), plus the tree's own gate step
(`bash scripts/gate.sh <step>`): `crates` for `crates/`, `frontend` for the SPA's vitest
suite (`bun run test` in `reg_webapp/frontend`), `flows` for the driver and `r` for the R
packages (narrow manual runs:
`Rscript -e 'testthat::test_dir("<pkg>/tests/testthat")'`). Then compare the wall time
with the package budget. Report in the PR body, or in the code-cleanup report when run
inside that pass: each disposition with its boundary, test lines removed beside product
lines, suite time before and after.
