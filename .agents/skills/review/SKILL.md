---
name: review
description: >-
  Registry Research Toolkit code review. Use to review a change (a branch against its
  base, a commit, or uncommitted work) as the independent review a PR needs before it
  merges: read-only, defect-first, every actionable finding, checked against REVIEW.md.
  Works with any agent (Claude, Codex, Pi).
---

# Review

Review the requested change and return every finding its author would fix. Read-only:
never edit files, commit, push, post comments or hand the review to another agent.

## Read first

1. `AGENTS.md` and [REVIEW.md](../../../REVIEW.md), the checklist.
2. The `DESIGN.md` of each package the change touches.
3. Any extra focus the request names (for example the disclosure guards of a runner
   change).

## The change

For a branch, review what would merge: resolve the base (`origin/main` unless told
otherwise; fetch it first), take `git merge-base HEAD <base>` and read
`git diff <merge-base>`, plus untracked files the branch adds. Read the whole diff before
judging, and enough surrounding code, tests and call sites to confirm each finding: a
finding names a scenario the code really reaches.

Report an issue only when it is introduced by the change, concrete, actionable, and
matters for correctness, security, disclosure, determinism or maintainability, or breaks
a REVIEW.md rule. Don't report pre-existing problems, stated intentional changes,
speculation or style.

Run narrow, read-only checks when they settle a question (`cargo test -p <crate>`, a
single test); never a full gate or a heavy build.

## Result

Findings first, most severe first, one per issue:

`[P1] Imperative title — path/to/file:line`

then one short paragraph: the scenario, what goes wrong, and the fix if it is obvious.

- `P0`: release blocker: a weakened guard (REVIEW.md, "Release blockers") or data loss.
- `P1`: a defect to fix before merge.
- `P2`: a defect worth fixing in this PR.
- `P3`: minor, still worth fixing.

With no qualifying finding, say `No findings.`; never invent one. End with a short overall
assessment, what you checked and ran, and what you did not.
