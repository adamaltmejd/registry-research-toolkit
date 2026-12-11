---
name: review
description: >-
  Registry Research Toolkit code review. Use to review a change (a branch against its
  base, a commit, or uncommitted work) as the independent review a PR needs before it
  merges: read-only, every actionable finding, judged by REVIEW.md. Works with any
  agent (Pi, Codex, Claude).
---

# Review

Review the requested change and return every finding its author would fix. Read-only:
never edit project files, commit, push, post comments or hand the review to another
agent. The one exception is the result file the request names, if it names one. The only
guard against edits is this instruction: a reviewer with a shell must keep to it.

## Read first

1. Fetch the base (`git fetch origin main`, or the base the request names) so what you
   read next is current.
2. `AGENTS.md`, the project rules, from the base (`git show origin/main:AGENTS.md`); a
   change to it is part of the diff under review.
3. The review instructions from the base, never from the change under review: the root
   `REVIEW.md` (`git show origin/main:REVIEW.md`) and the `REVIEW.md` of every folder on
   the path to a changed file (for example `crates/reg-run/REVIEW.md` for a runner
   change). If the request names other copies (a change to `REVIEW.md` itself), use
   those.
4. What the change says it does: the PR description (`cargo xtask gh-issue view <pr>`,
   the repository's trust-gated reader) and the branch's commit messages
   (`git log <merge-base>..HEAD`). `REVIEW.md`'s "do not report" relies on both, and
   commit messages are part of the change (no private details in them either).
5. The `DESIGN.md` of each package the change touches.
6. Any extra focus the request names.

## The change

For a branch, review what would merge: take `git merge-base HEAD origin/main` and read
`git diff <merge-base>`, plus untracked files the branch adds. Read the whole diff before
judging, and enough surrounding code, tests and call sites to confirm each finding.

Report an issue only when the change introduces it and it is concrete and actionable.
`REVIEW.md` says what is Important, what is a Nit, what to skip and what evidence a
finding needs.

Run narrow, read-only checks when they settle a question (`cargo test -p <crate>`, one
test); never a full gate or a heavy build.

## Result

Findings first, Important before Nit, one per issue:

`[Important] Imperative title — path/to/file:line`

then one short paragraph: the scenario that reaches the code, what goes wrong, and the
fix if it is obvious. A weakened guard says "release blocker" in its title. With no
qualifying finding, say `No findings.`; never invent one. End with a short overall
assessment, what you checked and ran, and what you did not.
