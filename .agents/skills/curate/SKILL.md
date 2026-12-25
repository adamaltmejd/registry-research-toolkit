---
name: curate
description: >-
  Register Research Toolkit catalog curation workflow: curated variable and set
  descriptions and identity fixes (splits, merges, occurrence corrections, set
  membership) after new data, a new register or a curation sweep. Use for any pass that
  writes `[[statement]]` entries in `curation/registers/`, alone or as parallel lanes with
  automated review. Not for real-seed builds (build-db) or releases (release).
---

# Curate

Curation writes `[[statement]]` entries in `curation/registers/<provider>/<register>/curation.toml`
and refreshes `curation.lock`. The object model (statements, `set variable`, candidate
splits, `continues`, sets, the lock) is in `crates/DESIGN.md`; read its curation sections
before writing. This skill is the workflow and the pitfalls. Real-seed builds and
diffs are [build-db](../build-db/SKILL.md); releases are [release](../release/SKILL.md).

## Authority

Every ruling cited in a statement's evidence or a PR body must exist: a maintainer
ruling (date, issue or PR) or `crates/DESIGN.md`. A pass run without maintainer review
needs a written delegation, cited in every PR. Without one, stop at the review gate and
ask.

## Worklist and partition

1. Build the worklist from the catalog and the findings file
   (`reg-build build --findings FILE`, see build-db): variables whose used occurrences
   state several provider wordings (`description-default` leaves a partial fold or a
   real difference uncurated), plus F6 source conflicts and continuation proposals.
2. Exclude variables that already have a curated description, and set members when
   sets are curated separately (a set page would show a default on some members only).
3. Partition by register. One lane owns whole registers; no two lanes share one. Shared
   registers caused repeated rebases and relocks.

## Sources

- Read every row text of a column and year. The provider's export can document one column
  several times a year (one row per form or scheme); the catalog keeps every operational
  definition and unit (`show` with evidence, `occurrence_row_text`; `crates/DESIGN.md`,
  "Row texts"), and `variable_text` states none for those years. The rows' labels and
  definitions are not listed: where they differ, only the first row's stands, under an F6
  source conflict.
- Provider exports contain errors: a text recycled from another column's earlier year,
  paired columns swapped, a text copied between variables (a gain text on a loss
  column). Check the raw export first.
  - Export right, catalog wrong: a reader or placement bug. Stop, report it, fix it once
    in code.
  - Export wrong: correct at occurrence level (`set definition` or
    `operational_definition` on the occurrence) only when the column's own text exists
    elsewhere in the sources and matches. Otherwise leave the text out of the
    description and list it as a finding.
- Boilerplate shared by many columns (a definition reused by dozens, "uppgifterna kan
  vara imputerade") is left out, not generalised.
- A public source is allowed only when it is located and cited in the evidence.

## Descriptions

- One curated description per variable: what it means and how it is measured. Differing
  texts are drift to reconcile or an identity problem.
- Describe the variable, never its documentation: no "källan anger", "Se vidare",
  "Jämför", no narration of years. Give years only for a real change in measurement
  (question wording, population, classification version), stated as a fact with its years.
- The dominant defect is a fact true for some years, forms or members written as
  general. Never extend a fact beyond the years or members whose text states it.
- Rewording to fix errors, typos and awkward phrasing is allowed; say only what the
  provider texts or a located source support.
- In the language of the provider's own labels (Swedish for most holders, English for GU's UGU),
  plain, in the style of the existing curated descriptions.
- Evidence form: the ruling line, a one-line reason, then one
  `catalog:variable_text:<variable>:<start>:<end>` line per run that carries a wording.
- A set description says what ties the members together, and names axes only when the
  set has them. It restates no member's text.
- A writer has three outcomes per item: a description, `open` (texts too thin or
  contradictory), or a **set fault**: a member that does not belong, a set that is really
  two or more sets, an obvious missing member, axes wrong or missing against the axis bar,
  or a set that should not exist. Report a set fault with the class, the members and a
  located reason; never write a description that papers over it, and never file it as
  `open`.

## Identity

- Split (`set variable` on the selected occurrences) only when the raw rows show
  materially different things: sector, scheme, unit, population, code meaning. Over
  time use `continues` with an evidenced `at`; parallel tables with different meanings
  are a candidate split without a succession edge.
- Do not split on a lone contradicting row (open it), on differing row texts of one
  column-year alone, or on a historical recoding within one column.
- Set membership and the axis bar follow `crates/DESIGN.md`, "Sets and tags": a set is
  closely related variables of one register, not necessarily one measure; inputs stay
  out. When a variable is split by level of aggregation, each resulting variable stays
  in the set. Axes are optional and have two uses: a dimension, for a set of more
  than two members where some axis value is shared by several members; or an ordering,
  for a set whose number-aware name order is wrong (ranks in words, months,
  low/medium/high), with the rank as the facet value and the word as its label. A
  single-value axis is only ever an ordering: numbered names ("Kod 1" to "Kod 12") need
  none.
- A set left with one member is refused by `reg-build lock` and the build
  (`set-too-small`), at the statement that names the set.
- A new ledger id follows the label-slug rule (`crates/DESIGN.md`, "The ledger") and the
  conventions in the register's `ids.toml`.
- Before splitting, grep the stewards' `curation/` and `ids.toml` for the variable's
  pid. A steward that holds it re-locks at its bump; list it in the PR. Never write
  private steward specifics into the repository or its PRs.
- Earlier curation that is wrong (a bad merge, a wrong label, a stale description) is
  fixed with evidence and listed in the PR.
- Identity commits (`ids.toml`, `set variable`, occurrence corrections) are separate from
  description-only commits.
- Unsure after checking the sources: leave the item open with a located reason. Never guess.

## Adding occurrences or years

Check by identity, not by name, before asserting a year:

- Does the catalog already hold that concept for that table-year under any spelling or
  variable (same source key, same variable)?
- Does a steward already map that physical column and year to a global variable (the
  steward holdings databases from the last release, or the stewards' `curation/` and
  `holdings.toml`)?

A list or document that names a column differently from the export is a spelling question
first, not a missing year. A shared source key does not settle it: `crates/DESIGN.md`,
"Identity", says when two spellings are two columns. Check every source for a year that
shows both. If one does, add the missing years under the other spelling. If none does,
the later spelling is a rename: add no second occurrence under it.

## Review gate

Run all of it before the PR is ready.

1. Mechanical check, scripted and run on every batch: each subject is on the worklist or
   is a split half you created; not a set member; no earlier curated description;
   exactly one description statement; every cited `variable_text` id exists in the
   catalog; no documentation-narration phrases; the provider's label language.
2. Fresh-agent audit. A subagent that did not write the text gets only the provider
   wordings per year (every raw row) and the written description, not your reasons.
   Per item: which claims the wordings do not support; what important content is
   missing; whether the wordings describe one thing or several (a missed split). For a
   set, the auditor reports set faults (the classes above) as their own outcome, separate
   from description defects, with members, a located reason and confirmed or suspect.
   - Coverage: every identity change, occurrence correction and item that differed, and
     a random 20% of the rest.
   - If more than 20% of audited items have a defect in the first round, audit every
     item. Re-audit fixed items until a round finds nothing actionable. Report each
     round's rate and "audited N/N".
   - Convergence: if findings do not stop after two or three re-audits, make the item
     open instead of rewording again, or restrict later rounds to actionable defects
     (unsupported claim, wrong language, a missing axis in a set that meets the axis bar).
3. Lock on the build VM (build-db, "Run on the build VM"), with OPS's go: commit the
   batch, then `buildvm.sh run <out-dir> <worktree> lock <registers…>`. It reads the whole
   corpus, and the script runs one at a time (exit 3 when busy). Batch locks: one at the
   end of a batch. The script writes the changed locks into the worktree; commit them.
   Confirm no diagnostic in the new blocks and that no variable lacks a ledger id.
4. Before merge: the lock in step 3 has refused any set below two members; a VM `build`
   of the head (OPS's go) passes. For the last batch one run does both:
   `lock <registers…> build --fetch-db` (the build uses the new locks). CI green and rebased
   on `origin/main`.
5. Flags, after that build and before merge, by whoever runs it:
   - Compare `sensitive` and `identifier` with the previous release's catalog, as a SQL
     query over the two catalog files. The build run needs `--fetch-db` for the new one;
     the previous one is cached as
     `/work/regkit/.local/buildvm-cache/<repo>/<tag>/reg_meta.db.zst`.
   - Match rows both ways: by FQID and year (catches a respelled column), and by physical
     table, column and period (catches splits).
   - A relaxed flag, or a new occurrence less sensitive than the existing occurrence of
     the same column-year, needs a cited ruling.

Never run a real-seed `lock` or `build` in the box, nor a VM `build` as a check inside a
lane.

## Reporting

- Every curation task records the provider errors it confirms, with the proof, in
  `.local/curation-errors/LIST.md` of the main checkout.
- PR body: scope; rulings cited; counts (written, split, identity fix, occurrence
  correction, open, set-skipped); identity-change table (register, change, new ids);
  open list with located reasons; judgment calls, each with its reason;
  findings left for review (export errors not corrected, and set faults not fixed in the
  pass, with their count and where the list lives); steward impact; checks run and not
  run; audit rates before fixes.
- Set faults from writers and auditors are collected into one list (register, set, class,
  members, located reason, confirmed or suspect). Membership and axis fixes are identity
  changes: fix them in the pass's identity commits or in a follow-up curation PR, never
  silently in a description.
- Keep a running rulings log during the pass. A rule found mid-pass is written down at
  once in the pass's issue. A durable product rule about the catalog model goes into
  `crates/DESIGN.md` through a reviewed PR, not into the skill or the lane's TOML.
- Commits: `curation(reg_meta): …`, one PR per lane, labels `reg_meta` and `enhancement`.
  Keep private steward metadata out of anything on GitHub.

## Parallel lanes

- A brief gives one register set, the rulings, and this skill. Lanes do not share registers.
- Say in the brief: finish all steps without stopping after listing the remaining ones.
- Unattended lanes ask no questions. They decide by the rulings and DESIGN.md, record
  each call under "Judgment calls", and when truly blocked report that and stop.
- A lane ends with a report: the PR number, head sha, counts, the first-round audit rate
  and the lock result. OPS merges.
