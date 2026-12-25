# Review instructions

What a review of this repository flags and what it skips. Project rules are in
`AGENTS.md`; this file only changes review behavior. Agents other than Claude Code's
review follow it through the [review](.agents/skills/review/SKILL.md) skill.

## What Important means here

Reserve Important for findings that break behavior or weaken a guard. Mark a weakened
guard "release blocker" in the finding's first line, however small the diff:

- **PII leaves MONA or a data server.** Only aggregates leave, through the export gate.
  Nothing that could carry a row-level value (an output file, a log line, an error text,
  a true figure, a cell key, a screenshot) reaches an agent or an external service.
- **Disclosure control weakens.** The gate runs as a fixed step outside the job; the job
  never perturbs or suppresses a published figure itself; sealing, human approval and
  start approval stay; the bytes released are the bytes reviewed. A stock policy
  (`reg_export_gate/schemas/`) that loosens disclosure (a lower floor, a wider p-table,
  higher caps, a new public unit, a dominance rule dropped or relaxed) takes a new name,
  since a server names it and takes up its next version unseen; tightening may keep it.
- **Determinism breaks.** Builds and serializations stay byte-identical for the same
  inputs.
- **A contract goes unvalidated.** JSON and TOML contracts are checked where they are
  read and written (closed types, `deny_unknown_fields`).
- **A failure goes silent.** Errors stop with an actionable message and a stable code;
  nothing falls back quietly.
- **Private details enter the public repository**: a server host name, user name, data
  path, credential or the name of a real study, in code, docs, tests or a commit
  message (`<server>` and `<data-root>` stand in).

Also Important: incorrect logic, and any `AGENTS.md` rule the change clearly breaks,
including migration code, shims or compatibility layers before v1, and a `DESIGN.md`
that no longer matches the behavior the change gives it.

Style, naming and refactoring suggestions are Nit at most.

A review checks the PR's stated goal: report what the PR breaks or states wrongly, and a
guard failure in the code it changes; extensions, hardening, extra tests and older
unrelated bugs stay out, except an older bug that can release personal data.

## Cap the nits

Report at most five Nits per review.

## Do not report

- What CI already enforces: rustfmt, clippy, shellcheck, the SPA's lint and type checks,
  and the repo-policy lints in `crates/xtask/tests/`.
- Lockfiles (`Cargo.lock`, `bun.lock`, `rv.lock`, `curation.lock`), generated files
  (`openapi.json`, the schema snapshots `gate.sh regen` writes) and golden or corpus
  files whose change the PR states.
- Problems the change did not introduce (except as the scope rule above says),
  intentional changes the PR describes, and speculation.

## Evidence

A claim about behavior cites a `file:line` in the source that shows it, not an inference
from a name or a comment. A finding names the scenario that reaches the faulty code.

## Always check

- **Reuse first.** A small leaf (a validator, a write loop, a clamp) is not re-typed where
  `reg-core`, `reg-frame` or another crate already has it, and an installed dependency is
  used where it solves the problem.
- **Tests** follow the [test-audit](.agents/skills/test-audit/SKILL.md) rules: a test pins
  a black-box behavior at a named boundary that is not obvious from running the code; no
  tautological or change-detector tests; one case per behavior; a bug fix adds no
  regression test unless it establishes a product rule that meets that bar. A changed
  contract that no test reaches is worth a finding; a missing unit test is not.
- **Deliberate shortcuts** carry a `simplify:` comment naming their ceiling and upgrade
  trigger.
- **User-facing text** (UI, API messages, skills, steward pages) is plain language with no
  invented concepts.
- **Census fact expressions (`reg_mona_runner/facts.R`).** A change to a T-SQL fact
  expression bumps its census measure version (`VERSIONS` in `census.R`); a DuckDB-only
  shim change does not.
