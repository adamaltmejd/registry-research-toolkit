# Review checklist

What a reviewer of a change to this repository checks, beyond plain correctness. The
procedure (read-only, the merge-base diff, the finding format) is the
[review](.agents/skills/review/SKILL.md) skill. The rules themselves live in `AGENTS.md`,
`ARCHITECTURE.md` and each package's `DESIGN.md`; this file says what to look for.

## Release blockers (P0)

A change that weakens one of the load-bearing guards is a P0, however small the diff:

- **PII never leaves MONA or a data server.** Only aggregates leave, through the export
  gate. Nothing that could carry a row-level value (an output file, a log line, an error
  text, a true figure, a cell key, a screenshot) reaches an agent or an external service.
- **Disclosure control.** The gate runs as a fixed step outside the job; the job never
  perturbs or suppresses a published figure itself; sealing, human approval and start
  approval stay; the bytes released are the bytes reviewed.
- **Determinism.** Builds and serializations stay byte-identical for the same inputs.
- **Contracts.** JSON and TOML contracts are validated where they are read and written
  (closed types, `deny_unknown_fields`).
- **Fail fast.** Errors stop with an actionable message and a stable code; nothing falls
  back silently.

## Repository rules

- **Public repository.** No server host names, user names, data paths, credentials or
  names of real studies in code, docs, tests or commit messages. Use `<server>` and
  `<data-root>`.
- **Pre-v1.** No migration code, shims, deprecation wrappers, compatibility layers or
  handling of older versions. Dead code is deleted, not kept "just in case".
- **Reuse first.** A small leaf (a validator, a write loop, a clamp) is not re-typed where
  `reg-core`, `reg-frame` or another crate already has it; an installed dependency is used
  where it solves the problem. A new dependency removes more than it adds.
- **Deliberate shortcuts** carry a `simplify:` comment naming their ceiling and upgrade
  trigger.

## Tests

A change that adds or changes a test is judged by the
[test-audit](.agents/skills/test-audit/SKILL.md) rules: a test pins a black-box behavior
at a named boundary that is not obvious from running the code; no tautological or
change-detector tests; one case per behavior at its hardest case; a bug fix adds no
regression test. Flag a missing test only when a contract changed and nothing covers it.

## Docs and versions

- A changed behavior or contract updates its `DESIGN.md` in the same change; a design
  note that no longer matches the code is a finding.
- A change under `plugins/regmeta/` bumps the plugin version.
- Skills read GitHub issues only through `cargo xtask gh-issue`.
- User-facing text (UI, API messages, skills, steward pages) is plain language with no
  invented concepts.

## Not findings

Pre-existing problems, intentional behavior changes the PR states, speculative concerns,
and style that does not obscure the code.
