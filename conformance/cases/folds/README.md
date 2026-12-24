# Fold corpus

The oracle for the text folds of `crates/DESIGN.md` ("Text folds"), read by
`crates/reg-core/tests/fold_corpus.rs` (`cargo test --workspace`).

## Files

Each generated file holds one fold's cases, one JSON object per line, sorted by input:
`{"in": <input>, "out": <expected>}`.

- `fold_identity.jsonl` — column identity: Unicode lowercase with `Final_Sigma`.
- `normalized_search_query.jsonl` — the query normalizer.

`unicode17.jsonl` is hand-written: `{"op", "in", "out", "note"}`. It covers characters
that Unicode 17.0 added or changed, which the generated files exclude. Each `note` names
the UCD 17.0.0 data the expected value comes from.

Strings are escaped where a character would be invisible or ambiguous in the file:
whitespace other than U+0020, marks, controls and format characters appear as `\uXXXX`
(astral characters as surrogate pairs); printable letters, numbers, punctuation and
symbols appear as is.

## Provenance

The generated files are frozen: change an expected value only by hand, naming its source
in the commit. Inputs hold no character unassigned before Unicode 17.0, nor U+0295.
