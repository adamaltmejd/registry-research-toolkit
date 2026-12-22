# Research and evidence contracts

These are requirements on what a project records and releases, not a required directory
tree or file format. Use simple files and existing tools.

## Questions

Each Markdown ticket has stable id, title, status and depends_on frontmatter. Add
evidence or run references and supersession links when there are any. Tickets are plain
Markdown: no validator. Keep question, rationale, method, answer, evidence and
limitations in readable prose.

Use a small status vocabulary, e.g. proposed, ready, awaiting-results, reviewed, closed,
superseded. Distinguish answered, inconclusive and rejected outcomes in prose. Mock
verification is not an empirical answer. Closing hides a ticket from the active board,
not from history. A changed source definition flags dependent findings for review; it
does not invalidate them by itself.

## Source contracts

Document the relevant columns and types, source filename and format, entity or grain,
uniqueness, year coverage, units and encoding, sentinel values, cardinality, timing and
the evidence for each. Keep ids exact; avoid floating-point conversion. Do not assume
every Swedish source uses the same encoding or identifiers. Distinguish absent rows,
missing values, zero, conflicting classifications and suppression. Keep source-validity
bounds apart from analysis eligibility: valid out-of-sample cohorts must not fail global
assertions.

Keep lookup tables the project takes from elsewhere, with their revision and provenance.
Read only the columns and partitions needed. A bridge for an existing input format stays
narrow and on the server; never export individual-level bridge files.

## Server boundaries

- Ingestion, person-level caches, real assertions, investigations and the export gate
  run on the server that holds the data. No model calls there, and no automatic copying
  of raw data off it.
- Never ask for a server alias, credentials or a private path, never use ssh, never open
  the restricted desktop, and never use a remote model to inspect data there.
- A server that is neither MONA nor one with the toolkit's runner is not supported by
  this skill: ask the researcher how its runs, reviews and releases are done before
  writing anything for it.
- An unreadable directory, invalid input or failed assertion stops the run. Never retry
  in the other mode.
- Before reading mock inputs, check that they are an invented set; a mode flag or
  filename is not enough. `reg-mock` lists its files in `mock_manifest.json` and labels
  each with `reg_mock` metadata, and a real input must not carry that label
  (`check_inputs()` in `src/inputs.R`).

## Batch and run

A batch names its tickets and the processing and configuration it needs. Each run has a
unique evidence id and records the source commit (on MONA, the run's source id), hashes
of configuration and lockfile, data mode, input releases, software versions, completed
checks and artifact hashes. Keep this history locally, without relying on the server to
keep old code, caches or outputs. Never export raw paths, ids, values or exception dumps
as provenance.

Execution source is committed. Send only the declared sources from that commit (on MONA,
every file in `src/` and `data/`), never untracked helpers, and keep those commits
reachable. Source readers never alter their inputs, and outputs never overlap inputs.

## Results and disclosure

Keep restricted intermediates apart from releasable output. A release lists its
aggregate files, schemas and content hashes, tied to a run and a mode. Build it clean:
never merge old output into it. An unknown, extra, missing or changed file fails release
and import. Check archive paths, links and sizes before extracting.

The export gate ([export-gate.md](export-gate.md)) is the disclosure check: toolkit code,
run on the server without model access as the last stage of every remote batch, over the
complete candidate release. Nothing a batch exports bypasses it. A missing schema or
policy, an undeclared or malformed file, a gate error, a failed check or an incomplete
analysis blocks publication; checking partial outputs must never turn a failed run into
a releasable one, and any change to the staged files needs a new check. Its report stays
on the server, and a refusal tells the agent codes and declared names, never a value. Never loosen a policy to make a
failing run pass; change one only when the researcher asks.

Names and identifier patterns cannot establish that output is safe. Publish declared
aggregate fields through narrow writers, and consider unique-person support, nonmissing
counts and complements, related margins and differencing. Never invent universal Swedish
thresholds, or claim that a minimum count alone makes earnings statistics safe. A policy
chosen only for mock runs does not authorize a real release. Record overlapping real
releases for review; do not build a general disclosure solver.

The gate's pass, any export approval the institution requires and a human's approval for
model access are three separate things. A gate pass never authorizes model ingestion. A
human reviews the export on the server, before it leaves; replacing its bytes
invalidates the approval. Approved real aggregate results may be tracked in Git.
Unreviewed local files need a real access boundary, not merely an ignored path or a
prompt, and the agent never previews, indexes or loads them. Keep raw logs, exceptions
and unreviewed diagnostic values out of tool responses; a blocked run may give status
metadata, never raw failure text or unchecked files.

Mock outputs, caches and renders are separate from real ones. Never relabel mock output
as real or let it stand in for a missing real result.

The export is the aggregate Parquet files the schema declares and the gate's
`receipt.json`. Keep units and column definitions in the project's data dictionary, not
in extra exported files. Make tables and figures locally from the export; do not export
model objects or other rendered files in its place. Use only quantities the cleared files
support: a suppressed cell stays missing, never zero, and hidden margins and
denominators are never reconstructed. A change of presentation needs no remote run; a
new sample, grouping or statistic does.
