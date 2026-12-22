# A register project on MONA

[MONA](https://www.scb.se/mona) is Statistics Sweden's microdata platform. No agent runs
on MONA, and row-level data never leaves it: only aggregates checked by the export gate
do, after a human has reviewed them. The agent works on the researcher's machine, from
code, catalog metadata and mock data. Everything on MONA is done by the researcher.

## What MONA gives a project

- A project code `PXXXX` (`P` and four digits) and two network folders its members
  share: `PXXXX_Data`, read-only, where delivered files land, and `PXXXX_Gem`, for the
  project's own files. Data ordered directly from SCB may instead be delivered in SQL
  Server, data source `PXXXX`; the template reads files only.
- A batch runner. It starts one script with no arguments and no terminal, and writes the
  log beside it (`run.R` gives `run.Rout`). The log may show values: it never leaves
  MONA and is never pasted to the agent. Its R (4.6 for Windows) runs in code page
  1252, not UTF-8, and reads `.R` files in it, so code is ASCII (`run.R` checks).
- Upload through a web form: several files at once, text files only, no folders, no
  archives. Every uploaded file lands in one inbox folder.
- No Git and no internet. R packages install from MONA's own mirror.
- Its own export, with size limits per file and per month. So everything that leaves
  is in one folder, `output/export/`, in one format.

## The machines

Facts reported by a user, December 2026:

- A Windows 10 desktop over RDP. A logged-in session has about 16 GB of RAM and is slow.
- Batch jobs are submitted in a GUI, as R, Python or Stata scripts. The toolkit supports
  R only.
- Four batch servers; the user picks one. They differ in maximum run time (80 to 1,000
  hours) and memory per job (80 to 150 GB; short bursts to about 300 GB are normally
  allowed). Two jobs at once per user, often with a queue. An email says when a job ends
  or is killed, and why.
- R probably sees the server's whole memory, not the job's share: never size work from it.
- Project folders are on network disks. Local disk, quota and cores: unknown.
- Batch jobs can query SQL Server directly (SWECOV's holdings are all in SQL). Its
  hardware is unknown.
- Packages come from a local CRAN mirror updated perhaps once or twice a year, probably
  as binaries. So never require a very recent package version.
- Upload: text files only, up to 10 MB each, about 5 minutes until they are in the inbox.
- Export: 10 MB per file, 50 MB a month.

Ask the researcher about anything not listed; do not assume.

## The project folder on MONA

The project folder is a folder in `PXXXX_Gem` by default (the researcher says where), with the same layout as the local one.
Everything the project writes on MONA stays inside it.

```text
<project>\
  run.R                 uploaded once; submitted to the batch runner
  run.Rout              the batch log; stays on MONA
  src\                  every file from the local src/, replaced by each batch
  data\                 every file from the local data/, uploaded when it changes
  output\
    export\             only after a gate pass: the schema's files and receipt.json
    review\             what changed since the last approved export, as CSV; not exported
    run_manifest.json   what ran: file hashes, source id, versions; not exported
    .diagnostics\       the gate's report and review; not exported
  .regkit\
    keys\               the cell-key file; never leaves, never opened by the agent
    staging\, targets\  the run's working files
    exports\            each export that passed, by receipt hash; never leaves
```

## The order of work

1. **The data** (`project-data` skill). A project that waits for data drafts its order
   in `project_data.json` and sends it to whoever delivers: SCB, or a data steward
   following its own instructions. A project whose data is already delivered starts
   from `describe_data.R` instead: the researcher runs `describe_data.R` beside `run.R` on
   MONA through the export gate, reviews and exports the package, and the agent matches it
   to the catalog. Tell the researcher first how much free disk a register of more than
   100 million rows needs, and how to point the temporary files elsewhere
   ([project-data](../../project-data/SKILL.md), "Delivered data", "Disk").
2. **Mock data** (`mock-data` skill). Files shaped like the delivery, in the project's
   `.regkit/mock-data/`. The pipeline is written and run on them first.
3. **A batch.** The agent finishes the batch locally: a mock run from a clean commit
   that ends in a gate pass and prints a source id. The researcher uploads every file
   in `src/`, empties the project's `src\` on MONA and moves the uploaded files from the
   inbox into it (and `run.R` beside it, the first time and after a re-pin; a new or changed file from
   `data/` into `data\`, and a file removed from `data/` deleted from `data\`), then
   submits `run.R`. Emptying first matters: a run stops on a file in `src\` that
   `SRC_FILES` in `src/pipeline.R` does not list, a removed one included. The source id
   covers every file in `data\` when the project has one, a retired one too.
4. **The run** reads `PXXXX_Data`, creates or extends the cell keys, builds the
   pipeline and ends with the export gate ([export-gate.md](export-gate.md)). It is
   real because `DATA_DIR` exists and MONA holds no mock data; a `DATA_DIR` that is
   misspelled or not reachable stops the run at once, naming both folders.
   Any failure, a refused gate included, leaves no `export\`. The researcher tells the
   agent only the refusal's category code (`setup`, `inventory`, `structure`,
   `disclosure`, `backstop`), or the step a run stopped in before the gate, never the
   log.
5. **Review and export.** On a pass the researcher compares the source id at the end of
   `run.Rout` with the one the local mock run printed: equal ids mean the uploaded files
   are the committed ones. The line after it names the steps that produced warnings, if
   any; the researcher tells the agent those names, never the warnings' text. Then:
   - The `BASELINE` line names the export this one is compared with: the last one sent
     out, by its source id and run time. If it names one they did not send out, they
     review every row. `BASELINE: none` or `review everything` means every row is new.
     `KEY EPOCH CHANGED` (or `... UNKNOWN`) means every count has new noise.
     `REVIEW COPIES NOT WRITTEN` means reading the tables in `output\export\` whole;
     `NOT ARCHIVED` means the next run reviews everything. The export stands either way.
   - `output\review\_changes.csv` lists each file and table as new, changed or
     unchanged, with row counts and the flagged rows. The researcher reads the new and
     changed rows in `output\review\<file>.csv` (beside each changed value, the
     approved one), the removed rows in `<file>.removed.csv`, and the flagged rows in
     `unchanged\` (`review.flags`), which holds the rest: a flag can change while the
     values stay. Unchanged means
     equal to an export already sent out, not approved again.
   - Before sending, they check the size of `output\export\`, `receipt.json` included,
     against MONA's 10 MB per file and 50 MB a month. A project's policy keeps
     `max_file_bytes` at or below 10 MB (10000000) on MONA.
   - They zip `output\export\` and send it out through MONA's own export. Nothing else
     leaves. The archive in `.regkit\exports\` stays.
6. **Import.** Outside MONA the import checks each file against `receipt.json`
   ([export-gate.md](export-gate.md), "Importing an export"). The agent sees the files
   only after the researcher has approved them for model access. With the
   baseline-aware `run.R` ([export-gate.md](export-gate.md), "The review"), the
   receipt's SHA-256 goes on a new line of `src/approved.txt`, which the next batch
   uploads with `src/`: that run reviews against this export.

## A steward's delivery

A data steward holds an extract of register data in MONA and delivers from it. Its
catalog knows its holdings and its own file and column names, and its release can lag
the global catalog: the project's `regkit_version` follows the steward's release
(`catalog-search` skill, `references/data-stewards.md`); the local tools run at the latest
release (`project-setup` skill, `references/local-tools.md`) and the export gate is the
plugin's, whatever the release.

The researcher sends the reviewed `project_data.json` to the steward following the
steward's `order_instructions` (in `data.steward_config.presentation` of
`https://<steward-host>/api/context`). The steward writes the MONA order file and runs
the extract; the files land in the project's `PXXXX_Data`, one per delivered table (a
register delivered per year gives one file per year), with a `run_log.csv` whose row
and column counts can be checked against the order (`rows_counted` is the count the
extract made before writing), and which counts the rows a period
filter left out for a missing or unreadable period value (`rows_without_period`). A column the project enters by hand in a
catalog source is extracted by its name, and the run prints a `manual` line naming it
(and the steward's reason when the steward declined to offer it): the data manager
checks the approval covers it. A source entered by hand is added by hand. The project holds none of the steward's tools.

## Not yet tried on MONA

The template is verified locally, under `Rscript` and `R CMD BATCH`. A first real batch
is a trial of: how the batch runner starts `run.R` and from which folder; whether the
web upload changes line endings (file hashes ignore carriage returns); creating and
locking the key file on the network share; installing packages from MONA's mirror.
