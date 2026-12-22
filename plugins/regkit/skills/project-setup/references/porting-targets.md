# An existing `targets` project on a runner server

A project that already builds with `targets` keeps its layout. It gains `runner.toml`,
the job script `make.R`, the pinned schema, policy and `cell_key.R`, a disclosure stage
and a staging target. Nothing below moves its code into `src/pipeline.R`.

## The job

The runner reads only the exit status, and the job's contract is the `REG_*` job variables:
`REG_DATA` (the input folder, read-only), `REG_EXPORT` (an empty staging folder, new each
run), `REG_CACHE` (the job's cache), `REG_KEYS` (the cell-key file), `REG_NEW_EPOCH`, `REG_CPUS` (the job's `cpus`: size workers from it, never from
`parallel::detectCores()`, which is NA in a macOS sandbox) and
`REG_MODE` (`real` on the server, unset in a mock run). Copy the template's
[src/make.R](../template/src/make.R) into the project (as `src/make.R`, or beside
`_targets.R`) and point `run` at the project's own script. Start from the template's
[runner.toml](../template/runner.toml) and keep its `[gate]` block as it is: the
runner refuses a run whose pins differ from the server's files.

```toml
[gate]
schema = { name = "aggregates", version = 5, sha256 = "<as in the template>" }
policy = { name = "aggregates-min10", version = 7, sha256 = "<as in the template>" }

[environment]
lockfile = "rv.lock"
library = "rv/library"

[jobs.pipeline]
run = "Rscript src/make.R _targets.R"
validate = "Rscript -e 'cat(targets::tar_manifest()$name, sep = \"\\n\")'"
cpus = 8
memory = "64G"
timeout = "12h"
```

`make.R` builds with the store at `$REG_CACHE` and exits non-zero when a target errored.
`[environment]` names the lockfile the server builds the packages from and the library
path the project's own activation reads (`rv/library` for rv): the runner places the
built library there in the job's copy. A project on renv names `renv.lock` and its
library folder.

The pipeline must then:

- read its inputs under `Sys.getenv("REG_DATA")`, never a path of its own: one folder
  the project organises (`raw/`, `processed/`), the same layout in
  `.regkit/mock-data/`;
- treat the run as mock unless `Sys.getenv("REG_MODE") == "real"`;
- end in a staging target that always runs (`cue = targets::tar_cue(mode = "always")`)
  and writes the schema's files to `Sys.getenv("REG_EXPORT")`: the template's
  `src/staging.R` (`write_staging()`). A skipped staging target leaves the fresh folder
  empty, and the gate refuses the run (`gate_refused:inventory`);
- make its cell keys in one key step before any table (the template's
  `src/disclosure.R`, `prepare_keys()`), with tables only reading them;
- write nothing into its own folder: the job runs in a read-only copy of the commit.
  Files that outlive a run go in the store; scratch goes in `tempdir()`.

## `_targets.yaml` projects

Each `targets` project in `_targets.yaml` is its own job, selected with `TAR_PROJECT`:

```toml
[jobs.clean]
run = "TAR_PROJECT=clean Rscript src/make.R"
cpus = 8
memory = "64G"
timeout = "12h"

[jobs.analysis]
run = "TAR_PROJECT=analysis Rscript src/make.R"
cache = "clean"
cpus = 8
memory = "64G"
timeout = "6h"
```

A mock run writes into the project folder: `reg-mock` the mock data, `reg-run local` the
mock keys and their marker `.regkit/cell_keys.made`. Git-ignore everything in `.regkit/`
but `mock/` (the template's `gitignore` does); a project with its own `.gitignore` must
cover the marker too.

With `TAR_PROJECT` set and no script argument, `make.R` builds the script
`_targets.yaml` names for that project, with the store `$REG_CACHE/<project>`. A job
that reads another project's targets (`tar_read(x, store = ...)`) shares its cache
(`cache = "clean"`): both stores are then in one cache, so `analysis` reads
`file.path(Sys.getenv("REG_CACHE"), "clean")`. Jobs sharing a cache never run at once.
A job that only prepares data sets `export = false`: it runs no gate and exports
nothing. Every other job ends in the gate, and writes the schema's files with zero rows
where it has nothing to publish.

## Submodules

The runner runs a `git archive` of the commit, which leaves submodules out. Vendor
what the pipeline uses: copy the files into the project (a folder such as `vendor/`),
commit them, and record the source commit in a comment or a `vendor/SOURCE` file. An R
package the project maintains is a package in the lockfile instead, pinned by commit
(a `git` entry in `rproject.toml`). The server never fetches it from that URL: the sync reads it
from the runner's own repository of the URL, which the server's admin names in the
server config. `reg-run packages` lists each git source, checks that the server holds
the pinned commit, and offers to push one it lacks from a local clone
(`--git-source <package>=<path>`); the `research` skill's
`references/runner-human.md`, "Git dependencies", has the details.

## Mock inputs for another project's output

When an input is another project's processed output (a file in `processed/` the server
already holds), the catalog has no metadata for it and `reg-mock` cannot make it. Write
a small script beside the mock rules, `.regkit/mock/processed.R` say, that writes fake
files of the same shape (names, columns, types, a few hundred rows of plausible values,
the same person ids as the register mock where they join) into
`.regkit/mock-data/processed/`, as the template's `check_inputs()` expects them: a
`mock_manifest.json` beside them (`{"files": [{"file": "<name>.parquet"}]}`) and a
`reg_mock` key in each Parquet file's metadata (set on the Arrow table's `$metadata`
before `arrow::write_parquet()`). Commit the script and run it after `reg-mock
generate`. Never copy a real file's values into it.
