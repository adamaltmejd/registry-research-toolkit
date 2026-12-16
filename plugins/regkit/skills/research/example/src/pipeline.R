# The pipeline's steps, as targets (unchanged steps are skipped). One target per input,
# the key step, one per analysis, one per disclosed result, `release` and `staged` last.

# The files this pipeline sources, in order: a literal list, never computed. On MONA a
# run stops on a file in src/ that is not listed here, run.R's own aside (pipeline.R,
# review.R, approved.txt and the pinned files). A file keeps its name: list a new one,
# never rename one.
SRC_FILES <- c("cell_key.R", "inputs.R", "disclosure.R", "staging.R", "q001.R")
for (f in SRC_FILES) {
  source(file.path("src", f))
}

always <- targets::tar_cue(mode = "always")
list(
  targets::tar_target(
    lisa_files,
    source_files("lisa"),
    format = "file",
    cue = always
  ),
  targets::tar_target(lisa, read_source("lisa", lisa_files)),
  targets::tar_target(lisa_ids, unique(lisa$person_id)),
  targets::tar_target(cell_keys, prepare_keys(lisa_ids), cue = always),
  targets::tar_target(income_rows, income_by_sex(lisa)),
  targets::tar_target(
    income_result,
    disclose_income_by_sex(income_rows, cell_keys)
  ),
  targets::tar_target(release, release_tables(income_result)),
  targets::tar_target(
    staged,
    write_staging(release, file.path("src", "aggregates.schema.json")),
    cue = always
  )
)
