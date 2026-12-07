# The pipeline's steps, as targets (run.R builds them; unchanged steps are skipped).
# One target per input, one per analysis, one per disclosed result, and `release`
# last: every disclosed result, bound into the schema's files.

# The files this pipeline sources, in order: a literal list, never computed. A run stops
# on a file in src/ that is not listed here, run.R's own aside (pipeline.R, staging.R,
# review.R, approved.txt and the pinned files). A file keeps its name: list a new one,
# never rename one.
SRC_FILES <- c("cell_key.R", "inputs.R", "disclosure.R", "q001.R")
for (f in SRC_FILES) {
  source(file.path("src", f))
}

always <- targets::tar_cue(mode = "always")
list(
  targets::tar_target(cell_keys, key_state(), cue = always),
  targets::tar_target(
    lisa_files,
    source_files("lisa"),
    format = "file",
    cue = always
  ),
  targets::tar_target(lisa, read_source("lisa", lisa_files)),
  targets::tar_target(income_rows, income_by_sex(lisa)),
  targets::tar_target(
    income_result,
    disclose_income_by_sex(income_rows, cell_keys)
  ),
  targets::tar_target(release, release_tables(income_result))
)
