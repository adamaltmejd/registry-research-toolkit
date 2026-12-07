# The pipeline's steps, as targets (run.R builds them; unchanged steps are skipped).
# One target per input, one per analysis, one per disclosed result, and `release`
# last: every disclosed result, bound into the schema's files.

# The files this pipeline sources, in order: a literal list, never computed. A run stops
# on a file in src/ that is not listed here, run.R's own aside (pipeline.R, staging.R,
# review.R, approved.txt and the pinned files). A file keeps its name: list a new one,
# never rename one.
SRC_FILES <- c("cell_key.R", "inputs.R", "disclosure.R")
for (f in SRC_FILES) {
  source(file.path("src", f))
}

always <- targets::tar_cue(mode = "always")
list(
  targets::tar_target(cell_keys, key_state(), cue = always),
  # No analyses yet. The `research` skill adds, for each question:
  #   targets::tar_target(<input>_files, source_files("<source>"), format = "file",
  #                       cue = always),
  #   targets::tar_target(<input>, read_source("<source>", <input>_files)),
  #   targets::tar_target(<rows>, <analysis>(<input>)),   # person-level rows
  #   targets::tar_target(<result>, <disclose>(<rows>, cell_keys)),
  # and names each <result> in release_tables() below. A reference file the project
  # wrote, in data/, is a file target and its reader:
  #   targets::tar_target(<ref>_file, file.path("data", "<ref>.csv"), format = "file"),
  #   targets::tar_target(<ref>, read.csv(<ref>_file, encoding = "UTF-8")),
  targets::tar_target(release, release_tables())
)
