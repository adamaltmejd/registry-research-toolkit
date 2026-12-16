# The pipeline's steps, as targets (unchanged steps are skipped). One target per input,
# the key step, one per analysis, one per disclosed result, `release` (every disclosed
# result, bound into the schema's files) and `staged` last, which writes them to the
# staging folder the gate checks. On MONA run.R builds it; on a runner server the job
# does (src/make.R).

# The files this pipeline sources, in order: a literal list, never computed. On MONA a
# run stops on a file in src/ that is not listed here, run.R's own aside (pipeline.R,
# review.R, approved.txt and the pinned files). A file keeps its name: list a new one,
# never rename one.
SRC_FILES <- c("cell_key.R", "inputs.R", "disclosure.R", "staging.R")
for (f in SRC_FILES) {
  source(file.path("src", f))
}

always <- targets::tar_cue(mode = "always")
list(
  # No analyses yet. The `research` skill adds, for each input:
  #   targets::tar_target(<input>_files, source_files("<source>"), format = "file",
  #                       cue = always),
  #   targets::tar_target(<input>, read_source("<source>", <input>_files)),
  # each input's person ids, a small target the key step reads instead of the input:
  #   targets::tar_target(<input>_ids, unique(<input>$person_id)),
  # the key step, once, with the ids of every input whose persons a table counts:
  #   targets::tar_target(cell_keys, prepare_keys(<input>_ids, ...), cue = always),
  # and for each question:
  #   targets::tar_target(<rows>, <analysis>(<input>)),   # person-level rows
  #   targets::tar_target(<result>, <disclose>(<rows>, cell_keys)),
  # naming each <result> in release_tables() below. A reference file the project
  # wrote, in data/, is a file target and its reader:
  #   targets::tar_target(<ref>_file, file.path("data", "<ref>.csv"), format = "file"),
  #   targets::tar_target(<ref>, read.csv(<ref>_file, encoding = "UTF-8")),
  targets::tar_target(release, release_tables()),
  targets::tar_target(
    staged,
    write_staging(release, file.path("src", "aggregates.schema.json")),
    cue = always
  )
)
