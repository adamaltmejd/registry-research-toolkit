# The staging writer, the pipeline's last step: every file the schema declares,
# exactly its staged columns (all but the counts, which the export gate writes from
# their truths and cell keys), each cast to its declared type, into the staging folder
# RRT_OUTPUT names (the runner's, or run.R's .regmeta/staging). A file with no table is
# written with zero rows; a staged column the table lacks is null; a column the schema
# does not stage is dropped. The folder is emptied first: the runner gives a fresh one
# each run, so this target always runs (tar_cue(mode = "always")); a skipped one would
# leave it empty.
CASTS <- list(
  integer = as.integer,
  double = as.double,
  string = as.character,
  boolean = as.logical,
  date = as.Date
)

write_staging <- function(tables, schema, dir = Sys.getenv("RRT_OUTPUT")) {
  if (!nzchar(dir)) {
    stop("RRT_OUTPUT is not set: run the pipeline through run.R or reg-run")
  }
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  unlink(
    list.files(dir, all.files = TRUE, no.. = TRUE, full.names = TRUE),
    recursive = TRUE
  )
  written <- character()
  for (file in jsonlite::read_json(schema)$files) {
    table <- tables[[file$name]]
    n <- if (is.null(table)) 0L else nrow(table)
    staged <- Filter(
      function(col) !col$role %in% c("count", "person_count"),
      file$columns
    )
    out <- lapply(staged, function(col) {
      x <- if (col$name %in% names(table)) table[[col$name]] else rep(NA, n)
      CASTS[[col$type]](x)
    })
    names(out) <- vapply(staged, function(col) col$name, "")
    arrow::write_parquet(as.data.frame(out), file.path(dir, file$name))
    written <- c(written, file$name)
  }
  written
}
