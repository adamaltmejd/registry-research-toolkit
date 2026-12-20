# The delivered files, from the order answer (project-data skill): each source's files
# by delivery year (never parsed from a file name) and its stored column names by the
# project's names. A file that pools several years is listed without a year name and
# maps the delivery's year column to `year`. A file is a path inside the one input
# folder (REG_DATA), the server's data folder, which the mock folder,
# .regkit/mock-data/, mirrors (`raw/<file>.parquet`, say).
SOURCES <- list(
  # <source> = list(
  #   files = c("<year>" = "<file>.parquet"),
  #   columns = c(person_id = "<stored name>", <name> = "<stored name>")
  # )
)

# One source's files, by year. As a `format = "file"` target that always runs, it makes
# the steps that read them run again when a file or the data folder changes (a new
# delivery, regenerated mock data), and checks the inputs in every run.
source_files <- function(name) {
  check_inputs()
  source <- SOURCES[[name]]
  if (is.null(source)) {
    stop("no source named ", name, " in SOURCES")
  }
  file.path(Sys.getenv("REG_DATA"), unname(source$files))
}

# One source as a data frame with the project's column names and `year`.
# simplify: Parquet only; add a reader per format when a delivery needs one.
read_source <- function(name, files = source_files(name)) {
  source <- SOURCES[[name]]
  frames <- lapply(seq_along(files), function(i) {
    years <- names(source$files)
    year <- if (is.null(years)) "" else years[[i]]
    d <- as.data.frame(arrow::read_parquet(
      files[[i]],
      col_select = unname(source$columns)
    ))
    d <- setNames(d[source$columns], names(source$columns))
    # A pooled file has no year name: it maps its own `year` column.
    if (nzchar(year)) {
      d$year <- as.integer(year)
    } else if (!"year" %in% names(d)) {
      stop(
        basename(files[[i]]),
        ": no year name in SOURCES and no `year` column"
      )
    }
    d
  })
  do.call(rbind, frames)
}

# Every file SOURCES names exists; other files in the folder are never read. A mock
# file is listed in the mock_manifest.json reg-mock wrote beside it, and a Parquet file
# carries its "reg_mock" metadata (a real Parquet file does not; text inputs have no
# file metadata, so in real mode a text input listed in a sibling mock_manifest.json is
# refused). The run is mock unless the runner says real (REG_MODE=real; run.R sets it
# when DATA_DIR exists).
check_inputs <- function() {
  dir <- Sys.getenv("REG_DATA")
  mock <- !identical(Sys.getenv("REG_MODE"), "real")
  # Two sources can share one file.
  files <- unique(unlist(lapply(SOURCES, function(s) unname(s$files))))
  absent <- files[!file.exists(file.path(dir, files))]
  if (length(absent)) {
    stop("not in the input folder: ", paste(absent, collapse = ", "))
  }
  text_ext <- c("csv", "txt", "tsv", "dat")
  if (mock) {
    # One manifest per folder reg-mock wrote (raw/, processed/, ...).
    for (folder in unique(dirname(files))) {
      listed <- vapply(
        jsonlite::read_json(file.path(dir, folder, "mock_manifest.json"))$files,
        function(f) f$file,
        ""
      )
      here <- basename(files[dirname(files) == folder])
      if (!all(here %in% listed)) {
        stop("a mock input file is not in its folder's mock_manifest.json")
      }
    }
  } else {
    # Real mode: refuse any text input listed in a sibling mock_manifest.json.
    text_files <- files[tolower(tools::file_ext(files)) %in% text_ext]
    for (folder in unique(dirname(text_files))) {
      manifest <- file.path(dir, folder, "mock_manifest.json")
      if (!file.exists(manifest)) {
        next
      }
      listed <- vapply(
        jsonlite::read_json(manifest)$files,
        function(f) f$file,
        ""
      )
      here <- basename(text_files[dirname(text_files) == folder])
      if (any(here %in% listed)) {
        stop("a real-mode text input is listed in its folder's mock_manifest.json")
      }
    }
  }
  for (file in files) {
    # Text inputs carry no file metadata (provenance is checked against mock_manifest.json above).
    if (tolower(tools::file_ext(file)) %in% text_ext) {
      next
    }
    # No columns are read: only the file's metadata.
    meta <- arrow::read_parquet(
      file.path(dir, file),
      col_select = character(),
      as_data_frame = FALSE
    )$metadata
    labelled <- "reg_mock" %in% names(meta)
    if (labelled != mock) stop(file, ": the mock label does not match the mode")
  }
  invisible(TRUE)
}
