# The delivered files, from the order answer (project-data skill): each source's files
# by delivery year (never parsed from a file name) and its stored column names by the
# project's names. Mock data mirrors them.
SOURCES <- list(
  lisa = list(
    files = c(
      "2021" = "scb_lisa_individer_2021.parquet",
      "2022" = "scb_lisa_individer_2022.parquet"
    ),
    columns = c(person_id = "PersonNr", sex = "Kon", income = "DispInk04")
  )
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

# Every file in `files` exists under `dir` and matches `mock` (TRUE for mock runs,
# FALSE for real runs). Shared by check_inputs() and describe_data.R.
MOCK_DTA_LABEL <- "Synthetic mock data from reg-mock: not real records"

check_input_files <- function(dir, files, mock) {
  files <- unique(gsub("\\\\", "/", files))
  absent <- files[!file.exists(file.path(dir, files))]
  if (length(absent)) {
    stop("not in the input folder: ", paste(absent, collapse = ", "))
  }
  read_manifest <- function(manifest) {
    doc <- tryCatch(
      jsonlite::read_json(manifest),
      error = function(e) stop("invalid mock_manifest.json: ", manifest)
    )
    entries <- if (is.list(doc)) doc[["files"]] else NULL
    if (!is.list(entries) || !is.null(names(entries)) || !length(entries)) {
      stop("invalid mock_manifest.json: `files` must be a non-empty list")
    }
    names_out <- character(length(entries))
    for (i in seq_along(entries)) {
      entry <- entries[[i]]
      name <- if (is.list(entry)) entry[["file"]] else NULL
      if (!is.character(name) || length(name) != 1L || is.na(name) || !nzchar(name)) {
        stop("invalid mock_manifest.json: every `files` entry must have a string `file`")
      }
      names_out[[i]] <- tolower(name)
    }
    names_out
  }
  is_parquet <- function(path) {
    con <- file(path, open = "rb")
    on.exit(close(con), add = TRUE)
    identical(readBin(con, what = "raw", n = 4L), charToRaw("PAR1"))
  }
  is_dta <- function(path) {
    con <- file(path, open = "rb")
    on.exit(close(con), add = TRUE)
    identical(readBin(con, what = "raw", n = 11L), charToRaw("<stata_dta>"))
  }
  folders <- if (length(files)) unique(dirname(files)) else "."
  for (folder in folders) {
    manifest <- file.path(dir, folder, "mock_manifest.json")
    here <- if (length(files)) tolower(basename(files[dirname(files) == folder])) else character()
    if (mock) {
      if (!file.exists(manifest)) {
        stop("missing mock_manifest.json in input folder")
      }
      listed <- read_manifest(manifest)
      if (!all(here %in% listed)) {
        stop("a mock input file is not in its folder's mock_manifest.json")
      }
    } else if (file.exists(manifest)) {
      listed <- read_manifest(manifest)
      if (any(here %in% listed)) {
        stop("a real-mode input is listed in its folder's mock_manifest.json")
      }
    }
  }
  unmarked_ext <- c("csv", "txt", "tsv", "dat", "sas7bdat")
  for (file in files) {
    path <- file.path(dir, file)
    ext <- tolower(tools::file_ext(file))
    if (is_parquet(path) || ext == "parquet") {
      meta <- arrow::read_parquet(
        path,
        col_select = character(),
        as_data_frame = FALSE
      )$metadata
      labelled <- "reg_mock" %in% names(meta)
      if (labelled != mock) stop(file, ": the mock label does not match the mode")
    } else if (is_dta(path) || ext == "dta") {
      hdr <- suppressWarnings(haven::read_dta(path, n_max = 0L))
      labelled <- identical(attr(hdr, "label"), MOCK_DTA_LABEL)
      if (labelled != mock) stop(file, ": the mock label does not match the mode")
    } else if (ext %in% unmarked_ext) {
      next
    } else {
      meta <- arrow::read_parquet(
        path,
        col_select = character(),
        as_data_frame = FALSE
      )$metadata
      labelled <- "reg_mock" %in% names(meta)
      if (labelled != mock) stop(file, ": the mock label does not match the mode")
    }
  }
  invisible(TRUE)
}

# Every file SOURCES names exists; other files in the folder are never read.
# The run is mock unless the runner says real (REG_MODE=real; run.R sets it when
# DATA_DIR exists).
check_inputs <- function() {
  dir <- Sys.getenv("REG_DATA")
  mock <- !identical(Sys.getenv("REG_MODE"), "real")
  # Two sources can share one file.
  files <- unique(unlist(lapply(SOURCES, function(s) unname(s$files))))
  check_input_files(dir, files, mock)
}
