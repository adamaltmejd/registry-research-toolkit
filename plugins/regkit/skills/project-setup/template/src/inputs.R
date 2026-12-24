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
    # arrow gives an int64 column as integer64 when a year holds a value beyond 32 bits,
    # and rbind() then reads those bits as tiny decimals: make it a double, exact below 2^53.
    for (column in names(d)[vapply(d, inherits, logical(1), "integer64")]) {
      x <- bit64::as.double.integer64(d[[column]])
      if (any(abs(x) >= 2^53, na.rm = TRUE)) {
        stop(
          basename(files[[i]]),
          ": column ",
          column,
          " holds a whole number of 2^53 or more, which a double cannot hold exactly"
        )
      }
      d[[column]] <- x
    }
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
# FALSE for real runs). A mock file is listed in the mock_manifest.json reg-mock wrote
# beside it, and a Parquet file (detected by its PAR1 header, whatever its extension)
# carries its "reg_mock" metadata while a Stata .dta file (detected by <stata_dta> or
# .dta extension) carries reg-mock's dataset label; a real file carries neither and is
# not listed in any sibling mock_manifest.json. Shared by check_inputs() and
# describe_data.R so input verification runs before any row scan.
MOCK_DTA_LABEL <- "Synthetic mock data from reg-mock: not real records"

check_input_files <- function(dir, files, mock, allow_unreadable = FALSE) {
  files <- unique(gsub("\\\\", "/", files))
  absent <- files[!file.exists(file.path(dir, files))]
  if (length(absent)) {
    stop("not in the input folder: ", paste(absent, collapse = ", "), call. = FALSE)
  }
  read_manifest <- function(manifest, rel_manifest) {
    doc <- tryCatch(
      suppressWarnings(jsonlite::read_json(manifest)),
      error = function(e) stop("invalid mock_manifest.json: ", rel_manifest, call. = FALSE)
    )
    entries <- if (is.list(doc)) doc[["files"]] else NULL
    if (!is.list(entries) || !is.null(names(entries)) || !length(entries)) {
      stop("invalid mock_manifest.json: `files` must be a non-empty list", call. = FALSE)
    }
    names_out <- character(length(entries))
    for (i in seq_along(entries)) {
      entry <- entries[[i]]
      name <- if (is.list(entry)) entry[["file"]] else NULL
      if (!is.character(name) || length(name) != 1L || is.na(name) || !nzchar(name)) {
        stop(
          "invalid mock_manifest.json: every `files` entry must have a string `file`",
          call. = FALSE
        )
      }
      names_out[[i]] <- tolower(name)
    }
    names_out
  }
  read_magic <- function(path) {
    tryCatch(
      suppressWarnings({
        con <- file(path, open = "rb")
        on.exit(close(con), add = TRUE)
        readBin(con, what = "raw", n = 11L)
      }),
      error = function(e) NULL
    )
  }
  read_parquet_meta <- function(path) {
    tryCatch(
      suppressWarnings(list(
        ok = TRUE,
        meta = arrow::read_parquet(
          path,
          col_select = character(),
          as_data_frame = FALSE
        )$metadata
      )),
      error = function(e) list(ok = FALSE)
    )
  }
  read_dta_header <- function(path) {
    tryCatch(
      suppressWarnings(list(
        ok = TRUE,
        hdr = haven::read_dta(path, n_max = 0L)
      )),
      error = function(e) list(ok = FALSE)
    )
  }
  folders <- if (length(files)) unique(dirname(files)) else "."
  for (folder in folders) {
    rel_manifest <- if (folder == ".") "mock_manifest.json" else paste0(folder, "/mock_manifest.json")
    manifest <- file.path(dir, folder, "mock_manifest.json")
    here <- if (length(files)) tolower(basename(files[dirname(files) == folder])) else character()
    if (mock) {
      if (!file.exists(manifest)) {
        stop(
          "missing mock_manifest.json in input folder ",
          if (folder == ".") dir else file.path(dir, folder),
          ': write {"files": [{"file": "<name>"}]}, naming each mock file in it',
          call. = FALSE
        )
      }
      listed <- read_manifest(manifest, rel_manifest)
      if (!all(here %in% listed)) {
        stop("a mock input file is not in its folder's mock_manifest.json", call. = FALSE)
      }
    } else if (file.exists(manifest)) {
      listed <- read_manifest(manifest, rel_manifest)
      if (any(here %in% listed)) {
        stop("a real-mode input is listed in its folder's mock_manifest.json", call. = FALSE)
      }
    }
  }
  unmarked_ext <- c("csv", "txt", "tsv", "dat", "sas7bdat")
  unreadable <- character()
  record_unreadable <- function(file, status) {
    if (!isTRUE(allow_unreadable)) {
      stop(file, ": could not read the file's mock label", call. = FALSE)
    }
    status
  }
  for (file in files) {
    path <- file.path(dir, file)
    ext <- tolower(tools::file_ext(file))
    magic <- read_magic(path)
    if (is.null(magic)) {
      status <- if (ext == "parquet") {
        "parquet_read_failed"
      } else if (ext %in% c("dta", "sas7bdat")) {
        "haven_read_failed"
      } else {
        "undetermined"
      }
      unreadable[[file]] <- record_unreadable(file, status)
      next
    }
    has_par1 <- length(magic) >= 4L && identical(magic[1:4], charToRaw("PAR1"))
    has_dta <- length(magic) >= 11L && identical(magic[1:11], charToRaw("<stata_dta>"))
    # Content, not extension, decides Parquet and Stata checks: any file starting
    # with PAR1 or <stata_dta> must carry (mock) or lack (real) its mock marker
    # whatever its extension.
    if (has_par1 || ext == "parquet") {
      # No columns are read: only the file's metadata.
      res <- read_parquet_meta(path)
      if (!isTRUE(res$ok)) {
        unreadable[[file]] <- record_unreadable(file, "parquet_read_failed")
        next
      }
      labelled <- "reg_mock" %in% names(res$meta)
      if (labelled != mock) stop(file, ": the mock label does not match the mode", call. = FALSE)
    } else if (has_dta || ext == "dta") {
      res <- read_dta_header(path)
      if (!isTRUE(res$ok)) {
        unreadable[[file]] <- record_unreadable(file, "haven_read_failed")
        next
      }
      labelled <- identical(attr(res$hdr, "label"), MOCK_DTA_LABEL)
      if (labelled != mock) stop(file, ": the mock label does not match the mode", call. = FALSE)
    } else if (ext %in% unmarked_ext) {
      next
    } else {
      res <- read_parquet_meta(path)
      if (!isTRUE(res$ok)) {
        unreadable[[file]] <- record_unreadable(file, "parquet_read_failed")
        next
      }
      labelled <- "reg_mock" %in% names(res$meta)
      if (labelled != mock) stop(file, ": the mock label does not match the mode", call. = FALSE)
    }
  }
  invisible(unreadable)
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
