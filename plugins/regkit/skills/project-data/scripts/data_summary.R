# Data summary: which files a delivery holds, their columns, types, row counts, and for
# delimited text files their separator and encoding (layout facts, never observed values).
# Submit it as it is on the server that holds the data
# (on MONA: upload it, submit it to the batch runner); it takes no arguments and writes
# data_summary.csv to the working directory. Review that file, then send it out.

# ---- Settings (written by the project-data skill; nothing here is edited) ----
DATA_DIR <- "" # the delivered files' absolute folder, forward slashes, never relative
# -----------------------------------------------------------------------------

# A scan that fails leaves no summary from an earlier one.
out <- file.path(getwd(), "data_summary.csv")
unlink(out)
if (file.exists(out)) {
  stop("could not remove the previous ", out)
}
if (!nzchar(DATA_DIR) || !dir.exists(DATA_DIR)) {
  stop("DATA_DIR does not exist: '", DATA_DIR, "'")
}
need <- function(package) {
  if (!requireNamespace(package, quietly = TRUE)) {
    install.packages(package)
  }
  if (!requireNamespace(package, quietly = TRUE)) {
    stop("could not install ", package)
  }
}

# One file's columns: name, type and position, and the file's row count.
columns <- function(path, type) {
  if (type == "parquet") {
    need("arrow")
    reader <- arrow::ParquetFileReader$create(path)
    schema <- reader$GetSchema()
    list(
      names = schema$names,
      rows = reader$num_rows,
      types = vapply(schema$fields, function(f) f$type$ToString(), ""),
      separator = NA_character_,
      encoding = NA_character_
    )
  } else if (type %in% c("dta", "sas7bdat")) {
    need("haven")
    read <- if (type == "dta") haven::read_dta else haven::read_sas
    head <- read(path, n_max = 0)
    list(
      names = names(head),
      rows = nrow(read(path, col_select = 1)),
      types = vapply(head, function(x) class(x)[1], ""),
      separator = NA_character_,
      encoding = NA_character_
    )
  } else {
    # Delimited text: types are guessed from the first 1000 rows; rows are lines - 1.
    sample <- readLines(path, n = 1000, warn = FALSE)
    first <- if (length(sample)) sample[1] else ""
    sep <- if (grepl("\t", first, fixed = TRUE, useBytes = TRUE)) {
      "\t"
    } else if (grepl(";", first, fixed = TRUE, useBytes = TRUE)) {
      ";"
    } else if (grepl("|", first, fixed = TRUE, useBytes = TRUE)) {
      "|"
    } else {
      ","
    }
    # The file's encoding, never the session's: MONA's R runs in code page 1252,
    # not UTF-8. Lines that are not valid UTF-8 are read as Latin-1 / Windows-1252.
    utf8 <- all(validUTF8(sample))
    head <- utils::read.table(
      path,
      sep = sep,
      encoding = if (utf8) "UTF-8" else "latin1",
      header = TRUE,
      nrows = 1000,
      quote = "\"",
      check.names = FALSE,
      comment.char = "",
      fill = TRUE
    )
    # Records, not lines: a quoted field can hold a line break.
    # simplify: count.fields holds one integer per line; count in chunks if a
    # delimited file passes a few hundred million lines.
    fields <- utils::count.fields(
      path,
      sep = sep,
      quote = "\"",
      comment.char = "",
      blank.lines.skip = FALSE
    )
    list(
      names = names(head),
      rows = sum(!is.na(fields)) - 1,
      types = vapply(head, function(x) class(x)[1], ""),
      separator = if (sep == "\t") "tab" else sep,
      encoding = if (utf8) "utf-8" else "windows-1252"
    )
  }
}

# Paths are written relative to DATA_DIR: the folders above it are not the delivery.
files <- list.files(DATA_DIR, recursive = TRUE, full.names = TRUE)
folder <- dirname(list.files(DATA_DIR, recursive = TRUE))
types <- tolower(tools::file_ext(files))
known <- types %in% c("parquet", "dta", "sas7bdat", "csv", "txt", "tsv")
summary <- do.call(
  rbind,
  lapply(which(known), function(i) {
    cat(format(Sys.time(), "%H:%M:%S"), basename(files[i]), "\n")
    cols <- columns(files[i], types[i])
    data.frame(
      table_schema = folder[i],
      table_name = basename(files[i]),
      table_type = types[i],
      column_name = cols$names,
      data_type = unname(cols$types),
      character_maximum_length = NA,
      numeric_precision = NA,
      numeric_scale = NA,
      ordinal_position = seq_along(cols$names),
      row_count = cols$rows,
      separator = cols$separator,
      encoding = cols$encoding
    )
  })
)
# A file of another type is listed by name only.
blank <- function(value) rep(value, sum(!known))
other <- data.frame(
  table_schema = folder[!known],
  table_name = basename(files[!known]),
  table_type = types[!known],
  column_name = blank(NA_character_),
  data_type = blank(NA_character_),
  character_maximum_length = blank(NA),
  numeric_precision = blank(NA),
  numeric_scale = blank(NA),
  ordinal_position = blank(NA_integer_),
  row_count = blank(NA_real_),
  separator = blank(NA_character_),
  encoding = blank(NA_character_)
)
# As UTF-8 bytes: write.csv goes through the native encoding, which on MONA is code
# page 1252 and has no Polish l-stroke. Text quoted, numbers bare, NA empty.
rows <- rbind(summary, other)
quoted <- function(x) {
  paste0("\"", gsub("\"", "\"\"", enc2utf8(x), fixed = TRUE), "\"")
}
cells <- lapply(rows, function(x) {
  text <- if (is.character(x)) {
    quoted(x)
  } else {
    format(x, scientific = FALSE, trim = TRUE)
  }
  ifelse(is.na(x), "", text)
})
lines <- c(
  paste(quoted(names(rows)), collapse = ","),
  do.call(paste, c(cells, sep = ","))
)
writeBin(charToRaw(enc2utf8(paste0(lines, "\n", collapse = ""))), out)
cat("wrote", out, "\n")
