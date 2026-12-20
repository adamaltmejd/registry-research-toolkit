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

# Stream the whole file in 1 MiB raw chunks to check for NUL bytes (binary) and
# invalid UTF-8 sequences without guessing from a sample.
scan_text_encoding <- function(path) {
  con <- file(path, open = "rb")
  on.exit(close(con), add = TRUE)
  carry <- raw(0)
  invalid_utf8 <- FALSE
  repeat {
    chunk <- readBin(con, what = "raw", n = 1048576L)
    if (!length(chunk)) {
      break
    }
    if (any(chunk == as.raw(0x00))) {
      return(list(binary = TRUE, encoding = "undetermined"))
    }
    if (invalid_utf8) {
      next
    }
    buf <- if (length(carry)) c(carry, chunk) else chunk
    if (!any(buf >= as.raw(0x80))) {
      carry <- raw(0)
      next
    }
    # Split at the last ASCII byte (< 0x80) so no multi-byte UTF-8 sequence is split
    # across chunks. If a chunk holds no ASCII byte at all, hold back only a trailing
    # incomplete UTF-8 lead+continuation tail (at most 3 bytes).
    ascii <- which(buf < as.raw(0x80))
    if (length(ascii)) {
      cut <- ascii[length(ascii)]
      complete <- buf[seq_len(cut)]
      carry <- if (cut < length(buf)) buf[(cut + 1L):length(buf)] else raw(0)
    } else {
      n <- length(buf)
      cut <- n
      while (cut > 0L && buf[cut] >= as.raw(0x80) && buf[cut] <= as.raw(0xbf)) {
        cut <- cut - 1L
      }
      if (cut > 0L && (n - cut) < 3L) {
        cut <- cut - 1L
      } else {
        cut <- n
      }
      complete <- if (cut > 0L) buf[seq_len(cut)] else raw(0)
      carry <- if (cut < n) buf[(cut + 1L):n] else raw(0)
    }
    if (length(complete) && !validUTF8(rawToChar(complete))) {
      invalid_utf8 <- TRUE
      carry <- raw(0)
    }
  }
  if (!invalid_utf8 && length(carry) && !validUTF8(rawToChar(carry))) {
    invalid_utf8 <- TRUE
  }
  list(binary = FALSE, encoding = if (invalid_utf8) "windows-1252" else "utf-8")
}

# Detect the delimiter outside quoted fields, requiring a single candidate whose
# record field count is consistent and at least 2 across the sampled records.
detect_separator <- function(sample_lines) {
  if (!length(sample_lines)) {
    return(NULL)
  }
  candidates <- c("\t", ";", "|", ",")
  matched <- character(0)
  for (cand in candidates) {
    tc <- textConnection(sample_lines)
    counts <- tryCatch(
      utils::count.fields(
        tc,
        sep = cand,
        quote = "\"",
        comment.char = "",
        blank.lines.skip = FALSE
      ),
      error = function(e) NULL,
      warning = function(w) NULL
    )
    close(tc)
    if (is.null(counts) || !length(counts)) {
      next
    }
    # If the 1000-line sample cut a multi-line quoted record, drop the truncated tail.
    if (length(sample_lines) == 1000L && length(counts) > 1L && is.na(counts[length(counts)])) {
      counts <- counts[-length(counts)]
    }
    if (!any(is.na(counts)) && length(unique(counts)) == 1L && counts[1] >= 2L) {
      matched <- c(matched, cand)
    }
  }
  if (length(matched) == 1L) matched else NULL
}

# Confirm that record 1 is a real header before exporting its strings as column names
# (so row values from headerless files never leave the data server):
# - at least 2 records (a header plus at least one data row to compare against);
# - every first-record field is a non-empty, unique, identifier-like token starting
#   with a letter or underscore (never a number, date, missing marker, or line break);
# - at least one column contrasts non-numeric header text with numeric or date values
#   in the sampled data rows.
confirm_header <- function(raw_sample) {
  if (nrow(raw_sample) < 2L || ncol(raw_sample) < 1L) {
    return(FALSE)
  }
  first <- as.character(raw_sample[1L, ])
  trimmed <- trimws(first)
  if (any(is.na(first)) || any(!nzchar(trimmed))) {
    return(FALSE)
  }
  if (any(grepl("[\r\n]", first)) || any(nchar(first) > 128L)) {
    return(FALSE)
  }
  if (any(!grepl("^[[:alpha:]_]", trimmed))) {
    return(FALSE)
  }
  if (any(toupper(trimmed) %in% c("NA", "NULL", "NAN"))) {
    return(FALSE)
  }
  if (any(duplicated(tolower(trimmed)))) {
    return(FALSE)
  }
  is_missing <- function(x) {
    trimws(x) %in% c("", ".", "NA", "na", "NULL", "null", "NaN")
  }
  is_typed <- function(x) {
    grepl("^[+-]?[0-9]+([.,][0-9]+)?$", x) |
      grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}([ T][0-9]{2}:[0-9]{2}(:[0-9]{2})?)?$", x)
  }
  body <- raw_sample[-1L, , drop = FALSE]
  for (j in seq_len(ncol(raw_sample))) {
    vals <- trimws(as.character(body[[j]]))
    vals <- vals[!is.na(vals) & !is_missing(vals)]
    if (length(vals) >= 1L && all(is_typed(vals))) {
      return(TRUE)
    }
  }
  FALSE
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
    enc <- scan_text_encoding(path)
    if (enc$binary) {
      return(list(
        names = NA_character_,
        rows = NA_real_,
        types = NA_character_,
        separator = "undetermined",
        encoding = "undetermined"
      ))
    }
    read_enc <- if (enc$encoding == "utf-8") "UTF-8" else "latin1"
    sample_lines <- readLines(path, n = 1000L, warn = FALSE)
    if (enc$encoding != "utf-8") {
      Encoding(sample_lines) <- "latin1"
      sample_lines <- enc2utf8(sample_lines)
    }
    sep <- detect_separator(sample_lines)
    if (is.null(sep)) {
      return(list(
        names = NA_character_,
        rows = NA_real_,
        types = NA_character_,
        separator = "undetermined",
        encoding = enc$encoding
      ))
    }
    raw_sample <- utils::read.table(
      path,
      sep = sep,
      encoding = read_enc,
      header = FALSE,
      nrows = 1001L,
      quote = "\"",
      check.names = FALSE,
      comment.char = "",
      fill = TRUE,
      colClasses = "character",
      na.strings = character(),
      row.names = NULL
    )
    has_header <- confirm_header(raw_sample)
    head <- utils::read.table(
      path,
      sep = sep,
      encoding = read_enc,
      header = has_header,
      nrows = 1000L,
      quote = "\"",
      check.names = FALSE,
      comment.char = "",
      fill = TRUE,
      row.names = NULL
    )
    # Records, not lines: a quoted field can hold a line break.
    # simplify: count.fields holds one integer per line; count in chunks if a
    # delimited file passes a few hundred million lines.
    count_con <- file(path, open = "rt", encoding = read_enc)
    on.exit(close(count_con), add = TRUE)
    fields <- utils::count.fields(
      count_con,
      sep = sep,
      quote = "\"",
      comment.char = "",
      blank.lines.skip = FALSE
    )
    n_records <- sum(!is.na(fields))
    list(
      names = if (has_header) names(head) else paste0("V", seq_len(ncol(head))),
      rows = if (has_header) n_records - 1L else n_records,
      types = vapply(head, function(x) class(x)[1], ""),
      separator = if (sep == "\t") "tab" else sep,
      encoding = enc$encoding
    )
  }
}

# Paths are written relative to DATA_DIR: the folders above it are not the delivery.
files <- list.files(DATA_DIR, recursive = TRUE, full.names = TRUE)
folder <- dirname(list.files(DATA_DIR, recursive = TRUE))
types <- tolower(tools::file_ext(files))
known <- types %in% c("parquet", "dta", "sas7bdat", "csv", "txt", "tsv", "dat")
summary <- do.call(
  rbind,
  lapply(which(known), function(i) {
    cat(format(Sys.time(), "%H:%M:%S"), basename(files[i]), "\n")
    cols <- columns(files[i], types[i])
    undetermined_cols <- length(cols$names) == 1L && is.na(cols$names)
    data.frame(
      table_schema = folder[i],
      table_name = basename(files[i]),
      table_type = types[i],
      column_name = cols$names,
      data_type = unname(cols$types),
      character_maximum_length = NA,
      numeric_precision = NA,
      numeric_scale = NA,
      ordinal_position = if (undetermined_cols) NA_integer_ else seq_along(cols$names),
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
