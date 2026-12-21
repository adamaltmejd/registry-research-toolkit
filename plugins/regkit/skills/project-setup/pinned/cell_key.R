# Cell keys for a pipeline's disclosure stage: each cell's true count and its
# cell key, which the toolkit's export gate (0.10.0 and later) turns into the
# published count with the cell key method. A project copies this file
# unchanged and records its SHA-256, like export_gate.R. Base R plus the openssl
# package, for the record keys; the two *_db functions also need DBI and a DuckDB
# connection.
#
# CELL_KEY_VERSION names this file's method; a project pins it.
#
# The method (toolkit issue #2524; reg_export_gate/DESIGN.md, "The disclosure
# control"): every unit (a person, a school, a firm) has a secret record key; a
# cell's key is the sum of its distinct units' record keys, modulo 2^26, or, for
# a count of rows (a model's estimation rows, person-years), the sum over the
# rows of each row's person's key. The pipeline writes the true count and that
# key as two check-only columns; the gate looks them up in the policy's
# p-table, writes the perturbed count, suppresses what rests on too few true
# persons and drops both columns. Same keys and same data give the same output,
# whatever the row order. A cell with one unit more gets an unrelated key, so
# differencing two tables does not recover a unit.
#
# Record keys are integers in [0, 2^26), stored in the key file by unit and id:
# a school's key is the same in every table. The sum is exact at any row count, so
# row order cannot change it: ck_key_sum() sums the high and the low 13 bits of each
# key apart (each sum stays far below 2^53), ck_key_sum_db() sums 128-bit integers.
#
# Functions:
#   ck_keys_create(ids, path, new_epoch = FALSE)  write the key file
#   ck_keys_extend(ids, path)                     add keys for new units
#   ck_keys_read(path)                            the key file, read and checked
#   ck_key_sum(data, by, id, keys, unit, rows)    true counts and cell keys by cell
#   ck_key_table_db(con, keys, table, unit)       the record keys as a DuckDB table
#   ck_key_sum_db(rows, by, keys, query)          the same counts and keys, counted in
#                                                 DuckDB: one row per cell reaches R
#
# `ids` is a vector of person ids, or a list of id vectors named by unit
# (list(person = ..., school = ...)).
#
# The key file stays on the server that holds the data, never in Git, never
# exported. Its epoch, one for every unit, is returned with every result
# (attribute "key_epoch"); the pipeline writes it to the project's run record on
# the server, never to the export.

CELL_KEY_VERSION <- "0.8.0"

CK_MODULUS <- 2^26
CK_HALF <- 2^13

ck_stop <- function(code, message) {
  stop(structure(
    class = c("cell_key_refusal", "error", "condition"),
    list(message = paste0(code, ": ", message), call = NULL, code = code)
  ))
}

# Record keys from the operating system's cryptographic generator (openssl),
# never R's generator, so no seed can reproduce them. Four random bytes per key,
# the top six bits masked off: 2^26 divides 2^32, so every key is equally likely.
# openssl is the helper's one package, for the record keys.
ck_openssl <- function() {
  if (!requireNamespace("openssl", quietly = TRUE)) {
    ck_stop(
      "cell_key_openssl_missing",
      paste(
        "the cell-key helper needs the openssl R package;",
        "install it with install.packages(\"openssl\")"
      )
    )
  }
}

ck_draw <- function(n) {
  ck_openssl()
  b <- matrix(as.integer(openssl::rand_bytes(4L * n)), nrow = 4L)
  b[1L, ] + 256L * b[2L, ] + 65536L * b[3L, ] + 16777216L * bitwAnd(b[4L, ], 3L)
}

# Person ids as text, one text per distinct id: character and factor ids as
# they are, integer ids in full, and double ids only when whole and below 2^53,
# where "%.0f" writes each distinct value differently (x + 0 turns -0 into 0).
# Anything else could give two persons one key, so it is refused. Text is UTF-8
# in the key file: an id whose conversion would lose or change a character (bytes
# in an encoding this session cannot read, as under a C locale) is refused, never
# keyed as a garbled twin.
ck_id_text <- function(x) {
  if (is.character(x) || is.factor(x)) {
    return(ck_utf8(as.character(x)))
  }
  if (is.integer(x) && is.null(attr(x, "class"))) {
    return(as.character(x))
  }
  if (is.double(x) && is.null(attr(x, "class"))) {
    ok <- is.na(x) | (is.finite(x) & x == round(x) & abs(x) < 2^53)
    if (all(ok)) {
      return(ifelse(is.na(x), NA_character_, sprintf("%.0f", x + 0)))
    }
  }
  ck_stop(
    "cell_key_bad_id",
    paste(
      "ids must be character, integer, or whole numbers below 2^53;",
      "convert the id column to character"
    )
  )
}

ck_utf8 <- function(x) {
  # enc2utf8() reads each mark as R does (a "latin1" 0x92 is U+2019); "bytes" has no
  # encoding, and an unmarked string is read in the session's encoding.
  out <- enc2utf8(x)
  bad <- Encoding(x) == "bytes"
  if (any(bad & !is.na(x)) || anyNA(out[!is.na(x)]) || !all(validUTF8(out[!is.na(out)]))) {
    ck_stop(
      "cell_key_bad_id",
      paste(
        "an id cannot be converted to UTF-8 without loss (the session's encoding",
        "is not the one the ids are in); run under a UTF-8 locale or",
        "convert the id column"
      )
    )
  }
  # An unmarked string the session's encoding cannot read: enc2utf8() keeps escape
  # text such as "<e5>", which is valid UTF-8 and wrong; iconv() returns NA.
  unmarked <- which(!is.na(x) & Encoding(x) == "unknown")
  if (anyNA(iconv(x[unmarked], "", "UTF-8"))) {
    ck_stop(
      "cell_key_bad_id",
      paste(
        "an id cannot be converted to UTF-8 without loss (the session's encoding",
        "is not the one the ids are in); run under a UTF-8 locale or",
        "convert the id column"
      )
    )
  }
  Encoding(out) <- "UTF-8"
  out
}

# The units and ids to key: a vector is person ids, a list is id vectors named
# by unit. One row per distinct unit and id.
ck_ids <- function(ids) {
  if (!is.list(ids)) {
    ids <- list(person = ids)
  }
  units <- names(ids)
  if (is.null(units) || anyNA(units) || any(!nzchar(units)) || anyDuplicated(units)) {
    ck_stop("cell_key_bad_unit", "name each list of ids by its unit, once")
  }
  out <- do.call(rbind, lapply(units, function(unit) {
    id <- unique(ck_id_text(ids[[unit]]))
    data.frame(unit = rep(unit, length(id)), id = id)
  }))
  if (anyNA(out$id) || any(out$id == "")) {
    ck_stop("cell_key_bad_id", "an id is missing or empty")
  }
  out
}

# The rows of `ids` (ck_ids()) the key table `keys` lacks.
ck_new <- function(ids, keys) {
  ids[!ck_pair(ids$unit, ids$id) %in% ck_pair(keys$unit, keys$id), , drop = FALSE]
}

# One text per unit and id, unambiguous whatever either holds: the unit's
# length leads.
ck_pair <- function(unit, id) paste0(nchar(unit), ":", unit, id, recycle0 = TRUE)

# Write to a temporary file beside the key file, created owner-only (umask
# 077, so mode 0600 before any content), read it back, and only then rename it
# over the key file. Any warning or mismatch keeps the old file and refuses,
# naming the step and R's message (which holds no key or id). The file is UTF-8
# whatever the locale: written and read as bytes, so a non-ASCII id reads back
# as written under a C locale too.
# On Windows the umask has no effect: the folder's access rights apply.
# Returns the table read back, which is now the key file's.
ck_keys_write <- function(keys, path) {
  # Force the table first: a key draw that fails (openssl missing) is its own
  # refusal, not a write failure.
  force(keys)
  tmp <- tempfile("cell_key_", tmpdir = dirname(path), fileext = ".tmp")
  old_umask <- Sys.umask("077")
  on.exit(Sys.umask(old_umask), add = TRUE)
  fail <- function(step, why) {
    unlink(tmp, expand = FALSE)
    ck_stop(
      "cell_key_write_failed",
      paste0(
        "could not ", step, " the key file (", why,
        "); the previous key file is unchanged"
      )
    )
  }
  step <- function(name, expr) {
    tryCatch(
      withCallingHandlers(expr, warning = function(w) stop(conditionMessage(w))),
      error = function(e) fail(name, conditionMessage(e))
    )
  }
  quote_text <- function(x) {
    paste0("\"", gsub("\"", "\"\"", enc2utf8(x), fixed = TRUE), "\"")
  }
  step("write", {
    lines <- c(
      "\"key_epoch\",\"unit\",\"id\",\"key\"",
      paste(
        as.integer(keys$key_epoch),
        quote_text(keys$unit),
        quote_text(keys$id),
        as.integer(keys$key),
        sep = ","
      )
    )
    con <- file(tmp, "wb")
    tryCatch(writeLines(enc2utf8(lines), con, useBytes = TRUE), finally = close(con))
  })
  back <- step("read back", ck_keys_read(tmp))
  same <- nrow(back) == nrow(keys) &&
    identical(enc2utf8(back$id), enc2utf8(keys$id)) &&
    identical(back$unit, keys$unit) &&
    identical(back$key, as.integer(keys$key))
  if (!same) {
    fail("compare", "the file read back differs from the table written")
  }
  step("rename", if (!file.rename(tmp, path)) stop("file.rename returned FALSE"))
  back
}

# One update of the key file at a time: a lock directory beside it, held from
# the read through the replace. dir.create() is atomic, so a second update
# refuses instead of writing over the first one's new keys.
ck_with_lock <- function(path, update) {
  lock <- paste0(path, ".lock")
  if (!dir.create(lock, showWarnings = FALSE)) {
    ck_stop(
      "cell_key_locked",
      paste(
        "another update of the key file is running (lock", lock, "exists);",
        "wait for it, or delete that folder if no update is running"
      )
    )
  }
  on.exit(unlink(lock, recursive = TRUE, expand = FALSE), add = TRUE)
  update()
}

#' Read and check a key file: columns key_epoch, unit, id, key, one row per unit
#' and id. The unit column is optional: a file without it (cell_key.R 0.5.0 wrote
#' none) holds person keys, so a re-pinned project keeps its keys and its
#' published counts keep their noise; the next write adds the column. The table
#' is marked (class "cell_keys") as read and checked here, so ck_key_sum() can
#' take it in place of the path: a step that counts many tables reads the key
#' file once.
ck_keys_read <- function(path) {
  if (!file.exists(path)) {
    ck_stop("cell_key_no_key_file", "no key file at the given path")
  }
  classes <- c(
    key_epoch = "integer",
    unit = "character",
    id = "character",
    key = "integer"
  )
  lines <- readLines(path, warn = FALSE)
  header <- names(utils::read.csv(text = lines[1], nrows = 0))
  # A key file is UTF-8. One an older cell_key.R wrote in the writing machine's
  # encoding is refused: guessing that encoding could give a published unit another
  # unit's key. A new key epoch replaces it (ck_keys_create(new_epoch = TRUE)).
  if (!all(validUTF8(lines))) {
    ck_stop(
      "cell_key_key_file_not_utf8",
      paste(
        "the key file is not valid UTF-8 (an older cell_key.R wrote ids in the",
        "machine's encoding); start a new key epoch with new_epoch = TRUE"
      )
    )
  }
  # na.strings: an id "NA" is an id, as ck_keys_write() wrote it.
  keys <- utils::read.csv(
    path,
    colClasses = classes[intersect(names(classes), header)],
    na.strings = character(),
    encoding = "UTF-8"
  )
  if (identical(names(keys), c("key_epoch", "id", "key"))) {
    keys <- data.frame(
      key_epoch = keys$key_epoch,
      unit = rep("person", nrow(keys)),
      id = keys$id,
      key = keys$key
    )
  }
  ok <- identical(names(keys), c("key_epoch", "unit", "id", "key")) &&
    nrow(keys) > 0 &&
    !anyNA(keys) &&
    all(nzchar(keys$unit)) &&
    length(unique(keys$key_epoch)) == 1 &&
    keys$key_epoch[[1]] >= 1 &&
    !anyDuplicated(ck_pair(keys$unit, keys$id)) &&
    all(keys$key >= 0 & keys$key < CK_MODULUS)
  if (!ok) {
    ck_stop("cell_key_bad_key_file", "the key file is not a valid key file")
  }
  class(keys) <- c("cell_keys", class(keys))
  keys
}

# The epoch of a key file in any encoding: its first column, ASCII. A new epoch
# must work on a file ck_keys_read() refuses as not UTF-8.
ck_file_epoch <- function(path) {
  lines <- readLines(path, warn = FALSE)
  epoch <- unique(suppressWarnings(as.integer(sub(",.*$", "", lines[-1], useBytes = TRUE))))
  if (length(epoch) != 1L || is.na(epoch) || epoch < 1L) {
    ck_stop("cell_key_bad_key_file", "the key file is not a valid key file")
  }
  epoch
}

#' Write a key file for `ids`, epoch 1. If the file exists, refuses unless
#' `new_epoch = TRUE`, which replaces every key of every unit and raises the
#' epoch by one: tables under different epochs carry independent noise, so
#' publishing the same table under two epochs lets a reader average the noise
#' away. Only on the researcher's explicit request.
ck_keys_create <- function(ids, path, new_epoch = FALSE) {
  ids <- ck_ids(ids)
  ck_with_lock(path, function() {
    epoch <- 1L
    if (file.exists(path)) {
      if (!isTRUE(new_epoch)) {
        ck_stop(
          "cell_key_file_exists",
          "a key file exists; a new key epoch needs new_epoch = TRUE"
        )
      }
      epoch <- ck_file_epoch(path) + 1L
    }
    ck_keys_write(
      data.frame(
        key_epoch = rep(epoch, nrow(ids)),
        unit = ids$unit,
        id = ids$id,
        key = ck_draw(nrow(ids))
      ),
      path
    )
    invisible(epoch)
  })
}

#' Add keys for the units and ids in `ids` the key file lacks, in the same
#' epoch. Existing keys never change, so earlier tables stay consistent.
#' Returns, invisibly, the key file's table as ck_keys_read() gives it, with
#' attribute "added" (the number of keys added): a step passes it to
#' ck_key_sum() without reading the file again.
ck_keys_extend <- function(ids, path) {
  ids <- ck_ids(ids)
  ck_with_lock(path, function() {
    keys <- ck_keys_read(path)
    new <- ck_new(ids, keys)
    if (nrow(new) > 0) {
      keys <- ck_keys_write(
        rbind(
          as.data.frame(unclass(keys)),
          data.frame(
            key_epoch = rep(keys$key_epoch[[1]], nrow(new)),
            unit = new$unit,
            id = new$id,
            key = ck_draw(nrow(new))
          )
        ),
        path
      )
    }
    attr(keys, "added") <- nrow(new)
    invisible(keys)
  })
}

# One integer code per distinct combination of the `by` columns, by exact
# value (match(), not factor(), whose labels merge numbers that print alike);
# NA is its own value, so a string "NA" and a missing value never merge. No
# `by` is one cell, the overall total.
ck_cells <- function(frame, by) {
  if (length(by) == 0) {
    return(rep(1L, nrow(frame)))
  }
  # A factor by its level codes: an explicit NA level and a missing value differ.
  value <- function(x) if (is.factor(x)) as.integer(x) else x
  codes <- lapply(unname(as.list(frame[by])), function(x) {
    x <- value(x)
    match(x, unique(x))
  })
  key <- do.call(paste, c(codes, list(sep = ".")))
  match(key, unique(key))
}

#' True counts and cell keys by `by`.
#'
#' `data` holds the rows to count; `id` names its id column, of the unit `unit`
#' ("person" by default; "school" for school ids, say); `keys` is the key file's
#' path, or the table ck_keys_read() returned for it: a step that counts many
#' tables reads the file once and passes the table to each call.
#'
#' A cell counts its distinct ids (duplicates are dropped). With `rows = TRUE` it
#' counts its rows instead, each keyed by its id's record key, so an id on three
#' rows adds its key three times: a model's estimation rows (obs_true, obs_key),
#' or person-years.
#'
#' Returns one row per non-empty cell, in `by` order: the `by` columns, `n_true`
#' (the true count) and `n_key` (the sum of the record keys modulo 2^26), both
#' check-only: the gate writes the published count from them and never exports
#' either. Rename the two columns to the schema's (`units_true` and `units_key`
#' for a second unit, say). Attribute "key_epoch": write it to the run record.
ck_key_sum <- function(data, by, id, keys, unit = "person", rows = FALSE) {
  if (!all(c(by, id) %in% names(data))) {
    ck_stop("cell_key_bad_column", "a by or id column is not in data")
  }
  counted <- if (isTRUE(rows)) data[c(by, id)] else unique(data[c(by, id)])
  ids <- ck_id_text(counted[[id]])
  if (anyNA(ids)) {
    ck_stop("cell_key_bad_id", "an id is missing")
  }
  k <- if (inherits(keys, "cell_keys")) {
    keys
  } else if (is.character(keys) && length(keys) == 1L) {
    ck_keys_read(keys)
  } else {
    ck_stop(
      "cell_key_bad_keys",
      "keys must be the key file's path or the table ck_keys_read() returned"
    )
  }
  record_key <- k$key[match(ck_pair(unit, ids), ck_pair(k$unit, k$id))]
  missing <- length(unique(ids[is.na(record_key)]))
  if (missing > 0) {
    ck_stop(
      "cell_key_missing_ids",
      paste(
        missing,
        unit,
        "ids have no record key; add them with ck_keys_extend()"
      )
    )
  }

  if (nrow(counted) == 0) {
    # An unused output: zero rows, as the export expects.
    out <- counted[0, by, drop = FALSE]
    out$n_true <- integer()
    out$n_key <- integer()
    attr(out, "key_epoch") <- k$key_epoch[[1]]
    return(out)
  }

  cell <- ck_cells(counted, by)
  first <- !duplicated(cell)
  out <- counted[first, by, drop = FALSE]
  out <- out[order(cell[first]), , drop = FALSE]
  # Whole keys would pass 2^53, where doubles stop being exact, at about 2^27 rows in a
  # cell. Each half is below 2^13, so its sum is exact for any data frame (at most
  # 2^31 - 1 rows).
  half_sum <- function(half) rowsum(as.double(half), cell, reorder = TRUE)[, 1]
  high <- half_sum(record_key %/% CK_HALF)
  low <- half_sum(record_key %% CK_HALF)
  key_sum <- ((high %% CK_HALF) * CK_HALF + low) %% CK_MODULUS
  out$n_true <- as.integer(tabulate(cell))
  out$n_key <- as.integer(key_sum)
  # Rows in `by` order, not input order, so a rerun on reordered data is identical.
  if (length(by) > 0) {
    out <- out[do.call(order, unname(as.list(out[by]))), , drop = FALSE]
  }
  rownames(out) <- NULL
  attr(out, "key_epoch") <- k$key_epoch[[1]]
  out
}

# ---- The same sums in DuckDB, for rows too many to fetch -------------------------

ck_quote_name <- function(name) {
  paste0("\"", gsub("\"", "\"\"", name, fixed = TRUE), "\"", recycle0 = TRUE)
}

#' The record keys of one unit as a temporary DuckDB table, for ck_key_sum_db().
#'
#' `con` is the DuckDB connection; `keys` as in ck_key_sum(). The table is checked
#' here, once: every id present and on one row (a doubled id would join each of its
#' rows twice and inflate a count), every key in range. The result carries that check,
#' and ck_key_sum_db() takes nothing else.
ck_key_table_db <- function(con, keys, table = "ck_record_keys", unit = "person") {
  k <- if (inherits(keys, "cell_keys")) keys else ck_keys_read(keys)
  mine <- k$unit == unit
  frame <- data.frame(id = k$id[mine], key = as.integer(k$key[mine]))
  # A short stand-in for the id: the grouping then holds an integer, not text.
  frame$no <- seq_len(nrow(frame))
  # A driver error can quote an id, so none is passed on.
  found <- tryCatch(
    {
      DBI::dbWriteTable(con, table, frame, temporary = TRUE, overwrite = TRUE)
      DBI::dbGetQuery(con, paste0(
        "SELECT COUNT(*) AS n, COUNT(DISTINCT id) AS ids, ",
        "COUNT(*) FILTER (WHERE key >= 0 AND key < ", sprintf("%.0f", CK_MODULUS), ") AS keyed ",
        "FROM ", ck_quote_name(table)
      ))
    },
    error = function(e) {
      ck_stop("cell_key_table_failed", "could not load the record keys into DuckDB")
    }
  )
  if (!all(c(found$n, found$ids, found$keyed) == nrow(frame))) {
    ck_stop(
      "cell_key_bad_key_file",
      "the record keys are not one valid key per id"
    )
  }
  structure(
    list(con = con, table = table, unit = unit, key_epoch = k$key_epoch[[1]]),
    class = "cell_key_table"
  )
}

#' True counts and cell keys by `by`, counted in DuckDB.
#'
#' `rows` is a SELECT giving one row per row to count: `unit_id`, the id as text
#' written as ck_id_text() writes it, and the `by` columns. It may be several such
#' SELECTs, for rows too many to group at once: they are counted one at a time and their
#' cells added, so **no id may have rows in two of them** (split by a hash of the id); one
#' that did would count twice. `keys` is
#' ck_key_table_db()'s result. `query` runs one statement and returns its data frame; a
#' driver message can quote a value, so the default replaces it with
#' `cell_key_query_failed`, and one given here must hide it too.
#'
#' Returns one row per non-empty cell, in `by` order (text by its bytes, a missing
#' value last): the `by` columns, `n_true` and `n_key` as ck_key_sum() gives them for
#' distinct ids, and `rows_true` and `rows_key` as it does with `rows = TRUE`. An id
#' without a record key stops, as there: the join never drops a row. Attribute
#' "key_epoch" as there.
ck_key_sum_db <- function(
  rows,
  by,
  keys,
  query = function(sql) {
    tryCatch(
      DBI::dbGetQuery(keys$con, sql),
      error = function(e) ck_stop("cell_key_query_failed", "a count failed in DuckDB")
    )
  }
) {
  if (!inherits(keys, "cell_key_table")) {
    ck_stop("cell_key_bad_keys", "keys must be the table ck_key_table_db() returned")
  }
  if (!is.character(rows) || length(rows) == 0) {
    ck_stop("cell_key_bad_rows", "rows must be one or more SELECTs")
  }
  modulus <- sprintf("%.0f", CK_MODULUS)
  cells <- ck_quote_name(by)
  list_of <- function(x) paste0(x, ", ", recycle0 = TRUE, collapse = "")
  count_sql <- function(rows) paste0(
    "WITH ck_rows AS (", rows, "), ",
    # One row per unit and cell, with the unit's rows there.
    "ck_units AS (SELECT ", list_of(paste0("r.", cells, recycle0 = TRUE)),
    "k.no AS ck_no, ANY_VALUE(k.key) AS ck_key, ",
    "COUNT(*) AS ck_n, COUNT(*) - COUNT(r.unit_id) AS ck_null ",
    "FROM ck_rows r LEFT JOIN ", ck_quote_name(keys$table), " k ",
    "ON CAST(r.unit_id AS VARCHAR) = k.id GROUP BY ALL) ",
    "SELECT ", list_of(cells),
    "CAST(COUNT(*) AS DOUBLE) AS n_true, ",
    "CAST(SUM(ck_key) % ", modulus, " AS DOUBLE) AS n_key, ",
    "CAST(SUM(ck_n) AS DOUBLE) AS rows_true, ",
    "CAST(SUM(CAST(ck_n AS HUGEINT) * ck_key) % ", modulus, " AS DOUBLE) AS rows_key, ",
    "CAST(SUM(ck_null) AS DOUBLE) AS ck_null, ",
    "CAST(COUNT(*) - COUNT(ck_no) AS DOUBLE) AS ck_missing ",
    "FROM ck_units",
    if (length(by)) {
      paste0(
        " GROUP BY ", paste(cells, collapse = ", "),
        " ORDER BY ", paste(cells, "ASC NULLS LAST", collapse = ", ")
      )
    }
  )
  found <- do.call(rbind, lapply(rows, function(part) query(count_sql(part))))
  # No rows and no `by` is one row of zeros in SQL, and no cell here.
  found <- found[found$n_true > 0, , drop = FALSE]
  if (any(found$ck_null > 0)) {
    ck_stop("cell_key_bad_id", "an id is missing")
  }
  if (any(found$ck_missing > 0)) {
    ck_stop(
      "cell_key_missing_ids",
      paste(keys$unit, "ids have no record key; add them with ck_keys_extend()")
    )
  }
  counts <- c("n_true", "n_key", "rows_true", "rows_key")
  if (length(rows) > 1L && nrow(found) > 0) {
    cell <- ck_cells(found, by)
    total <- rowsum(as.matrix(found[counts]), cell, reorder = TRUE)
    found <- found[!duplicated(cell), c(by, counts), drop = FALSE]
    found[counts] <- as.data.frame(total)
    keyed <- c("n_key", "rows_key")
    found[keyed] <- found[keyed] %% CK_MODULUS
    if (length(by)) {
      found <- found[do.call(order, c(unname(as.list(found[by])), method = "radix")), , drop = FALSE]
    }
  }
  if (any(found$rows_true > .Machine$integer.max)) {
    ck_stop("cell_key_count_too_large", "a cell holds more than 2^31 - 1 rows")
  }
  out <- found[c(by, counts)]
  out[counts] <- lapply(out[counts], as.integer)
  rownames(out) <- NULL
  attr(out, "key_epoch") <- keys$key_epoch
  out
}
