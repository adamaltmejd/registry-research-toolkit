options(echo = FALSE) # R CMD BATCH: keep the script out of the .Rout (non-interactive only)

# census.R: the steward's database census, run by hand inside MONA by the
# coordinator, once per delivery.
#
# Lists the objects the steward's settings select (views first) from
# INFORMATION_SCHEMA, and profiles every column of every selected object by its
# storage type: nulls of every column; the int64 key shape extract.R needs on
# key and [[lopnr]] columns, the separator profile on [[packed]] columns, the
# date encodings and years on declared period columns; and the duplicate rows of
# each declared row key. Exact results go to a state folder that stays on
# MONA; a rerun scans only what changed. It writes two files to export:
# storage_export.csv (the nine INFORMATION_SCHEMA.COLUMNS fields the holdings
# build reads) and census.csv (names, measures and counts, every count rounded
# up to the next multiple of 10, a true 0 published as 0). No value, length or
# exact count is written to them.
#
# Run: source("census.R") in R on MONA, `Rscript census.R`, or
# `R CMD BATCH census.R`, beside the steward's extract-config.json and its
# `census` settings (REG_EXTRACT_CONFIG names another path). Packages: base R
# (>= 4.2), DBI, odbc and jsonlite, and digest where R is older than 4.5,
# installed first when missing. Rationale and the census.csv format:
# reg_mona_runner/DESIGN.md, "Census".
#
# R on MONA runs in code page 1252, not UTF-8. This file is ASCII only: a
# non-ASCII name reaches SQL Server as NCHAR() code points, never as R string
# bytes (non-ASCII identifiers sent as text fail on MONA), and every file read or
# written is UTF-8 bytes, never native text.

# ---- shared.R: begin ------------------------------------------------------------
# reg_mona_runner/shared.R: the helpers and rules extract.R and census.R share.
# Each script is uploaded to MONA alone, so this file is copied into both between
# the "shared.R: begin" and "shared.R: end" marker lines. Edit shared.R, never a
# copy: an xtask test (crates/xtask/tests/runner_shared.rs) fails when a copy
# differs, and `REG_META_BLESS=1 cargo test -p xtask --test runner_shared`
# rewrites the copies.

# ---- Steward configuration ----------------------------------------------------------

# Everything steward-specific is a small JSON file the steward repository keeps:
# `extract-config.json` in R's working directory, or the file REG_EXTRACT_CONFIG
# names. Closed keys: `steward` (the manifest's provenance.steward this deployment
# serves), `base` (the export root holding orders/, orders/archive/ and
# export_data/, and census.R's census/) and `odbc` (the DBI::dbConnect arguments
# for odbc::odbc(), all strings: Driver, Server, Database, Trusted_Connection), and
# optionally `fetch_rows` (rows per fetch, and so per Parquet row group;
# FETCH_ROWS when absent) and `census` (census.R's settings, which census.R
# checks; extract.R ignores them). Read in main(), once the packages are in place.
read_config <- function() {
  path <- Sys.getenv("REG_EXTRACT_CONFIG", "extract-config.json")
  if (!file.exists(path)) {
    return(paste0("no steward configuration: ", path))
  }
  cfg <- tryCatch(
    jsonlite::read_json(path, simplifyVector = FALSE),
    error = function(e) NULL
  )
  strings <- function(x) {
    is_object(x) && all(nzchar(names(x))) && all(vapply(x, is_string, TRUE))
  }
  whole <- function(x) {
    is.numeric(x) && length(x) == 1L && !is.na(x) && x >= 1 &&
      x <= .Machine$integer.max && x == round(x)
  }
  if (
    !is_object(cfg) ||
      !all(c("steward", "base", "odbc") %in% names(cfg)) ||
      !all(names(cfg) %in% c("steward", "base", "odbc", "fetch_rows", "census")) ||
      anyDuplicated(names(cfg)) ||
      ("fetch_rows" %in% names(cfg) && !whole(cfg$fetch_rows)) ||
      !is_string(cfg$steward) ||
      !grepl("^[a-z0-9]+(-[a-z0-9]+)*$", cfg$steward) ||
      !is_string(cfg$base) ||
      !nzchar(cfg$base) ||
      !strings(cfg$odbc)
  ) {
    return(paste0(
      "steward configuration ",
      path,
      " is not {\"steward\": slug, \"base\": path, \"odbc\": {name: string}},",
      " with an optional \"fetch_rows\": positive whole number and \"census\""
    ))
  }
  cfg$path <- path
  cfg$fetch_rows <- as.integer(if (is.null(cfg$fetch_rows)) FETCH_ROWS else cfg$fetch_rows)
  cfg$connect <- function() {
    con <- do.call(
      DBI::dbConnect,
      c(
        list(odbc::odbc()),
        cfg$odbc,
        list(encoding = "UTF-8", bigint = "character")
      )
    )
    tryCatch(
      {
        driver_check(DBI::dbGetInfo(con), path)
        DBI::dbExecute(con, paste("SET LOCK_TIMEOUT", LOCK_TIMEOUT_MS))
      },
      error = function(e) {
        try(DBI::dbDisconnect(con), silent = TRUE)
        stop(e)
      }
    )
    con
  }
  cfg
}

# The runners read through Microsoft's "ODBC Driver 18 for SQL Server" or later
# (maintainer, 2026-12-07; no legacy support before v1). The legacy Windows "SQL
# Server" driver, which a DSN on MONA names, fails a row whose long column comes
# before an ordinary one (SQLSTATE 07009) and describes date, datetime2 and
# varchar(max) as down-level types. `info` is DBI::dbGetInfo() of the connection:
# drivername is the driver's library (msodbcsql18.dll, libmsodbcsql-18.so) and
# driver.version its version ("18.07.0002"). A refusal is a "runner_driver"
# condition, whose message the caller prints as the headline (connect_failure).
driver_check <- function(info, path) {
  name <- if (is_string(info$drivername)) info$drivername else "unknown"
  version <- if (is_string(info$driver.version)) info$driver.version else ""
  major <- suppressWarnings(as.integer(sub("[.].*", "", version)))
  if (grepl("msodbcsql", name, ignore.case = TRUE) && !is.na(major) && major >= 18L) {
    return(invisible())
  }
  stop(structure(
    class = c("runner_driver", "error", "condition"),
    list(
      message = paste0(
        "the ODBC driver is ", name, if (nzchar(version)) paste0(" ", version),
        "; the runner needs \"ODBC Driver 18 for SQL Server\" or later: in ", path,
        " set \"odbc\" to {\"Driver\": \"ODBC Driver 18 for SQL Server\", \"Server\": ...,",
        " \"Database\": ..., \"Trusted_Connection\": \"Yes\"}, without \"dsn\""
      ),
      call = NULL
    )
  ))
}

# The console headline of a failed connection: a driver refusal's own message,
# otherwise the SQLSTATE only (the driver's message goes to the error block).
connect_failure <- function(e) {
  if (inherits(e, "runner_driver")) {
    conditionMessage(e)
  } else {
    paste0("cannot connect to the database", sqlstate(e))
  }
}

# Rows per fetch when the steward configuration names no `fetch_rows`.
FETCH_ROWS <- 100000L

# How long a statement waits for any one lock before it fails (SQL Server error
# 1222) and is reported like any other query failure. SQL Server's default is to
# wait forever: on MONA (2026-12) a census query blocked behind another session's
# lock ran 90 hours with no output. Ten minutes is far beyond a lock a reader of a
# delivered database meets in normal use and bounds what an object being reloaded
# costs; a rerun scans the failed object again. It limits only waiting for a lock,
# never a long scan that is running.
LOCK_TIMEOUT_MS <- 600000L

# ---- Storage types ---------------------------------------------------------------

ENCODINGS <- c("date", "year", "yyyymm", "yyyymmdd")
DATE_TYPES <- c(
  "date",
  "datetime",
  "datetime2",
  "smalldatetime",
  "datetimeoffset"
)
NUMBER_TYPES <- c(
  "tinyint",
  "smallint",
  "int",
  "bigint",
  "decimal",
  "numeric",
  "float",
  "real"
)
TEXT_TYPES <- c("char", "varchar", "nchar", "nvarchar")
INT_TYPES <- c("tinyint", "smallint", "int")
STRING_TYPES <- c(TEXT_TYPES, "text", "ntext")

# The SQL types an SCB lopnummer column (the order's `lopnr`) may be stored as,
# which extract.R's lopnr_digits() reads as int64 (#2648): integers, decimals, a
# double-precision float and text. lopnr_storage in
# crates/reg-readers/src/holdings.rs admits the same, so a steward learns of any
# other at build time. Single precision (real, float(1..24)) is refused: above
# 2^24 it has already merged distinct keys.
LOPNR_TYPES <- c(INT_TYPES, "bigint", "decimal", "numeric", "float", STRING_TYPES)

lopnr_storage_ok <- function(type, precision) {
  type %in% LOPNR_TYPES && !(type == "float" && !is.na(precision) && precision <= 24)
}

# ---- Console and packages ---------------------------------------------------------

# Flushed after every line: in a batch run R buffers its output, and a line
# printed before a minutes-long step reached the .Rout only after it (MONA,
# 2026-11-24).
say <- function(...) {
  cat(paste0(...), "\n", sep = "")
  # Both: R CMD BATCH writes to a file connection, Rterm and Rgui to a console.
  flush(stdout())
  flush.console()
}

# The underlying R or driver message of a failure, between marker lines. It can
# quote a row value, so it goes to the console only, which stays on MONA, never
# to a file the script writes.
error_block <- function(detail, trace = NULL, late = NULL) {
  if (!length(detail) && !length(trace) && !length(late)) {
    return(invisible())
  }
  say("  ---- error detail: may contain row values, do not copy off MONA ----")
  for (line in if (length(detail)) unlist(strsplit(detail, "\n", fixed = TRUE))) {
    say("  ", line)
  }
  if (length(trace)) {
    say("  in: ", paste(trace, collapse = " > "))
  }
  for (line in late) {
    say("  also, while stopping: ", line)
  }
  say("  ---- end of error detail ----")
}

PACKAGES <- c("DBI", "odbc", "jsonlite")

# Same helper in reg_export_gate/export_gate.R, which is uploaded alone too.
# Installs each package into R's default library (.libPaths()[1]) from
# the repository R's options name (MONA's own mirror), so neither `lib` nor
# `repos` is set. It installs only when that library is writable and a mirror
# is set: otherwise install.packages() would prompt (personal library, mirror
# menu) or add a library path. A failure is not reported here: the caller
# checks the packages again and refuses, naming the package. Warnings and
# errors are caught: a caller that turns any warning into a failure would
# otherwise report a failed install without the package's name.
install_missing <- function(pkgs) {
  lib <- .libPaths()[1]
  repos <- getOption("repos")
  # install.packages()'s own test: on Windows file.access() ignores ACLs,
  # so R creates a test folder there instead.
  probe <- file.path(lib, paste0("_test_dir_", Sys.getpid()))
  unlink(probe, recursive = TRUE)
  writable <- file.access(lib, 2L) == 0L &&
    isTRUE(tryCatch(
      dir.create(probe, showWarnings = FALSE),
      error = function(e) FALSE
    ))
  unlink(probe, recursive = TRUE)
  if (!writable || !length(repos) || "@CRAN@" %in% repos) {
    return(invisible())
  }
  for (pkg in pkgs) {
    tryCatch(
      suppressWarnings(utils::install.packages(pkg)),
      error = function(e) NULL
    )
  }
}

# decimal.mark is explicit: under options(OutDec = ","), a Swedish setup's
# choice, format() warns that the marks clash, and a warning fails an order.
with_commas <- function(n) {
  format(
    n,
    big.mark = ",",
    decimal.mark = ".",
    scientific = FALSE,
    trim = TRUE
  )
}

# A duration as h:mm.
clock_text <- function(seconds) {
  m <- round(seconds / 60)
  sprintf("%d:%02d", m %/% 60, m %% 60)
}

# ---- JSON --------------------------------------------------------------------------

is_object <- function(x) is.list(x) && !is.null(names(x))
is_array <- function(x) is.list(x) && is.null(names(x))
is_string <- function(x) is.character(x) && length(x) == 1L && !is.na(x)

# ---- SQL --------------------------------------------------------------------------

# `s` as an ASCII-only T-SQL nvarchar expression: printable ASCII runs as N'...'
# literals with quotes doubled, every other UTF-16 code unit as NCHAR(n). The
# expression is a value, so a name never becomes SQL text. Callers pass names
# already checked as valid UTF-8 of at most 128 UTF-16 units.
sql_text <- function(s) {
  points <- utf8ToInt(enc2utf8(s))
  if (anyNA(points)) {
    stop("a name is not valid UTF-8")
  }
  units <- unlist(lapply(points, function(p) {
    if (p <= 0xFFFF) {
      return(p)
    }
    p <- p - 0x10000
    c(0xD800 + p %/% 0x400, 0xDC00 + p %% 0x400)
  }))
  plain <- units >= 32 & units <= 126
  runs <- rle(plain)
  ends <- cumsum(runs$lengths)
  parts <- vapply(
    seq_along(ends),
    function(k) {
      u <- units[(ends[k] - runs$lengths[k] + 1L):ends[k]]
      if (runs$values[k]) {
        paste0("N'", gsub("'", "''", intToUtf8(u), fixed = TRUE), "'")
      } else {
        paste0("NCHAR(", u, ")", collapse = " + ")
      }
    },
    ""
  )
  paste0("CAST(", paste(parts, collapse = " + "), " AS nvarchar(128))")
}

# The SQLSTATE from odbc's own state marker ("nanodbc/nanodbc.cpp:N: XXXXX: " or
# "ODBC failed with error XXXXX from "), first match only, as " (SQLSTATE XXXXX)",
# or "" when there is none. A value would have to spell that marker to be
# mistaken for it, and would still yield five characters.
sqlstate <- function(e) {
  msg <- conditionMessage(e)
  markers <- regmatches(
    msg,
    gregexpr(
      "(?:nanodbc/nanodbc\\.cpp:[0-9]+: |ODBC failed with error )[0-9A-Z]{5}(?:: | from )",
      msg,
      perl = TRUE
    )
  )[[1]]
  states <- regmatches(
    markers,
    regexpr("[0-9A-Z]{5}(?=(?:: | from )$)", markers, perl = TRUE)
  )
  # The driver can report a success (00xxx) or warning (01xxx) state before the error.
  state <- states[!startsWith(states, "00") & !startsWith(states, "01")][1]
  if (is.na(state)) "" else paste0(" (SQLSTATE ", state, ")")
}

# A name as a T-SQL expression quoting it as an identifier.
sql_quoted <- function(name) paste0("QUOTENAME(", sql_text(name), ")")

# Dynamic SQL is assembled server-side from terms: a character vector of T-SQL
# nvarchar expressions (N'...' literals, quoted names) whose concatenation is the
# statement's text. sql_batch() appends them to @sql SQL_TERMS per statement:
# one expression joining them all is a `+` chain as deep as the terms are many,
# and a wide table's SELECT reached SQL Server's stack limit (SQLSTATE 42000,
# MONA 2026-12-02). A term's own depth is bounded by its name's 128 units.
SQL_TERMS <- 50L

# The term vectors of `items` with the term vector `sep` between each two.
sql_join <- function(items, sep) {
  unlist(lapply(seq_along(items), function(i) c(if (i > 1L) sep, items[[i]])), use.names = FALSE)
}

# A template's fixed text as N'...' literals around the column's terms at each
# @col. The templates are the scripts' constants, never input text, and are
# written for the inside of an N'...' literal: a quote in them is already doubled.
sql_splice <- function(template, col) {
  parts <- strsplit(paste0(template, " "), "@col", fixed = TRUE)[[1]]
  parts[length(parts)] <- sub(" $", "", parts[length(parts)])
  sql_join(as.list(paste0("N'", parts, "'")), col)
}

# The batch that builds the text of `terms` in @sql and runs it by sp_executesql
# with `declared` parameters bound from R. @sql is nvarchar(max) and leads each
# chain, so no partial concatenation is cut at 4,000 characters.
sql_batch <- function(terms, declared = character(), params = list()) {
  exec <- if (length(params)) {
    paste0(
      "EXEC sp_executesql @sql, N'",
      paste(declared, collapse = ", "),
      "', ",
      paste0(sub(" .*", "", declared), " = ?", collapse = ", "),
      ";"
    )
  } else {
    "EXEC sp_executesql @sql;"
  }
  groups <- split(terms, (seq_along(terms) - 1L) %/% SQL_TERMS)
  list(
    sql = paste0(
      "SET NOCOUNT ON; DECLARE @sql nvarchar(max) = N'';",
      paste0(
        " SET @sql = @sql + ",
        vapply(groups, paste, "", collapse = " + "),
        ";",
        collapse = ""
      ),
      " ",
      exec
    ),
    params = params
  )
}

# ---- Period reading --------------------------------------------------------------

# The period value of a column under `encoding`, as T-SQL text around `@col`
# (the quoted column), and the type its bounds take; NULL when the encoding
# cannot read that storage. year, yyyymm and yyyymmdd read the column as an
# integer (TRY_CAST, so an unparseable value is NULL), and a yyyymmdd that is no
# calendar day or a yyyymm that is no month is NULL too; date reads it as a day,
# so a datetime keeps every time of its day. Blank text is NULL first: SQL
# Server casts '' to 1900-01-01 or 0, which would pass a range or escape
# extract.R's rows_without_period count. extract.R's filter and that count, and
# census.R's date encodings and years, read this one value.
period_key <- function(encoding, data_type) {
  text <- data_type %in% TEXT_TYPES
  value <- if (text) "NULLIF(LTRIM(RTRIM(@col)), '''')" else "@col"
  if (encoding == "date" && data_type %in% c(DATE_TYPES, TEXT_TYPES)) {
    return(list(expr = paste0("TRY_CAST(", value, " AS date)"), type = "date"))
  }
  if (encoding != "date" && data_type %in% c(NUMBER_TYPES, TEXT_TYPES)) {
    n <- paste0("TRY_CAST(", value, " AS bigint)")
    # A yyyymm or yyyymmdd checked as its digits: text as written (exactly six
    # or eight digits, so '0201801' is no month and '099912' is one), a number
    # by its range. Style 112 also reads 4 digits as a year and 6 as yymmdd, so
    # the digit count comes before the calendar check.
    digits <- function(width, low, high, day) {
      if (text) {
        paste0(
          "LEN(", value, ") = ", width, " AND ", value,
          " NOT LIKE ''%[^0-9]%'' AND TRY_CONVERT(date, ", value, day, ", 112) IS NOT NULL"
        )
      } else {
        paste0(
          n, " BETWEEN ", low, " AND ", high, " AND TRY_CONVERT(date, CAST(", n,
          " AS varchar(20))", day, ", 112) IS NOT NULL"
        )
      }
    }
    valid <- c(
      # A fractional number (20180101.5) is no period: bigint would truncate it.
      # Compared in the column's own type, so a decimal is tested exactly.
      if (!data_type %in% c(TEXT_TYPES, INT_TYPES, "bigint")) "@col = ROUND(@col, 0, 1)",
      switch(
        encoding,
        year = NULL,
        yyyymm = digits(6L, 100001L, 999912L, " + ''01''"),
        yyyymmdd = digits(8L, 10000101L, 99991231L, "")
      )
    )
    expr <- if (is.null(valid)) {
      n
    } else {
      paste0("CASE WHEN ", paste(valid, collapse = " AND "), " THEN ", n, " END")
    }
    return(list(expr = expr, type = "bigint"))
  }
  NULL
}
# ---- shared.R: end --------------------------------------------------------------

# ---- Constants ------------------------------------------------------------------

EXIT <- c(ok = 0L, setup = 2L, failed = 8L)

# The census.csv format; a change to it is a new version (DESIGN.md, "Census").
CENSUS_VERSION <- 1L

# The version of each measure (by its name before any ":"), and of the years
# and key checks. A census release that changes how one is counted bumps its
# version, and the next run rescans that measure only. A measure no longer
# counted (digits_16, zero_month, zero_day, min_length and max_length until
# 2026-12) is dropped from a state without a rescan.
VERSIONS <- c(
  nulls = 1L,
  not_bigint = 1L,
  not_whole = 1L,
  beyond_exact = 1L,
  leading_zeros = 1L,
  spaces = 1L,
  not_digits = 1L,
  not_read = 1L,
  not_year4 = 1L,
  contains = 1L,
  empty_token = 1L,
  not_split = 1L,
  years = 1L,
  keys = 1L
)

# The candidate separators of a packed code column, by the name census.csv uses.
SEPARATORS <- c(space = " ", comma = ",", semicolon = ";", pipe = "|", slash = "/", plus = "+")

INTEGER_TYPES <- c("bit", INT_TYPES, "bigint")
EXACT_TYPES <- c("decimal", "numeric", "money", "smallmoney")
FLOAT_TYPES <- c("float", "real")

OBJECT_TYPES <- c("VIEW", "BASE TABLE")

# Expressions per query (profile aggregates, or years columns): one scan per
# object up to 4,000 measures, under SQL Server's 4,096 select-list limit with
# a margin for the row count beside them. The scan's cost is mostly per row
# (DESIGN.md, "Census"), so a wider object pays one more scan per 4,000.
BATCH <- 4000L

# Under <base>/census/.
STATE_DIR <- "state"
STORAGE_EXPORT <- "storage_export.csv"
CENSUS_FILE <- "census.csv"

# ---- Settings -------------------------------------------------------------------

# A SQL Server identifier: valid UTF-8 of at most 128 UTF-16 code units, so
# sql_text never truncates it into another name.
is_name <- function(x) {
  if (!is_string(x) || !nzchar(x)) {
    return(FALSE)
  }
  points <- utf8ToInt(enc2utf8(x))
  !anyNA(points) && length(points) + sum(points > 0xFFFF) <= 128L
}

is_names <- function(x, empty_ok = FALSE) {
  is_array(x) && (empty_ok || length(x) > 0L) &&
    all(vapply(x, is_name, TRUE)) && !anyDuplicated(unlist(x))
}

# The config's `census` object, checked and normalized, or a message. Closed:
# `delivery` (a label the coordinator sets once per delivery), `schemas` and
# `types` (the objects selected), optional `exclude_prefixes` (object names
# left out), `stable_schemas` (selected schemas whose objects the holder never
# redefines in place, "Fingerprint and reuse" in DESIGN.md), `keys` (declared
# row keys, copied from the holdings build report's census_keys), `periods`
# (declared period columns with their encodings, from its census_periods),
# `lopnr` (the columns the steward's [[lopnr]] entries mark, from census_lopnr)
# and `packed` (the columns its [[packed]] entries mark, with their separators,
# from census_packed).
read_census <- function(census) {
  bad <- function(...) paste0("census settings: ", ...)
  if (is.null(census)) {
    return(bad("the steward configuration has no \"census\" object"))
  }
  if (!is_object(census) || anyDuplicated(names(census))) {
    return(bad("\"census\" is not a JSON object"))
  }
  known <- c(
    "delivery", "schemas", "types", "exclude_prefixes", "stable_schemas", "keys", "periods",
    "lopnr", "packed"
  )
  unknown <- setdiff(names(census), known)
  if (length(unknown)) {
    return(bad("unknown field(s) ", paste(unknown, collapse = ", ")))
  }
  missing <- setdiff(c("delivery", "schemas", "types"), names(census))
  if (length(missing)) {
    return(bad("missing field(s) ", paste(missing, collapse = ", ")))
  }
  if (!is_string(census$delivery) || !grepl("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$", census$delivery)) {
    return(bad("\"delivery\" is not a label of 1 to 64 ASCII letters, digits, '.', '_' or '-'"))
  }
  if (!is_names(census$schemas)) {
    return(bad("\"schemas\" is not a non-empty list of distinct names"))
  }
  types <- unlist(census$types)
  if (!is_array(census$types) || !length(types) || !all(vapply(census$types, is_string, TRUE)) ||
    !all(types %in% OBJECT_TYPES) || anyDuplicated(types)) {
    return(bad("\"types\" is not a non-empty list of distinct \"VIEW\" and \"BASE TABLE\""))
  }
  prefixes <- if (is.null(census$exclude_prefixes)) list() else census$exclude_prefixes
  if (!is_names(prefixes, empty_ok = TRUE)) {
    return(bad("\"exclude_prefixes\" is not a list of distinct non-empty names"))
  }
  stable <- if (is.null(census$stable_schemas)) list() else census$stable_schemas
  if (!is_names(stable, empty_ok = TRUE) || !all(unlist(stable) %in% unlist(census$schemas))) {
    return(bad("\"stable_schemas\" is not a list of distinct names among \"schemas\""))
  }
  keys <- if (is.null(census$keys)) list() else census$keys
  if (!is_array(keys)) {
    return(bad("\"keys\" is not a list"))
  }
  parsed <- vector("list", length(keys))
  for (i in seq_along(keys)) {
    k <- keys[[i]]
    where <- paste0("key ", i, ": ")
    if (!is_object(k) || !setequal(names(k), c("schema", "table", "columns")) ||
      anyDuplicated(names(k)) || !is_name(k$schema) || !is_name(k$table) ||
      !is_array(k$columns) || !length(k$columns)) {
      return(bad(where, "not {\"schema\": name, \"table\": name, \"columns\": [...]}"))
    }
    columns <- k$columns
    ok <- vapply(columns, function(cl) {
      is_object(cl) && "name" %in% names(cl) && all(names(cl) %in% c("name", "lopnr")) &&
        !anyDuplicated(names(cl)) && is_name(cl$name) &&
        (is.null(cl$lopnr) || (is.logical(cl$lopnr) && length(cl$lopnr) == 1L && !is.na(cl$lopnr)))
    }, TRUE)
    if (!all(ok)) {
      return(bad(where, "each column is {\"name\": name, \"lopnr\": optional true or false}"))
    }
    names_ <- vapply(columns, `[[`, "", "name")
    if (anyDuplicated(names_)) {
      return(bad(where, "a column is listed twice"))
    }
    lopnr <- vapply(columns, function(cl) isTRUE(cl$lopnr), TRUE)
    parsed[[i]] <- list(
      schema = k$schema,
      table = k$table,
      columns = names_,
      lopnr = lopnr,
      identity = key_identity(names_, lopnr)
    )
  }
  ids <- vapply(parsed, function(k) paste(k$schema, k$table, k$identity, sep = "\n"), "")
  if (anyDuplicated(ids)) {
    return(bad("a key is declared twice for one table"))
  }
  periods <- if (is.null(census$periods)) list() else census$periods
  if (!is_array(periods)) {
    return(bad("\"periods\" is not a list"))
  }
  declared <- empty_periods()
  for (i in seq_along(periods)) {
    p <- periods[[i]]
    if (!is_object(p) || !setequal(names(p), names(declared)) || anyDuplicated(names(p)) ||
      !is_name(p$schema) || !is_name(p$table) || !is_name(p$column) ||
      !is_string(p$encoding) || !p$encoding %in% ENCODINGS) {
      return(bad(
        "period ", i, ": not {\"schema\": name, \"table\": name, \"column\": name, ",
        "\"encoding\": one of ", paste(ENCODINGS, collapse = ", "), "}"
      ))
    }
    declared[i, ] <- p[names(declared)]
  }
  if (anyDuplicated(declared[c("schema", "table", "column")])) {
    return(bad("a period column is declared twice"))
  }
  lopnr <- marked_columns(census$lopnr, "lopnr", character())
  packed <- marked_columns(census$packed, "packed", "separator")
  for (problem in list(lopnr, packed)) {
    if (is.character(problem)) {
      return(bad(problem))
    }
  }
  list(
    delivery = census$delivery,
    schemas = unlist(census$schemas),
    types = types,
    exclude_prefixes = as.character(unlist(prefixes)),
    stable_schemas = as.character(unlist(stable)),
    keys = parsed,
    periods = declared,
    lopnr = lopnr,
    packed = packed
  )
}

# A settings list of marked columns, {"schema", "table", "column"} plus the
# `extra` string fields (a packed column's one-character "separator"), as a
# data frame, or a message.
marked_columns <- function(x, field, extra) {
  fields <- c("schema", "table", "column", extra)
  out <- as.data.frame(stats::setNames(rep(list(character()), length(fields)), fields))
  x <- if (is.null(x)) list() else x
  if (!is_array(x)) {
    return(paste0("\"", field, "\" is not a list"))
  }
  for (i in seq_along(x)) {
    m <- x[[i]]
    if (!is_object(m) || !setequal(names(m), fields) || anyDuplicated(names(m)) ||
      !is_name(m$schema) || !is_name(m$table) || !is_name(m$column) ||
      !all(vapply(m[extra], function(s) is_string(s) && nchar(s, "chars") == 1L, TRUE))) {
      return(paste0(
        field, " ", i, ": not {", paste0("\"", fields, "\"", collapse = ", "), "}",
        if (length(extra)) " with a one-character separator"
      ))
    }
    out[i, ] <- m[fields]
  }
  if (anyDuplicated(out[c("schema", "table", "column")])) {
    return(paste0("a ", field, " column is listed twice"))
  }
  out
}

empty_periods <- function() {
  data.frame(schema = character(), table = character(), column = character(), encoding = character())
}

# A key's identity, as census.csv writes it in the column field: its columns in
# order, each with its lopnr mark. A mark changes how the key groups (stored 001
# and 1 are one key once read as int64), so it is part of the identity.
key_identity <- function(columns, lopnr) {
  as.character(jsonlite::toJSON(
    data.frame(name = columns, lopnr = lopnr),
    dataframe = "rows"
  ))
}

# ---- SHA-256 ----------------------------------------------------------------------

# As reg_export_gate/export_gate.R: tools::sha256sum from R 4.5, else digest.
sha256 <- function(bytes) {
  tools_ns <- asNamespace("tools")
  if (exists("sha256sum", envir = tools_ns, inherits = FALSE)) {
    return(unname(get("sha256sum", envir = tools_ns)(bytes = bytes)))
  }
  digest::digest(bytes, algo = "sha256", serialize = FALSE)
}

text_bytes <- function(text) charToRaw(enc2utf8(text))

# ---- Measures ---------------------------------------------------------------------
#
# Each measure is a T-SQL aggregate over one scan, `@col` standing for the
# quoted column; written as plain T-SQL (`splice` doubles the quotes for the
# dynamic SQL). A text value is checked as stored, under Latin1_General_BIN2,
# so [0-9] is ASCII digits only and no collation reads a full-width hyphen as a
# minus. The text key measures follow extract.R's int64 rule (lopnr_digits).

# Whether a text value, spaces trimmed, starts with an ASCII minus.
NEGATIVE <- "LTRIM(RTRIM(@col)) COLLATE Latin1_General_BIN2 LIKE N'-%'"
# A text value, spaces trimmed, without one leading minus.
UNSIGNED <- paste0(
  "(CASE WHEN ", NEGATIVE, " THEN STUFF(LTRIM(RTRIM(@col)), 1, 1, N'')",
  " ELSE LTRIM(RTRIM(@col)) END)"
)
# Whether that value is a signed digit string, the only text extract.R reads as
# a key.
DIGIT_STRING <- paste0(
  "(", UNSIGNED, " COLLATE Latin1_General_BIN2 NOT LIKE N'%[^0-9]%' AND ", UNSIGNED, " <> N'')"
)
# The text TRY_CAST is given: for a signed digit string, its sign and its digits
# without leading zeros, as lopnr_digits reads it (all zeros as 0); any other
# value as it is, trimmed, so stripping zeros cannot make one convert (0-1 is no
# -1). No concatenation: on an (n)varchar(n) at its full length it would
# truncate.
SIGN <- paste0("(CASE WHEN ", NEGATIVE, " THEN N'-' ELSE N'' END)")
FIRST_NONZERO <- paste0("PATINDEX(N'%[^0]%', ", UNSIGNED, " COLLATE Latin1_General_BIN2)")
STRIPPED <- paste0(
  "(CASE WHEN ", FIRST_NONZERO, " = 0 THEN N'0' ELSE SUBSTRING(", UNSIGNED, ", ",
  FIRST_NONZERO, ", 2147483647) END)"
)
CAST_DIGITS <- paste0(
  "(CASE WHEN ", DIGIT_STRING, " THEN ", STRIPPED, " ELSE LTRIM(RTRIM(@col)) END)"
)
CAST_SIGN <- paste0("(CASE WHEN ", DIGIT_STRING, " THEN ", SIGN, " ELSE N'' END)")
# The bigint a text value reads as (NULL when it does not convert). TRY_CAST of
# a (max) value over 8000 bytes fails the query rather than returning NULL, so
# at most 40 characters are cast; no bigint has more than 19 digits.
TEXT_BIGINT <- paste0(
  "(CASE WHEN LEN(", CAST_DIGITS, ") <= 40 THEN TRY_CAST(CAST(", CAST_SIGN, " + LEFT(",
  CAST_DIGITS, ", 40) AS nvarchar(41)) AS bigint) END)"
)
# A value that extract.R writes as a key: a digit string that converts, with no
# leading space (and no trailing one, unless the type pads: `padded`).
CONVERTS <- function(padded) {
  paste0(
    DIGIT_STRING, " AND ", TEXT_BIGINT, " IS NOT NULL AND @col NOT LIKE N' %'",
    if (!padded) " AND DATALENGTH(@col) = DATALENGTH(RTRIM(@col))"
  )
}

count_where <- function(condition) paste0("COUNT_BIG(CASE WHEN ", condition, " THEN 1 END)")

# A measure the storage alone decides: 0 on every row, counted without SQL.
ZERO <- "0"

# The measures of a column stored as `type`, of declared `max_length` (-1: a (max)
# type), named as census.csv names them. Only what the holdings build reads is
# counted (crates/reg-build/src/holdings/census.rs), and only on the columns the
# steward has declared it for: the date shapes on a declared period column
# (`period`), the int64 key shape on a key column or a [[lopnr]]-marked one
# (`id`), the separator profile of a [[packed]] column's own separator
# (`separator`). No column is profiled to discover a key or a packed column: the
# catalog's identifier flags say which columns are keys, and a comma does not
# tell text from a separator. A measure that does not apply to the storage is
# absent.
measures_for <- function(type, max_length = NA_integer_, period = FALSE, id = FALSE,
                         separator = NA_character_) {
  text <- type %in% STRING_TYPES
  padded <- type %in% c("char", "nchar")
  m <- c(nulls = count_where("@col IS NULL"))
  if (id && type %in% INTEGER_TYPES) {
    # TRY_CAST of an integer to bigint never fails.
    m["not_bigint"] <- ZERO
  } else if (id && type %in% c(EXACT_TYPES, FLOAT_TYPES)) {
    m["not_bigint"] <- count_where("@col IS NOT NULL AND TRY_CAST(@col AS bigint) IS NULL")
    m["not_whole"] <- count_where("@col <> ROUND(@col, 0, 1)")
  }
  if (id && type %in% FLOAT_TYPES) {
    # At or beyond 2^53 (2^24 for real) distinct keys may have merged.
    m["beyond_exact"] <- count_where(
      if (type == "real") "ABS(@col) >= 16777216E0" else "ABS(@col) >= 9007199254740992E0"
    )
  }
  if (id && text) {
    m["not_bigint"] <- count_where(paste0("@col IS NOT NULL AND ", TEXT_BIGINT, " IS NULL"))
    # A value that converts but changes representation: extract.R reads a
    # leading zero or -0 away. A value it refuses (01X) is no change, only a
    # failure.
    m["leading_zeros"] <- count_where(paste0(
      "(@col COLLATE Latin1_General_BIN2 LIKE N'0[0-9]%'",
      " OR @col COLLATE Latin1_General_BIN2 LIKE N'-0[0-9]%'",
      " OR @col COLLATE Latin1_General_BIN2 = N'-0') AND ", CONVERTS(padded)
    ))
    # A char or nchar value is padded with trailing spaces by its type, which
    # extract.R trims: only leading spaces count there.
    m["spaces"] <- count_where(
      if (padded) {
        "@col LIKE N' %'"
      } else {
        "@col LIKE N' %' OR DATALENGTH(@col) > DATALENGTH(RTRIM(@col))"
      }
    )
    m["not_digits"] <- count_where(paste0(
      UNSIGNED, " COLLATE Latin1_General_BIN2 LIKE N'%[^0-9]%' OR ", UNSIGNED, " = N''"
    ))
  }
  # A separator the census has no name for is not profiled: the build lists the
  # column as unprofiled.
  if (text && !is.na(separator) && separator %in% SEPARATORS) {
    m <- c(m, separator_measures(padded, names(SEPARATORS)[match(separator, SEPARATORS)]))
  }
  if (period) c(m, date_measures(type, is_long(max_length))) else m
}

# Per encoding of extract.R's period reading (period_key), the non-null values
# that do not read under it; and not_year4, the shape a `year` proposal needs.
date_measures <- function(type, long) {
  if (!type %in% c(NUMBER_TYPES, TEXT_TYPES)) {
    return(character())
  }
  text <- type %in% TEXT_TYPES
  m <- character()
  for (encoding in c("year", "yyyymm", "yyyymmdd", if (text) "date")) {
    m[paste0("not_read:", encoding)] <- count_where(
      paste0("@col IS NOT NULL AND (", period_expr(encoding, type, long), ") IS NULL")
    )
  }
  m["not_year4"] <- count_where(
    if (text) {
      "@col IS NOT NULL AND LTRIM(RTRIM(@col)) COLLATE Latin1_General_BIN2 NOT LIKE N'[0-9][0-9][0-9][0-9]'"
    } else {
      "@col IS NOT NULL AND NOT (@col = ROUND(@col, 0, 1) AND @col >= 1000 AND @col <= 9999)"
    }
  )
  m
}

# Per separator named in `which` (a packed column's own), for text: the values
# holding it, those with an empty token (the separator at the start or end, or
# twice in a row; the build refuses the [[packed]] entry on any), and the
# non-null values that do not split on it into tokens of ASCII letters and
# digits (a heuristic, for review only). A char value is read without its padding.
separator_measures <- function(padded, which) {
  v <- if (padded) "RTRIM(@col)" else "@col"
  bin <- function(x) paste0(x, " COLLATE Latin1_General_BIN2")
  m <- character()
  for (name in which) {
    s <- SEPARATORS[[name]]
    code <- utf8ToInt(s)
    holds <- paste0("CHARINDEX(N'", s, "', ", bin(v), ") > 0")
    empty <- paste0(
      holds, " AND (UNICODE(", v, ") = ", code, " OR UNICODE(RIGHT(", v, ", 1)) = ", code,
      " OR CHARINDEX(N'", s, s, "', ", bin(v), ") > 0)"
    )
    other <- paste0(
      bin(v), " LIKE N'%[^A-Za-z0-9", s, "]%'",
      # LIKE ignores a value's trailing spaces: a space is no token character.
      if (s != " ") paste0(" OR DATALENGTH(", v, ") > DATALENGTH(RTRIM(", v, "))")
    )
    m[paste0("contains:", name)] <- count_where(holds)
    m[paste0("empty_token:", name)] <- count_where(empty)
    m[paste0("not_split:", name)] <- count_where(paste0(
      "@col IS NOT NULL AND (DATALENGTH(", v, ") = 0 OR ", other, " OR (", empty, "))"
    ))
  }
  m
}

# period_key's expression as plain T-SQL (it is written for the inside of an
# N'...' literal, its quotes doubled). On a (max) text column (`long`) it reads
# at most 40 characters, a longer value as NULL (it reads under no encoding):
# TRY_CAST and TRY_CONVERT of a (max) value over 8000 bytes fail the query.
period_expr <- function(encoding, type, long = FALSE) {
  expr <- gsub("''", "'", period_key(encoding, type)$expr, fixed = TRUE)
  if (long) {
    expr <- gsub(
      "@col",
      "(CASE WHEN LEN(LTRIM(@col)) <= 40 THEN CAST(LEFT(LTRIM(@col), 40) AS nvarchar(40)) END)",
      expr,
      fixed = TRUE
    )
  }
  expr
}

# Whether a column's declared length is (max).
is_long <- function(max_length) !is.na(max_length) & max_length == -1L

# The year of a column's values under `encoding` (date for date storage), as
# plain T-SQL; NULL for a value that does not read.
year_expr <- function(encoding, type, long = FALSE) {
  if (type %in% DATE_TYPES) {
    return("YEAR(@col)")
  }
  key <- period_expr(encoding, type, long)
  switch(
    encoding,
    date = paste0("YEAR(", key, ")"),
    # Any whole number reads as a year; only four digits are published as one,
    # the complement of not_year4 (text as written: 02019 is no year label).
    year = paste0(
      "(CASE WHEN ",
      if (type %in% TEXT_TYPES) {
        "LTRIM(RTRIM(@col)) COLLATE Latin1_General_BIN2 LIKE N'[0-9][0-9][0-9][0-9]'"
      } else {
        paste0("(", key, ") BETWEEN 1000 AND 9999")
      },
      " THEN ", key, " END)"
    ),
    yyyymm = paste0("(", key, ") / 100"),
    yyyymmdd = paste0("(", key, ") / 10000")
  )
}

# The value a key column groups by: an SCB lopnummer by extract.R's int64
# reading (lopnr_digits; NULL where that reading refuses it), any other column as
# stored, text byte for byte, as extract.R writes it. Text is compared as
# Unicode, as extract.R reads it: a binary collation applied to varchar first
# converts to its code page, which can merge characters a UTF-8 collation holds.
key_expr <- function(type, precision, lopnr) {
  if (!lopnr) {
    if (type %in% c("char", "varchar", "text")) {
      return("CAST(@col AS nvarchar(max)) COLLATE Latin1_General_BIN2")
    }
    return(if (type %in% STRING_TYPES) "@col COLLATE Latin1_General_BIN2" else "@col")
  }
  if (!lopnr_storage_ok(type, precision)) {
    return("CAST(NULL AS bigint)")
  }
  if (type %in% c(INT_TYPES, "bigint")) {
    return("CAST(@col AS bigint)")
  }
  if (type %in% c("decimal", "numeric")) {
    return("(CASE WHEN @col = ROUND(@col, 0, 1) THEN TRY_CAST(@col AS bigint) END)")
  }
  if (type == "float") {
    return(paste0(
      "(CASE WHEN @col = ROUND(@col, 0, 1) AND ABS(@col) < 9007199254740992E0",
      " THEN TRY_CAST(@col AS bigint) END)"
    ))
  }
  paste0("(CASE WHEN ", CONVERTS(type %in% c("char", "nchar")), " THEN ", TEXT_BIGINT, " END)")
}

# ---- SQL --------------------------------------------------------------------------

# A plain T-SQL template around the quoted column, for the dynamic SQL.
splice <- function(template, col) sql_splice(gsub("'", "''", template, fixed = TRUE), col)

# The column's terms; legacy text and ntext as varchar(max) and nvarchar(max),
# which LEN, LTRIM, CHARINDEX and TRY_CAST take.
column_expr <- function(name, type) {
  wide <- c(text = "varchar(max)", ntext = "nvarchar(max)")[type]
  if (is.na(wide)) {
    return(sql_quoted(name))
  }
  c("N'CAST('", sql_quoted(name), paste0("N' AS ", wide, ")'"))
}

object_from <- function(schema, object) {
  c("N' FROM '", sql_quoted(schema), "N'.'", sql_quoted(object))
}

# The first row of the SELECT `terms` build, as numbers (the connection returns
# bigint as text).
query_numbers <- function(con, terms) {
  result <- DBI::dbGetQuery(con, sql_batch(terms)$sql)
  vapply(result, function(x) as.numeric(x[1]), 0)
}

# Every column of every object, in the database's own order of schema, object
# and ordinal (the order of the steward's pinned storage export), with each
# view's object_id and definition hash.
list_objects <- function(con) {
  cols <- DBI::dbGetQuery(
    con,
    paste0(
      "SELECT c.TABLE_SCHEMA AS table_schema, c.TABLE_NAME AS table_name, ",
      "t.TABLE_TYPE AS table_type, c.COLUMN_NAME AS column_name, c.DATA_TYPE AS data_type, ",
      "CAST(c.CHARACTER_MAXIMUM_LENGTH AS int) AS character_maximum_length, ",
      "CAST(c.NUMERIC_PRECISION AS int) AS numeric_precision, ",
      "CAST(c.NUMERIC_SCALE AS int) AS numeric_scale, ",
      "CAST(c.ORDINAL_POSITION AS int) AS ordinal_position ",
      "FROM INFORMATION_SCHEMA.COLUMNS AS c JOIN INFORMATION_SCHEMA.TABLES AS t ",
      "ON t.TABLE_CATALOG = c.TABLE_CATALOG AND t.TABLE_SCHEMA = c.TABLE_SCHEMA ",
      "AND t.TABLE_NAME = c.TABLE_NAME ",
      "ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION"
    )
  )
  views <- DBI::dbGetQuery(
    con,
    paste0(
      "SELECT SCHEMA_NAME(v.schema_id) AS table_schema, v.name AS table_name, v.object_id AS object_id, ",
      "CONVERT(varchar(64), HASHBYTES('SHA2_256', OBJECT_DEFINITION(v.object_id)), 2) AS definition ",
      "FROM sys.views AS v"
    )
  )
  list(cols = cols, views = views)
}

# The selected columns, in listing order, with a view's `object_id` and
# `definition` per row (NA for a base table; the definition NA too for a view
# whose definition is not readable).
select_columns <- function(listing, settings) {
  cols <- listing$cols
  keep <- cols$table_schema %in% settings$schemas & cols$table_type %in% settings$types
  for (p in settings$exclude_prefixes) {
    keep <- keep & !startsWith(cols$table_name, p)
  }
  cols <- cols[keep, , drop = FALSE]
  views <- listing$views
  at <- match(
    paste(cols$table_schema, cols$table_name, sep = "\n"),
    paste(views$table_schema, views$table_name, sep = "\n")
  )
  view <- cols$table_type == "VIEW"
  cols$object_id <- ifelse(view, as.integer(views$object_id[at]), NA_integer_)
  cols$definition <- ifelse(view, views$definition[at], NA_character_)
  rownames(cols) <- NULL
  cols
}

# Why the declared keys, period, lopnr or packed columns cannot be checked (one
# on an object the census does not select, a column it lacks, or a period
# encoding its storage cannot be read under, as extract.R refuses it), or NULL.
declared_problem <- function(settings, cols) {
  periods <- settings$periods
  for (i in seq_len(nrow(periods))) {
    p <- periods[i, ]
    where <- paste0("census period on ", p$schema, ".", p$table)
    at <- which(cols$table_schema == p$schema & cols$table_name == p$table)
    if (!length(at)) {
      return(paste0(where, ": no selected object of that name"))
    }
    at <- at[cols$column_name[at] == p$column]
    if (!length(at)) {
      return(paste0(where, ": no column ", p$column))
    }
    if (is.null(period_key(p$encoding, cols$data_type[at]))) {
      return(paste0(where, ": ", p$column, " (", cols$data_type[at], ") cannot be read as ", p$encoding))
    }
  }
  for (field in c("lopnr", "packed")) {
    marked <- settings[[field]]
    for (i in seq_len(nrow(marked))) {
      m <- marked[i, ]
      where <- paste0("census ", field, " on ", m$schema, ".", m$table)
      at <- cols$table_schema == m$schema & cols$table_name == m$table
      if (!any(at)) {
        return(paste0(where, ": no selected object of that name"))
      }
      if (!m$column %in% cols$column_name[at]) {
        return(paste0(where, ": no column ", m$column))
      }
    }
  }
  for (k in settings$keys) {
    mine <- cols$table_schema == k$schema & cols$table_name == k$table
    where <- paste0("census key on ", k$schema, ".", k$table)
    if (!any(mine)) {
      return(paste0(where, ": no selected object of that name"))
    }
    lacking <- setdiff(k$columns, cols$column_name[mine])
    if (length(lacking)) {
      return(paste0(where, ": no column ", paste(lacking, collapse = ", ")))
    }
  }
  NULL
}

# ---- State ------------------------------------------------------------------------
#
# One JSON file per object under <base>/census/state/, named by the SHA-256 of
# its schema and name: the exact results, which never leave MONA.

state_path <- function(dir, schema, object) {
  file.path(dir, paste0(sha256(text_bytes(paste0(schema, "\n", object))), ".json"))
}

# An object's columns and storage, in order: its fingerprint's column part.
columns_text <- function(obj) {
  paste(
    obj$column_name, obj$data_type, obj$character_maximum_length,
    obj$numeric_precision, obj$numeric_scale,
    sep = "\t", collapse = "\n"
  )
}

empty_profile <- function() {
  data.frame(column = character(), measure = character(), version = integer(), count = numeric())
}
empty_years <- function() {
  data.frame(column = character(), encoding = character(), year = integer(), count = numeric())
}
empty_keys <- function() {
  data.frame(identity = character(), version = integer(), duplicate_rows = numeric(), key_nulls = numeric())
}

frame <- function(x, empty) {
  if (is.data.frame(x) && nrow(x)) x[names(empty)] else empty
}

read_state <- function(path) {
  if (!file.exists(path)) {
    return(NULL)
  }
  st <- tryCatch(jsonlite::read_json(path, simplifyVector = TRUE), error = function(e) NULL)
  if (!is_object(st) || !is_string(st$schema) || !is_string(st$object) || !is_string(st$status)) {
    return(list(unreadable = TRUE))
  }
  st$profile <- frame(st$profile, empty_profile())
  st$years <- frame(st$years, empty_years())
  st$keys <- frame(st$keys, empty_keys())
  st
}

# Written through a .tmp name, as extract.R writes its checkpoint: NULL, or the
# message of the failure.
write_file <- function(path, bytes) {
  tmp <- paste0(path, ".tmp")
  tryCatch(
    {
      writeBin(bytes, tmp)
      if (file.exists(path)) {
        file.remove(path)
      }
      if (!file.rename(tmp, path)) {
        stop("cannot rename ", tmp)
      }
      NULL
    },
    error = conditionMessage,
    warning = conditionMessage
  )
}

write_state <- function(path, st) {
  text <- jsonlite::toJSON(st, dataframe = "rows", auto_unbox = TRUE, digits = NA, null = "null", na = "null")
  write_file(path, text_bytes(text))
}

# ---- Scan ---------------------------------------------------------------------------

# What a rerun must scan for an object: everything, with the reason; or the
# profile measures, years and keys whose version or identity changed; or
# nothing (reused). `facts(what)` reads the object's exact row count ("rows")
# or a view's run-time column types ("runtime") from the database, called only
# when the rule needs it. Every object's columns and exact row count must
# match its state. In a stable schema that is all; elsewhere a view's
# definition hash must match too, or where the login cannot read the
# definition, its run-time types. `wanted` is the measures the object gets now: a state holding others
# (an older census's) is pruned, not rescanned.
plan_scan <- function(st, obj, settings, keys, periods, facts) {
  full <- function(reason) list(reason = reason, full = TRUE)
  if (is.null(st)) {
    return(full("new"))
  }
  if (isTRUE(st$unreadable)) {
    return(full("unreadable state"))
  }
  if (!identical(st$delivery, settings$delivery)) {
    return(full("delivery"))
  }
  if (!identical(st$server, settings$server) || !identical(st$database, settings$database)) {
    return(full("database"))
  }
  if (!identical(st$status, "ok")) {
    return(full("failed before"))
  }
  if (!identical(st$columns, columns_text(obj))) {
    return(full("columns changed"))
  }
  if (!identical(as.numeric(st$rows), facts("rows"))) {
    return(full("rows changed"))
  }
  if (!obj$table_schema[1] %in% settings$stable_schemas) {
    definition <- obj$definition[1]
    if (obj$table_type[1] == "VIEW" && is.na(definition)) {
      if (!identical(st$runtime, facts("runtime"))) {
        return(full("runtime types"))
      }
    } else if (!identical(if (is.null(st$definition)) NA_character_ else st$definition, definition)) {
      return(full("definition changed"))
    }
  }
  wanted <- expected_measures(obj, periods)
  have <- paste(st$profile$column, st$profile$measure, st$profile$version, sep = "\n")
  pending <- wanted[!paste(wanted$column, wanted$measure, wanted$version, sep = "\n") %in% have, ]
  years_version <- !identical(as.integer(st$years_version), VERSIONS[["years"]])
  years_for <- !identical(st$years_for, periods_text(periods))
  current <- st$keys$identity[st$keys$version == VERSIONS[["keys"]]]
  pending_keys <- Filter(function(k) !k$identity %in% current, keys)
  stale_keys <- !setequal(current, vapply(keys, `[[`, "", "identity"))
  reason <- c(
    if (nrow(pending) || years_version) "measure version",
    if (years_for) "period changed",
    if (length(pending_keys) || stale_keys) "key changed"
  )
  if (!length(reason)) {
    return(list(reason = NULL, wanted = wanted))
  }
  list(
    reason = paste(reason, collapse = ", "),
    full = FALSE,
    measures = pending,
    years = years_version || years_for,
    keys = pending_keys
  )
}

# The profile rows of `wanted` measures: a measure no longer counted is dropped.
keep_wanted <- function(profile, wanted) {
  profile[paste(profile$column, profile$measure) %in% paste(wanted$column, wanted$measure), , drop = FALSE]
}

# An object's declared period columns as its state records them: the years
# were read for exactly these.
periods_text <- function(periods) {
  paste(periods$column, periods$encoding, sep = "\t", collapse = "\n")
}

# Every (column, measure, version) an object's storage gets, the date shapes on
# its declared period columns only.
expected_measures <- function(obj, periods) {
  parts <- lapply(seq_len(nrow(obj)), function(j) {
    m <- names(column_measures(obj, j, periods))
    data.frame(
      column = rep(obj$column_name[j], length(m)),
      measure = m,
      version = unname(VERSIONS[sub(":.*", "", m)])
    )
  })
  do.call(rbind, c(list(data.frame(column = character(), measure = character(), version = integer())), parts))
}

# The measure templates of the object's column `j`, by its declarations
# (mark_columns).
column_measures <- function(obj, j, periods) {
  measures_for(
    obj$data_type[j], obj$character_maximum_length[j],
    period = obj$column_name[j] %in% periods$column, id = obj$id[j], separator = obj$separator[j]
  )
}

# The object's columns with what the settings declare of each: `id`, a column of
# a declared key or marked [[lopnr]]; `separator`, a [[packed]] column's
# separator (NA otherwise).
mark_columns <- function(obj, settings, keys) {
  mine <- function(marked) {
    marked[marked$schema == obj$table_schema[1] & marked$table == obj$table_name[1], , drop = FALSE]
  }
  key_columns <- unlist(lapply(keys, `[[`, "columns"))
  obj$id <- obj$column_name %in% c(key_columns, mine(settings$lopnr)$column)
  packed <- mine(settings$packed)
  obj$separator <- packed$separator[match(obj$column_name, packed$column)]
  obj
}

# The exact counts of `pending` (column, measure) pairs, one scan per BATCH,
# and the object's rows as the first scan counted them (attribute "rows", NA
# when no scan ran).
scan_profile <- function(con, obj, pending, periods) {
  profile <- data.frame(
    column = pending$column,
    measure = pending$measure,
    version = pending$version,
    count = numeric(nrow(pending))
  )
  attr(profile, "rows") <- NA_real_
  j <- match(pending$column, obj$column_name)
  templates <- vapply(seq_len(nrow(pending)), function(i) {
    column_measures(obj, j[i], periods)[[pending$measure[i]]]
  }, "")
  queried <- which(templates != ZERO)
  exprs <- lapply(queried, function(i) {
    c(
      "N', '",
      splice(paste0("CAST(", templates[i], " AS float) AS m", i), column_expr(pending$column[i], obj$data_type[j[i]]))
    )
  })
  for (batch in split(seq_along(queried), (seq_along(queried) - 1L) %/% BATCH)) {
    select <- c(
      "N'SELECT CAST(COUNT_BIG(*) AS float) AS m0'",
      unlist(exprs[batch], use.names = FALSE),
      object_from(obj$table_schema[1], obj$table_name[1])
    )
    counts <- query_numbers(con, select)
    profile$count[queried[batch]] <- counts[-1L]
    if (is.na(attr(profile, "rows"))) {
      attr(profile, "rows") <- counts[[1L]]
    }
  }
  profile
}

# A view's columns as SQL Server compiles it now (sys.dm_exec_describe_first_result_set
# of SELECT * from the view, built server-side from its object_id, so no name
# passes through R), as text the state keeps: name and system type per column.
# A view is not schema-bound: when its base changes and the holder does not run
# sp_refreshview, its declared columns (INFORMATION_SCHEMA, sys.columns) no
# longer describe what it returns (MONA 2026-12: dbo.CIS2020 NgS1 declared
# varchar(200), returns float). Such a view fails here, a "runner_stale"
# condition naming the column, instead of deep in a measure's SQL.
describe_view <- function(con, obj) {
  d <- DBI::dbGetQuery(con, paste0(
    "SELECT CAST(d.column_ordinal AS int) AS ordinal, d.name AS name, ",
    "d.system_type_name AS runtime, d.error_message AS error, ",
    "CASE WHEN c.column_id IS NULL",
    " OR c.name COLLATE Latin1_General_BIN2 <> d.name COLLATE Latin1_General_BIN2",
    " OR c.system_type_id <> d.system_type_id OR c.max_length <> d.max_length",
    " OR c.precision <> d.precision OR c.scale <> d.scale THEN 1 ELSE 0 END AS drift ",
    "FROM sys.views AS v CROSS APPLY sys.dm_exec_describe_first_result_set(",
    "N'SELECT * FROM ' + QUOTENAME(SCHEMA_NAME(v.schema_id)) + N'.' + QUOTENAME(v.name), NULL, 0) AS d ",
    "LEFT JOIN sys.columns AS c ON c.object_id = v.object_id AND c.column_id = d.column_ordinal ",
    "WHERE v.object_id = ", as.integer(obj$object_id[1]), " ORDER BY d.column_ordinal"
  ))
  stale <- function(...) {
    stop(structure(
      class = c("runner_stale", "error", "condition"),
      list(message = paste0("view metadata stale: ", ..., "; the holder runs sp_refreshview"), call = NULL)
    ))
  }
  if (any(!is.na(d$error))) {
    stop("the view cannot be described: ", d$error[!is.na(d$error)][1])
  }
  if (nrow(d) != nrow(obj)) {
    stale(nrow(obj), " columns declared, ", nrow(d), " returned")
  }
  drift <- which(as.integer(d$drift) == 1L)
  if (length(drift)) {
    k <- drift[1]
    stale(obj$column_name[k], " declared ", declared_type(obj[k, ]), ", returns ", d$runtime[k])
  }
  paste(d$name, d$runtime, sep = "\t", collapse = "\n")
}

# A column's declared storage as SQL Server spells a type: varchar(200),
# nvarchar(max), decimal(18,0).
declared_type <- function(col) {
  length <- col$character_maximum_length
  if (!is.na(length)) {
    return(paste0(col$data_type, "(", if (length == -1L) "max" else length, ")"))
  }
  if (col$data_type %in% c("decimal", "numeric")) {
    return(paste0(col$data_type, "(", col$numeric_precision, ",", col$numeric_scale, ")"))
  }
  col$data_type
}

# The rows per year of each declared period column, read under its declared
# encoding, one scan per BATCH columns: an unpivot of the columns' years (CROSS
# APPLY VALUES), grouped by column and year. Not GROUPING SETS, whose rows would
# need GROUPING() to tell a NULL year from another set's row.
scan_years <- function(con, obj, periods) {
  chosen <- data.frame(
    column = periods$column,
    encoding = periods$encoding,
    type = obj$data_type[match(periods$column, obj$column_name)]
  )
  years <- empty_years()
  for (batch in split(seq_len(nrow(chosen)), (seq_len(nrow(chosen)) - 1L) %/% BATCH)) {
    values <- lapply(batch, function(i) {
      long <- is_long(obj$character_maximum_length[match(chosen$column[i], obj$column_name)])
      year <- year_expr(chosen$encoding[i], chosen$type[i], long)
      template <- paste0("(", i, ", CAST(", year, " AS int))")
      splice(template, column_expr(chosen$column[i], chosen$type[i]))
    })
    select <- c(
      "N'SELECT v.k AS k, v.y AS y, CAST(COUNT_BIG(*) AS float) AS n'",
      object_from(obj$table_schema[1], obj$table_name[1]),
      "N' CROSS APPLY (VALUES '",
      sql_join(values, "N', '"),
      "N') AS v(k, y) WHERE v.y IS NOT NULL GROUP BY v.k, v.y'"
    )
    result <- DBI::dbGetQuery(con, sql_batch(select)$sql)
    k <- as.integer(result$k)
    years <- rbind(years, data.frame(
      column = chosen$column[k],
      encoding = chosen$encoding[k],
      year = as.integer(result$y),
      count = as.numeric(result$n)
    ))
  }
  years
}

# A declared key's duplicate rows (rows whose key occurs more than once, among
# rows with no NULL component) and its rows with a NULL component, grouped by
# the value the delivery holds (key_expr): one scan.
scan_key <- function(con, obj, key) {
  j <- match(key$columns, obj$column_name)
  ks <- paste0("k", seq_along(j))
  # Text compares with its trailing spaces ignored, even under a binary
  # collation, so other text also groups by its byte length: `A` and `A ` are
  # two keys in the file.
  bytes <- !key$lopnr & obj$data_type[j] %in% STRING_TYPES
  parts <- lapply(seq_along(j), function(i) {
    col <- column_expr(key$columns[i], obj$data_type[j[i]])
    expr <- key_expr(obj$data_type[j[i]], obj$numeric_precision[j[i]], key$lopnr[i])
    c(
      splice(paste0(expr, " AS ", ks[i]), col),
      if (bytes[i]) c("N', '", splice(paste0("DATALENGTH(@col) AS ", ks[i], "b"), col))
    )
  })
  groups <- c(ks, if (any(bytes)) paste0(ks[bytes], "b"))
  inner <- c(
    "N'SELECT '", sql_join(parts, "N', '"),
    object_from(obj$table_schema[1], obj$table_name[1])
  )
  select <- c(paste0(
    "N'SELECT CAST(COALESCE(SUM(CASE WHEN g.has_null = 0 AND g.n > 1 THEN g.n ELSE 0 END), 0) AS float) AS duplicate_rows, ",
    "CAST(COALESCE(SUM(CASE WHEN g.has_null = 1 THEN g.n ELSE 0 END), 0) AS float) AS key_nulls ",
    "FROM (SELECT COUNT_BIG(*) AS n, MAX(CASE WHEN ",
    paste0(ks, " IS NULL", collapse = " OR "),
    " THEN 1 ELSE 0 END) AS has_null FROM ('"
  ), inner, paste0("N') AS t GROUP BY ", paste(groups, collapse = ", "), ") AS g'"))
  counts <- query_numbers(con, select)
  data.frame(
    identity = key$identity,
    version = VERSIONS[["keys"]],
    duplicate_rows = counts[["duplicate_rows"]],
    key_nulls = counts[["key_nulls"]]
  )
}

# Scan one object as `plan` says and return its new state; a query that fails
# returns a failed state, its condition attached. `rows` is the row count if
# planning counted it (else the profile scan's own count, or for a partial scan
# without one the state's) and `runtime` a view's run-time types (describe_view).
scan_object <- function(con, obj, st, plan, rows, runtime, settings, keys, periods) {
  base <- list(
    schema = obj$table_schema[1],
    object = obj$table_name[1],
    type = obj$table_type[1],
    delivery = settings$delivery,
    server = settings$server,
    database = settings$database,
    columns = columns_text(obj),
    rows = if (is.null(rows)) NA_real_ else rows,
    definition = obj$definition[1],
    runtime = runtime
  )
  result <- tryCatch(
    {
      if (plan$full) {
        profile <- scan_profile(con, obj, expected_measures(obj, periods), periods)
        counted <- attr(profile, "rows")
        years <- scan_years(con, obj, periods)
        key_rows <- do.call(rbind, c(list(empty_keys()), lapply(keys, function(k) scan_key(con, obj, k))))
      } else {
        fresh <- scan_profile(con, obj, plan$measures, periods)
        counted <- attr(fresh, "rows")
        if (is.na(counted)) {
          counted <- as.numeric(st$rows)
        }
        attr(fresh, "rows") <- NULL
        old <- st$profile[!paste(st$profile$column, st$profile$measure) %in% paste(fresh$column, fresh$measure), ]
        profile <- keep_wanted(rbind(old, fresh), expected_measures(obj, periods))
        years <- if (plan$years) scan_years(con, obj, periods) else st$years
        identities <- vapply(keys, `[[`, "", "identity")
        kept <- st$keys[st$keys$identity %in% identities & st$keys$version == VERSIONS[["keys"]], ]
        key_rows <- do.call(rbind, c(list(kept), lapply(plan$keys, function(k) scan_key(con, obj, k))))
      }
      attr(profile, "rows") <- NULL
      if (is.null(rows)) {
        base$rows <- counted
      }
      c(base, list(
        status = "ok",
        profile = profile,
        years_version = VERSIONS[["years"]],
        years_for = periods_text(periods),
        years = years,
        keys = key_rows
      ))
    },
    error = function(e) e,
    warning = function(w) w
  )
  if (inherits(result, "condition")) {
    st <- c(base, list(status = "failed", sqlstate = sqlstate(result)))
    attr(st, "condition") <- result
    return(st)
  }
  result
}

# The object's exact row count, COUNT_BIG(*) (a scan of a view's query).
count_rows <- function(con, obj) {
  select <- c(
    "N'SELECT CAST(COUNT_BIG(*) AS float) AS n'",
    object_from(obj$table_schema[1], obj$table_name[1])
  )
  query_numbers(con, select)[[1]]
}

# ---- Output -------------------------------------------------------------------------

# The published counts (maintainer ruling 2026-11-27, #2680): each true count
# rounded up to the next multiple of 10, so a true 0 publishes 0 and 1 to 10
# publish 10. A published 0 is exact. No cell key, no salt.
publish_counts <- function(counts) {
  ceiling(counts / 10) * 10
}

count_text <- function(n) {
  ifelse(is.na(n), "", format(n, scientific = FALSE, trim = TRUE))
}

csv_field <- function(x) {
  x <- enc2utf8(as.character(x))
  quote <- grepl("[\",\r\n]", x)
  x[quote] <- paste0("\"", gsub("\"", "\"\"", x[quote], fixed = TRUE), "\"")
  x
}

lines_text <- function(lines) paste0(paste(lines, collapse = "\r\n"), "\r\n")

# The storage export as the holdings reader and the steward's pinned copy hold
# it: the nine fields, names and types quoted, numbers bare, NULL empty, CRLF,
# in the listing's order (which the build's storage_export:row= locators count).
storage_export_text <- function(cols) {
  quoted <- function(x) paste0("\"", gsub("\"", "\"\"", enc2utf8(x), fixed = TRUE), "\"")
  bare <- function(x) ifelse(is.na(x), "", as.character(x))
  header <- c(
    "table_schema", "table_name", "table_type", "column_name", "data_type",
    "character_maximum_length", "numeric_precision", "numeric_scale", "ordinal_position"
  )
  rows <- paste(
    quoted(cols$table_schema), quoted(cols$table_name), quoted(cols$table_type),
    quoted(cols$column_name), quoted(cols$data_type),
    bare(cols$character_maximum_length), bare(cols$numeric_precision),
    bare(cols$numeric_scale), bare(cols$ordinal_position),
    sep = ","
  )
  lines_text(c(paste(quoted(header), collapse = ","), if (nrow(cols)) rows))
}

# One object's census.csv rows (schema, object, column, measure, count), from
# its state: a status row; on success, `rows`, each column's published measures
# by ordinal (`values` derived from rows and nulls, years as
# year:<encoding>:<yyyy>, never a length), then each key's two counts.
object_rows <- function(obj, st) {
  parts <- list()
  add <- function(column, measure, count) {
    parts[[length(parts) + 1L]] <<- list(rep(column, length(measure)), measure, as.numeric(count))
  }
  if (!identical(st$status, "ok")) {
    state <- sub("^ \\(SQLSTATE (.*)\\)$", "\\1", if (is.null(st$sqlstate)) "" else st$sqlstate)
    add("", paste0("status:failed:", if (nzchar(state)) state else "none"), NA)
  } else {
    rows <- as.numeric(st$rows)
    add("", "status:ok", NA)
    add("", "rows", rows)
    for (column in obj$column_name) {
      mine <- st$profile[st$profile$column == column & !grepl("_length$", st$profile$measure), ]
      counts <- stats::setNames(mine$count, mine$measure)
      if ("nulls" %in% names(counts)) {
        counts["values"] <- rows - counts[["nulls"]]
      }
      y <- st$years[st$years$column == column, ]
      if (nrow(y)) {
        counts <- c(counts, stats::setNames(y$count, paste0("year:", y$encoding, ":", sprintf("%04d", as.integer(y$year)))))
      }
      order <- sort(names(counts), method = "radix")
      add(column, order, unname(counts[order]))
    }
    keys <- st$keys[order(st$keys$identity, method = "radix"), ]
    for (i in seq_len(nrow(keys))) {
      add(keys$identity[i], c("duplicate_rows", "key_nulls"), c(keys$duplicate_rows[i], keys$key_nulls[i]))
    }
  }
  column <- unlist(lapply(parts, `[[`, 1L))
  list(
    schema = rep(obj$table_schema[1], length(column)),
    object = rep(obj$table_name[1], length(column)),
    column = column,
    measure = unlist(lapply(parts, `[[`, 2L)),
    count = publish_counts(unlist(lapply(parts, `[[`, 3L)))
  )
}

# Objects' census.csv rows (object_rows), joined into one table.
join_rows <- function(parts) {
  as.data.frame(
    lapply(stats::setNames(nm = c("schema", "object", "column", "measure", "count")), function(f) {
      unlist(lapply(parts, `[[`, f))
    }),
    stringsAsFactors = FALSE
  )
}

census_text <- function(header, rows) {
  body <- if (nrow(rows)) {
    do.call(paste, c(lapply(rows, function(x) {
      if (is.numeric(x)) csv_field(count_text(x)) else csv_field(x)
    }), sep = ","))
  }
  lines_text(c(
    "# census.csv: made by census.R (reg_mona_runner/DESIGN.md, \"Census\").",
    paste0("# ", names(header), "=", unlist(header)),
    paste(
      "# Aggregates only, no value or length. Every count is rounded up to the next",
      "multiple of 10: a published 0 is a true 0, and 10 stands for 1 to 10."
    ),
    "schema,object,column,measure,count",
    body
  ))
}

# ---- Main ---------------------------------------------------------------------------

main <- function() {
  installed <- function(pkg) nzchar(system.file(package = pkg))
  packages <- c(
    PACKAGES,
    if (!exists("sha256sum", envir = asNamespace("tools"), inherits = FALSE)) "digest"
  )
  install_missing(packages[!vapply(packages, installed, TRUE)])
  for (pkg in packages) {
    if (!requireNamespace(pkg, quietly = TRUE)) {
      say("R package ", pkg, " is missing and could not be installed into R's default library")
      return(EXIT[["setup"]])
    }
  }
  config <- read_config()
  if (is.character(config)) {
    say(config)
    return(EXIT[["setup"]])
  }
  if (!dir.exists(config$base)) {
    say("export root not found: ", config$base)
    return(EXIT[["setup"]])
  }
  out <- file.path(config$base, "census")
  # As soon as the export root is known, before the settings are checked: a run
  # that fails or stops leaves no export, so a partial census or a previous run's
  # files are never exported as this one's. census.csv is written last, after
  # storage_export.csv.
  previous <- file.path(out, c(STORAGE_EXPORT, CENSUS_FILE))
  unlink(previous)
  if (any(file.exists(previous))) {
    say("cannot remove the previous census files in ", out)
    return(EXIT[["setup"]])
  }
  settings <- read_census(config$census)
  if (is.character(settings)) {
    say(settings, " (", config$path, ")")
    return(EXIT[["setup"]])
  }
  state_dir <- file.path(out, STATE_DIR)
  dir.create(state_dir, showWarnings = FALSE, recursive = TRUE)
  if (!dir.exists(state_dir)) {
    say("cannot create ", state_dir)
    return(EXIT[["setup"]])
  }
  con <- tryCatch(config$connect(), error = function(e) e)
  if (inherits(con, "error")) {
    say(connect_failure(con))
    error_block(if (!inherits(con, "runner_driver")) conditionMessage(con))
    return(EXIT[["setup"]])
  }
  on.exit(tryCatch(DBI::dbDisconnect(con), error = function(e) NULL))
  listing <- tryCatch(
    c(list_objects(con), DBI::dbGetQuery(con, "SELECT ISNULL(@@SERVERNAME, N'') AS server, DB_NAME() AS db")),
    error = function(e) e
  )
  if (inherits(listing, "error")) {
    say("cannot list the objects", sqlstate(listing))
    error_block(conditionMessage(listing))
    return(EXIT[["setup"]])
  }
  settings$server <- listing$server
  settings$database <- listing$db
  cols <- select_columns(listing, settings)
  objects <- unique(cols[c("table_schema", "table_name")])
  # Each object's rows of `cols`, in listing order.
  ids <- paste(cols$table_schema, cols$table_name, sep = "\n")
  members <- unname(split(seq_len(nrow(cols)), factor(ids, levels = unique(ids))))
  if (!nrow(objects)) {
    say(
      "no object selected: schemas ", paste(settings$schemas, collapse = ", "),
      ", types ", paste(settings$types, collapse = ", "),
      if (length(settings$exclude_prefixes)) {
        paste0(", names not starting with ", paste(settings$exclude_prefixes, collapse = ", "))
      }
    )
    return(EXIT[["setup"]])
  }
  problem <- declared_problem(settings, cols)
  if (!is.null(problem)) {
    say(problem, "; correct the census settings (", config$path, ")")
    return(EXIT[["setup"]])
  }
  say(
    "census   ", settings$database, "   delivery ", settings$delivery, "   ",
    nrow(objects), " objects   ", nrow(cols), " columns   ", length(settings$keys), " keys   ",
    nrow(settings$periods), " periods"
  )
  paths <- vapply(seq_len(nrow(objects)), function(i) {
    state_path(state_dir, objects$table_schema[i], objects$table_name[i])
  }, "")
  tally <- c(scanned = 0L, reused = 0L, failed = 0L, dropped = 0L)
  states <- vector("list", nrow(objects))
  for (i in seq_len(nrow(objects))) {
    obj <- cols[members[[i]], ]
    keys <- Filter(function(k) k$schema == obj$table_schema[1] && k$table == obj$table_name[1], settings$keys)
    obj <- mark_columns(obj, settings, keys)
    label <- paste0(obj$table_schema[1], ".", obj$table_name[1])
    periods <- settings$periods[
      settings$periods$schema == obj$table_schema[1] & settings$periods$table == obj$table_name[1],
      c("column", "encoding")
    ]
    periods <- periods[order(periods$column, method = "radix"), , drop = FALSE]
    started <- Sys.time()
    st <- read_state(paths[i])
    # Before any query, so a run that stalls names the object it stalls on.
    say("  scanning  ", label, " ...")
    # The row count and a view's run-time types, each read at most once and only
    # when planning or the scan needs it.
    known <- new.env()
    facts <- function(what) {
      if (is.null(known[[what]])) {
        known$step <- what
        known[[what]] <- switch(what, rows = count_rows(con, obj), runtime = describe_view(con, obj))
      }
      known[[what]]
    }
    plan <- tryCatch(
      {
        p <- plan_scan(st, obj, settings, keys, periods, facts)
        # Every view scanned is checked for stale metadata first.
        if (!is.null(p$reason) && obj$table_type[1] == "VIEW") {
          facts("runtime")
        }
        p
      },
      error = function(e) e,
      warning = function(w) w
    )
    if (inherits(plan, "condition")) {
      failure <- plan
      plan <- list(reason = if (inherits(failure, "runner_stale")) {
        conditionMessage(failure)
      } else if (is.null(known$step)) {
        "planning"
      } else {
        c(rows = "row count", runtime = "view types")[[known$step]]
      })
      new <- list(
        schema = obj$table_schema[1], object = obj$table_name[1],
        delivery = settings$delivery, server = settings$server,
        database = settings$database,
        status = "failed", sqlstate = sqlstate(failure)
      )
      if (!inherits(failure, "runner_stale")) {
        attr(new, "condition") <- failure
      }
    } else if (is.null(plan$reason)) {
      new <- st
      if (!all(paste(st$profile$column, st$profile$measure) %in% paste(plan$wanted$column, plan$wanted$measure))) {
        new$profile <- keep_wanted(st$profile, plan$wanted)
      }
    } else {
      new <- scan_object(con, obj, st, plan, known$rows, known$runtime, settings, keys, periods)
    }
    elapsed <- clock_text(as.numeric(difftime(Sys.time(), started, units = "secs")))
    if (!identical(new$status, "ok")) {
      tally[["failed"]] <- tally[["failed"]] + 1L
      say("  FAILED", new$sqlstate, "   ", label, "   ", plan$reason, "   ", elapsed)
      if (!is.null(attr(new, "condition"))) {
        error_block(conditionMessage(attr(new, "condition")))
      }
      attr(new, "condition") <- NULL
    } else if (is.null(plan$reason)) {
      tally[["reused"]] <- tally[["reused"]] + 1L
      say("  reused    ", label)
    } else {
      tally[["scanned"]] <- tally[["scanned"]] + 1L
      say("  scanned   ", label, "   ", plan$reason, "   ", elapsed)
    }
    if (!identical(new, st)) {
      problem <- write_state(paths[i], new)
      if (!is.null(problem)) {
        say("cannot write the census state ", paths[i], ": ", problem)
        return(EXIT[["failed"]])
      }
    }
    states[[i]] <- new
  }
  for (path in setdiff(
    list.files(state_dir, pattern = "\\.json$", full.names = TRUE),
    paths
  )) {
    st <- read_state(path)
    say("  dropped   ", if (is.null(st$schema)) basename(path) else paste0(st$schema, ".", st$object))
    unlink(path)
    tally[["dropped"]] <- tally[["dropped"]] + 1L
  }
  export <- text_bytes(storage_export_text(cols))
  rows <- join_rows(lapply(seq_len(nrow(objects)), function(i) {
    object_rows(cols[members[[i]], ], states[[i]])
  }))
  header <- list(
    census_version = CENSUS_VERSION,
    delivery = settings$delivery,
    database = settings$database,
    storage_export_sha256 = sha256(export)
  )
  for (written in list(
    list(STORAGE_EXPORT, export),
    list(CENSUS_FILE, text_bytes(census_text(header, rows)))
  )) {
    problem <- write_file(file.path(out, written[[1]]), written[[2]])
    if (!is.null(problem)) {
      say("cannot write ", file.path(out, written[[1]]), ": ", problem)
      return(EXIT[["failed"]])
    }
  }
  status <- if (tally[["failed"]]) EXIT[["failed"]] else EXIT[["ok"]]
  attr(status, "tally") <- tally
  attr(status, "out") <- out
  status
}

# Runs when the script is run or sourced into the global environment
# (Rscript, R CMD BATCH, source()); loading it into another environment, as the
# tests do, only defines it.
if (identical(environment(), globalenv())) {
  status <- main()
  tally <- attr(status, "tally")
  say(
    "finished   ",
    if (!is.null(tally)) {
      paste0(
        paste(tally, names(tally), collapse = "   "), "   ",
        attr(status, "out"), "   "
      )
    },
    "exit ",
    status
  )
  # Under source() in an interactive session, quitting would end the session.
  if (!interactive()) {
    quit(save = "no", status = as.integer(status))
  }
}
