options(echo = FALSE) # R CMD BATCH: keep the script out of the .Rout (non-interactive only)

# census.R: the steward's database census, run by hand inside MONA by the
# coordinator, once per delivery.
#
# Lists the objects the steward's settings select (views first) from
# INFORMATION_SCHEMA, and profiles every column of every selected object by its
# storage type: nulls of every column; the int64 key shape extract.R needs on
# key and [[lopnr]] columns, empty codes on [[packed]] columns, the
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
# reg_mona_runner/shared.R: the steward runner helpers extract.R and census.R
# share (configuration, Driver 18, console, packages, SQL batching). Each script
# is uploaded to MONA alone, so this file is copied into both between the
# "shared.R: begin" and "shared.R: end" marker lines. Edit shared.R, never a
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

# ---- Views --------------------------------------------------------------------------

# A view is not schema-bound: when its base changes and the holder does not run
# sp_refreshview, its declared columns (INFORMATION_SCHEMA, sys.columns) no
# longer describe what it returns (MONA 2026-12: dbo.CIS2020 NgS1 declared
# varchar(200), returns float). The query compares the two: one row per column
# the view returns as SQL Server compiles it now
# (sys.dm_exec_describe_first_result_set of SELECT * from the view, built
# server-side from its object_id, so no name passes through R), with `drift` 1
# where the declared column of that ordinal differs in name or storage, and the
# count of declared columns. `error` is set when the view cannot be described.
# `object` is the view's object_id as a T-SQL expression.
view_columns_sql <- function(object) {
  paste0(
    "SELECT CAST(d.column_ordinal AS int) AS ordinal, d.name AS name, ",
    "d.system_type_name AS runtime, d.error_message AS error, ",
    "CASE WHEN c.column_id IS NULL",
    " OR c.name COLLATE Latin1_General_BIN2 <> d.name COLLATE Latin1_General_BIN2",
    " OR c.system_type_id <> d.system_type_id OR c.max_length <> d.max_length",
    " OR c.precision <> d.precision OR c.scale <> d.scale THEN 1 ELSE 0 END AS drift, ",
    "(SELECT COUNT(*) FROM sys.columns AS s WHERE s.object_id = v.object_id) AS declared_columns ",
    "FROM sys.views AS v CROSS APPLY sys.dm_exec_describe_first_result_set(",
    "N'SELECT * FROM ' + QUOTENAME(SCHEMA_NAME(v.schema_id)) + N'.' + QUOTENAME(v.name), NULL, 0) AS d ",
    "LEFT JOIN sys.columns AS c ON c.object_id = v.object_id AND c.column_id = d.column_ordinal ",
    "WHERE v.object_id = ", object, " ORDER BY d.column_ordinal"
  )
}

# A column's declared storage as SQL Server spells a type: varchar(200),
# nvarchar(max), decimal(18,0). `col` has INFORMATION_SCHEMA's fields.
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
# ---- shared.R: end --------------------------------------------------------------

# ---- facts.R: begin -------------------------------------------------------------
# reg_mona_runner/facts.R: per-value SQL fact expressions, storage classes,
# dialect type maps and named dialect shims shared across scripts (extract.R,
# census.R, and describe_data.R). Each script is uploaded alone, so this
# file is copied into each consumer between the "facts.R: begin" and
# "facts.R: end" marker lines. Edit facts.R, never a copy: an xtask test
# (crates/xtask/tests/runner_shared.rs) fails when a copy differs, and
# `REG_META_BLESS=1 cargo test -p xtask --test runner_shared` rewrites the
# copies.
#
# Rule: a change to a T-SQL fact expression bumps its census measure version
# (VERSIONS in reg_mona_runner/census.R); a DuckDB-only shim change does not.
#
# Every expression is plain SQL around `@col` (the column expression). Callers
# that embed expressions inside T-SQL N'...' dynamic SQL double quotes at their
# own call. This file is ASCII only (R on MONA runs in code page 1252).

# ---- Storage types and classes ---------------------------------------------------

ENCODINGS <- c("date", "year", "yyyymm", "yyyymmdd")
DATE_TYPES <- c(
  "date",
  "datetime",
  "datetime2",
  "smalldatetime",
  "datetimeoffset"
)
TEXT_TYPES <- c("char", "varchar", "nchar", "nvarchar")
INT_TYPES <- c("tinyint", "smallint", "int")
STRING_TYPES <- c(TEXT_TYPES, "text", "ntext")
INTEGER_TYPES <- c("bit", INT_TYPES, "bigint")
EXACT_TYPES <- c("decimal", "numeric", "money", "smallmoney")
FLOAT_TYPES <- c("float", "real")

# The SQL types an SCB lopnummer column (the order's `lopnr`) may be stored as,
# which extract.R's lopnr_digits() reads as int64 (#2648): integers, decimals, a
# double-precision float and text. lopnr_storage in
# crates/reg-readers/src/holdings.rs admits the same, so a steward learns of any
# other at build time. Single precision (real, float(1..24)) is refused: above
# 2^24 it has already merged distinct keys.
LOPNR_TYPES <- c(INT_TYPES, "bigint", "decimal", "numeric", "float", STRING_TYPES)

# ---- Dialect shims ---------------------------------------------------------------
#
# Named shims for what SQL dialects spell differently. The T-SQL behaviour is
# the definition (it is what extract.R writes on MONA): blank '' reads as NULL
# before any cast, trailing spaces count on unpadded text, and [0-9] is ASCII
# digits only.

DIALECTS <- list(
  tsql = local({
    # Text key helpers: checked as stored under Latin1_General_BIN2 so [0-9] is
    # ASCII digits only and no collation reads a full-width hyphen as a minus.
    # Follows extract.R's int64 rule (lopnr_digits).
    negative <- function(col) {
      paste0("LTRIM(RTRIM(", col, ")) COLLATE Latin1_General_BIN2 LIKE N'-%'")
    }
    unsigned <- function(col) {
      paste0(
        "(CASE WHEN ", negative(col), " THEN STUFF(LTRIM(RTRIM(", col, ")), 1, 1, N'')",
        " ELSE LTRIM(RTRIM(", col, ")) END)"
      )
    }
    digit_string <- function(col) {
      u <- unsigned(col)
      paste0("(", u, " COLLATE Latin1_General_BIN2 NOT LIKE N'%[^0-9]%' AND ", u, " <> N'')")
    }
    # The bigint a text value reads as (NULL when it does not convert). Leading
    # zeros are stripped (all zeros as 0) only for signed digit strings so
    # stripping cannot make a non-digit string convert (0-1 is no -1). TRY_CAST
    # of a (max) value over 8000 bytes fails the query rather than returning
    # NULL, so at most 40 characters are cast; no bigint has more than 19 digits.
    text_bigint_expr <- function(col) {
      neg <- negative(col)
      u <- unsigned(col)
      ds <- digit_string(col)
      sign <- paste0("(CASE WHEN ", neg, " THEN N'-' ELSE N'' END)")
      first_nz <- paste0("PATINDEX(N'%[^0]%', ", u, " COLLATE Latin1_General_BIN2)")
      stripped <- paste0(
        "(CASE WHEN ", first_nz, " = 0 THEN N'0' ELSE SUBSTRING(", u, ", ",
        first_nz, ", 2147483647) END)"
      )
      cast_digits <- paste0(
        "(CASE WHEN ", ds, " THEN ", stripped, " ELSE LTRIM(RTRIM(", col, ")) END)"
      )
      cast_sign <- paste0("(CASE WHEN ", ds, " THEN ", sign, " ELSE N'' END)")
      paste0(
        "(CASE WHEN LEN(", cast_digits, ") <= 40 THEN TRY_CAST(CAST(", cast_sign, " + LEFT(",
        cast_digits, ", 40) AS nvarchar(41)) AS bigint) END)"
      )
    }

    tsql_map <- function(types, class) stats::setNames(rep(class, length(types)), types)
    padded_text <- c("char", "nchar")

    list(
      # Map from SQL Server INFORMATION_SCHEMA DATA_TYPE to storage class.
      types = c(
        tsql_map(INTEGER_TYPES, "integer"),
        tsql_map(EXACT_TYPES, "exact"),
        tsql_map(FLOAT_TYPES, "float"),
        tsql_map(padded_text, "padded_text"),
        tsql_map(setdiff(TEXT_TYPES, padded_text), "text"),
        tsql_map(setdiff(STRING_TYPES, TEXT_TYPES), "long_text"),
        tsql_map(DATE_TYPES, "date")
      ),
      # Integer/exact storage types that period_key and date predicates do not read.
      non_period_numbers = c("bit", "money", "smallmoney"),
      lopnr_storage_ok = function(type, precision = NA_integer_) {
        type %in% LOPNR_TYPES && !(type == "float" && !is.na(precision) && precision <= 24)
      },
      # Threshold at or above which float storage may have merged distinct integers.
      float_exact_limit = function(type) {
        if (type == "real") "16777216E0" else "9007199254740992E0"
      },
      # Truncation toward zero in the column's own numeric type (exact on decimal).
      trunc = function(x) paste0("ROUND(", x, ", 0, 1)"),
      # Try-cast a value to 64-bit integer, returning NULL on failure.
      try_bigint = function(x, numeric = FALSE) paste0("TRY_CAST(", x, " AS bigint)"),
      # Integer division toward zero (T-SQL `/` on bigint is integer division).
      int_div = function(a, b) paste0(a, " / ", b),
      # Blank text reads as NULL before any cast (SQL Server casts '' to 1900-01-01 or 0).
      trim_blank = function(col) paste0("NULLIF(LTRIM(RTRIM(", col, ")), '')"),
      # A date or time column as CAST and YEAR read it: datetimeoffset keeps its
      # stored offset, so its day is the one as stored.
      date_value = function(col, type) col,
      # Try-cast to calendar date, returning NULL on failure.
      try_date = function(x, text = FALSE) paste0("TRY_CAST(", x, " AS date)"),
      # Try-parse compact YYYYMMDD text (with optional day suffix) as calendar date.
      try_date_compact = function(x, day_suffix = "") {
        paste0(
          "TRY_CONVERT(date, ", x,
          if (nzchar(day_suffix)) paste0(" + '", day_suffix, "'"),
          ", 112)"
        )
      },
      cast_int_text = function(x) paste0("CAST(", x, " AS varchar(20))"),
      year_of_date = function(x) paste0("YEAR(", x, ")"),
      # On a (max) text column, read at most 40 leading-trimmed characters:
      # TRY_CAST and TRY_CONVERT of a (max) value over 8000 bytes fail the query.
      long_period_guard = function(expr) {
        gsub(
          "@col",
          "(CASE WHEN LEN(LTRIM(@col)) <= 40 THEN CAST(LEFT(LTRIM(@col), 40) AS nvarchar(40)) END)",
          expr,
          fixed = TRUE
        )
      },
      # ASCII digits only: exact width on trimmed text (period_key), 4-digit year,
      # and signed digit string for key shapes.
      ascii_digits_len = function(x, width) {
        paste0("LEN(", x, ") = ", width, " AND ", x, " NOT LIKE '%[^0-9]%'")
      },
      is_year4_text = function(col, negate = FALSE) {
        paste0(
          "LTRIM(RTRIM(", col, ")) COLLATE Latin1_General_BIN2 ",
          if (negate) "NOT LIKE" else "LIKE",
          " N'[0-9][0-9][0-9][0-9]'"
        )
      },
      text_digit_string = digit_string,
      text_not_digits = function(col) {
        u <- unsigned(col)
        paste0(u, " COLLATE Latin1_General_BIN2 LIKE N'%[^0-9]%' OR ", u, " = N''")
      },
      # Try-bigint of text under extract.R's lopnr_digits rule.
      text_bigint = text_bigint_expr,
      # Leading zero (or -0) that extract.R reads away.
      has_leading_zero = function(col) {
        paste0(
          "(", col, " COLLATE Latin1_General_BIN2 LIKE N'0[0-9]%'",
          " OR ", col, " COLLATE Latin1_General_BIN2 LIKE N'-0[0-9]%'",
          " OR ", col, " COLLATE Latin1_General_BIN2 = N'-0')"
        )
      },
      # Edge spaces: SQL Server ignores trailing spaces in = and LEN, so unpadded
      # text counts them via DATALENGTH; padded char/nchar counts leading only.
      has_edge_spaces = function(col, padded) {
        if (padded) {
          paste0(col, " LIKE N' %'")
        } else {
          paste0(col, " LIKE N' %' OR DATALENGTH(", col, ") > DATALENGTH(RTRIM(", col, "))")
        }
      },
      no_edge_spaces = function(col, padded) {
        paste0(
          col, " NOT LIKE N' %'",
          if (!padded) paste0(" AND DATALENGTH(", col, ") = DATALENGTH(RTRIM(", col, "))")
        )
      },
      # Non-lopnr text key expression: compare as Unicode bytes so a binary
      # collation on varchar does not collapse characters through a code page.
      text_key_expr = function(col, type) {
        if (type %in% c("char", "varchar", "text")) {
          paste0("CAST(", col, " AS nvarchar(max)) COLLATE Latin1_General_BIN2")
        } else {
          paste0(col, " COLLATE Latin1_General_BIN2")
        }
      }
    )
  }),
  duckdb = local({
    duckdb_map <- function(types, class) stats::setNames(rep(class, length(types)), types)
    int_types <- c(
      "tinyint", "int1", "smallint", "int2", "short", "integer", "int", "int4", "signed",
      "bigint", "int8", "long", "utinyint", "usmallint", "uinteger", "boolean", "bool"
    )
    exact_types <- c("decimal", "numeric", "hugeint", "ubigint", "uhugeint")
    float_types <- c("float", "float4", "real", "double", "float8")
    text_types <- c("varchar", "text", "string", "char", "bpchar")
    date_types <- c(
      "date", "timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns",
      "timestamp with time zone", "timestamptz"
    )
    lopnr_ok_types <- c(
      setdiff(int_types, c("boolean", "bool")),
      exact_types,
      "double", "float8",
      text_types
    )
    norm <- function(type) tolower(trimws(sub("\\(.*$", "", type)))

    list(
      normalize_type = norm,
      types = c(
        duckdb_map(int_types, "integer"),
        duckdb_map(exact_types, "exact"),
        duckdb_map(float_types, "float"),
        duckdb_map(text_types, "text"),
        duckdb_map(date_types, "date")
      ),
      non_period_numbers = c("boolean", "bool"),
      lopnr_storage_ok = function(type, precision = NA_integer_) {
        norm(type) %in% lopnr_ok_types
      },
      float_exact_limit = function(type) {
        if (norm(type) %in% c("float", "float4", "real")) {
          "16777216.0"
        } else {
          "9007199254740992.0"
        }
      },
      # Truncation toward zero; exact on DECIMAL, matches T-SQL ROUND(x, 0, 1).
      trunc = function(x) paste0("TRUNC(", x, ")"),
      # Try-cast to 64-bit integer: numeric truncates first (DuckDB rounds on
      # direct float/decimal -> BIGINT cast); text requires plain ASCII digits
      # with an optional sign so DuckDB does not accept underscores.
      try_bigint = function(x, numeric = FALSE) {
        if (isTRUE(numeric)) {
          paste0("TRY_CAST(TRUNC(", x, ") AS BIGINT)")
        } else {
          paste0(
            "(CASE WHEN REGEXP_FULL_MATCH(", x, ", '[+-]?[0-9]+') THEN ",
            "TRY_CAST(REGEXP_REPLACE(", x, ", '^\\+', '') AS BIGINT) END)"
          )
        }
      },
      # Integer division toward zero (DuckDB `/` is floating-point; `//` is integer).
      int_div = function(a, b) paste0(a, " // ", b),
      # Blank text (ASCII spaces only, matching T-SQL LTRIM/RTRIM) reads as NULL.
      trim_blank = function(col) paste0("NULLIF(TRIM(", col, ", ' '), '')"),
      # A time-zone timestamp as its UTC wall time. DuckDB needs the ICU extension,
      # which MONA cannot download, to cast or take date parts of TIMESTAMP WITH TIME
      # ZONE (TRY_CAST returns NULL without it), so its day and year are the UTC ones.
      date_value = function(col, type) {
        if (norm(type) %in% c("timestamp with time zone", "timestamptz")) {
          paste0("make_timestamp(epoch_us(", col, "))")
        } else {
          col
        }
      },
      # Try-cast to calendar date, matching SQL Server's compact YYYYMMDD support
      # and 0001-01-01..9999-12-31 date range.
      try_date = function(x, text = FALSE) {
        raw <- if (isTRUE(text)) {
          paste0(
            "COALESCE(TRY_CAST(", x, " AS DATE), ",
            "(CASE WHEN REGEXP_FULL_MATCH(", x, ", '[0-9]{8}') THEN ",
            "CAST(TRY_STRPTIME(", x, ", '%Y%m%d') AS DATE) END))"
          )
        } else {
          paste0("TRY_CAST(", x, " AS DATE)")
        }
        paste0(
          "(CASE WHEN (", raw, ") BETWEEN DATE '0001-01-01' AND DATE '9999-12-31' ",
          "THEN (", raw, ") END)"
        )
      },
      # Try-parse compact YYYYMMDD text (with optional day suffix) as calendar date,
      # restricted to SQL Server's 0001-01-01..9999-12-31 date range.
      try_date_compact = function(x, day_suffix = "") {
        s <- paste0(x, if (nzchar(day_suffix)) paste0(" || '", day_suffix, "'"))
        dt <- paste0("CAST(TRY_STRPTIME(", s, ", '%Y%m%d') AS DATE)")
        paste0(
          "(CASE WHEN (", dt, ") BETWEEN DATE '0001-01-01' AND DATE '9999-12-31' ",
          "THEN (", dt, ") END)"
        )
      },
      cast_int_text = function(x) paste0("CAST(", x, " AS VARCHAR)"),
      year_of_date = function(x) paste0("CAST(YEAR(", x, ") AS BIGINT)"),
      # DuckDB VARCHAR has no 8000-byte TRY_CAST limit.
      long_period_guard = function(expr) expr,
      # ASCII digits only: RE2 [0-9] matches 0x30..0x39 only, full string match.
      ascii_digits_len = function(x, width) {
        paste0("REGEXP_FULL_MATCH(", x, ", '[0-9]{", width, "}')")
      },
      is_year4_text = function(col, negate = FALSE) {
        paste0(
          if (negate) "NOT ",
          "REGEXP_FULL_MATCH(TRIM(", col, ", ' '), '[0-9]{4}')"
        )
      },
      text_digit_string = function(col) {
        paste0("REGEXP_FULL_MATCH(TRIM(", col, ", ' '), '-?[0-9]+')")
      },
      text_not_digits = function(col) {
        paste0("NOT REGEXP_FULL_MATCH(TRIM(", col, ", ' '), '-?[0-9]+')")
      },
      # Try-bigint of text under extract.R's lopnr_digits rule: space-trimmed,
      # optional sign + ASCII digits, leading zeros stripped (all zeros -> 0);
      # empty/space-only text matches SQL Server TRY_CAST(N'' AS bigint) = 0
      # (key_expr still refuses it via text_digit_string).
      text_bigint = function(col) {
        tr <- paste0("TRIM(", col, ", ' ')")
        paste0(
          "(CASE WHEN ", tr, " = '' THEN CAST(0 AS BIGINT) ",
          "WHEN REGEXP_FULL_MATCH(", tr, ", '[+-]?[0-9]+') THEN ",
          "TRY_CAST(REGEXP_REPLACE(REGEXP_REPLACE(", tr, ", '^\\+', ''), '^(-?)0+([0-9])', '\\1\\2') AS BIGINT) END)"
        )
      },
      # Leading zero (or -0) that extract.R reads away.
      has_leading_zero = function(col) {
        paste0("(REGEXP_MATCHES(", col, ", '^-?0[0-9]') OR ", col, " = '-0')")
      },
      # Edge ASCII spaces: DuckDB VARCHAR preserves trailing spaces.
      has_edge_spaces = function(col, padded) {
        if (padded) {
          paste0("STARTS_WITH(", col, ", ' ')")
        } else {
          paste0("(STARTS_WITH(", col, ", ' ') OR ENDS_WITH(", col, ", ' '))")
        }
      },
      no_edge_spaces = function(col, padded) {
        if (padded) {
          paste0("NOT STARTS_WITH(", col, ", ' ')")
        } else {
          paste0("(NOT STARTS_WITH(", col, ", ' ') AND NOT ENDS_WITH(", col, ", ' '))")
        }
      },
      # DuckDB VARCHAR compares byte-for-byte in UTF-8 binary collation.
      text_key_expr = function(col, type) col,
      # Standard SQL double-quoted identifier.
      quote_ident = function(name) paste0("\"", gsub("\"", "\"\"", name, fixed = TRUE), "\"")
    )
  })
)

fact_dialect <- function(dialect = "tsql") {
  if (!is.character(dialect) || length(dialect) != 1L || !(dialect %in% names(DIALECTS))) {
    stop("unknown SQL dialect: ", paste(dialect, collapse = ", "))
  }
  DIALECTS[[dialect]]
}

dialect_type <- function(type, d) {
  if (is.function(d$normalize_type)) d$normalize_type(type) else type
}

storage_class <- function(type, dialect = "tsql") {
  d <- fact_dialect(dialect)
  unname(d$types[dialect_type(type, d)])
}

lopnr_storage_ok <- function(type, precision = NA_integer_, dialect = "tsql") {
  d <- fact_dialect(dialect)
  d$lopnr_storage_ok(dialect_type(type, d), precision)
}

# ---- Period and year expressions -------------------------------------------------

# The period value of a column under `encoding`, as plain SQL around `@col`,
# and the type its bounds take; NULL when the encoding cannot read that storage.
# year, yyyymm and yyyymmdd read the column as an integer (TRY_CAST, so an
# unparseable value is NULL), and a yyyymmdd that is no calendar day or a yyyymm
# that is no month is NULL too; date reads it as a day, so a datetime keeps
# every time of its day. Blank text is NULL first. extract.R's filter and
# rows_without_period count, and census.R's date encodings and years, read this
# one value.
period_key <- function(encoding, data_type, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- storage_class(data_type, dialect = dialect)
  text <- !is.na(cls) && cls %in% c("padded_text", "text")
  value <- if (text) d$trim_blank("@col") else d$date_value("@col", data_type)
  if (encoding == "date" && (!is.na(cls) && (cls == "date" || text))) {
    return(list(expr = d$try_date(value, text = text), type = "date"))
  }
  num <- !is.na(cls) && cls %in% c("integer", "exact", "float") &&
    !(dialect_type(data_type, d) %in% d$non_period_numbers)
  if (encoding != "date" && (num || text)) {
    n <- d$try_bigint(value, numeric = !text)
    # A yyyymm or yyyymmdd checked as its digits: text as written (exactly six
    # or eight digits, so '0201801' is no month and '099912' is one), a number
    # by its range. Style 112 also reads 4 digits as a year and 6 as yymmdd, so
    # the digit count comes before the calendar check.
    digits <- function(width, low, high, day_suffix) {
      if (text) {
        paste0(
          d$ascii_digits_len(value, width), " AND ",
          d$try_date_compact(value, day_suffix), " IS NOT NULL"
        )
      } else {
        paste0(
          n, " BETWEEN ", low, " AND ", high, " AND ",
          d$try_date_compact(d$cast_int_text(n), day_suffix), " IS NOT NULL"
        )
      }
    }
    valid <- c(
      # A fractional number (20180101.5) is no period: bigint would truncate it.
      # Compared in the column's own type, so a decimal is tested exactly.
      if (cls %in% c("exact", "float")) paste0("@col = ", d$trunc("@col")),
      switch(
        encoding,
        year = NULL,
        yyyymm = digits(6L, 100001L, 999912L, "01"),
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

# period_key's plain SQL expression, with the dialect's long-text guard when
# `long` is TRUE (a (max) text column in SQL Server).
period_expr <- function(encoding, type, long = FALSE, dialect = "tsql") {
  d <- fact_dialect(dialect)
  expr <- period_key(encoding, type, dialect = dialect)$expr
  if (long) {
    expr <- d$long_period_guard(expr)
  }
  expr
}

# The year of a column's values under `encoding` (date for date storage), as
# plain SQL; NULL for a value that does not read.
year_expr <- function(encoding, type, long = FALSE, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- storage_class(type, dialect = dialect)
  if (identical(cls, "date")) {
    return(d$year_of_date(d$date_value("@col", type)))
  }
  key <- period_expr(encoding, type, long, dialect = dialect)
  switch(
    encoding,
    date = d$year_of_date(key),
    # Any whole number reads as a year; only four digits are published as one,
    # the complement of not_year4 (text as written: 02019 is no year label).
    year = paste0(
      "(CASE WHEN ",
      if (!is.na(cls) && cls %in% c("padded_text", "text")) {
        d$is_year4_text("@col")
      } else {
        paste0("(", key, ") BETWEEN 1000 AND 9999")
      },
      " THEN ", key, " END)"
    ),
    yyyymm = d$int_div(paste0("(", key, ")"), 100),
    yyyymmdd = d$int_div(paste0("(", key, ")"), 10000)
  )
}

# ---- Key expressions and fact predicates -----------------------------------------

# A text value that extract.R writes as a key: a digit string that converts,
# with no leading space (and no trailing one, unless the type pads: `padded`).
text_converts <- function(col, padded, d) {
  paste0(
    d$text_digit_string(col), " AND ", d$text_bigint(col), " IS NOT NULL AND ",
    d$no_edge_spaces(col, padded)
  )
}

# The value a key column groups by: an SCB lopnummer by extract.R's int64
# reading (lopnr_digits; NULL where that reading refuses it), any other column as
# stored, text byte for byte, as extract.R writes it.
key_expr <- function(type, precision, lopnr, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- storage_class(type, dialect = dialect)
  if (!lopnr) {
    if (!is.na(cls) && cls %in% c("padded_text", "text", "long_text")) {
      return(d$text_key_expr("@col", type))
    }
    return("@col")
  }
  if (!lopnr_storage_ok(type, precision, dialect = dialect)) {
    return("CAST(NULL AS bigint)")
  }
  if (cls == "integer") {
    return("CAST(@col AS bigint)")
  }
  if (cls == "exact") {
    return(paste0("(CASE WHEN @col = ", d$trunc("@col"), " THEN ", d$try_bigint("@col", numeric = TRUE), " END)"))
  }
  if (cls == "float") {
    return(paste0(
      "(CASE WHEN @col = ", d$trunc("@col"), " AND ABS(@col) < ", d$float_exact_limit(type),
      " THEN ", d$try_bigint("@col", numeric = TRUE), " END)"
    ))
  }
  paste0(
    "(CASE WHEN ", text_converts("@col", cls == "padded_text", d),
    " THEN ", d$text_bigint("@col"), " END)"
  )
}

# Plain SQL predicate for a missing value.
null_predicate <- function(dialect = "tsql") {
  fact_dialect(dialect)
  "@col IS NULL"
}

# Plain SQL predicates for the int64 key shapes of a column stored as `type`,
# named as census.csv names them. NA_character_ marks a measure the storage
# alone decides is 0 on every row (no SQL needed).
key_shape_predicates <- function(type, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- storage_class(type, dialect = dialect)
  if (is.na(cls) || cls == "date") {
    return(character())
  }
  if (cls == "integer") {
    # TRY_CAST of an integer to bigint never fails.
    return(c(not_bigint = NA_character_))
  }
  p <- character()
  if (cls %in% c("exact", "float")) {
    p["not_bigint"] <- paste0("@col IS NOT NULL AND ", d$try_bigint("@col", numeric = TRUE), " IS NULL")
    p["not_whole"] <- paste0("@col <> ", d$trunc("@col"))
  }
  if (cls == "float") {
    # At or beyond 2^53 (2^24 for real) distinct keys may have merged.
    p["beyond_exact"] <- paste0("ABS(@col) >= ", d$float_exact_limit(type))
  }
  if (cls %in% c("padded_text", "text", "long_text")) {
    padded <- cls == "padded_text"
    p["not_bigint"] <- paste0("@col IS NOT NULL AND ", d$text_bigint("@col"), " IS NULL")
    # A value that converts but changes representation: extract.R reads a
    # leading zero or -0 away. A value it refuses (01X) is no change, only a
    # failure.
    p["leading_zeros"] <- paste0(
      d$has_leading_zero("@col"), " AND ", text_converts("@col", padded, d)
    )
    # A char or nchar value is padded with trailing spaces by its type, which
    # extract.R trims: only leading spaces count there.
    p["spaces"] <- d$has_edge_spaces("@col", padded)
    p["not_digits"] <- d$text_not_digits("@col")
  }
  p
}

# Per encoding of extract.R's period reading (period_key), the plain SQL
# predicates for non-null values that do not read under it; and not_year4, the
# shape a `year` proposal needs.
date_predicates <- function(type, long = FALSE, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- storage_class(type, dialect = dialect)
  text <- !is.na(cls) && cls %in% c("padded_text", "text")
  num <- !is.na(cls) && cls %in% c("integer", "exact", "float") &&
    !(dialect_type(type, d) %in% d$non_period_numbers)
  if (!(num || text)) {
    return(character())
  }
  p <- character()
  for (encoding in c("year", "yyyymm", "yyyymmdd", if (text) "date")) {
    p[paste0("not_read:", encoding)] <- paste0(
      "@col IS NOT NULL AND (", period_expr(encoding, type, long, dialect = dialect), ") IS NULL"
    )
  }
  p["not_year4"] <- if (text) {
    paste0("@col IS NOT NULL AND ", d$is_year4_text("@col", negate = TRUE))
  } else {
    paste0("@col IS NOT NULL AND NOT (@col = ", d$trunc("@col"), " AND @col >= 1000 AND @col <= 9999)")
  }
  p
}
# ---- facts.R: end ---------------------------------------------------------------

# ---- Constants ------------------------------------------------------------------

EXIT <- c(ok = 0L, setup = 2L, failed = 8L)

# The census.csv format; a change to it is a new version (DESIGN.md, "Census").
CENSUS_VERSION <- 1L

# The version of each measure (by its name before any ":"), and of the years
# and key checks. A census release that changes how one is counted bumps its
# version, and the next run rescans that measure only. A measure no longer
# counted (digits_16, zero_month, zero_day, min_length, max_length, contains
# and not_split until 2026-12) is dropped from a state without a rescan.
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
  empty_token = 1L,
  years = 1L,
  keys = 1L
)

# The candidate separators of a packed code column, by the name census.csv uses.
SEPARATORS <- c(space = " ", comma = ",", semicolon = ";", pipe = "|", slash = "/", plus = "+")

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
# dynamic SQL). The per-value predicates, period/year expressions and key
# expressions live in facts.R; census.R wraps them in COUNT_BIG aggregates and
# adds separator_measures for [[packed]] columns.

count_where <- function(condition) paste0("COUNT_BIG(CASE WHEN ", condition, " THEN 1 END)")

# A measure the storage alone decides: 0 on every row, counted without SQL.
ZERO <- "0"

# Whether a column's declared length is (max).
is_long <- function(max_length) !is.na(max_length) & max_length == -1L

# The measures of a column stored as `type`, of declared `max_length` (-1: a (max)
# type), named as census.csv names them. Only what the holdings build reads is
# counted (crates/reg-build/src/holdings/census.rs), and only on the columns the
# steward has declared it for: the date shapes on a declared period column
# (`period`), the int64 key shape on a key column or a [[lopnr]]-marked one
# (`id`), the empty codes of a [[packed]] column under its own separator
# (`separator`). No column is profiled to discover a key or a packed column: the
# catalog's identifier flags say which columns are keys, and a comma does not
# tell text from a separator. A measure that does not apply to the storage is
# absent.
measures_for <- function(type, max_length = NA_integer_, period = FALSE, id = FALSE,
                         separator = NA_character_) {
  text <- type %in% STRING_TYPES
  padded <- type %in% c("char", "nchar")
  m <- c(nulls = count_where(null_predicate()))
  if (id) {
    preds <- key_shape_predicates(type)
    for (nm in names(preds)) {
      m[nm] <- if (is.na(preds[[nm]])) ZERO else count_where(preds[[nm]])
    }
  }
  # A separator the census has no name for is not profiled: the build lists the
  # column as unprofiled.
  if (text && !is.na(separator) && separator %in% SEPARATORS) {
    m <- c(m, separator_measures(padded, names(SEPARATORS)[match(separator, SEPARATORS)]))
  }
  if (period) {
    preds <- date_predicates(type, is_long(max_length))
    if (length(preds)) {
      m <- c(m, vapply(preds, count_where, ""))
    }
  }
  m
}

# For a packed column's separator `name`, on text: `empty_token:<name>`, the
# values holding it at the start or end or twice in a row (an empty code), on
# which the build refuses the [[packed]] entry. A char value is read without its
# padding.
separator_measures <- function(padded, name) {
  v <- if (padded) "RTRIM(@col)" else "@col"
  s <- SEPARATORS[[name]]
  code <- utf8ToInt(s)
  holds <- paste0("CHARINDEX(N'", s, "', ", v, " COLLATE Latin1_General_BIN2) > 0")
  stats::setNames(
    count_where(paste0(
      holds, " AND (UNICODE(", v, ") = ", code, " OR UNICODE(RIGHT(", v, ", 1)) = ", code,
      " OR CHARINDEX(N'", s, s, "', ", v, " COLLATE Latin1_General_BIN2) > 0)"
    )),
    paste0("empty_token:", name)
  )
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
# definition hash (NA where the login cannot read it) and its run-time types
# must match too. `wanted` is the measures the object gets now: a state holding others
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
    if (!identical(if (is.null(st$definition)) NA_character_ else st$definition, definition)) {
      return(full("definition changed"))
    }
    # A view's run-time types too, readable definition or not: an unchanged
    # definition over a changed base table returns other types.
    if (obj$table_type[1] == "VIEW" && !identical(st$runtime, facts("runtime"))) {
      return(full("runtime types"))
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

# The view's columns as SQL Server compiles it now (shared.R, view_columns_sql),
# as text the state keeps: name and system type per column. A stale view fails
# here, a "runner_stale" condition naming the column, instead of deep in a
# measure's SQL.
describe_view <- function(con, obj) {
  d <- DBI::dbGetQuery(con, view_columns_sql(as.integer(obj$object_id[1])))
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
