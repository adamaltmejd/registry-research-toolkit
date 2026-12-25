options(echo = FALSE) # R CMD BATCH: keep the script out of the .Rout (non-interactive only)

# extract.R: a steward's order extract runner, run by hand inside MONA.
#
# For every order manifest in <base>/orders/<project>.json (the order file the
# catalog writes; <project> is a name the coordinator chooses, such as the name
# the steward site gives the file, commuting-and-earnings, or P1234), extract
# the ordered columns from the steward's holdings: one file per manifest file, in
# the order's extract_format (Stata .dta, Parquet or CSV), plus run_log.csv. An
# order is written into <base>/export_data/<project>.partial/, each file under a
# .partial name until it is complete; a success renames the folder to
# <project>_<YYYY-MM-DD>/ and moves the order to
# orders/archive/<project>_<YYYY-MM-DD>.json. A failure, or a run that is stopped,
# leaves the order in orders/ and its finished files in <project>.partial/, and
# the next run resumes from them.
#
# Run: source("extract.R") in R on MONA, `Rscript extract.R`, or
# `R CMD BATCH extract.R` on the batch server, beside extract-config.json.
# The contract it reads is crates/DESIGN.md, "MONA order file"; the rationale and
# the exit codes are reg_mona_runner/DESIGN.md.
#
# Packages: base R (>= 4.2), DBI, odbc and jsonlite, plus haven for
# a .dta order and arrow for a .parquet one; any missing is installed into R's
# default library first (haven and arrow when an order needs them). Files under
# export_data/ hold no row values beyond the extract itself. The console does: a
# failure prints the full R or driver message in a marked error block, since the
# console stays on MONA (reg_mona_runner/DESIGN.md, "Row values").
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

# The steward configuration (read_config), read in main().
config <- NULL

# ---- Exit codes (stable; reg_mona_runner/DESIGN.md) ---------------------------

EXIT <- c(
  ok = 0L,
  setup = 2L, # steward configuration, export root, packages or database connection
  json = 3L, # the order is not JSON
  version = 4L, # manifest version is not the one this runner reads
  mode = 5L, # not a steward_holdings order for this steward
  manifest = 6L, # unknown field, missing or malformed field, unsafe file name
  # table or column not found in its schema, a column stored otherwise than the
  # order expects, a period column of the wrong type, or a column the order's
  # format cannot hold (its SQL type or, for .dta, its name)
  resolve = 7L,
  extract = 8L # the query or the file write failed, or a value the format cannot hold
)

# Text bytes one write may hold, per Parquet column or per CSV slice: half of
# what an arrow string array or an R string holds (2^31 bytes).
SLICE_BYTES <- 1e9
# The suffix of a file or order folder that is not finished yet.
PARTIAL <- ".partial"
# The SQL types a .dta or .parquet file maps (reg_mona_runner/DESIGN.md, "Types per
# format"); a CSV writes any type as text.
TIME_TYPES <- c("datetime", "datetime2", "smalldatetime")
MAPPED_TYPES <- c(
  INT_TYPES,
  "bigint",
  "decimal",
  "numeric",
  "float",
  "real",
  "bit",
  "date",
  TIME_TYPES,
  STRING_TYPES
)
# The largest value a Stata long holds (larger ones are its missing codes), the
# bound below which a double holds every integer exactly, and the largest double
# Stata holds (larger ones are its missing codes).
STATA_LONG_MAX <- 2147483620L
DOUBLE_EXACT <- 2^53
STATA_DOUBLE_MAX <- 8.98846567431157e307
# A decimal of at most this many digits is a Stata double; a wider one is text.
DTA_DOUBLE_DIGITS <- 15L

# `detail` is the underlying R or driver message, which can quote a row value:
# it is printed only inside the failure's error block (run_order).
refuse <- function(code, ..., detail = NULL) {
  stop(structure(
    class = c("runner_refusal", "error", "condition"),
    list(
      message = paste0(...),
      call = NULL,
      code = EXIT[[code]],
      detail = detail
    )
  ))
}

FORMATS <- c("dta", "parquet", "csv")
# The writer package each format needs beyond PACKAGES, checked per order, so a
# MONA without arrow still runs .dta and .csv orders.
FORMAT_PACKAGES <- c(dta = "haven", parquet = "arrow", csv = NA)

# ---- Manifest validation --------------------------------------------------------
#
# The order file (crates/reg-core/src/manifest.rs), checked here at the runner's
# own input boundary. The manifest, its provenance and every object the runner
# reads (files, columns, storage, row filters) are closed: an unknown key is a
# refusal, and each field the runner reads (a column's role and declined among
# them) is checked. What it does not read (clips, findings, a column's refs and
# slot, the provenance ids, a file's delivery) is only required by name: the Rust
# writer is the authority on those.
# A field Rust writes as null is required and may be null; a field Rust omits
# when empty is optional (absent, or null, means none).

is_count <- function(x) {
  is.numeric(x) && length(x) == 1L && !is.na(x) && x >= 0 && x == round(x)
}

# `x` must be a JSON object with every `required` key and no key outside
# `required` and `optional`.
check_object <- function(x, where, required, optional = character()) {
  if (!is_object(x)) {
    refuse("manifest", where, " is not a JSON object")
  }
  unknown <- setdiff(names(x), c(required, optional))
  if (length(unknown)) {
    refuse(
      "manifest",
      where,
      " has unknown field(s): ",
      paste(unknown, collapse = ", ")
    )
  }
  missing <- setdiff(required, names(x))
  if (length(missing)) {
    refuse(
      "manifest",
      where,
      " lacks field(s): ",
      paste(missing, collapse = ", ")
    )
  }
  invisible(x)
}

check_string <- function(x, where) {
  if (!is_string(x) || !nzchar(x)) {
    refuse("manifest", where, " is not a non-empty string")
  }
  x
}

check_count_or_null <- function(x, where) {
  if (!is.null(x) && !is_count(x)) {
    refuse("manifest", where, " is not a non-negative integer or null")
  }
  x
}

check_enum <- function(x, where, values) {
  if (!is_string(x) || !(x %in% values)) {
    refuse(
      "manifest",
      where,
      " is not one of ",
      paste(values, collapse = ", ")
    )
  }
  x
}

# A SQL Server identifier: at most 128 UTF-16 code units (sysname), so
# sql_text's nvarchar(128) never truncates it into another name.
check_name <- function(x, where) {
  check_string(x, where)
  points <- utf8ToInt(enc2utf8(x))
  if (anyNA(points) || length(points) + sum(points > 0xFFFF) > 128L) {
    refuse("manifest", where, " is not a name of at most 128 UTF-16 units")
  }
  x
}

check_iso_day <- function(x, where) {
  check_string(x, where)
  day <- if (grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", x)) {
    as.Date(x, format = "%Y-%m-%d", optional = TRUE)
  }
  if (is.null(day) || is.na(day) || format(day, "%Y-%m-%d") != x) {
    refuse("manifest", where, " is not an ISO date (YYYY-MM-DD)")
  }
  x
}

check_filter <- function(f, where) {
  check_object(f, where, c("column", "encoding", "ranges"), c("end_column", "keep_undated"))
  # Present only when true, as crates/reg-core/src/manifest.rs reads it.
  if ("keep_undated" %in% names(f) && !isTRUE(f$keep_undated)) {
    refuse("manifest", where, ".keep_undated is not true")
  }
  check_name(f$column, paste0(where, ".column"))
  # A spell table's end column (crates/DESIGN.md, "Spell overlap").
  if (!is.null(f$end_column)) {
    check_name(f$end_column, paste0(where, ".end_column"))
    if (identical(f$end_column, f$column)) {
      refuse("manifest", where, ".end_column is the period column")
    }
  }
  check_enum(f$encoding, paste0(where, ".encoding"), ENCODINGS)
  if (!is_array(f$ranges) || !length(f$ranges)) {
    refuse("manifest", where, ".ranges is not a non-empty array")
  }
  for (i in seq_along(f$ranges)) {
    at <- sprintf("%s.ranges[%d]", where, i - 1L)
    r <- f$ranges[[i]]
    check_object(r, at, character(), c("from", "to"))
    if (!is.null(r$from)) {
      check_iso_day(r$from, paste0(at, ".from"))
    }
    if (!is.null(r$to)) {
      check_iso_day(r$to, paste0(at, ".to"))
    }
    # An inverted range would select nothing and write a silently empty file.
    if (!is.null(r$from) && !is.null(r$to) && r$from > r$to) {
      refuse("manifest", at, " ends before it starts")
    }
  }
  f
}

# A code filter's limits, the twins of crates/reg-core/src/manifest.rs: entries per
# file, characters per entry, and the parameters sp_executesql binds per file
# (codes, prefixes and period bounds). The order never writes more.
CODE_FILTER_MAX <- 1000L
CODE_ENTRY_MAX <- 64L
PARAMS_MAX <- 2100L

# A code filter (crates/DESIGN.md, "Row filters by code"): the column, and arrays of
# non-blank printable-ASCII codes and prefixes, at least one entry in all. ASCII
# because the entries are bound as parameters, and a non-ASCII value has not been
# shown to reach SQL Server intact from R on MONA.
check_code_filter <- function(f, where) {
  check_object(f, where, c("column", "codes", "prefixes"))
  check_name(f$column, paste0(where, ".column"))
  n <- 0L
  for (k in c("codes", "prefixes")) {
    entries <- f[[k]]
    if (!is_array(entries)) {
      refuse("manifest", where, ".", k, " is not an array")
    }
    for (i in seq_along(entries)) {
      e <- entries[[i]]
      if (!is_string(e) || !grepl("^[ -~]+$", e) || !nzchar(trimws(e)) ||
        nchar(e) > CODE_ENTRY_MAX) {
        refuse(
          "manifest",
          sprintf("%s.%s[%d]", where, k, i - 1L),
          " is not a non-blank string of at most ", CODE_ENTRY_MAX,
          " printable ASCII characters"
        )
      }
    }
    n <- n + length(entries)
  }
  if (n == 0L || n > CODE_FILTER_MAX) {
    refuse("manifest", where, " has ", n, " entries; it takes 1 to ", CODE_FILTER_MAX)
  }
  f
}

# A column's reason for being in the file (crates/reg-core/src/manifest.rs, Role).
ROLES <- c("ordered", "row_key", "carried", "manual")

check_column <- function(col, where, format) {
  check_object(
    col,
    where,
    c("name", "storage", "role", "refs"),
    c("stata_name", "slot", "lopnr", "packed", "declined")
  )
  check_enum(col$role, paste0(where, ".role"), ROLES)
  # Only on a manual column, which the run names on the console (manual_lines).
  if ("declined" %in% names(col)) {
    check_string(col$declined, paste0(where, ".declined"))
    if (col$role != "manual") {
      refuse("manifest", where, ".declined is set on a column whose role is ", col$role)
    }
  }
  # Absent is false, so a present one is true (not false, not null), as
  # crates/reg-core/src/manifest.rs reads it.
  if ("lopnr" %in% names(col) && !isTRUE(col$lopnr)) {
    refuse("manifest", where, ".lopnr is not true")
  }
  # A packed column's separator (crates/reg-core/src/manifest.rs, packed_separator):
  # one printable ASCII character other than a letter or digit; never null.
  if ("packed" %in% names(col) && !(is_string(col$packed) &&
    grepl("^[ -~]$", col$packed) && !grepl("[A-Za-z0-9]", col$packed))) {
    refuse(
      "manifest", where,
      ".packed is not one printable ASCII character other than a letter or digit"
    )
  }
  check_name(col$name, paste0(where, ".name"))
  if (!is.null(col$stata_name)) {
    check_string(col$stata_name, paste0(where, ".stata_name"))
    if (format != "dta") {
      refuse("manifest", where, ".stata_name is set on a .", format, " order")
    }
    # Only a name .dta cannot hold is renamed, so an alias never takes the name
    # of a column written under its own.
    if (stata_name_ok(col$name)) {
      refuse(
        "manifest",
        where,
        ".stata_name renames column ",
        col$name,
        ", which is a Stata variable name"
      )
    }
  }
  s <- col$storage
  check_object(
    s,
    paste0(where, ".storage"),
    c("type", "length", "precision", "scale")
  )
  # The drift check needs a type to compare: an order without one cannot be
  # held against the server's.
  check_string(s$type, paste0(where, ".storage.type"))
  check_count_or_null(s$precision, paste0(where, ".storage.precision"))
  check_count_or_null(s$scale, paste0(where, ".storage.scale"))
  # -1 is SQL Server's max (parse_json reads it as the integer -1L).
  if (!identical(s$length, -1L)) {
    check_count_or_null(s$length, paste0(where, ".storage.length"))
  }
  col
}

# A file stem the runner can write: slug spelling (no path separator, drive or
# parent reference), at most 128 UTF-16 units, and not the stem of a Windows
# device name, which would swallow the data, nor of the run's own logs, case
# ignored (safe_file_name in crates/reg-core/src/manifest.rs).
check_file_name <- function(x, where) {
  check_name(x, where)
  if (!grepl("^[A-Za-z0-9_][A-Za-z0-9_.,-]*$", x)) {
    refuse("manifest", where, " ", x, " is not slug spelling")
  }
  device <- c(
    "con",
    "prn",
    "aux",
    "nul",
    paste0(c("com", "lpt"), rep(1:9, each = 2))
  )
  stem <- tolower(sub("\\..*$", "", x))
  if (stem %in% c(device, "run_log", "error_log")) {
    refuse("manifest", where, " ", x, " is reserved")
  }
  x
}

check_file <- function(f, where, format) {
  check_object(
    f,
    where,
    c("name", "schema", "table", "delivery", "columns"),
    c("partition", "projection", "row_filter", "code_filter")
  )
  check_file_name(f$name, paste0(where, ".name"))
  check_name(f$schema, paste0(where, ".schema"))
  check_name(f$table, paste0(where, ".table"))
  for (k in c("partition", "projection")) {
    if (!is.null(f[[k]])) check_string(f[[k]], paste0(where, ".", k))
  }
  if (!is.null(f$partition) && !is.null(f$projection)) {
    refuse("manifest", where, " has both a partition and a projection")
  }
  if (!is.null(f$row_filter)) {
    check_filter(f$row_filter, paste0(where, ".row_filter"))
  }
  if (!is.null(f$code_filter)) {
    check_code_filter(f$code_filter, paste0(where, ".code_filter"))
  }
  if (!is_array(f$columns) || !length(f$columns)) {
    refuse("manifest", where, ".columns is not a non-empty array")
  }
  for (i in seq_along(f$columns)) {
    check_column(
      f$columns[[i]],
      sprintf("%s.columns[%d]", where, i - 1L),
      format
    )
  }
  columns <- vapply(f$columns, `[[`, "", "name")
  if (!is.null(f$code_filter) && !f$code_filter$column %in% columns) {
    refuse("manifest", where, ".code_filter.column is not a column of the file")
  }
  # A lopnummer is a key, not a code: the order refuses a filter on it
  # (filter_variable_not_coded), so a manifest that carries one is malformed.
  if (!is.null(f$code_filter) &&
    isTRUE(f$columns[[match(f$code_filter$column, columns)]]$lopnr)) {
    refuse("manifest", where, ".code_filter.column is a lopnummer (lopnr)")
  }
  if (!is.null(f$code_filter)) {
    # Every entry and period bound is one bound parameter, and a packed column's
    # separator one more.
    bounds <- vapply(
      f$row_filter$ranges,
      function(r) as.integer(!is.null(r$from)) + as.integer(!is.null(r$to)),
      0L
    )
    packed <- f$columns[[match(f$code_filter$column, columns)]]$packed
    n <- length(f$code_filter$codes) + length(f$code_filter$prefixes) + sum(bounds) +
      as.integer(!is.null(packed))
    if (n > PARAMS_MAX) {
      refuse("manifest", where, " binds ", n, " parameters; at most ", PARAMS_MAX)
    }
    # An entry holding the separator would match across two codes (filter_storage).
    entries <- unlist(c(f$code_filter$codes, f$code_filter$prefixes))
    if (!is.null(packed) && any(grepl(packed, entries, fixed = TRUE))) {
      refuse("manifest", where, ".code_filter has an entry holding the column's separator")
    }
  }
  twice <- unique(columns[duplicated(columns)])
  if (length(twice)) {
    refuse(
      "manifest",
      where,
      " lists column ",
      paste(twice, collapse = ", "),
      " twice"
    )
  }
  # Case-sensitive, as Stata's variable names are.
  written <- vapply(f$columns, written_name, "")
  clash <- unique(written[duplicated(written)])
  if (length(clash)) {
    refuse(
      "manifest",
      where,
      " would hold two columns named ",
      paste(clash, collapse = ", ")
    )
  }
  f
}

# The whole manifest, in the order of the stable exit codes: version, then mode
# and steward, then shape.
check_manifest <- function(doc) {
  if (!is_object(doc)) {
    refuse("manifest", "the order is not a JSON object")
  }
  v <- doc$version
  if (!(is.numeric(v) && length(v) == 1L && !is.na(v) && v == 9)) {
    refuse(
      "version",
      "manifest version ",
      format(v),
      " is not supported; this runner reads version 9"
    )
  }
  p <- doc$provenance
  if (!is_object(p) || !identical(p$mode, "steward_holdings")) {
    refuse(
      "mode",
      "provenance.mode is not steward_holdings: only an order from a steward's ",
      "holdings names physical tables"
    )
  }
  if (!identical(p$steward, config$steward)) {
    refuse(
      "mode",
      "provenance.steward is not ",
      config$steward,
      ": the order was made for another steward's holdings"
    )
  }
  check_object(
    doc,
    "the manifest",
    c("version", "extract_format", "provenance", "files", "clips", "findings")
  )
  format <- check_enum(doc$extract_format, "extract_format", FORMATS)
  check_object(
    p,
    "provenance",
    c("mode", "steward", "catalog", "holdings", "base_generation", "project")
  )
  if (!is_array(doc$files) || !length(doc$files)) {
    refuse("manifest", "files is not a non-empty array")
  }
  for (i in seq_along(doc$files)) {
    check_file(doc$files[[i]], sprintf("files[%d]", i - 1L), format)
  }
  doc
}

# ---- Output files -----------------------------------------------------------------

# The name a column is written under: its .dta alias, else its own.
written_name <- function(col) {
  if (is.null(col$stata_name)) col$name else col$stata_name
}

# The file's code filter with its column's packed separator (`packed`, NULL when
# the column is not packed).
packed_codes <- function(f) {
  codes <- f$code_filter
  if (!is.null(codes)) {
    names <- vapply(f$columns, `[[`, "", "name")
    codes$packed <- f$columns[[match(codes$column, names)]]$packed
  }
  codes
}

# One output file per manifest file, named by its stem and the format's extension
# (crates/DESIGN.md, "MONA order file"), its columns in manifest order, each
# written under its .dta alias or its own name.
plan_files <- function(manifest_files, format) {
  files <- lapply(manifest_files, function(f) {
    list(
      name = paste0(f$name, ".", format),
      schema = f$schema,
      table = f$table,
      columns = vapply(f$columns, `[[`, "", "name"),
      names = vapply(f$columns, written_name, ""),
      storage = lapply(f$columns, `[[`, "storage"),
      lopnr = vapply(f$columns, function(c) isTRUE(c$lopnr), NA),
      filter = f$row_filter,
      codes = packed_codes(f)
    )
  })
  # Case-insensitive: MONA's Windows file system would let one file overwrite
  # another that differs only in case.
  file_names <- tolower(vapply(files, `[[`, "", "name"))
  clash <- unique(file_names[duplicated(file_names)])
  if (length(clash)) {
    refuse(
      "manifest",
      "two output files share the name ",
      paste(clash, collapse = ", ")
    )
  }
  files
}

# The file's filters for run_log.csv: the period ranges, then the code filter's
# size (its entries are in the order file): `AR (year): 2019..2020; ATC: 1 code, 2
# prefixes`.
describe_filter <- function(f, codes = NULL) {
  parts <- character()
  if (!is.null(f)) {
    parts <- describe_ranges(f)
  }
  if (!is.null(codes)) {
    count <- function(n, unit) paste0(n, " ", unit, if (n == 1L) "" else if (unit == "prefix") "es" else "s")
    parts <- c(
      parts,
      paste0(
        codes$column,
        ": ",
        count(length(codes$codes), "code"),
        ", ",
        count(length(codes$prefixes), "prefix")
      )
    )
  }
  paste(parts, collapse = "; ")
}

describe_ranges <- function(f) {
  ranges <- vapply(
    f$ranges,
    function(r) {
      paste0(
        if (is.null(r$from)) "" else r$from,
        "..",
        if (is.null(r$to)) "" else r$to
      )
    },
    ""
  )
  column <- if (is.null(f$end_column)) f$column else paste0(f$column, "-", f$end_column)
  kept <- c(ranges, if (isTRUE(f$keep_undated)) "no period")
  paste0(column, " (", f$encoding, "): ", paste(kept, collapse = " OR "))
}

# ---- SQL --------------------------------------------------------------------------

# Run a query. A driver error names its SQLSTATE in the headline; the driver's
# full message, which can quote a row value (a conversion error names the value
# it failed on), is the refusal's detail.
query <- function(con, sql, what, params = list()) {
  tryCatch(
    if (length(params)) {
      DBI::dbGetQuery(con, sql, params = params)
    } else {
      DBI::dbGetQuery(con, sql)
    },
    error = function(e) driver_refusal(e, "extract", what, " failed")
  )
}

driver_refusal <- function(e, code, ...) {
  refuse(code, ..., sqlstate(e), detail = conditionMessage(e))
}

# The order's table in its named schema: exactly one, both names matched
# byte-exact. TRUE when it is a view.
resolve_table <- function(con, schema, table) {
  hits <- query(
    con,
    paste0(
      "SELECT TABLE_TYPE AS table_type FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ",
      sql_text(schema),
      " COLLATE Latin1_General_BIN2 AND TABLE_NAME = ",
      sql_text(table),
      " COLLATE Latin1_General_BIN2"
    ),
    paste0("looking up table ", schema, ".", table)
  )
  if (nrow(hits) != 1L) {
    refuse("resolve", "table ", schema, ".", table, " does not exist")
  }
  hits$table_type == "VIEW"
}

# Each of `columns` on the resolved table: its DATA_TYPE,
# CHARACTER_MAXIMUM_LENGTH (-1 for max), NUMERIC_PRECISION, NUMERIC_SCALE and
# ORDINAL_POSITION. A missing column is refused.
resolve_columns <- function(con, schema, table, columns) {
  values <- paste0(
    "(",
    seq_along(columns),
    ", ",
    vapply(columns, sql_text, ""),
    ")",
    collapse = ", "
  )
  found <- query(
    con,
    paste0(
      "SELECT v.i AS i, c.DATA_TYPE AS data_type, ",
      "CAST(c.CHARACTER_MAXIMUM_LENGTH AS int) AS max_length, ",
      "CAST(c.NUMERIC_PRECISION AS int) AS precision, ",
      "CAST(c.NUMERIC_SCALE AS int) AS scale, ",
      "CAST(c.ORDINAL_POSITION AS int) AS ordinal FROM (VALUES ",
      values,
      ") AS v(i, n) LEFT JOIN INFORMATION_SCHEMA.COLUMNS AS c ON c.TABLE_SCHEMA = ",
      sql_text(schema),
      " COLLATE Latin1_General_BIN2 AND c.TABLE_NAME = ",
      sql_text(table),
      " COLLATE Latin1_General_BIN2 AND c.COLUMN_NAME = v.n COLLATE Latin1_General_BIN2 ",
      "ORDER BY v.i"
    ),
    paste0("looking up the columns of ", table)
  )
  found <- found[order(found$i), ]
  missing <- columns[is.na(found$data_type)]
  if (length(missing)) {
    refuse(
      "resolve",
      "table ",
      schema,
      ".",
      table,
      " has no column ",
      paste(missing, collapse = ", ")
    )
  }
  list(
    type = tolower(found$data_type),
    max_length = found$max_length,
    precision = found$precision,
    scale = found$scale,
    ordinal = found$ordinal
  )
}

# Refuse, before any row is read, a column whose storage on the server differs
# from the storage the order expects: type, length, precision and scale exactly,
# a JSON null being SQL NULL and -1 max. A drifted column is not coerced: the
# order was made against other holdings. The refusal names metadata, never a
# value. The row-filter column has no expected storage; period_key checks it.
check_storage <- function(file, types) {
  spell <- function(type, length, precision, scale) {
    shown <- function(x) if (is.null(x) || is.na(x)) "null" else format(x)
    paste0(
      type,
      " (length ",
      shown(length),
      ", precision ",
      shown(precision),
      ", scale ",
      shown(scale),
      ")"
    )
  }
  same <- function(want, got) {
    if (is.null(want)) is.na(got) else !is.na(got) && want == got
  }
  for (j in seq_along(file$columns)) {
    s <- file$storage[[j]]
    ok <- identical(s$type, types$type[j]) &&
      same(s$length, types$max_length[j]) &&
      same(s$precision, types$precision[j]) &&
      same(s$scale, types$scale[j])
    if (!ok) {
      refuse(
        "resolve",
        file$name,
        ": column ",
        file$columns[j],
        " of ",
        file$schema,
        ".",
        file$table,
        " is stored as ",
        spell(
          types$type[j],
          types$max_length[j],
          types$precision[j],
          types$scale[j]
        ),
        " but the order expects ",
        spell(s$type, s$length, s$precision, s$scale)
      )
    }
  }
}

# Refuse, before any row is read, a view that no longer returns what it declares
# (shared.R, view_columns_sql). The order was made from the declared types, so
# check_storage passes it, and select_expr would cast what comes back to them,
# cutting text that has grown and rounding numbers that now have decimals. A
# column count that differs refuses, as does a difference in an ordered or filter
# column (`types` holds those, in that order); one in another column reaches no
# file.
check_view <- function(con, file, types) {
  what <- paste0(file$schema, ".", file$table)
  d <- query(
    con,
    view_columns_sql(paste0(
      "OBJECT_ID(", sql_quoted(file$schema), " + N'.' + ", sql_quoted(file$table), ")"
    )),
    paste0("describing view ", what)
  )
  if (!nrow(d) || any(!is.na(d$error))) {
    refuse(
      "resolve",
      file$name, ": view ", what, " cannot be described",
      detail = d$error[!is.na(d$error)]
    )
  }
  stale <- function(...) {
    refuse(
      "resolve",
      file$name, ": view metadata stale: ", what, " ", ...,
      "; the holder runs sp_refreshview, then the storage export is pinned again",
      " and the order is made anew"
    )
  }
  if (nrow(d) != d$declared_columns[1]) {
    stale("declares ", d$declared_columns[1], " columns and returns ", nrow(d))
  }
  drift <- which(types$ordinal %in% d$ordinal[d$drift == 1L])
  if (length(drift)) {
    j <- drift[1]
    now <- d[d$ordinal == types$ordinal[j], ]
    stale(
      "declares column ",
      c(file$columns, file$filter$column, file$filter$end_column)[j],
      " as ",
      declared_type(list(
        data_type = types$type[j],
        character_maximum_length = types$max_length[j],
        numeric_precision = types$precision[j],
        numeric_scale = types$scale[j]
      )),
      " and returns ", now$name, " ", now$runtime, " there"
    )
  }
}

# Refuse, before any row is read, an SCB lopnummer column stored otherwise than
# LOPNR_TYPES admits (a date, a real, money): it is no key read exactly.
check_lopnr <- function(file, types) {
  for (j in which(file$lopnr)) {
    if (!lopnr_storage_ok(types$type[j], types$precision[j])) {
      refuse(
        "resolve",
        file$name,
        ": column ",
        file$columns[j],
        " is an SCB lopnummer, written as int64, but is stored as ",
        types$type[j]
      )
    }
  }
}

# The types the file's columns are written in: the SQL types, an SCB lopnummer
# column's as bigint, whatever its storage ("Types per format").
written_types <- function(file, types) {
  n <- length(file$columns)
  written <- lapply(types, `[`, seq_len(n))
  lopnr <- which(file$lopnr)
  written$type[lopnr] <- "bigint"
  written$max_length[lopnr] <- NA
  written$precision[lopnr] <- 19L
  written$scale[lopnr] <- 0L
  written
}

INT64_MAX <- "9223372036854775807"

# An SCB lopnummer column's values as int64 digits, which every writer takes as
# a bigint's: an integer as it is, a decimal or a double only when whole, text
# only when digits (an optional minus), leading zeros dropped. Any other value,
# or one beyond int64, refuses the file with its count, never the value. `rows`
# is how many rows the file wrote before this chunk.
lopnr_digits <- function(x, type, column, what, rows) {
  if (!length(x)) {
    return(character())
  }
  if (is.double(x)) {
    # A double at or above 2^53 may already have rounded in storage.
    whole <- is.finite(x) & x == trunc(x) & abs(x) < DOUBLE_EXACT
    text <- rep(NA_character_, length(x))
    text[whole] <- sprintf("%.0f", x[whole])
  } else {
    text <- as.character(x)
    if (type %in% c("decimal", "numeric")) {
      text <- sub("\\.0*$", "", text)
    }
    whole <- grepl("^-?[0-9]+$", text)
    text[!whole] <- NA_character_
  }
  negative <- startsWith(text, "-")
  digits <- sub("^-?0*", "", text)
  digits[!is.na(digits) & !nzchar(digits)] <- "0"
  # Equal-length digit strings compare as numbers, in two exact halves.
  above <- function(d, limit) {
    high <- as.numeric(substr(d, 1L, 10L))
    low <- as.numeric(substr(d, 11L, 19L))
    high > as.numeric(substr(limit, 1L, 10L)) |
      (high == as.numeric(substr(limit, 1L, 10L)) & low > as.numeric(substr(limit, 11L, 19L)))
  }
  wide <- !is.na(digits) & nchar(digits) >= 19L
  beyond <- wide
  beyond[wide] <- nchar(digits[wide]) > 19L |
    above(digits[wide], ifelse(negative[wide], "9223372036854775808", INT64_MAX))
  bad <- (!is.na(x) & !whole) | beyond
  if (any(bad)) {
    refuse(
      "extract",
      what,
      ": column ",
      column,
      " is an SCB lopnummer, written as int64, but ",
      sum(bad),
      " of its values in rows ",
      format(rows + 1, scientific = FALSE),
      " to ",
      format(rows + length(x), scientific = FALSE),
      " are not whole numbers within int64"
    )
  }
  ifelse(is.na(digits), NA_character_, paste0(ifelse(negative & digits != "0", "-", ""), digits))
}

# Whether `name` is a variable name a .dta file (format 118) can hold: Stata's
# rule (stricter than ReadStat, which writes any non-ASCII name), which
# is_stata_name in crates/reg-core/src/manifest.rs repeats, so every name a
# dta order writes (a column's own, or its stata_name) passes this backstop. 1
# to 32 characters; a letter (\p{L}) or _ first, then letters, ASCII digits and
# _; not a reserved word, nor str and a digit.
stata_name_ok <- function(name) {
  reserved <- c(
    "_all",
    "_b",
    "byte",
    "_coef",
    "_cons",
    "double",
    "float",
    "if",
    "in",
    "int",
    "long",
    "_n",
    "_N",
    "_pi",
    "_pred",
    "_rc",
    "_skip",
    "strL",
    "using",
    "with"
  )
  grepl("^[\\p{L}_][\\p{L}0-9_]{0,31}$", name, perl = TRUE) &&
    !(name %in% reserved) &&
    !grepl("^str[0-9]", name)
}

# Refuse, before any row is read, a column of `file` the order's format cannot
# hold: a SQL type outside MAPPED_TYPES (.dta and .parquet), or a name it is
# written under (its stata_name, else its own) that is not a Stata variable name
# and a label too long for its full name (.dta). A CSV holds anything as text,
# except a time of day or a date-time with an offset: those are refused in every
# format, since the driver returns them in forms the runner does not read.
check_format <- function(file, types, format) {
  odd <- which(types$type[seq_along(file$columns)] %in% c("time", "datetimeoffset"))
  if (length(odd)) {
    j <- odd[1]
    refuse(
      "resolve",
      "column ",
      file$columns[j],
      " of ",
      file$table,
      " is SQL type ",
      types$type[j],
      ", which this runner does not map to any format"
    )
  }
  if (format == "csv") {
    return(invisible())
  }
  for (j in seq_along(file$columns)) {
    column <- file$columns[j]
    if (!(types$type[j] %in% MAPPED_TYPES)) {
      refuse(
        "resolve",
        "column ",
        column,
        " of ",
        file$table,
        " is SQL type ",
        types$type[j],
        ", which this runner does not map to .",
        format
      )
    }
    if (format == "dta" && !stata_name_ok(file$names[j])) {
      refuse(
        "resolve",
        "column ",
        column,
        " of ",
        file$table,
        " would be written as ",
        file$names[j],
        ", which is not a Stata variable name (1 to 32 letters, digits or _, ",
        "not starting with a digit, not a reserved word)"
      )
    }
    # A renamed column's label is its full name, and Stata shows at most 80
    # characters of a label (haven cuts one past 320 UTF-8 bytes without a word).
    if (
      format == "dta" &&
        file$names[j] != column &&
        nchar(column) > 80L
    ) {
      refuse(
        "resolve",
        "column ",
        column,
        " of ",
        file$table,
        " is longer than a Stata variable label holds (80 characters)"
      )
    }
  }
}

# A selected column as T-SQL text around `@col`. Each form is needed under ODBC
# Driver 18 too (probed on MONA, 2026-12-07). Text the client would fetch in its
# code page (char, varchar, text) is fetched as nvarchar, so it arrives as UTF-8
# whatever MONA's code page: read raw, a Latin-1 "A-ring" arrives as an invalid
# string. decimal and numeric are fetched as text: read raw, a decimal(18,0) is a
# double and an 18-digit id loses digits. Dates and date-times are fetched as ISO
# text in an explicit style (23: YYYY-MM-DD; 121: YYYY-MM-DD HH:MM:SS and the
# type's fractional digits, none for datetime2(0)): read raw, a datetime is a
# POSIXct whose fraction carries float error (.787 as .786999), and a plain CAST
# of datetime gives "Jan  1 2026  4:33PM". char and nchar lose the blanks SQL
# Server pads them to their declared length with: the researcher's code compares
# and merges "0180", not "0180 ". Two values of one column never differ only in
# that padding, so RTRIM merges none.
select_expr <- function(type, max_length) {
  if (type == "date") {
    return("CONVERT(nvarchar(10), @col, 23) AS @col")
  }
  if (type %in% TIME_TYPES) {
    return("CONVERT(nvarchar(27), @col, 121) AS @col")
  }
  if (type == "nchar") {
    return("RTRIM(@col) AS @col")
  }
  if (type %in% c("char", "varchar", "text")) {
    value <- if (type == "char") "RTRIM(@col)" else "@col"
    size <- if (is.na(max_length) || max_length < 0L || max_length > 4000L) {
      "max"
    } else {
      max(max_length, 1L)
    }
    return(paste0("CAST(", value, " AS nvarchar(", size, ")) AS @col"))
  }
  if (type %in% c("decimal", "numeric")) {
    return("CAST(@col AS nvarchar(64)) AS @col")
  }
  "@col"
}
# An ISO day as the bound of `encoding`: the day for date, else the integer the
# encoding spells (2019, 201903, 20190315). Truncating to the encoding widens a
# finer bound to its whole year or month.
bound <- function(day, encoding) {
  if (encoding == "date") {
    return(day)
  }
  digits <- gsub("-", "", day, fixed = TRUE)
  width <- c(year = 4L, yyyymm = 6L, yyyymmdd = 8L)[[encoding]]
  as.integer(substr(digits, 1L, width))
}

# The filter's period value (or, with `end`, a spell's end) as T-SQL text and the
# type its bounds take. The filter columns follow the file's columns in `types`,
# the start then the end (extract_order resolves them there).
filter_key <- function(file, types, end = FALSE) {
  f <- file$filter
  column <- if (end) f$end_column else f$column
  data_type <- types$type[length(file$columns) + 1L + end]
  key <- period_key(f$encoding, data_type)
  if (is.null(key)) {
    refuse(
      "resolve",
      "period column ",
      column,
      " of ",
      file$table,
      " is ",
      data_type,
      ", which encoding ",
      f$encoding,
      " cannot read"
    )
  }
  # facts.R emits plain SQL; sql_splice expects quotes doubled for N'...' literals.
  list(
    sql = sql_splice(gsub("'", "''", key$expr, fixed = TRUE), sql_quoted(column)),
    type = key$type
  )
}

sql_from <- function(file) {
  c("N' FROM '", sql_quoted(file$schema), "N'.'", sql_quoted(file$table))
}

# The file's row filter as T-SQL text to append to a SELECT (empty for an
# unfiltered file), with the declared parameters and the bounds bound from R. The
# extract and its pre-count share it, so both select the same rows.
filter_where <- function(file, types) {
  declared <- character()
  params <- list()
  # Binds `value` as the next parameter of SQL type `type`; its name.
  bind <- function(value, type) {
    name <- sprintf("@p%d", length(params) + 1L)
    params[[length(params) + 1L]] <<- value
    declared <<- c(declared, paste(name, type))
    name
  }
  # `items` (term vectors) joined by the operator `op`, in parentheses.
  joined <- function(items, op) c("N'('", sql_join(items, paste0("N' ", op, " '")), "N')'")
  clauses <- list()
  f <- file$filter
  if (!is.null(f)) {
    key <- filter_key(file, types)
    # A spell table (crates/DESIGN.md, "Spell overlap"): a range keeps a spell that
    # starts on or before its `to` and ends on or after its `from`. A NULL or
    # unreadable end reads as NULL, an open spell, and is kept; a NULL start is
    # dropped as for any filtered file without keep_undated. Each bound is still
    # bound once.
    end <- if (!is.null(f$end_column)) filter_key(file, types, end = TRUE)
    ranges <- list()
    for (r in f$ranges) {
      parts <- list()
      for (side in c("from", "to")) {
        if (is.null(r[[side]])) {
          next
        }
        name <- bind(bound(r[[side]], f$encoding), key$type)
        parts[[length(parts) + 1L]] <- if (side == "from" && !is.null(end)) {
          c("N'('", end$sql, "N' IS NULL OR '", end$sql, paste0("N' >= ", name, ")'"))
        } else {
          c(key$sql, paste0("N' ", if (side == "from") ">=" else "<=", " ", name, "'"))
        }
      }
      if (!length(parts) || (!is.null(end) && is.null(r$to))) {
        parts <- c(list(c(key$sql, "N' IS NOT NULL'")), parts)
      }
      ranges[[length(ranges) + 1L]] <- joined(parts, "AND")
    }
    # A request for the whole delivery keeps the rows with no readable period too.
    if (isTRUE(f$keep_undated)) {
      ranges[[length(ranges) + 1L]] <- c(key$sql, "N' IS NULL'")
    }
    clauses[[length(clauses) + 1L]] <- joined(ranges, "OR")
  }
  codes <- file$codes
  if (!is.null(codes)) {
    col <- sql_quoted(codes$column)
    stored <- types$type[match(codes$column, file$columns)]
    type <- code_param_type(stored)
    terms <- if (is.null(codes$packed)) {
      code_terms(codes, col, type, bind)
    } else {
      packed_terms(codes, col, stored, type, bind)
    }
    clauses[[length(clauses) + 1L]] <- joined(terms, "OR")
  }
  where <- if (length(clauses)) c("N' WHERE '", sql_join(clauses, "N' AND '"))
  list(sql = where, declared = declared, params = params)
}

# A LIKE pattern's text with its own wildcards escaped.
like_escaped <- function(x) gsub("([\\[%_])", "[\\1]", x, perl = TRUE)

# The terms of a code filter on an ordinary column, each a term vector: each code
# compared exactly, in a parameter of the column's own kind so an index on the
# column serves it (bound as text, which SQL Server converts exactly to bigint for
# an integer column), each prefix as a LIKE pattern.
code_terms <- function(codes, col, type, bind) {
  terms <- list()
  for (code in codes$codes) {
    terms[[length(terms) + 1L]] <- c(col, paste0("N' = ", bind(code, type), "'"))
  }
  for (prefix in codes$prefixes) {
    pattern <- paste0(like_escaped(prefix), "%")
    terms[[length(terms) + 1L]] <- c(col, paste0("N' LIKE ", bind(pattern, type), "'"))
  }
  terms
}

# The terms of a code filter on a packed column (crates/DESIGN.md, "Row filters by
# code", "Packed columns"), each a term vector: each entry matches any code of the
# value. With the separator s bound once, a code c is `CAST(@s AS max) + v + @s +
# N'.' LIKE '%' s c s '%'` and a prefix p `CAST(@s AS max) + v LIKE '%' s p '%'`,
# where v is the column, RTRIM()ed when it is char or nchar: their padding would
# otherwise end the last code with blanks, while a varchar value keeps its own
# trailing blank. The CAST to a max type keeps a full-width value whole:
# concatenating short strings truncates the result at 8,000 bytes. The N'.' keeps
# the separator after the last code, since LIKE ignores the trailing blanks of the
# expression it matches. No index serves a pattern that starts with %.
packed_terms <- function(codes, col, stored, type, bind) {
  sep <- codes$packed
  s <- bind(sep, type)
  long <- if (type == "varchar(8000)") "varchar(max)" else "nvarchar(max)"
  around <- if (stored %in% c("char", "nchar")) {
    c(paste0("N'CAST(", s, " AS ", long, ") + RTRIM('"), col, "N')'")
  } else {
    c(paste0("N'CAST(", s, " AS ", long, ") + '"), col)
  }
  terms <- list()
  for (code in codes$codes) {
    pattern <- paste0("%", like_escaped(sep), like_escaped(code), like_escaped(sep), "%")
    terms[[length(terms) + 1L]] <- c(
      around,
      paste0("N' + ", s, " + N''.'' LIKE ", bind(pattern, type), "'")
    )
  }
  for (prefix in codes$prefixes) {
    pattern <- paste0("%", like_escaped(sep), like_escaped(prefix), "%")
    terms[[length(terms) + 1L]] <- c(around, paste0("N' LIKE ", bind(pattern, type), "'"))
  }
  terms
}


# The parameter type a code filter binds its entries in, for the column's SQL
# type: varchar or nvarchar like the column (the entries are ASCII), or bigint for
# a numeric column, which takes exact codes only (check_codes).
code_param_type <- function(type) {
  if (type %in% c("char", "varchar")) {
    return("varchar(8000)")
  }
  if (type %in% c("nchar", "nvarchar")) {
    return("nvarchar(4000)")
  }
  "bigint"
}

# Refuse, before any row is read, a code filter its column's storage cannot
# serve: text takes codes and prefixes; an integer, or a float column of whole
# numbers, exact whole-number codes only, and a float only those below 2^53 in
# magnitude, above which the comparison rounds.
# Twin: CodeFilter::selects in crates/reg-core/src/manifest.rs.
check_codes <- function(file, types) {
  codes <- file$codes
  if (is.null(codes)) {
    return(invisible())
  }
  type <- types$type[match(codes$column, file$columns)]
  integer <- type %in% c(INT_TYPES, "bigint", "float") && is.null(codes$packed)
  # A packed column is matched by concatenation and LIKE, which text and ntext
  # do not take (holdings_packed_storage at the build).
  ok <- if (!is.null(codes$packed)) {
    type %in% c("char", "varchar", "nchar", "nvarchar")
  } else {
    type %in% TEXT_TYPES ||
      (integer && !length(codes$prefixes) &&
        all(grepl("^-?[0-9]{1,18}$", unlist(codes$codes))) &&
        (type != "float" || all(abs(as.numeric(unlist(codes$codes))) < 2^53)))
  }
  if (!ok) {
    refuse(
      "resolve",
      file$name,
      ": code filter column ",
      codes$column,
      " is stored as ",
      type,
      ", which ",
      if (!integer) {
        "a code filter cannot read"
      } else if (type == "float") {
        "takes exact whole-number codes below 2^53 only"
      } else {
        "takes exact whole-number codes only"
      }
    )
  }
}

# One batch per file: the SELECT is assembled server-side from QUOTENAME()d
# identifiers and run by sp_executesql with the filter bounds as parameters,
# bound from R. Columns come in the order's order.
select_batch <- function(file, types) {
  selected <- lapply(
    seq_along(file$columns),
    function(j) {
      # A marked int is fetched as a bigint, as text: R's integer reads
      # -2147483648 as NA, which would lose that key.
      expr <- if (file$lopnr[j] && types$type[j] %in% INT_TYPES) {
        "CAST(@col AS bigint) AS @col"
      } else {
        select_expr(types$type[j], types$max_length[j])
      }
      sql_splice(expr, sql_quoted(file$columns[j]))
    }
  )
  where <- filter_where(file, types)
  sql_batch(
    c("N'SELECT '", sql_join(selected, "N', '"), sql_from(file), where$sql),
    where$declared,
    where$params
  )
}

# The count of the rows the extract of `file` will write: its own filter, one
# COUNT_BIG, so one scan of the table (or the view's query).
count_batch <- function(file, types) {
  where <- filter_where(file, types)
  sql_batch(
    c("N'SELECT CAST(COUNT_BIG(*) AS float) AS n'", sql_from(file), where$sql),
    where$declared,
    where$params
  )
}

# The count of a filtered file's rows whose period value is NULL or unreadable,
# which its ranges leave out unless the filter keeps them (keep_undated): an
# aggregate the run log reports.
null_period_batch <- function(file, types) {
  # Rows the code filter drops are gone whatever their period, so only rows it
  # keeps are counted.
  codes <- filter_where(modifyList(file, list(filter = NULL)), types)
  missing <- c(filter_key(file, types)$sql, "N' IS NULL'")
  sql_batch(
    c(
      "N'SELECT CAST(COUNT_BIG(*) AS float) AS n'",
      sql_from(file),
      if (length(codes$sql)) c(codes$sql, "N' AND '", missing) else c("N' WHERE '", missing)
    ),
    codes$declared,
    codes$params
  )
}

# ---- CSV --------------------------------------------------------------------------

# A text field, quoted only when it must be: an empty string (so it differs
# from NULL, which is an empty field), a quote, comma or line break, or edge
# whitespace.
csv_text <- function(x) {
  x <- enc2utf8(as.character(x))
  quote <- !is.na(x) & (!nzchar(x) | grepl("[\",\r\n]|^\\s|\\s$", x))
  x[quote] <- paste0("\"", gsub("\"", "\"\"", x[quote], fixed = TRUE), "\"")
  x
}

# ---- Dates and times ------------------------------------------------------------

# A date-time as select_expr fetches it: whole seconds, then 0 to 7 fractional
# digits.
TIME_TEXT <- "^([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})(\\.([0-9]{1,7}))?$"

# Counts, per column, the values whose fraction a format cut: add(column, n)
# while writing, counts() for the file's console lines.
cut_counter <- function() {
  state <- new.env()
  state$n <- numeric()
  list(
    add = function(column, n) {
      if (n > 0) {
        state$n[column] <- n + if (is.na(state$n[column])) 0 else state$n[column]
      }
    },
    counts = function() state$n
  )
}

# A fetched date-time column as its whole seconds and its fraction cut to
# `digits` places (NULL stays NA). The fraction is truncated, never rounded, so
# a time never moves into the next second or day; `cut(column, n)` is told how
# many values lost a non-zero digit. That limit is the format's: datetime2 holds
# 100 ns, Parquet's timestamp a microsecond, Stata's %tc a millisecond.
time_parts <- function(x, digits, column, what, cut = function(column, n) NULL) {
  bad <- !is.na(x) & !grepl(TIME_TEXT, x)
  if (any(bad)) {
    refuse("extract", what, ": column ", column, " returned a date-time in an unexpected form")
  }
  fraction <- substr(paste0(sub(TIME_TEXT, "\\3", x), "0000000"), 1L, 7L)
  cut(column, sum(!is.na(x) & substr(fraction, digits + 1L, 7L) != strrep("0", 7L - digits)))
  fraction <- substr(fraction, 1L, digits)
  fraction[is.na(x)] <- NA_character_
  list(seconds = sub(TIME_TEXT, "\\1", x), fraction = fraction)
}

# A fetched date column as Date, or a refusal if a value does not read as one.
parse_date <- function(x, column, what) {
  day <- as.Date(x, format = "%Y-%m-%d", optional = TRUE)
  if (any(is.na(day) & !is.na(x))) {
    refuse("extract", what, ": column ", column, " returned a date in an unexpected form")
  }
  day
}

# Seconds from Stata's epoch (1960-01-01) to R's (1970-01-01).
STATA_EPOCH_SECONDS <- 315619200

# A fetched date-time column as Stata %tc: milliseconds since 1960-01-01 UTC,
# computed in whole numbers so every value is exact (a POSIXct's fractional
# seconds would not be).
parse_time_ms <- function(x, column, what, cut) {
  parts <- time_parts(x, 3L, column, what, cut)
  at <- as.POSIXct(parts$seconds, tz = "UTC", format = "%Y-%m-%d %H:%M:%S")
  if (any(is.na(at) & !is.na(x))) {
    refuse("extract", what, ": column ", column, " returned a date-time in an unexpected form")
  }
  ms <- (as.numeric(at) + STATA_EPOCH_SECONDS) * 1000 + as.numeric(parts$fraction)
  attr(ms, "format.stata") <- "%tc"
  ms
}

# A fetched date-time column as CSV text: whole seconds, then the fraction
# without trailing zeros, if any is left.
csv_time <- function(x, column, what) {
  parts <- time_parts(x, 7L, column, what)
  fraction <- sub("0+$", "", parts$fraction)
  ifelse(nzchar(fraction) & !is.na(x), paste0(parts$seconds, ".", fraction), parts$seconds)
}

# One CSV field per value: numbers in fixed notation to 15 significant digits
# (no 1e+15 for a numeric id) with a "." decimal mark (formatC otherwise takes
# OutDec, and a Swedish setup's "," would split the field), text (dates and
# times as fetched, csv_time) as UTF-8, NULL as an empty field.
csv_field <- function(x) {
  out <- if (is.double(x)) {
    formatC(x, digits = 15L, format = "fg", width = 1L, decimal.mark = ".")
  } else if (is.character(x) || is.factor(x)) {
    csv_text(x)
  } else if (is.logical(x)) {
    # bit, as the 0/1 the catalog's value codes use
    as.character(as.integer(x))
  } else {
    as.character(x)
  }
  out[is.na(x)] <- ""
  out
}

# Rows of a data frame as CSV lines, LF-terminated, as UTF-8 bytes.
csv_bytes <- function(df) {
  fields <- lapply(df, csv_field)
  charToRaw(enc2utf8(paste0(
    do.call(paste, c(unname(fields), sep = ",")),
    "\n",
    collapse = ""
  )))
}

csv_header <- function(names) {
  charToRaw(enc2utf8(paste0(paste(csv_text(names), collapse = ","), "\n")))
}

write_csv <- function(df, path) {
  sink <- file(path, open = "wb")
  on.exit(close(sink))
  writeBin(csv_header(names(df)), sink)
  if (nrow(df)) writeBin(csv_bytes(df), sink)
}

# ---- Writers --------------------------------------------------------------------

# A text vector's bytes per value, a missing value as 0.
text_bytes <- function(x) {
  b <- as.numeric(nchar(x, type = "bytes"))
  b[is.na(b)] <- 0
  b
}

# The row ranges of an n-row chunk to write one at a time: each as long as it can
# be while every vector in `bytes` (bytes per row) sums to at most SLICE_BYTES
# within it. One range when the chunk is small enough, as it always is at the
# default fetch size. A single row over the limit is refused.
row_slices <- function(bytes, n, what) {
  if (!n) {
    return(list())
  }
  if (all(vapply(bytes, sum, 0) <= SLICE_BYTES)) {
    return(list(seq_len(n)))
  }
  totals <- lapply(bytes, cumsum)
  slices <- list()
  start <- 1L
  while (start <= n) {
    end <- min(vapply(totals, function(t) {
      before <- if (start > 1L) t[start - 1L] else 0
      findInterval(before + SLICE_BYTES, t)
    }, 0))
    if (end < start) {
      refuse("extract", what, ": one row holds more than 1 GB of text")
    }
    end <- min(end, n)
    slices[[length(slices) + 1L]] <- start:end
    start <- end + 1L
  }
  slices
}

# A writer for one output file: write(chunk) takes each fetched chunk (the first
# may have no rows), finish() completes the file, release() frees what an
# unfinished file holds (its .partial file is then removed). `types` are
# the file's columns' resolve_columns() facts, in column order; `names` are the
# names they are written under, which only a .dta order renames (plan_files).
csv_writer <- function(path, columns, types, names) {
  what <- paste0("writing ", sub("\\.partial$", "", basename(path)))
  times <- which(types$type %in% TIME_TYPES)
  sink <- file(path, open = "wb")
  writeBin(csv_header(columns), sink)
  state <- new.env()
  state$open <- TRUE
  list(
    write = function(chunk) {
      if (!nrow(chunk)) {
        return(invisible())
      }
      for (j in times) {
        chunk[[j]] <- csv_time(chunk[[j]], columns[j], what)
      }
      # One R string holds under 2 GB: the chunk is written in row slices. A
      # number's field is counted as 32 bytes, more than it takes.
      row <- Reduce(`+`, lapply(chunk, function(x) {
        if (is.character(x)) text_bytes(x) + 3 else rep(32, length(x))
      }))
      slices <- row_slices(list(row), nrow(chunk), what)
      for (rows in slices) {
        part <- if (length(slices) == 1L) chunk else chunk[rows, , drop = FALSE]
        writeBin(csv_bytes(part), sink)
      }
    },
    finish = function() {
      close(sink)
      state$open <- FALSE
    },
    release = function() if (state$open) close(sink),
    cut = function() numeric()
  )
}

# The arrow type each SQL type is written as: the SQL type kept (int64 ids,
# decimal128 at the column's own precision and scale, days and UTC instants).
arrow_type <- function(type, precision, scale) {
  switch(
    type,
    tinyint = ,
    smallint = ,
    int = arrow::int32(),
    bigint = arrow::int64(),
    decimal = ,
    numeric = arrow::decimal128(precision, scale),
    float = arrow::float64(),
    real = arrow::float32(),
    bit = arrow::boolean(),
    date = arrow::date32(),
    datetime = ,
    datetime2 = ,
    smalldatetime = arrow::timestamp("us", "UTC"),
    arrow::utf8()
  )
}

# Streams one row group per chunk, so a file is never held whole in memory.
parquet_writer <- function(path, columns, types, names) {
  what <- paste0("writing ", sub("\\.partial$", "", basename(path)))
  cuts <- cut_counter()
  schema <- arrow::schema(stats::setNames(
    lapply(seq_along(columns), function(j) {
      arrow_type(types$type[j], types$precision[j], types$scale[j])
    }),
    columns
  ))
  sink <- arrow::FileOutputStream$create(path)
  writer <- tryCatch(
    arrow::ParquetFileWriter$create(
      schema,
      sink,
      properties = arrow::ParquetWriterProperties$create(columns)
    ),
    error = function(e) {
      # The constructor's error is the one reported, whatever the close does.
      report(sink$close())
      stop(e)
    }
  )
  state <- new.env()
  state$open <- TRUE
  # The sink closes even when the writer's close fails, so the failure path can
  # remove a partial file (an open handle blocks that on Windows).
  close_all <- function() {
    if (state$open) {
      state$open <- FALSE
      tryCatch(writer$Close(), finally = sink$close())
    }
  }
  write_rows <- function(chunk) {
    arrays <- lapply(seq_along(chunk), function(j) {
      x <- chunk[[j]]
      if (types$type[j] %in% TIME_TYPES) {
        # Read as a time of no zone, then marked UTC: arrow refuses to read
        # text without an offset straight into a UTC timestamp.
        parts <- time_parts(x, 6L, columns[j], what, cuts$add)
        text <- ifelse(is.na(x), NA_character_, paste0(parts$seconds, ".", parts$fraction))
        return(arrow::Array$create(text)$cast(arrow::timestamp("us"))$cast(schema[[j]]$type))
      }
      # bigint, decimal and date arrive as text: arrow parses them exactly, or
      # fails.
      arrow::Array$create(x)$cast(schema[[j]]$type)
    })
    writer$WriteTable(
      arrow::Table$create(
        !!!stats::setNames(arrays, columns),
        schema = schema
      ),
      chunk_size = config$fetch_rows
    )
  }
  list(
    write = function(chunk) {
      if (!nrow(chunk)) {
        return(invisible())
      }
      # An arrow string array holds under 2 GB of text: a chunk with more in
      # one text column is written in row slices, a row group each.
      text <- Filter(Negate(is.null), lapply(chunk, function(x) {
        if (is.character(x)) text_bytes(x)
      }))
      slices <- row_slices(text, nrow(chunk), what)
      for (rows in slices) {
        write_rows(if (length(slices) == 1L) chunk else chunk[rows, , drop = FALSE])
      }
    },
    finish = close_all,
    cut = cuts$counts,
    release = close_all
  )
}

# One column as .dta storage (reg_mona_runner/DESIGN.md, "Types per format").
# A value Stata cannot hold exactly is refused, never rounded or cut.
dta_column <- function(x, type, precision, column, what, cut) {
  beyond <- function(limit) {
    refuse(
      "extract",
      what,
      ": column ",
      column,
      " holds a value beyond ",
      limit,
      ", which a .dta file cannot hold exactly: order it as parquet or csv"
    )
  }
  if (type %in% INT_TYPES) {
    if (any(x > STATA_LONG_MAX, na.rm = TRUE)) {
      beyond(paste0("Stata's long range (", STATA_LONG_MAX, ")"))
    }
    return(x)
  }
  if (
    type == "bigint" ||
      (type %in% c("decimal", "numeric") && precision <= DTA_DOUBLE_DIGITS)
  ) {
    # Text in, so the check sees the parsed value: one at or above 2^53 may have
    # rounded on parse.
    x <- as.numeric(x)
    if (any(abs(x) >= DOUBLE_EXACT, na.rm = TRUE)) {
      beyond("2^53")
    }
    # Stata's default %10.0g would show a 12-digit id in exponent notation.
    attr(x, "format.stata") <- "%20.0g"
    return(x)
  }
  if (type == "bit") {
    return(as.integer(x))
  }
  if (type == "date") {
    return(parse_date(x, column, what))
  }
  if (type %in% TIME_TYPES) {
    return(parse_time_ms(x, column, what, cut))
  }
  if (
    type %in% c("float", "real") && any(abs(x) > STATA_DOUBLE_MAX, na.rm = TRUE)
  ) {
    beyond("Stata's double range")
  }
  if (is.character(x)) {
    # Stata has no missing string: NULL is "", as Stata itself reads it (haven
    # also fails mid-write on an NA in a long strL column).
    x[is.na(x)] <- ""
  }
  x
}

# Collects the converted chunks and writes the file once: haven cannot append.
# Each column is written under its `names` entry (its manifest stata_name, or
# its own name); a renamed column's own name is its variable label.
# simplify: the whole file is in memory; a LISA year file is about 8M rows x
# 100 columns, so stream (or split) if a real .dta order exhausts MONA's RAM.
dta_writer <- function(path, columns, types, names) {
  what <- paste0("writing ", sub("\\.partial$", "", basename(path)))
  cuts <- cut_counter()
  state <- new.env()
  state$chunks <- list()
  list(
    write = function(chunk) {
      state$chunks[[length(state$chunks) + 1L]] <- lapply(
        seq_along(chunk),
        function(j) {
          dta_column(
            chunk[[j]],
            types$type[j],
            types$precision[j],
            columns[j],
            what,
            cuts$add
          )
        }
      )
    },
    finish = function() {
      data <- lapply(seq_along(columns), function(j) {
        parts <- lapply(state$chunks, `[[`, j)
        # Drop the chunks' copy as each column is combined: about one copy of
        # the data is held at a time, not two.
        for (k in seq_along(state$chunks)) {
          state$chunks[[k]][j] <- list(NULL)
        }
        x <- do.call(c, parts)
        # c() keeps neither the display format nor a POSIXct's time zone.
        attr(x, "format.stata") <- attr(parts[[1]], "format.stata")
        if (inherits(x, "POSIXct")) {
          attr(x, "tzone") <- "UTC"
        }
        if (names[j] != columns[j]) {
          attr(x, "label") <- columns[j]
        }
        x
      })
      state$chunks <- list()
      haven::write_dta(
        structure(
          stats::setNames(data, names),
          class = "data.frame",
          row.names = .set_row_names(length(data[[1]]))
        ),
        path,
        version = 14
      )
    },
    release = function() {
      state$chunks <- list()
    },
    cut = cuts$counts
  )
}

WRITERS <- list(dta = dta_writer, parquet = parquet_writer, csv = csv_writer)

# `progress(rows)` is called after each fetched chunk with the file's rows so far.
# Returns the rows written and, per column, how many values the format cut.
# The file is written as <name>.partial and takes its own name only once complete,
# so a run that is stopped leaves nothing that passes for a finished file.
extract_file <- function(con, file, types, format, out, progress) {
  batch <- select_batch(file, types)
  n <- length(file$columns)
  path <- file.path(out, paste0(file$name, PARTIAL))
  column_types <- written_types(file, types)
  writer <- WRITERS[[format]](path, file$columns, column_types, file$names)
  on.exit(writer$release(), add = TRUE)
  what <- paste0("extracting ", file$name)
  res <- tryCatch(
    if (length(batch$params)) {
      DBI::dbSendQuery(con, batch$sql, params = batch$params)
    } else {
      DBI::dbSendQuery(con, batch$sql)
    },
    error = function(e) driver_refusal(e, "extract", what, " failed")
  )
  # odbc may already have dropped the result when a fetch failed, and clearing it
  # again warns: a warning here would replace the fetch's own error.
  on.exit(if (DBI::dbIsValid(res)) DBI::dbClearResult(res), add = TRUE, after = FALSE)
  rows <- 0
  repeat {
    chunk <- tryCatch(
      DBI::dbFetch(res, n = config$fetch_rows),
      error = function(e) driver_refusal(e, "extract", what, " failed")
    )
    if (ncol(chunk) != n) {
      refuse("extract", what, " returned an unexpected column count")
    }
    for (j in which(file$lopnr)) {
      chunk[[j]] <- lopnr_digits(chunk[[j]], types$type[j], file$columns[j], what, rows)
    }
    for (j in seq_along(chunk)) {
      x <- chunk[[j]]
      if (is.character(x) && !all(validUTF8(x[!is.na(x)]))) {
        refuse(
          "extract",
          what,
          ": column ",
          file$columns[j],
          " holds text that is not UTF-8"
        )
      }
    }
    writer$write(chunk)
    rows <- rows + nrow(chunk)
    progress(rows)
    if (DBI::dbHasCompleted(res)) break
  }
  writer$finish()
  if (!rename(path, file.path(out, file$name))) {
    refuse("extract", "cannot rename ", basename(path), " to ", file$name)
  }
  list(rows = rows, cut = writer$cut())
}

# ---- Pre-count, size and progress ---------------------------------------------------

# Seconds a file runs before its first progress line, and between its progress
# lines: a long file shows it is moving, a short one prints only its closing line.
PROGRESS_SECONDS <- 300

# Written Parquet bytes per byte of written_width()'s uncompressed estimate: one
# factor, from P1105 on MONA (2026-11-24: 136 files, 33 GB written against 300 GB
# estimated). Per-type factors (integers 0.22, date-times 0.86, strings 0.056;
# decimals not identified) did not bring single files within 2x either, so one
# factor it is: the order total is what it is for. simplify: calibrated on one
# project, where a file's actual size ran 0.4x to 5.7x its estimate (5th to 95th
# percentile); recalibrate if an order's total is off by more than about 2x.
# .dta and CSV are written uncompressed: their factor is 1.
PARQUET_DISK_FACTOR <- 0.11

# Roughly how many bytes one value of a column takes in the written file: the
# written type's width ("Types per format"; .csv: its usual text plus a comma),
# a string at its declared length. NA where no width is known: a string with no
# declared length (max, text, ntext) and, in a CSV, a type the table does not list.
written_width <- function(type, max_length, precision, format) {
  if (type %in% STRING_TYPES) {
    if (type %in% c("text", "ntext") || is.na(max_length) || max_length < 0L) {
      return(NA_real_)
    }
    return(max_length + (format == "csv"))
  }
  wide_decimal <- type %in%
    c("decimal", "numeric") &&
    precision > DTA_DOUBLE_DIGITS
  width <- switch(
    format,
    dta = switch(
      type,
      tinyint = ,
      smallint = ,
      int = ,
      bit = 4,
      decimal = ,
      numeric = if (wide_decimal) precision + 2 else 8,
      bigint = ,
      float = ,
      real = ,
      date = ,
      datetime = ,
      datetime2 = ,
      smalldatetime = 8,
      NA
    ),
    parquet = switch(
      type,
      tinyint = ,
      smallint = ,
      int = ,
      real = ,
      date = 4,
      bigint = ,
      float = ,
      datetime = ,
      datetime2 = ,
      smalldatetime = 8,
      decimal = ,
      numeric = 16,
      bit = 1,
      NA
    ),
    csv = switch(
      type,
      tinyint = 4,
      smallint = 7,
      int = 12,
      bigint = 21,
      decimal = ,
      numeric = precision + 3,
      float = ,
      real = 18,
      bit = 2,
      date = 11,
      # Style 121 text plus the comma: datetime2(7) has seven fractional
      # digits, datetime three, smalldatetime's are zeros and dropped.
      datetime2 = 28,
      datetime = 24,
      smalldatetime = 20,
      NA
    )
  )
  as.numeric(width)
}

files_text <- function(n) paste(n, if (n == 1) "file" else "files")

# The pre-count's and progress's console lines. A warning or error while one is
# formatted (an unexpected locale, say) drops the line, or returns `fallback`,
# instead of reaching the order's handlers: the report never fails an order.
report <- function(expr, fallback = NULL) {
  tryCatch(
    expr,
    error = function(e) fallback,
    warning = function(w) fallback
  )
}

# say(), its arguments formatted inside report(): TRUE when the line printed.
note <- function(...) {
  report(
    {
      say(...)
      TRUE
    },
    FALSE
  )
}

# Bytes at two significant figures, in SI units (1 GB = 10^9 bytes).
bytes_text <- function(n) {
  units <- c("bytes", "KB", "MB", "GB", "TB")
  # Rounded first, so 999,600 bytes is 1 MB, not 1000 KB.
  n <- signif(n, 2)
  k <- min(max(floor(log10(max(n, 1)) / 3), 0), length(units) - 1)
  paste(
    format(n / 1000^k, decimal.mark = ".", scientific = FALSE, trim = TRUE),
    units[k + 1]
  )
}

seconds_since <- function(t) as.numeric(difftime(Sys.time(), t, units = "secs"))

# A column's SQL type as text, with its declared length where it has one.
type_text <- function(type, max_length) {
  if (!type %in% STRING_TYPES || type %in% c("text", "ntext")) {
    return(type)
  }
  paste0(type, "(", if (is.na(max_length) || max_length < 0L) "max" else max_length, ")")
}

# Counts the rows each file's extract will write, one COUNT_BIG per file with the
# file's own filter, before any file is written, and estimates each file's size.
# Information only: a count that fails leaves the file not counted and the
# extract runs as it would have without it. Returns each file's count (NA when
# not counted) and size, its columns of no known width, the failed counts and
# how long counting took; print_count() prints them.
precount <- function(con, files, resolved, format) {
  started <- Sys.time()
  counts <- rep(NA_real_, length(files))
  bytes <- rep(NA_real_, length(files))
  unsized <- character(length(files))
  failed <- list()
  fail <- function(f, message, detail) {
    failed[[length(failed) + 1L]] <<- list(name = f$name, message = message, detail = detail)
    NA_real_
  }
  for (i in seq_along(files)) {
    f <- files[[i]]
    types <- resolved[[i]]
    # The count's own failure, R warnings included, is caught here, so it never
    # reaches the order's handlers and never fails an order.
    counts[i] <- tryCatch(
      {
        batch <- count_batch(f, types)
        n <- as.numeric(
          query(
            con,
            batch$sql,
            paste0("counting ", f$name),
            batch$params
          )$n
        )
        if (length(n) == 1L) n else NA_real_
      },
      runner_refusal = function(e) fail(f, conditionMessage(e), e$detail),
      error = function(e) fail(f, "the count failed", conditionMessage(e)),
      warning = function(w) fail(f, "the count raised an R warning", conditionMessage(w))
    )
    n <- length(f$columns)
    written <- written_types(f, types)
    widths <- vapply(
      seq_len(n),
      function(j) {
        written_width(
          written$type[j],
          written$max_length[j],
          written$precision[j],
          format
        )
      },
      0
    )
    gaps <- which(is.na(widths))
    if (length(gaps)) {
      unsized[i] <- paste0(
        f$columns[gaps],
        " (",
        vapply(gaps, function(j) type_text(types$type[j], types$max_length[j]), ""),
        ")",
        collapse = ", "
      )
    }
    # No column of known width: the size is unknown, not zero.
    bytes[i] <- if (length(gaps) == n) {
      NA_real_
    } else {
      counts[i] * sum(widths, na.rm = TRUE) * if (format == "parquet") PARQUET_DISK_FACTOR else 1
    }
  }
  list(
    counts = counts,
    bytes = bytes,
    unsized = unsized,
    failed = failed,
    seconds = seconds_since(started)
  )
}

# One line per column the project names by hand (role manual): the catalog does
# not describe it, so the data manager checks that the approval covers it. A
# column marked lopnr (an SCB lopnummer) is named as a person or unit number,
# and a second line quotes the steward's reason when it declined to offer the
# column (DESIGN.md, "Console").
manual_lines <- function(manifest_files) {
  cols <- unlist(
    lapply(manifest_files, function(f) Filter(function(c) identical(c$role, "manual"), f$columns)),
    recursive = FALSE
  )
  names <- vapply(cols, `[[`, "", "name")
  declined <- vapply(cols, function(c) if (is.null(c$declined)) "" else c$declined, "")
  lopnr <- vapply(cols, function(c) isTRUE(c$lopnr), NA)
  for (name in unique(names)) {
    note(
      sprintf("%-11s", "manual"), name,
      if (any(lopnr[names == name])) " (a person or unit number)",
      "   ", files_text(sum(names == name)),
      "   not in the catalog; check that the approval covers it"
    )
    for (reason in setdiff(unique(declined[names == name]), "")) {
      note(sprintf("%-11s", ""), "the steward declined to offer this column: ", reason)
    }
  }
}

# The line for a filtered file with no row to extract: codes spelled otherwise
# than the delivery writes them select nothing. It holds no count or value.
empty_filter_text <- function(file) {
  paste0(
    file, ": no rows pass its code filter and period. Check how the codes are ",
    "written (for example with or without a dot)."
  )
}

# The count block: totals, the three largest files, the columns not in the size
# and the failed counts, each failure's message in an error block. The size is an
# estimate of the files on disk (PARQUET_DISK_FACTOR).
print_count <- function(pre, files, format) {
  names <- short_name(vapply(files, `[[`, "", "name"), format)
  width <- max(nchar(names))
  # An estimate; `+` when columns of no known width are left out of it.
  est_size <- function(b, partial) {
    if (is.na(b)) "size unknown" else paste0("~", bytes_text(b), if (partial) "+")
  }
  counted <- !is.na(pre$counts)
  note(
    sprintf("%-11s", "count"),
    clock_text(pre$seconds),
    "   ",
    if (any(counted)) paste(with_commas(sum(pre$counts, na.rm = TRUE)), "rows") else "rows unknown",
    if (!all(counted)) paste0(" (", sum(!counted), " not counted)"),
    "   ",
    if (all(is.na(pre$bytes))) {
      "size unknown"
    } else {
      paste0(
        est_size(
          sum(pre$bytes, na.rm = TRUE),
          any(counted & (is.na(pre$bytes) | nzchar(pre$unsized)))
        ),
        " est. on disk"
      )
    }
  )
  top <- utils::head(order(-pre$counts, names, na.last = NA, method = "radix"), 3L)
  for (k in seq_along(top)) {
    i <- top[k]
    note(
      sprintf("  %-9s  %-*s  %15s rows   %s", if (k == 1L) "largest" else "", width, names[i], with_commas(pre$counts[i]), est_size(pre$bytes[i], nzchar(pre$unsized[i])))
    )
  }
  for (i in which(nzchar(pre$unsized))) {
    note(sprintf("  %-9s  %-*s  %s", "not sized", width, names[i], pre$unsized[i]))
  }
  if (!length(pre$failed)) {
    note(sprintf("  %-9s  none", "failed"))
  }
  for (f in pre$failed) {
    note(sprintf("  %-9s  %-*s  %s; extracting it anyway", "failed", width, short_name(f$name, format), f$message))
    report(error_block(f$detail))
  }
  for (i in which(pre$counts == 0)) {
    if (!is.null(files[[i]]$codes)) {
      note(empty_filter_text(names[i]))
    }
  }
}

# The extract block's fixed-width lines: `k/n`, the file name as wide as the
# longest, then rows, size, elapsed and time left, right-aligned.
row_layout <- function(names, format) {
  names <- short_name(names, format)
  n <- length(names)
  kn <- 2L * nchar(n) + 1L
  name <- max(nchar(names))
  lead <- function(k, file) {
    sprintf("  %*s  %-*s", kn, paste0(k, "/", n), name, short_name(file, format))
  }
  list(
    head = function() {
      sprintf("%-*s  %15s  %9s  %7s  %7s", 2L + kn + 2L + name, "extract", "rows", "size", "elapsed", "left")
    },
    row = function(k, file, rows, size, elapsed, left) {
      sprintf("%s  %15s  %9s  %7s  %7s", lead(k, file), rows, size, elapsed, left)
    },
    # A file still running: its rows against its count, across rows and size.
    progress = function(k, file, rows, elapsed, left) {
      sprintf("%s  %26s  %7s  %7s", lead(k, file), rows, elapsed, left)
    },
    text = function(k, file, text) paste0(lead(k, file), "  ", text),
    note = function(file, text) sprintf("  %*s  %-*s  %s", kn, "", name, file, text)
  )
}

# The time left at the rate seen so far, over an order's files. The rate is the
# cells (rows x columns) actually fetched per second since extracting began, so a
# wide file counts as more work than a narrow one. The work left is each
# unfinished counted file's counted cells, less what the current file has
# fetched; a finished file drops out whatever its actual rows were. Files not
# counted are left out.
progress_tracker <- function(counts, columns) {
  state <- new.env()
  state$started <- Sys.time()
  state$fetched <- 0 # cells fetched by finished files
  state$finished <- rep(FALSE, length(counts))
  # Seconds left while file i has fetched `rows`; NA with no rate yet or no
  # counted work left.
  left <- function(i, rows) {
    fetched <- state$fetched + rows * columns[i]
    elapsed <- seconds_since(state$started)
    open <- !state$finished & !is.na(counts)
    open[i] <- FALSE
    work <- sum(counts[open] * columns[open])
    if (!state$finished[i] && !is.na(counts[i])) {
      work <- work + max(counts[i] - rows, 0) * columns[i]
    }
    # Before PROGRESS_SECONDS the rate is too noisy to show (the first small
    # files are mostly query overhead).
    if (fetched <= 0 || elapsed < max(PROGRESS_SECONDS, 1) || work <= 0) {
      return(NA_real_)
    }
    work / (fetched / elapsed)
  }
  list(
    elapsed = function() seconds_since(state$started),
    left = left,
    start = function() {
      state$file_started <- Sys.time()
      state$shown <- state$file_started
    },
    # TRUE when file i's next progress line is due.
    due = function() {
      if (seconds_since(state$shown) < PROGRESS_SECONDS) {
        return(FALSE)
      }
      state$shown <- Sys.time()
      TRUE
    },
    # A file kept from an earlier run: no work left, and none fetched in this one.
    skip = function(i) {
      state$finished[i] <- TRUE
    },
    # Marks file i done and returns the seconds left after it.
    # The estimate comes first: left() adds the current file's rows itself.
    finish = function(i, rows) {
      state$finished[i] <- TRUE
      seconds <- report(left(i, rows), NA_real_)
      state$fetched <- state$fetched + rows * columns[i]
      seconds
    }
  )
}

# A file's name in the console's columns: without the order's format, which the
# header names.
short_name <- function(name, format) sub(paste0("\\.", format, "$"), "", name)

left_text <- function(seconds) if (is.na(seconds)) "" else paste0("~", clock_text(seconds))

# ---- One order ----------------------------------------------------------------------

read_bytes <- function(path) readBin(path, "raw", file.size(path))

read_order <- function(path) parse_order(read_bytes(path))

parse_order <- function(bytes) {
  text <- rawToChar(bytes)
  Encoding(text) <- "UTF-8"
  tryCatch(
    jsonlite::parse_json(text, simplifyVector = FALSE),
    error = function(e) refuse("json", "the order is not valid JSON")
  )
}

connection <- function(db) {
  if (is.null(db$con)) {
    if (!is.null(db$failed)) {
      refuse("setup", db$failed, detail = db$failed_detail)
    }
    db$con <- tryCatch(config$connect(), error = function(e) {
      db$failed <- connect_failure(e)
      db$failed_detail <- if (!inherits(e, "runner_driver")) conditionMessage(e)
      refuse("setup", db$failed, detail = db$failed_detail)
    })
  }
  db$con
}

extract_order <- function(path, out, db, run) {
  # Read once: the bytes parsed are the bytes saved as the order copy.
  bytes <- read_bytes(path)
  doc <- check_manifest(parse_order(bytes))
  format <- doc$extract_format
  files <- plan_files(doc$files, format)
  say(
    "order ", run$nr, "   ", files_text(length(files)), "   ", format,
    "   -> ", file.path("export_data", basename(run$final))
  )
  run$headed <- TRUE
  run$total <- length(files)
  # Said before the count, which can take minutes: which files stay is decided
  # after it ("resume" below).
  prior <- report(read_prior(out, regular_files(out)))
  if (!is.null(prior) && nrow(prior$log)) {
    say(
      sprintf("%-11s", "resume"), "an earlier run left ", files_text(nrow(prior$log)),
      " finished in ", basename(out), "; counting rows to check them"
    )
  }
  manual_lines(doc$files)
  pkg <- FORMAT_PACKAGES[[format]]
  if (!is.na(pkg) && !nzchar(system.file(package = pkg))) {
    install_missing(pkg)
  }
  if (!is.na(pkg) && !requireNamespace(pkg, quietly = TRUE)) {
    refuse(
      "setup",
      "R package ",
      pkg,
      " (for .",
      format,
      ") is missing and could not be installed into R's default library"
    )
  }
  con <- connection(db)
  # Resolve every file before writing any, so a missing table or a drifted
  # column fails fast.
  resolved <- lapply(files, function(f) {
    view <- resolve_table(con, f$schema, f$table)
    # The filter columns after the file's (the start, then a spell's end), where
    # filter_key finds their types.
    types <- resolve_columns(
      con,
      f$schema,
      f$table,
      c(f$columns, f$filter$column, f$filter$end_column)
    )
    check_storage(f, types)
    if (view) {
      check_view(con, f, types)
    }
    check_lopnr(f, types)
    check_codes(f, types)
    if (!is.null(f$filter)) {
      filter_key(f, types)
    }
    if (!is.null(f$filter$end_column)) {
      filter_key(f, types, end = TRUE)
    }
    check_format(f, types, format)
    types
  })
  file_names <- vapply(files, `[[`, "", "name")
  pre <- report(precount(con, files, resolved, format))
  if (is.null(pre)) {
    pre <- list(counts = rep(NA_real_, length(files)))
  } else {
    report(print_count(pre, files, format))
  }
  counts <- pre$counts
  log <- resume(out, doc, files, counts)
  kept <- file_names %in% log$file
  if (any(kept)) {
    say(sprintf("%-11s", "resume"), sum(kept), " of ", length(files), " files kept from an earlier run")
  }
  replace_file(file.path(out, ORDER_COPY), function(tmp) writeBin(bytes, tmp))
  write_log(log, out)
  run$log <- log
  tracker <- progress_tracker(
    counts,
    vapply(files, function(f) length(f$columns), 0L)
  )
  for (i in which(kept)) {
    tracker$skip(i)
  }
  layout <- row_layout(file_names, format)
  run$layout <- layout
  note(layout$head())
  sequence <- order(file_names, method = "radix")
  todo <- sequence[!kept[sequence]]
  for (k in seq_along(todo)) {
    i <- todo[k]
    f <- files[[i]]
    # Its place among all the order's files, kept ones first.
    place <- sum(kept) + k
    run$file <- f$name
    run$place <- place
    tracker$start()
    extracted <- extract_file(
      con,
      f,
      resolved[[i]],
      format,
      out,
      function(rows) {
        if (tracker$due()) {
          note(layout$progress(
            place,
            f$name,
            if (is.na(counts[i])) with_commas(rows) else paste(with_commas(rows), "of", with_commas(counts[i])),
            clock_text(tracker$elapsed()),
            left_text(tracker$left(i, rows))
          ))
        }
      }
    )
    rows <- extracted$rows
    written <- file.size(file.path(out, f$name))
    # Rows with a NULL or unreadable period value, left out or kept (keep_undated),
    # counted so the order's requester learns of them (an aggregate; NA, an empty
    # field, for an unfiltered file).
    undated <- if (is.null(f$filter)) {
      NA_real_
    } else {
      batch <- null_period_batch(f, resolved[[i]])
      as.numeric(
        query(
          con,
          batch$sql,
          paste0("counting ", f$name, "'s rows without a period value"),
          batch$params
        )$n
      )
    }
    # After the count above, so its time is behind the time left shown here.
    # The rows written, without the separators, if the report's line fails.
    left <- tracker$finish(i, rows)
    if (
      !note(layout$row(place, f$name, with_commas(rows), bytes_text(written), clock_text(tracker$elapsed()), left_text(left)))
    ) {
      say("  ", f$name, ": ", format(rows, scientific = FALSE), " rows")
    }
    if (rows == 0 && !is.null(f$codes)) {
      note(empty_filter_text(short_name(f$name, format)))
    }
    if (!is.na(undated) && undated > 0) {
      say(layout$note(
        "",
        paste(
          format(undated, scientific = FALSE),
          if (isTRUE(f$filter$keep_undated)) {
            "rows kept with a missing period value"
          } else {
            "rows left out for a missing period value"
          }
        )
      ))
    }
    unit <- if (format == "dta") "ms" else "us"
    for (column in names(extracted$cut)) {
      say(layout$note(
        "",
        paste0(
          column,
          ": fraction cut to ",
          unit,
          " in ",
          with_commas(extracted$cut[[column]]),
          " values"
        )
      ))
    }
    log[nrow(log) + 1L, ] <- list(
      f$name,
      rows,
      counts[i],
      length(f$columns),
      describe_filter(f$filter, f$codes),
      undated,
      written
    )
    # Written after every file: it is the record a resumed run keeps files by.
    write_log(log, out)
    run$log <- log
  }
  run$file <- NULL
  log <- log[order(log$file, method = "radix"), , drop = FALSE]
  rownames(log) <- NULL
  write_log(log, out)
  log
}

# ---- Resuming -------------------------------------------------------------------------

# The copy of the order an unfinished export folder keeps, so that a later run can
# tell which of its files still stand. Removed when the order completes.
ORDER_COPY <- "order.json"
RUN_LOG <- "run_log.csv"
TMP <- ".tmp"

empty_log <- function() {
  data.frame(
    file = character(),
    rows = numeric(),
    rows_counted = numeric(),
    columns = integer(),
    filter = character(),
    rows_without_period = numeric(),
    bytes_written = numeric()
  )
}

# file.rename() that reports failure only by its value: on Windows it warns
# before returning FALSE, and an order's warning handler would fail the order
# on the warning instead of letting the caller recover.
rename <- function(from, to) isTRUE(suppressWarnings(file.rename(from, to)))

# Writes `path` through `write(tmp)` into <path>.tmp, then renames it over `path`,
# so the folder always holds a whole copy. Where the rename cannot replace an
# existing file, the old one is removed first: for that moment the folder has no
# copy, and a run stopped then resumes nothing. If that fails too, the .tmp copy
# stays and the order is refused.
replace_file <- function(path, write) {
  tmp <- paste0(path, TMP)
  write(tmp)
  if (!rename(tmp, path)) {
    unlink(path, expand = FALSE)
    if (!rename(tmp, path)) {
      refuse("setup", "cannot rename ", tmp, " to ", path)
    }
  }
}

write_log <- function(log, out) {
  replace_file(file.path(out, RUN_LOG), function(tmp) write_csv(log, tmp))
}

# The regular files in `out`, by their exact (case-sensitive) names.
regular_files <- function(out) {
  names <- list.files(out, all.files = TRUE, no.. = TRUE)
  names[!dir.exists(file.path(out, names))]
}

# The order copy and run log an earlier, unfinished run left in `out`: its
# manifest entries by output file name, and its log. NULL when either is missing
# or unreadable, and then nothing is kept.
read_prior <- function(out, present) {
  if (!all(c(ORDER_COPY, RUN_LOG) %in% present)) {
    return(NULL)
  }
  prior <- read_order(file.path(out, ORDER_COPY))
  entries <- stats::setNames(
    prior$files,
    vapply(prior$files, function(e) paste0(e$name, ".", prior$extract_format), "")
  )
  # As text, so an empty field stays "" in a text column; the numbers then read
  # an empty field as NA.
  log <- utils::read.csv(
    file.path(out, RUN_LOG),
    colClasses = "character",
    na.strings = character(),
    encoding = "UTF-8"
  )
  if (!identical(names(log), names(empty_log()))) {
    return(NULL)
  }
  for (column in c("rows", "rows_counted", "rows_without_period", "bytes_written")) {
    log[[column]] <- as.numeric(log[[column]])
  }
  log$columns <- as.integer(log$columns)
  list(entries = entries, log = log)
}

# Keeps the finished files of an earlier run of this order and clears every other
# file from `out`, returning the kept files' log rows. A file stands only if it is
# in the folder under its exact name, its manifest entry is unchanged (the whole
# entry, format included through its name), it is listed in the earlier log, and
# its source still counts the rows it was written with. The count is the only
# check on the source: a table changed without changing its row count is not
# noticed (DESIGN.md, "Resuming"). The order copy and the log stay until the
# caller replaces them, so a readable checkpoint is always there.
resume <- function(out, doc, files, counts) {
  log <- empty_log()
  present <- regular_files(out)
  prior <- report(read_prior(out, present))
  if (is.null(prior) && all(c(ORDER_COPY, RUN_LOG) %in% present)) {
    lost <- sum(vapply(files, `[[`, "", "name") %in% present)
    if (lost > 0L) {
      say(
        "  ",
        RUN_LOG,
        " is from another runner version: ",
        lost,
        " finished file(s) will be extracted again"
      )
    }
  }
  if (!is.null(prior)) {
    for (i in seq_along(files)) {
      name <- files[[i]]$name
      row <- prior$log[prior$log$file == name, , drop = FALSE]
      if (
        name %in% present &&
          nrow(row) == 1L &&
          identical(prior$entries[[name]], doc$files[[i]]) &&
          !is.na(counts[i]) &&
          !is.na(row$rows) &&
          row$rows == counts[i]
      ) {
        log <- rbind(log, row)
      }
    }
  }
  listed <- list.files(out, all.files = TRUE, no.. = TRUE)
  stale <- setdiff(listed, c(log$file, ORDER_COPY, RUN_LOG))
  unlink(file.path(out, stale), recursive = TRUE, expand = FALSE)
  left <- intersect(list.files(out, all.files = TRUE, no.. = TRUE), stale)
  if (length(left)) {
    refuse(
      "setup",
      "cannot clear ",
      paste(left, collapse = ", "),
      " from ",
      out,
      " (open in another program?)"
    )
  }
  rownames(log) <- NULL
  log
}

# The runner's own functions among the calls on the stack when an R error was
# raised, outermost first, then the call that raised it: where in the runner it
# failed. Function names only, since a call's arguments can hold row values; the
# raising call is cut to its function name too.
call_trace <- function(calls, e) {
  runner <- environment(call_trace)
  name <- function(cl) {
    f <- cl[[1]]
    if (is.name(f)) as.character(f) else paste(deparse(f), collapse = "")
  }
  names <- vapply(calls, name, "")
  own <- names[vapply(
    names,
    function(n) exists(n, envir = runner, inherits = FALSE, mode = "function"),
    TRUE
  )]
  raising <- conditionCall(e)
  c(own, if (!is.null(raising)) paste0(name(raising), "()"))
}

# The refusal when an order's dated export folder already exists: it is never
# replaced, so the .partial folder stays as it is and can be resumed.
refuse_existing <- function(final) {
  refuse(
    "setup",
    final,
    " already exists: move or delete it, then run again"
  )
}

# Gives the finished order's folder its dated name. The folder must hold exactly
# the order's files, the run log and the order copy; only then is the order copy
# removed and the folder renamed. A refusal before the rename leaves the .partial
# folder resumable; `run$stage` records how far it got, for the failure report.
publish <- function(out, final, expected, run) {
  if (file.exists(final)) {
    refuse_existing(final)
  }
  listed <- list.files(out, all.files = TRUE, no.. = TRUE)
  wanted <- c(expected, RUN_LOG, ORDER_COPY)
  if (!setequal(listed, wanted) || length(listed) != length(wanted)) {
    refuse(
      "setup",
      out,
      " does not hold exactly the order's files, ",
      RUN_LOG,
      " and ",
      ORDER_COPY,
      ": unexpected ",
      paste(setdiff(listed, wanted), collapse = ", "),
      "; missing ",
      paste(setdiff(wanted, listed), collapse = ", ")
    )
  }
  unlink(file.path(out, ORDER_COPY), expand = FALSE)
  if (file.exists(file.path(out, ORDER_COPY))) {
    refuse("setup", "cannot remove ", ORDER_COPY, " from ", out)
  }
  run$stage <- "complete"
  if (!rename(out, final)) {
    refuse(
      "setup",
      "cannot rename ",
      out,
      " to ",
      final
    )
  }
}

# After a failure, removes the file that was being written (<name>.partial) and
# any temporary copy (<name>.tmp) from `out`, so the finished files, the order
# copy and the run log remain. A temporary copy whose file is missing is the only
# whole copy left (replace_file removed the old one and could not rename): it is
# renamed back, never deleted. Returns the names it could not handle.
clean_partial <- function(out) {
  names <- list.files(out, pattern = "\\.(partial|tmp)$", all.files = TRUE)
  left <- character()
  for (name in names) {
    path <- file.path(out, name)
    whole <- sub("\\.tmp$", "", path)
    if (endsWith(name, TMP) && !file.exists(whole)) {
      if (!rename(path, whole)) left <- c(left, name)
    } else {
      unlink(path, expand = FALSE)
      if (file.exists(path)) left <- c(left, name)
    }
  }
  left
}

# A failure as a refusal: an unexpected R error becomes exit 8 with its message
# as the detail.
as_failure <- function(e) {
  if (inherits(e, "runner_refusal")) {
    return(e)
  }
  structure(
    class = c("runner_refusal", "error", "condition"),
    list(
      message = paste0("unexpected R error (", class(e)[1], ")"),
      call = NULL,
      code = EXIT[["extract"]],
      detail = conditionMessage(e)
    )
  )
}

stop_interrupted <- function() {
  say("stopped   interrupted")
  invokeRestart("abort")
}

run_order <- function(path, base, db) {
  nr <- tools::file_path_sans_ext(basename(path))
  stamp <- format(Sys.Date(), "%Y-%m-%d")
  out <- file.path(base, "export_data", paste0(nr, PARTIAL))
  final <- file.path(base, "export_data", paste0(nr, "_", stamp))
  # What the header and the failure report name: the order, its dated folder,
  # the file being extracted, and where an unexpected R error was raised.
  run <- new.env()
  run$nr <- nr
  run$final <- final
  started <- Sys.time()
  failure <- tryCatch(
    {
      # Checked first too, so a run does not extract for hours to be refused at
      # the end.
      if (file.exists(final)) {
        refuse_existing(final)
      }
      dir.create(out, recursive = TRUE, showWarnings = FALSE)
      if (!dir.exists(out)) {
        refuse("setup", "cannot create the export folder ", out)
      }
      # From here on the failure report cleans up and describes `out`.
      run$stage <- "open"
      # An R warning can mean a value was altered (a string R cannot
      # translate): it fails the order.
      log <- withCallingHandlers(
        extract_order(path, out, db, run),
        # Once the order is failing, a warning or error raised while stopping
        # (closing a file, clearing a result) is only noted: the first failure
        # is the one reported.
        warning = function(w) {
          if (!is.null(run$first)) {
            run$late <- c(run$late, conditionMessage(w))
            return(tryInvokeRestart("muffleWarning"))
          }
          refuse(
            "extract",
            "an R warning was raised",
            detail = conditionMessage(w)
          )
        },
        # An interrupt (Esc, Ctrl-C) is a failure too, so what its cleanup
        # raises is only noted; it then stops the whole run (below).
        interrupt = function(i) {
          if (is.null(run$first)) run$first <- i
        },
        error = function(e) {
          if (!is.null(run$first)) {
            run$late <- c(run$late, conditionMessage(e))
            return()
          }
          run$first <- e
          if (!inherits(e, "runner_refusal")) {
            run$trace <- report(call_trace(sys.calls(), e))
          }
        }
      )
      publish(out, final, log$file, run)
      run$stage <- "published"
      run$done <- log
      NULL
    },
    # An interrupt stops the whole run, no later order starts, even when its
    # cleanup raised an error.
    interrupt = function(i) stop_interrupted(),
    error = function(e) {
      if (inherits(run$first, "interrupt")) {
        stop_interrupted()
      }
      as_failure(if (is.null(run$first)) e else run$first)
    }
  )
  if (is.null(failure)) {
    archive <- file.path(base, "orders", "archive")
    dir.create(archive, showWarnings = FALSE)
    target <- file.path(archive, paste0(nr, "_", stamp, ".json"))
    # file.rename refuses an existing target on Windows: copy, then remove.
    if (file.copy(path, target, overwrite = TRUE)) {
      if (file.remove(path)) {
        log <- run$done
        if (
          !note(
            "done   ", files_text(nrow(log)), "   ",
            with_commas(sum(log$rows)), " rows   ",
            bytes_text(sum(log$bytes_written, na.rm = TRUE)), "   ",
            clock_text(seconds_since(started)), "   exit 0"
          )
        ) {
          say("done: ", files_text(nrow(log)))
        }
        return(EXIT[["ok"]])
      }
      # The order stays in orders/; no stale copy beside it in archive/.
      unlink(target)
    }
    failure <- structure(
      class = c("runner_refusal", "error", "condition"),
      list(
        message = "the export succeeded but the order could not be archived",
        call = NULL,
        code = EXIT[["setup"]]
      )
    )
  }
  stage <- if (is.null(run$stage)) "none" else run$stage
  left <- if (stage %in% c("open", "complete")) clean_partial(out) else character()
  if (!isTRUE(run$headed)) {
    say("order ", nr)
  }
  failed <- paste0(
    "FAILED (exit code ",
    failure$code,
    "): ",
    conditionMessage(failure)
  )
  # In the file's row when a file was being extracted.
  say(if (!is.null(run$file) && !is.null(run$layout)) run$layout$text(run$place, run$file, failed) else paste0("  ", failed))
  error_block(failure$detail, run$trace, run$late)
  # What is left, and what the coordinator does next.
  finished <- if (is.null(run$log)) 0L else nrow(run$log)
  if (stage == "open" && finished > 0L) {
    say("  the next run resumes ", finished, " finished file(s) kept in ", out)
  } else if (stage == "complete") {
    say("  the export is complete in ", out, ": rename it to ", final, " by hand")
  } else if (stage == "published") {
    say("  the export is complete in ", final, "; the order could not be archived")
  }
  if (length(left)) {
    say("  WARNING: could not remove or restore ", paste(left, collapse = ", "))
  }
  # The order's closing line, as `done` closes a finished one.
  log <- run$log
  closed <- note(
    "stopped   ",
    if (!is.null(run$total)) paste0(finished, " of ", files_text(run$total), "   "),
    if (finished > 0L) {
      paste0(
        with_commas(sum(log$rows)), " rows   ",
        bytes_text(sum(log$bytes_written, na.rm = TRUE)), "   "
      )
    },
    clock_text(seconds_since(started)),
    "   exit ",
    failure$code
  )
  if (!closed) {
    say("stopped   exit ", failure$code)
  }
  failure$code
}

# ---- Main ---------------------------------------------------------------------------

# Runs every order independently and returns the exit code of the first order
# (in name order) that failed, else 0.
main <- function() {
  installed <- function(pkg) nzchar(system.file(package = pkg))
  install_missing(PACKAGES[!vapply(PACKAGES, installed, TRUE)])
  for (pkg in PACKAGES) {
    if (!requireNamespace(pkg, quietly = TRUE)) {
      say(
        "R package ",
        pkg,
        " is missing and could not be installed into R's default library"
      )
      return(EXIT[["setup"]])
    }
  }
  config <<- read_config()
  if (is.character(config)) {
    say(config)
    return(EXIT[["setup"]])
  }
  orders_dir <- file.path(config$base, "orders")
  if (!dir.exists(orders_dir)) {
    say("export root has no orders folder: ", orders_dir)
    return(EXIT[["setup"]])
  }
  orders <- sort(
    list.files(
      orders_dir,
      pattern = "\\.json$",
      ignore.case = TRUE,
      full.names = TRUE
    ),
    method = "radix"
  )
  if (!length(orders)) {
    say("no orders in ", orders_dir)
    return(EXIT[["ok"]])
  }
  db <- new.env()
  db$con <- NULL
  status <- EXIT[["ok"]]
  failed <- 0L
  for (path in orders) {
    code <- run_order(path, config$base, db)
    failed <- failed + (code != EXIT[["ok"]])
    if (status == EXIT[["ok"]]) status <- code
  }
  attr(status, "orders") <- c(length(orders), failed)
  if (!is.null(db$con)) {
    tryCatch(
      DBI::dbDisconnect(db$con),
      error = function(e) say("  also, while stopping: ", conditionMessage(e)),
      warning = function(w) say("  also, while stopping: ", conditionMessage(w))
    )
  }
  status
}

status <- main()
# The run's last line, whatever stopped it: the exit code a batch job ends with.
local({
  orders <- attr(status, "orders")
  say(
    "finished   ",
    if (!is.null(orders)) {
      paste0(
        orders[1], if (orders[1] == 1L) " order" else " orders", "   ",
        orders[2], " failed   "
      )
    },
    "exit ", status
  )
})
status <- as.integer(status)
# Under source() in an interactive session, quitting would end the data
# manager's R session.
if (!interactive()) {
  quit(save = "no", status = status)
}
