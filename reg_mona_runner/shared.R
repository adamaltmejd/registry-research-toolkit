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
