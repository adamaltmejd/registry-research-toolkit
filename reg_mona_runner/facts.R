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

# The storage classes fact expressions dispatch on across dialects.
STORAGE_CLASSES <- c(
  "integer",
  "exact",
  "float",
  "padded_text",
  "text",
  "long_text",
  "date"
)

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
      # Map from SQL Server INFORMATION_SCHEMA DATA_TYPE to STORAGE_CLASSES.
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
      non_period_numbers = setdiff(c(INTEGER_TYPES, EXACT_TYPES, FLOAT_TYPES), NUMBER_TYPES),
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
      },
      # Identifier quoting for plain SQL.
      quote_ident = function(name) paste0("[", gsub("]", "]]", name, fixed = TRUE), "]")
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

storage_class <- function(type, max_length = NA_integer_, dialect = "tsql") {
  d <- fact_dialect(dialect)
  cls <- unname(d$types[dialect_type(type, d)])
  if (is.na(cls)) {
    return(NA_character_)
  }
  if (cls == "text" && !is.na(max_length) && max_length == -1L) {
    return("long_text")
  }
  cls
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
