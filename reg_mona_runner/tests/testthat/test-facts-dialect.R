# DuckDB dialect agreement corpus for reg_mona_runner/facts.R.
# Oracle: facts-dialect-corpus.json (extract.R's SQL Server reading).
# Fails if any DuckDB shim in facts.R diverges from T-SQL on key shapes,
# key_expr, period_key, date_predicates or year_expr (e.g. float rounding vs
# truncation, `/` vs `//` integer division, trailing spaces, leading zeros,
# underscores in string-to-bigint casts, or blank text reading as NULL).

facts <- new.env()
sys.source(file.path(runner_dir, "facts.R"), facts)

sub_col <- function(expr) gsub("@col", "v", expr, fixed = TRUE)

test_that("DuckDB dialect matches the facts dialect corpus", {
  skip_if_not_installed("duckdb")
  corpus <- jsonlite::read_json(
    file.path(testthat::test_path(), "facts-dialect-corpus.json")
  )
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  eval_rows <- function(sql_literals, select_exprs) {
    vals <- paste0(
      "(", seq_along(sql_literals), ", ", unlist(sql_literals), ")",
      collapse = ", "
    )
    cols <- paste(
      paste0(select_exprs, " AS ", names(select_exprs)),
      collapse = ", "
    )
    q <- paste0(
      "SELECT ord, ", cols,
      " FROM (VALUES ", vals, ") AS t(ord, v) ORDER BY ord"
    )
    DBI::dbGetQuery(con, q)
  }

  as_na_chr <- function(x) if (is.null(x)) NA_character_ else as.character(x)
  as_na_int <- function(x) if (is.null(x)) NA_integer_ else as.integer(x)
  sql_str <- function(x) {
    if (is.null(x)) "CAST(NULL AS VARCHAR)" else paste0("'", gsub("'", "''", x, fixed = TRUE), "'")
  }

  # 1. Text keys (VARCHAR)
  preds <- facts$key_shape_predicates("VARCHAR", dialect = "duckdb")
  kexpr <- facts$key_expr("VARCHAR", NA_integer_, TRUE, dialect = "duckdb")
  res <- eval_rows(
    lapply(corpus$text_keys, function(r) sql_str(r$value)),
    c(
      key = paste0("CAST(", sub_col(kexpr), " AS VARCHAR)"),
      not_bigint = paste0("COALESCE(", sub_col(preds[["not_bigint"]]), ", FALSE)"),
      leading_zeros = paste0("COALESCE(", sub_col(preds[["leading_zeros"]]), ", FALSE)"),
      spaces = paste0("COALESCE(", sub_col(preds[["spaces"]]), ", FALSE)"),
      not_digits = paste0("COALESCE(", sub_col(preds[["not_digits"]]), ", FALSE)")
    )
  )
  for (i in seq_along(corpus$text_keys)) {
    exp <- corpus$text_keys[[i]]
    lbl <- paste0("text_keys[", i, "] ", if (is.null(exp$value)) "<NULL>" else exp$value)
    expect_identical(res$key[[i]], as_na_chr(exp$key), info = lbl)
    expect_identical(res$not_bigint[[i]], exp$not_bigint, info = lbl)
    expect_identical(res$leading_zeros[[i]], exp$leading_zeros, info = lbl)
    expect_identical(res$spaces[[i]], exp$spaces, info = lbl)
    expect_identical(res$not_digits[[i]], exp$not_digits, info = lbl)
  }

  # 2. Exact keys (DECIMAL(22, 2))
  preds <- facts$key_shape_predicates("DECIMAL(22, 2)", dialect = "duckdb")
  kexpr <- facts$key_expr("DECIMAL(22, 2)", 22L, TRUE, dialect = "duckdb")
  res <- eval_rows(
    lapply(corpus$exact_keys, `[[`, "sql_literal"),
    c(
      key = paste0("CAST(", sub_col(kexpr), " AS VARCHAR)"),
      not_bigint = paste0("COALESCE(", sub_col(preds[["not_bigint"]]), ", FALSE)"),
      not_whole = paste0("COALESCE(", sub_col(preds[["not_whole"]]), ", FALSE)")
    )
  )
  for (i in seq_along(corpus$exact_keys)) {
    exp <- corpus$exact_keys[[i]]
    lbl <- paste0("exact_keys[", i, "] ", exp$sql_literal)
    expect_identical(res$key[[i]], as_na_chr(exp$key), info = lbl)
    expect_identical(res$not_bigint[[i]], exp$not_bigint, info = lbl)
    expect_identical(res$not_whole[[i]], exp$not_whole, info = lbl)
  }

  # 3. Double keys (DOUBLE) and single-precision float keys (FLOAT)
  for (spec in list(
    list(name = "double_keys", type = "DOUBLE", rows = corpus$double_keys, ok = TRUE),
    list(name = "float_keys", type = "FLOAT", rows = corpus$float_keys, ok = FALSE)
  )) {
    expect_identical(facts$lopnr_storage_ok(spec$type, dialect = "duckdb"), spec$ok)
    preds <- facts$key_shape_predicates(spec$type, dialect = "duckdb")
    kexpr <- facts$key_expr(spec$type, NA_integer_, TRUE, dialect = "duckdb")
    res <- eval_rows(
      lapply(spec$rows, `[[`, "sql_literal"),
      c(
        key = paste0("CAST(", sub_col(kexpr), " AS VARCHAR)"),
        not_bigint = paste0("COALESCE(", sub_col(preds[["not_bigint"]]), ", FALSE)"),
        not_whole = paste0("COALESCE(", sub_col(preds[["not_whole"]]), ", FALSE)"),
        beyond_exact = paste0("COALESCE(", sub_col(preds[["beyond_exact"]]), ", FALSE)")
      )
    )
    for (i in seq_along(spec$rows)) {
      exp <- spec$rows[[i]]
      lbl <- paste0(spec$name, "[", i, "] ", exp$sql_literal)
      expect_identical(res$key[[i]], as_na_chr(exp$key), info = lbl)
      expect_identical(res$not_bigint[[i]], exp$not_bigint, info = lbl)
      expect_identical(res$not_whole[[i]], exp$not_whole, info = lbl)
      expect_identical(res$beyond_exact[[i]], exp$beyond_exact, info = lbl)
    }
  }

  # 4. Text periods (VARCHAR)
  dp <- facts$date_predicates("VARCHAR", dialect = "duckdb")
  res <- eval_rows(
    lapply(corpus$text_periods, function(r) sql_str(r$value)),
    c(
      date_ok = paste0("(", sub_col(facts$period_key("date", "VARCHAR", dialect = "duckdb")$expr), ") IS NOT NULL"),
      year_ok = paste0("(", sub_col(facts$period_key("year", "VARCHAR", dialect = "duckdb")$expr), ") IS NOT NULL"),
      yyyymm_ok = paste0("(", sub_col(facts$period_key("yyyymm", "VARCHAR", dialect = "duckdb")$expr), ") IS NOT NULL"),
      yyyymmdd_ok = paste0("(", sub_col(facts$period_key("yyyymmdd", "VARCHAR", dialect = "duckdb")$expr), ") IS NOT NULL"),
      not_year4 = paste0("COALESCE(", sub_col(dp[["not_year4"]]), ", FALSE)"),
      year_from_date = paste0("CAST(", sub_col(facts$year_expr("date", "VARCHAR", dialect = "duckdb")), " AS INTEGER)"),
      year_from_year = paste0("CAST(", sub_col(facts$year_expr("year", "VARCHAR", dialect = "duckdb")), " AS INTEGER)"),
      year_from_yyyymm = paste0("CAST(", sub_col(facts$year_expr("yyyymm", "VARCHAR", dialect = "duckdb")), " AS INTEGER)"),
      year_from_yyyymmdd = paste0("CAST(", sub_col(facts$year_expr("yyyymmdd", "VARCHAR", dialect = "duckdb")), " AS INTEGER)")
    )
  )
  for (i in seq_along(corpus$text_periods)) {
    exp <- corpus$text_periods[[i]]
    lbl <- paste0("text_periods[", i, "] ", if (is.null(exp$value)) "<NULL>" else exp$value)
    expect_identical(res$date_ok[[i]], exp$date_ok, info = lbl)
    expect_identical(res$year_ok[[i]], exp$year_ok, info = lbl)
    expect_identical(res$yyyymm_ok[[i]], exp$yyyymm_ok, info = lbl)
    expect_identical(res$yyyymmdd_ok[[i]], exp$yyyymmdd_ok, info = lbl)
    expect_identical(res$not_year4[[i]], exp$not_year4, info = lbl)
    expect_identical(res$year_from_date[[i]], as_na_int(exp$year_from_date), info = lbl)
    expect_identical(res$year_from_year[[i]], as_na_int(exp$year_from_year), info = lbl)
    expect_identical(res$year_from_yyyymm[[i]], as_na_int(exp$year_from_yyyymm), info = lbl)
    expect_identical(res$year_from_yyyymmdd[[i]], as_na_int(exp$year_from_yyyymmdd), info = lbl)
  }

  # 5. Numeric periods (BIGINT and DECIMAL(12, 2))
  for (spec in list(
    list(name = "bigint_periods", type = "BIGINT", rows = corpus$bigint_periods),
    list(name = "decimal_periods", type = "DECIMAL(12, 2)", rows = corpus$decimal_periods)
  )) {
    dp <- facts$date_predicates(spec$type, dialect = "duckdb")
    res <- eval_rows(
      lapply(spec$rows, `[[`, "sql_literal"),
      c(
        year_ok = paste0("(", sub_col(facts$period_key("year", spec$type, dialect = "duckdb")$expr), ") IS NOT NULL"),
        yyyymm_ok = paste0("(", sub_col(facts$period_key("yyyymm", spec$type, dialect = "duckdb")$expr), ") IS NOT NULL"),
        yyyymmdd_ok = paste0("(", sub_col(facts$period_key("yyyymmdd", spec$type, dialect = "duckdb")$expr), ") IS NOT NULL"),
        not_year4 = paste0("COALESCE(", sub_col(dp[["not_year4"]]), ", FALSE)"),
        year_from_year = paste0("CAST(", sub_col(facts$year_expr("year", spec$type, dialect = "duckdb")), " AS INTEGER)"),
        year_from_yyyymm = paste0("CAST(", sub_col(facts$year_expr("yyyymm", spec$type, dialect = "duckdb")), " AS INTEGER)"),
        year_from_yyyymmdd = paste0("CAST(", sub_col(facts$year_expr("yyyymmdd", spec$type, dialect = "duckdb")), " AS INTEGER)")
      )
    )
    for (i in seq_along(spec$rows)) {
      exp <- spec$rows[[i]]
      lbl <- paste0(spec$name, "[", i, "] ", exp$sql_literal)
      expect_identical(res$year_ok[[i]], exp$year_ok, info = lbl)
      expect_identical(res$yyyymm_ok[[i]], exp$yyyymm_ok, info = lbl)
      expect_identical(res$yyyymmdd_ok[[i]], exp$yyyymmdd_ok, info = lbl)
      expect_identical(res$not_year4[[i]], exp$not_year4, info = lbl)
      expect_identical(res$year_from_year[[i]], as_na_int(exp$year_from_year), info = lbl)
      expect_identical(res$year_from_yyyymm[[i]], as_na_int(exp$year_from_yyyymm), info = lbl)
      expect_identical(res$year_from_yyyymmdd[[i]], as_na_int(exp$year_from_yyyymmdd), info = lbl)
    }
  }

  # 6. Native DATE periods
  res <- eval_rows(
    lapply(corpus$date_periods, `[[`, "sql_literal"),
    c(
      date_ok = paste0("(", sub_col(facts$period_key("date", "DATE", dialect = "duckdb")$expr), ") IS NOT NULL"),
      year_from_date = paste0("CAST(", sub_col(facts$year_expr("date", "DATE", dialect = "duckdb")), " AS INTEGER)")
    )
  )
  for (i in seq_along(corpus$date_periods)) {
    exp <- corpus$date_periods[[i]]
    lbl <- paste0("date_periods[", i, "] ", exp$sql_literal)
    expect_identical(res$date_ok[[i]], exp$date_ok, info = lbl)
    expect_identical(res$year_from_date[[i]], as_na_int(exp$year_from_date), info = lbl)
  }
})
