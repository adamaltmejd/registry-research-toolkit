# census.R's published counts and its setup refusals (reg_mona_runner/DESIGN.md,
# "Census"). No SQL Server here: the published rows are built from a given state
# of true counts, with the script's definitions loaded without its run (it runs
# only in the global environment), and the refusal runs the script as a process.

census <- new.env()
sys.source(file.path(runner_dir, "census.R"), census)

test_that("published counts round up to 10, a true 0 stays 0, and no length is published", {
  # Expected values from the maintainer's 2026-11-27 ruling (#2680), not the
  # script: 1 -> 10, 10 -> 10, 11 -> 20, 0 -> 0. Fails if a true 1 to 10
  # publishes as 0 (a published 0 would no longer mean none failed), if rounding
  # goes down or to nearest, or if a length or an exact count reaches the file.
  obj <- data.frame(table_schema = "dbo", table_name = "T", column_name = "A")
  st <- list(
    status = "ok",
    rows = 11,
    profile = data.frame(
      column = "A",
      measure = c("nulls", "not_bigint", "leading_zeros", "min_length", "max_length"),
      version = 1L,
      count = c(1, 10, 0, 9, 12)
    ),
    years = data.frame(column = "A", encoding = "yyyymm", year = 2019L, count = 3),
    keys = data.frame(identity = "[{\"name\":\"A\",\"lopnr\":true}]", version = 1L, duplicate_rows = 0, key_nulls = 1)
  )
  rows <- census$join_rows(list(census$object_rows(obj, st)))
  text <- census$census_text(list(census_version = 1L), rows)
  body <- strsplit(text, "\r\n", fixed = TRUE)[[1]]
  expect_identical(
    body[-(1:3)],
    c(
      "schema,object,column,measure,count",
      "dbo,T,,status:ok,",
      "dbo,T,,rows,20",
      "dbo,T,A,leading_zeros,0",
      "dbo,T,A,not_bigint,10",
      "dbo,T,A,nulls,10",
      "dbo,T,A,values,10",
      "dbo,T,A,year:yyyymm:2019,10",
      "dbo,T,\"[{\"\"name\"\":\"\"A\"\",\"\"lopnr\"\":true}]\",duplicate_rows,0",
      "dbo,T,\"[{\"\"name\"\":\"\"A\"\",\"\"lopnr\"\":true}]\",key_nulls,10"
    )
  )
})

test_that("malformed census settings are a setup failure (2) before any connection", {
  # Fails if a census without a delivery label runs (its profiles could not be
  # bound to a delivery), or if the check comes after connecting (the DSN here
  # never connects, which would also exit 2 but with another message).
  base <- export_root()
  path <- file.path(base, "extract-config.json")
  cfg <- jsonlite::read_json(path)
  cfg$census <- list(schemas = list("dbo"), types = list("VIEW"))
  jsonlite::write_json(cfg, path, auto_unbox = TRUE)
  run <- run_runner(base, "census.R")
  expect_identical(run$status, 2L)
  expect_match(run$output, "census settings: missing field(s) delivery", fixed = TRUE, all = FALSE)
  expect_false(any(grepl("cannot connect", run$output)))
})
