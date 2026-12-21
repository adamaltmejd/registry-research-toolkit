# The pinned helper's two key sums, ck_key_sum() over a data frame and ck_key_sum_db() in
# DuckDB, against sums worked out by hand from a small key file. Regression: an edit to one
# form only (the modulus, the high and low halves, distinct persons against rows, a missing
# group merged or dropped) or a join that loses an unkeyed person's rows. The gate cannot
# show either: its noise hides a wrong key.

helper <- new.env()
sys.source(
  file.path(gate_dir, "..", "plugins/regkit/skills/project-setup/pinned/cell_key.R"),
  envir = helper
)

test_that("both key sums give the counts and keys worked out by hand", {
  key_file <- withr::local_tempfile()
  writeLines(
    c(
      "key_epoch,unit,id,key",
      "1,person,a,67108863", # 2^26 - 1
      "1,person,b,67108862",
      "1,person,c,5",
      "1,person,d,8192", # 2^13: its low half is 0
      "1,school,a,1" # another unit's id of the same name
    ),
    key_file
  )
  keys <- helper$ck_keys_read(key_file)
  rows <- data.frame(
    unit_id = c("d", "a", "c", "a", "d", "b", "a", "c", "d"),
    grp = c("y", "x", "y", NA, "y", "x", "x", NA, "y")
  )
  # x: a, a, b. y: c, d, d, d. Missing: a, c. Sums modulo 2^26.
  expected <- data.frame(
    grp = c("x", "y", NA),
    n_true = c(2L, 2L, 2L),
    n_key = c(67108861L, 8197L, 4L),
    rows_true = c(3L, 4L, 2L),
    rows_key = c(67108860L, 24581L, 4L)
  )

  persons <- helper$ck_key_sum(rows, "grp", "unit_id", keys)
  by_row <- helper$ck_key_sum(rows, "grp", "unit_id", keys, rows = TRUE)
  expect_equal(
    data.frame(persons, rows_true = by_row$n_true, rows_key = by_row$n_key),
    expected
  )

  con <- DBI::dbConnect(duckdb::duckdb(shared_home = FALSE))
  withr::defer(DBI::dbDisconnect(con, shutdown = TRUE))
  DBI::dbWriteTable(con, "counted", rows)
  table <- helper$ck_key_table_db(con, keys)
  expect_equal(
    data.frame(helper$ck_key_sum_db("SELECT unit_id, grp FROM counted", "grp", table)),
    expected
  )
  # The same rows as two SELECTs that share no person, whose cells are added.
  split <- paste("SELECT unit_id, grp FROM counted WHERE unit_id", c("IN ('a', 'd')", "IN ('b', 'c')"))
  expect_equal(data.frame(helper$ck_key_sum_db(split, "grp", table)), expected)

  unkeyed <- rbind(rows, data.frame(unit_id = "e", grp = "x"))
  code <- function(expr) tryCatch(expr, cell_key_refusal = function(e) e$code)
  expect_identical(
    code(helper$ck_key_sum(unkeyed, "grp", "unit_id", keys)),
    "cell_key_missing_ids"
  )
  DBI::dbWriteTable(con, "counted", unkeyed, overwrite = TRUE)
  expect_identical(
    code(helper$ck_key_sum_db("SELECT unit_id, grp FROM counted", "grp", table)),
    "cell_key_missing_ids"
  )
})
