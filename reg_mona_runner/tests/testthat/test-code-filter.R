# Which held storage a code filter can select (crates/DESIGN.md, "Row filters by
# code"). check_codes runs after the column types are read from the database, which
# no test reaches, so extract.R's definitions are loaded here without its run.

extract <- new.env()
for (e in parse(file.path(runner_dir, "extract.R"))) {
  if (is.call(e) && identical(e[[1L]], quote(`<-`)) && !identical(e[[2L]], quote(status))) {
    eval(e, extract)
  }
}

test_that("a code filter reads a float column only below 2^53, and no decimal column", {
  # Fails if the runner binds a code a float column would round to another (SQL
  # Server converts the bigint to float, so 9007199254740993 would keep
  # 9007199254740992), or selects decimal or numeric storage. Twin of
  # CodeFilter::selects in crates/reg-core/src/manifest.rs.
  check <- function(type, code) {
    codes <- list(column = "c", codes = list(code), prefixes = list())
    extract$check_codes(list(name = "f", columns = "c", codes = codes), list(type = type))
  }
  expect_no_error(check("float", "9007199254740991"))
  expect_error(check("float", "9007199254740992"), "below 2^53", fixed = TRUE)
  expect_error(check("float", "-9007199254740992"), "below 2^53", fixed = TRUE)
  expect_no_error(check("bigint", "9007199254740992"))
  expect_error(check("decimal", "1"), "a code filter cannot read", fixed = TRUE)
  expect_error(check("numeric", "1"), "a code filter cannot read", fixed = TRUE)
})
