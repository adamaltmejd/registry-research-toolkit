# The tree hash run.R records on MONA as a receipt's source, against the
# fixture both gates share (tests/source-hash.json), whose hash is the shell's;
# the binary too when REG_EXPORT_GATE names it. Regression: a manifest that
# differs from sha256sum's lines (separator, order, path form), a file
# outside the paths hashed, a CRLF hashed unlike LF (a MONA upload that
# rewrites line endings) or a lone CR dropped (a line break R runs), so a
# receipt could not be matched to a commit.

test_that("source_hash is sha256sum over the sorted files", {
  fixture <- jsonlite::read_json(file.path(gate_dir, "tests", "source-hash.json"))
  root <- tempfile("source-")
  for (name in names(fixture$files)) {
    path <- file.path(root, name)
    dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
    writeBin(charToRaw(fixture$files[[name]]), path)
  }
  paths <- unlist(fixture$paths)
  expect_identical(gate$source_hash(root, paths), fixture$sha256)
  bin <- Sys.getenv("REG_EXPORT_GATE")
  if (nzchar(bin)) {
    out <- system2(bin, shQuote(c("source-hash", root, paths)), stdout = TRUE)
    expect_identical(out, fixture$sha256)
  }
})
