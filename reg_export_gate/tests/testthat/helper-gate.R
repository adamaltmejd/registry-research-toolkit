# Runs the case corpus (tests/cases/*/case.json) against export_gate.R as a
# pipeline's last step calls it: a candidate staging folder in, the output
# folder, the diagnostics report and the refusal code out. The corpus format is
# reg_export_gate/DESIGN.md, "Case corpus"; the Rust binary runs the same
# cases, so everything a case asserts is in its JSON. With REG_EXPORT_GATE set
# to a reg-export-gate binary, each case also runs through it, under the same
# assertions: the two gates' agreement is the oracle.

if (!exists("gate_dir", inherits = FALSE)) {
  gate_dir <- normalizePath(file.path(testthat::test_path(), "..", ".."))
}
cases_dir <- file.path(gate_dir, "tests", "cases")
gate <- new.env()
sys.source(file.path(gate_dir, "export_gate.R"), envir = gate)

gate_versions <- new.env(parent = emptyenv())
gate_version <- function(gate_bin) {
  if (identical(gate_bin, "R")) {
    return(gate$EXPORT_GATE_VERSION)
  }
  if (!exists(gate_bin, envir = gate_versions, inherits = FALSE)) {
    line <- system2(gate_bin, "--version", stdout = TRUE, stderr = FALSE)
    status <- attr(line, "status")
    if (!is.null(status) && status != 0L) {
      stop("reg-export-gate --version failed")
    }
    ver <- sub("^reg-export-gate ", "", trimws(line[[1L]]))
    assign(gate_bin, ver, envir = gate_versions)
  }
  get(gate_bin, envir = gate_versions, inherits = FALSE)
}

ARROW_TYPES <- list(
  int32 = arrow::int32(),
  int64 = arrow::int64(),
  double = arrow::float64(),
  string = arrow::utf8(),
  bool = arrow::boolean()
)

# JSON null is a null cell; in a double column the string "NaN" is NaN.
json_values <- function(col) {
  x <- unlist(lapply(col$values, function(v) {
    if (is.null(v)) {
      NA
    } else if (col$type == "double" && identical(v, "NaN")) {
      NaN
    } else {
      v
    }
  }))
  # A column of no values unlists to NULL; a column of nulls only is logical NA.
  # Arrow converts neither to a number or a string: give it the declared type.
  if (is.null(x)) {
    x <- logical(0)
  }
  if (is.logical(x) && col$type != "bool") {
    x <- switch(col$type, int32 = as.integer(x), string = as.character(x), as.double(x))
  }
  x
}

BITS <- "^0x[0-9A-Fa-f]{16}$"

# A column's Arrow array. In a double column a string "0x" + 16 hex digits is
# the double with exactly those IEEE 754 bits; such a column is built as int64
# and viewed as double, since R's own conversion turns an NA bit pattern into
# null.
column_array <- function(col) {
  type <- ARROW_TYPES[[col$type]]
  bits <- col$type == "double" &&
    any(vapply(col$values, function(v) is.character(v) && grepl(BITS, v), NA))
  if (!bits) {
    return(arrow::Array$create(json_values(col), type = type))
  }
  as_bits <- function(v) {
    if (is.null(v)) {
      return(NA_real_)
    }
    if (is.character(v) && grepl(BITS, v)) {
      hex <- substring(v, seq(3L, 17L, 2L), seq(4L, 18L, 2L))
      raw <- as.raw(strtoi(hex, 16L))
      return(readBin(raw, "double", size = 8L, endian = "big"))
    }
    as.double(if (identical(v, "NaN")) NaN else v)
  }
  x <- vapply(col$values, as_bits, 0)
  nulls <- vapply(col$values, is.null, NA)
  # integer64 stores its int64 in a double's bits: relabel, don't convert.
  class(x) <- "integer64"
  x[nulls] <- bit64::NA_integer64_
  arrow::Array$create(x, type = arrow::int64())$View(type)
}

# Splices `text` into a Parquet file just before its footer. The footer's
# offsets are absolute and its length is unchanged, so readers still read the
# file; the bytes ride along unread.
splice_before_footer <- function(path, text) {
  bytes <- readBin(path, "raw", file.size(path))
  n <- length(bytes)
  footer <- readBin(
    bytes[(n - 7L):(n - 4L)],
    "integer",
    size = 4L,
    endian = "little"
  )
  at <- n - 8L - footer
  writeBin(c(bytes[seq_len(at)], charToRaw(text), bytes[(at + 1L):n]), path)
}

# Overwrites every occurrence of `text` in the file with the bytes `hex` names,
# as many as it has: text no writer would write.
replace_bytes <- function(path, text, hex) {
  bytes <- readBin(path, "raw", file.size(path))
  to <- as.raw(strtoi(substring(hex, seq(1L, nchar(hex), 2L), seq(2L, nchar(hex), 2L)), 16L))
  at <- grepRaw(text, bytes, fixed = TRUE, all = TRUE)
  stopifnot(length(at) > 0L, length(to) == nchar(text))
  for (i in at) {
    bytes[i + seq_along(to) - 1L] <- to
  }
  writeBin(bytes, path)
}

# An entry's optional `repeat` count (base R's %||% needs R 4.4).
repeats <- function(x) if (is.null(x$`repeat`)) 1L else x$`repeat`

# Writes a case's folder description: per name, a Parquet file from typed
# columns (with optional file and column key-value metadata and bytes spliced
# before the footer), raw text, or a folder.
materialize <- function(dir, files) {
  dir.create(dir)
  for (name in names(files)) {
    spec <- files[[name]]
    path <- file.path(dir, name)
    if (isTRUE(spec$folder)) {
      dir.create(path)
    } else if (!is.null(spec$text)) {
      writeBin(charToRaw(strrep(spec$text, repeats(spec))), path)
    } else {
      # A column's `repeat` is how many times its values follow one another.
      columns <- lapply(spec$columns, function(col) {
        col$values <- rep(col$values, repeats(col))
        col
      })
      arrays <- lapply(columns, column_array)
      names(arrays) <- vapply(spec$columns, function(col) col$name, "")
      table <- do.call(arrow::Table$create, arrays)
      for (key in names(spec$metadata)) {
        table$metadata[[key]] <- spec$metadata[[key]]
      }
      schema <- table$schema
      for (i in seq_along(spec$columns)) {
        meta <- spec$columns[[i]]$metadata
        if (!is.null(meta)) {
          schema <- schema$SetField(i - 1L, schema[[i]]$WithMetadata(meta))
        }
      }
      swap <- spec$replace_bytes
      arrow::write_parquet(
        table$cast(schema),
        path,
        compression = if (is.null(swap)) "snappy" else "uncompressed"
      )
      if (!is.null(swap)) {
        replace_bytes(path, swap$text, swap$hex)
      }
      if (!is.null(spec$inner_bytes)) {
        splice_before_footer(path, spec$inner_bytes)
      }
    }
  }
}

# The source a case runs under unless it gives its own (`source`): a tree hash
# for the R gate, a commit id for the binary, so 64 hex digits fit both.
SOURCE <- "5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e"
source_of <- function(case) if (is.null(case$source)) SOURCE else case$source

case_path <- function(case_dir, path) {
  if (is.null(path)) NULL else file.path(case_dir, path)
}

# Text a candidate carries outside its column values (file and column
# metadata, spliced bytes): never in the report, never in an export.
hidden_strings <- function(files) {
  unlist(lapply(files, function(spec) {
    c(
      names(spec$metadata),
      unlist(spec$metadata),
      unlist(lapply(spec$columns, function(col) unlist(col$metadata))),
      spec$inner_bytes
    )
  }))
}

# Every string value, and every file or column name the schema does not
# declare: the author's, so never in the report.
author_strings <- function(files, schema) {
  declared <- if (!is.null(schema) && file.exists(schema)) {
    tryCatch(jsonlite::read_json(schema)$files, error = function(e) list())
  }
  declared_files <- vapply(declared, function(f) f$name, "")
  names_of <- function(cols) vapply(cols, function(col) col$name, "")
  values <- unlist(lapply(names(files), function(name) {
    spec <- files[[name]]
    want <- unlist(lapply(declared, function(f) {
      if (identical(f$name, name)) names_of(f$columns)
    }))
    c(
      if (!name %in% c(declared_files, "receipt.json")) name,
      setdiff(names_of(spec$columns), want),
      unlist(lapply(spec$columns, function(col) {
        if (col$type == "string") json_values(col)
      }))
    )
  }))
  values[!is.na(values)]
}

# Each finding as JSON text with its four keys, an absent one null, sorted: a
# report's findings as written compare equal to a case's expected ones only if
# every value has the same shape too (an object where a name goes differs).
finding_texts <- function(findings) {
  keys <- c("file", "column", "position", "rule")
  sort(vapply(
    findings,
    function(f) {
      full <- lapply(keys, function(k) f[[k]])
      names(full) <- keys
      as.character(jsonlite::toJSON(full, auto_unbox = TRUE, null = "null"))
    },
    ""
  ))
}

# The gate under test: "R" (export_gate.R) or the path of a reg-export-gate
# binary. Gives "pass" or the refusal code.
run_gate <- function(
  gate_bin,
  staging,
  output,
  schema,
  policy,
  source,
  baseline = NULL
) {
  if (identical(gate_bin, "R")) {
    return(tryCatch(
      {
        utils::capture.output(gate$export_gate(
          staging,
          output,
          schema,
          policy,
          source,
          baseline = baseline$folder,
          baseline_receipt = baseline$receipt
        ))
        "pass"
      },
      export_gate_refusal = function(e) e$code
    ))
  }
  args <- c("check", "--staging", staging, "--output", output, "--source", source)
  if (!is.null(schema)) {
    args <- c(args, "--schema", schema)
  }
  if (!is.null(policy)) {
    args <- c(args, "--policy", policy)
  }
  if (!is.null(baseline)) {
    args <- c(
      args,
      "--baseline",
      baseline$folder,
      "--baseline-receipt",
      baseline$receipt
    )
  }
  line <- system2(gate_bin, shQuote(args), stdout = TRUE, stderr = FALSE)
  # A refusal exits non-zero, which system2() records as an attribute.
  sub("^refused: ", "", as.vector(line))
}

# The case's approved export: its `candidate` passed through the same gate
# (under its own `schema` and `policy`, else the case's) into `baseline/`,
# beside the case's output, so the two runs share one diagnostics folder and a
# refused case shows that no earlier review is left there. `tamper` names a
# file that then gets one byte more. Hashes differ between the gates, so the
# receipt named is the one this gate wrote.
make_baseline <- function(gate_bin, root, case_dir, spec, schema, policy) {
  staging <- file.path(root, "baseline-staging")
  folder <- file.path(root, "baseline")
  materialize(staging, spec$candidate)
  own <- function(path, default) {
    if (is.null(path)) default else file.path(case_dir, path)
  }
  code <- suppressWarnings(run_gate(
    gate_bin,
    staging,
    folder,
    own(spec$schema, schema),
    own(spec$policy, policy),
    SOURCE
  ))
  if (!identical(code, "pass")) {
    got <- if (length(code) == 0L) "<empty>" else paste(code, collapse = ",")
    stop(sprintf("baseline run refused (gate=%s, code=%s)", gate_bin, got))
  }
  receipt <- unname(tools::sha256sum(file.path(folder, "receipt.json")))
  if (!is.null(spec$tamper)) {
    path <- file.path(folder, spec$tamper)
    writeBin(c(read_raw(path), as.raw(0L)), path)
  }
  list(folder = folder, receipt = receipt)
}

run_case <- function(name, gate_bin = "R") {
  case_dir <- file.path(cases_dir, name)
  case <- jsonlite::read_json(file.path(case_dir, "case.json"))
  root <- tempfile("gate-")
  dir.create(root)
  ok <- FALSE
  on.exit(if (!ok) unlink(root, recursive = TRUE), add = TRUE)
  staging <- file.path(root, "staging")
  output <- file.path(root, "output")
  materialize(staging, case$candidate)
  if (!is.null(case$output_before)) {
    materialize(output, case$output_before)
  }
  schema <- case_path(case_dir, case$schema)
  policy <- case_path(case_dir, case$policy)
  baseline <- if (!is.null(case$baseline)) {
    make_baseline(gate_bin, root, case_dir, case$baseline, schema, policy)
  }
  staged <- file_hashes(staging)
  code <- suppressWarnings(
    run_gate(gate_bin, staging, output, schema, policy, source_of(case), baseline)
  )
  report_path <- file.path(root, ".diagnostics", "export_gate_report.json")
  review_path <- file.path(root, ".diagnostics", "export_gate_review.json")
  if (!file.exists(report_path)) {
    got <- if (length(code) == 0L) "<empty>" else paste(code, collapse = ",")
    stop(sprintf(
      "gate did not write report %s (gate=%s, code=%s)",
      basename(report_path), gate_bin, got
    ))
  }
  res <- list(
    root = root,
    case = case,
    code = code,
    staging = staging,
    staged = staged,
    output = output,
    schema = schema,
    policy = policy,
    baseline = baseline,
    review_path = review_path,
    report = jsonlite::read_json(report_path),
    report_text = readChar(report_path, file.size(report_path), useBytes = TRUE)
  )
  ok <- TRUE
  res
}

listing <- function(dir) {
  sort(list.files(dir, all.files = TRUE, no.. = TRUE, include.dirs = TRUE))
}

read_raw <- function(path) readBin(path, "raw", file.size(path))

# The MD5 of each file in `dir` (folders skipped), to show it was left as it was.
file_hashes <- function(dir) {
  paths <- file.path(dir, listing(dir))
  tools::md5sum(paths[!dir.exists(paths)])
}

# Named lists with their names sorted, at every depth: the JSON's key order
# is not compared.
canonical <- function(x) {
  if (!is.list(x)) {
    return(x)
  }
  if (!is.null(names(x))) {
    x <- x[order(names(x))]
  }
  lapply(x, canonical)
}

# The review is exactly its golden: the case's `expect.review` (its baseline
# state, with the receipt the runner named, and its files, each with no flags
# unless it gives them), or, with no `expect.review`, no baseline and every row
# of every file new and unflagged. Its receipt is the hash of the export's
# receipt as it landed. The golden holds row numbers, schema column names,
# flag codes and hashes only, so no value can ride in it.
expect_review <- function(run, gate_bin, declared) {
  expect_true(file.exists(run$review_path))
  want <- run$case$expect$review
  files <- if (is.null(want)) {
    lapply(declared, function(name) {
      path <- file.path(run$output, name)
      n <- arrow::read_parquet(path, as_data_frame = FALSE)$num_rows
      list(
        name = name,
        status = "new",
        new = as.list(seq_len(n)),
        changed = list(),
        removed = list(),
        flags = list()
      )
    })
  } else {
    # A file the case gives without flags has none.
    lapply(want$files, function(f) {
      if (is.null(f$flags)) f$flags <- list()
      f
    })
  }
  golden <- list(
    format = "reg-export-gate/review",
    format_version = 3L,
    gate = list(
      implementation = if (gate_bin == "R") "R" else "rust",
      version = gate_version(gate_bin)
    ),
    receipt = unname(tools::sha256sum(file.path(run$output, "receipt.json"))),
    baseline = if (!is.null(want$baseline)) {
      c(list(receipt = run$baseline$receipt), want$baseline)
    },
    files = files
  )
  json <- jsonlite::toJSON(golden, auto_unbox = TRUE, null = "null")
  expect_identical(
    canonical(jsonlite::read_json(run$review_path)),
    canonical(jsonlite::parse_json(json))
  )
}

# The report's caps and files, held to what the case's own files give: the
# policy's caps (else the defaults), each staged file's size on disk, and on a
# pass each exported file's size and rows; and the report's shape, exactly, so
# its string-value scan (expect_case) misses nothing: its keys, its findings'
# keys, and every size or count a JSON number or null. Fails if a gate reports
# the default caps under a raised policy, a size or row count other than the
# files', or anything but a count where a count goes.
expect_sizes <- function(run) {
  expect <- run$case$expect
  report <- run$report
  passed <- identical(expect$result, "pass")
  count <- function(v) {
    is.numeric(v) && length(v) == 1L && !is.na(v) && v >= 0 && v == floor(v)
  }
  count_or_null <- function(v) is.null(v) || count(v)
  is_list_of <- function(x) is.list(x) && is.null(names(x))
  expect_setequal(
    names(report),
    c("gate_version", "result", "code", "findings", "caps", "files")
  )
  expect_true(is_list_of(report$findings), label = "report findings an array")
  for (f in report$findings) {
    expect_setequal(names(f), c("file", "column", "position", "rule"))
    expect_true(count_or_null(f$position), label = "finding position")
  }
  policy <- if (!is.null(run$policy) && file.exists(run$policy)) {
    tryCatch(jsonlite::read_json(run$policy), error = function(e) list())
  } else {
    list()
  }
  or <- function(x, default) if (is.numeric(x) && length(x) == 1L) x else default
  caps <- list(
    max_file_bytes = or(policy$max_file_bytes, 8 * 1024 * 1024),
    max_rows = or(policy$max_rows, 100000)
  )
  same_caps <- is.list(report$caps) &&
    setequal(names(report$caps), names(caps)) &&
    all(vapply(report$caps, count, NA)) &&
    identical(as.numeric(unlist(report$caps[names(caps)])), as.numeric(unlist(caps)))
  # The policy loads before every step but setup's own.
  if (passed || !identical(expect$code, "setup")) {
    expect_true(same_caps, label = "report caps")
  } else {
    expect_true(is.null(report$caps) || same_caps, label = "report caps")
  }
  expect_true(is_list_of(report$files), label = "report files an array")
  if (!passed && expect$code %in% c("setup", "inventory")) {
    expect_length(report$files, 0L)
    return(invisible())
  }
  declared <- vapply(jsonlite::read_json(run$schema)$files, function(f) f$name, "")
  expect_identical(
    vapply(report$files, function(f) if (is.character(f$file)) f$file else "", ""),
    declared
  )
  for (entry in report$files) {
    expect_setequal(names(entry), c("file", "staged_bytes", "rows", "written_bytes"))
    expect_equal(entry$staged_bytes, file.size(file.path(run$staging, entry$file)))
    expect_true(count_or_null(entry$rows), label = "report rows")
    expect_true(count_or_null(entry$written_bytes), label = "report written_bytes")
    if (passed) {
      path <- file.path(run$output, entry$file)
      expect_equal(entry$written_bytes, file.size(path))
      expect_equal(entry$rows, arrow::ParquetFileReader$create(path)$num_rows)
    }
  }
}

expect_case <- function(name, gate_bin = "R") {
  run <- run_case(name, gate_bin)
  expect <- run$case$expect
  # Searched in the report's string values: its keys are the format's, held
  # by expect_sizes(), and one of them can hold a short author string by
  # chance (`staged_bytes`, "age").
  report_strings <- unlist(rapply(run$report, function(x) x, classes = "character", how = "unlist"))
  for (value in c(
    author_strings(run$case$candidate, run$schema),
    hidden_strings(run$case$candidate)
  )) {
    expect_false(any(grepl(value, report_strings, fixed = TRUE)), label = value)
  }
  # A check-only truth (a sentinel) reaches no report, as text.
  sentinels <- as.numeric(unlist(run$case$sentinels))
  for (n in sentinels) {
    expect_false(grepl(sprintf("%.0f", n), run$report_text, fixed = TRUE))
    if (file.exists(run$review_path)) {
      review <- read_raw(run$review_path)
      expect_length(grepRaw(sprintf("%.0f", n), review, fixed = TRUE), 0L)
    }
  }
  expect_sizes(run)
  # Pass or refusal, staging is left as it was.
  expect_identical(listing(run$staging), sort(names(run$case$candidate)))
  expect_identical(
    file_hashes(run$staging),
    run$staged
  )
  if (expect$result == "refused") {
    expect_identical(run$code, expect$code)
    expect_identical(run$report$gate_version, gate_version(gate_bin))
    expect_identical(run$report$result, "refused")
    expect_identical(run$report$code, expect$code)
    expect_false(file.exists(run$review_path))
    expect_identical(
      finding_texts(run$report$findings),
      finding_texts(expect$findings)
    )
    if (identical(expect$output, "unchanged")) {
      expect_identical(listing(run$output), sort(names(run$case$output_before)))
    } else {
      expect_false(file.exists(run$output))
    }
    return(invisible())
  }
  expect_identical(run$code, "pass")
  expect_identical(run$report$gate_version, gate_version(gate_bin))
  expect_identical(run$report$result, "pass")
  expect_null(run$report$code)
  expect_length(run$report$findings, 0L)
  declared <- vapply(
    jsonlite::read_json(run$schema)$files,
    function(f) f$name,
    ""
  )
  expect_identical(listing(run$output), sort(c(declared, "receipt.json")))
  expect_review(run, gate_bin, declared)
  # Each exported file holds exactly the schema's published columns (less its
  # check-only and review-flag ones), and no file the gate wrote holds a sentinel, as decimal text or as
  # little-endian int64 bytes.
  exported <- lapply(jsonlite::read_json(run$schema)$files, function(f) {
    cols <- Filter(function(col) !col$role %in% c("check_only", "review_flag"), f$columns)
    vapply(cols, function(col) col$name, "")
  })
  names(exported) <- declared
  for (file in c(declared, "receipt.json")) {
    bytes <- read_raw(file.path(run$output, file))
    for (n in sentinels) {
      expect_length(grepRaw(sprintf("%.0f", n), bytes, fixed = TRUE), 0L)
      expect_length(grepRaw(as.raw(floor(n / 256^(0:7)) %% 256), bytes, fixed = TRUE), 0L)
    }
  }
  for (file in declared) {
    table <- arrow::read_parquet(file.path(run$output, file), as_data_frame = FALSE)
    expect_identical(names(table), exported[[file]])
  }
  # The export holds the checked data only: no key-value metadata and none of
  # the bytes the candidate carried beside its values.
  for (file in declared) {
    path <- file.path(run$output, file)
    bytes <- read_raw(path)
    for (value in hidden_strings(run$case$candidate)) {
      expect_length(grepRaw(value, bytes, fixed = TRUE), 0L)
    }
    table <- arrow::read_parquet(path, as_data_frame = FALSE)
    expect_length(table$metadata, 0L)
    for (field in table$schema$fields) {
      expect_false(field$HasMetadata)
    }
  }
  # The receipt's hashes are those of the files as they landed, recomputed here.
  receipt_path <- file.path(run$output, "receipt.json")
  receipt <- jsonlite::read_json(receipt_path)
  expect_identical(
    names(receipt),
    c("format", "format_version", "gate", "schema", "policy", "source", "files")
  )
  # The source the gate was given: MONA's tree hash, the runner's commit.
  expect_identical(
    receipt$source,
    if (gate_bin == "R") list(tree = source_of(run$case)) else list(commit = source_of(run$case))
  )
  # Each gate records its own version (the R gate's EXPORT_GATE_VERSION, or the
  # Rust binary's --version, which can advance on a Rust-only dependency bump).
  expect_identical(receipt$gate$version, gate_version(gate_bin))
  expect_identical(
    receipt$schema$sha256,
    unname(tools::sha256sum(run$schema))
  )
  expect_identical(
    receipt$policy$sha256,
    unname(tools::sha256sum(run$policy))
  )
  expect_identical(vapply(receipt$files, function(f) f$name, ""), declared)
  expect_identical(
    vapply(receipt$files, function(f) f$sha256, ""),
    unname(tools::sha256sum(file.path(run$output, declared)))
  )
  # Its suppressions are the case's `expect.suppressed` (none where absent).
  expect_identical(receipt$format_version, 4L)
  for (f in receipt$files) {
    want <- run$case$expect$suppressed[[f$name]]
    expect_identical(f$suppressed, if (is.null(want)) list() else want, label = f$name)
  }
  expect_export(run)
  # Deterministic: a second run over the same candidate writes the same bytes.
  again <- run_case(name, gate_bin)
  expect_identical(
    read_raw(file.path(again$output, "receipt.json")),
    read_raw(receipt_path)
  )
}

# An expected double: a JSON number, or "0x" and 16 hex digits for exactly
# those IEEE 754 bits (a value R's own parser would not read exactly).
expected_double <- function(v) {
  if (is.character(v) && grepl(BITS, v)) {
    hex <- substring(v, seq(3L, 17L, 2L), seq(4L, 18L, 2L))
    return(readBin(as.raw(strtoi(hex, 16L)), "double", size = 8L, endian = "big"))
  }
  as.double(v)
}

# The values the gate wrote: per file and column in `expect.export`, exactly
# those values (a double compared by its bits, through identical()).
expect_export <- function(run) {
  for (file in names(run$case$expect$export)) {
    table <- arrow::read_parquet(file.path(run$output, file), as_data_frame = FALSE)
    for (column in names(run$case$expect$export[[file]])) {
      want <- run$case$expect$export[[file]][[column]]
      got <- table[[column]]
      nulls <- as.vector(arrow::call_function("is_null", got))
      expect_identical(nulls, vapply(want, is.null, NA), label = paste(file, column))
      values <- if (got$type$ToString() == "double") {
        as.vector(got)
      } else {
        as.double(as.vector(got$cast(arrow::float64())))
      }
      expect_identical(
        values[!nulls],
        vapply(Filter(Negate(is.null), want), expected_double, 0),
        label = paste(file, column)
      )
    }
  }
}
