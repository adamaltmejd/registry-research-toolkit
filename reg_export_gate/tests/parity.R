#!/usr/bin/env Rscript
# Cross-gate parity check: runs the R gate (export_gate.R) and the Rust binary
# (reg-export-gate) over every case in reg_export_gate/tests/cases/ and checks
# that they agree directly (and against case.json, the oracle) on:
#   - outcome (pass or refusal) and refusal category code;
#   - located findings (file, column, position, rule) and report caps/files;
#   - on a pass: output file listing, every published Parquet file's schema,
#     Arrow types, row count, null validity and exact cell values across ALL
#     columns (not only the subset listed in case.json's expect.export), the
#     receipt (modulo the design-documented cross-gate fields: implementation,
#     version, source key tree vs commit, and per-file Parquet sha256), and the
#     review (modulo implementation, version and receipt hashes);
#   - source-hash over tests/source-hash.json.
#
# Raw Parquet bytes differ between R's arrow (which always writes ARROW:schema
# and its own created_by) and arrow-rs (which omits ARROW:schema); per-gate
# byte-identical determinism is asserted in each side's corpus suite
# (reg_export_gate/DESIGN.md, "The export is a rewrite" and "Review").
#
# Fails if export_gate.R and reg-export-gate diverge on any corpus case, skip a
# case, disagree on any located error code, write different published values in
# any column (including unlisted columns), or emit differing receipts/reviews.

args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 1L || !nzchar(args[[1L]])) {
  stop("usage: Rscript reg_export_gate/tests/parity.R <path-to-reg-export-gate>")
}
gate_bin <- normalizePath(args[[1L]], mustWork = TRUE)

script_dir <- function() {
  full <- commandArgs(FALSE)
  file_arg <- sub("^--file=", "", full[grepl("^--file=", full)])
  if (!length(file_arg)) {
    stop("parity.R must be invoked with Rscript")
  }
  dirname(normalizePath(file_arg[[1L]], mustWork = TRUE))
}

tests_dir <- script_dir()
h <- new.env(parent = globalenv())
h$gate_dir <- normalizePath(file.path(tests_dir, ".."), mustWork = TRUE)
sys.source(file.path(tests_dir, "testthat", "helper-gate.R"), envir = h)

# Concatenates a ChunkedArray into one Array of its declared type.
concat_column <- function(col) {
  if (length(col$chunks) == 0L) {
    return(arrow::Array$create(logical(0))$cast(col$type))
  }
  do.call(arrow::concat_arrays, c(col$chunks, list(type = col$type)))
}

# Exact value tokens for non-null elements of an exported Arrow column, avoiding
# R's int32/float64 narrowing (int64 via decimal text, double via IEEE 754 bits,
# date32 via day integer).
column_tokens <- function(col) {
  arr <- concat_column(col)
  nulls <- as.vector(arrow::call_function("is_null", arr))
  type_str <- arr$type$ToString()
  vals <- switch(
    type_str,
    double = as.vector(arr$View(arrow::int64())$cast(arrow::utf8())),
    int64 = as.vector(arr$cast(arrow::utf8())),
    `date32[day]` = as.vector(arr$cast(arrow::int32())),
    as.vector(arr)
  )
  list(type = type_str, nulls = nulls, non_null = vals[!nulls])
}

# Compares two exported Parquet files cell-by-cell across every column.
compare_parquet <- function(r_path, rust_path, file_name) {
  diffs <- character(0)
  r_tbl <- arrow::read_parquet(r_path, as_data_frame = FALSE)
  rust_tbl <- arrow::read_parquet(rust_path, as_data_frame = FALSE)
  if (!identical(names(r_tbl), names(rust_tbl))) {
    return(sprintf(
      "%s: columns differ (R=[%s], rust=[%s])",
      file_name,
      paste(names(r_tbl), collapse = ","),
      paste(names(rust_tbl), collapse = ",")
    ))
  }
  if (!identical(r_tbl$num_rows, rust_tbl$num_rows)) {
    return(sprintf(
      "%s: row count differs (R=%d, rust=%d)",
      file_name,
      r_tbl$num_rows,
      rust_tbl$num_rows
    ))
  }
  for (col in names(r_tbl)) {
    r_col <- column_tokens(r_tbl[[col]])
    rust_col <- column_tokens(rust_tbl[[col]])
    if (!identical(r_col$type, rust_col$type)) {
      diffs <- c(diffs, sprintf(
        "%s.%s: Arrow type differs (R=%s, rust=%s)",
        file_name, col, r_col$type, rust_col$type
      ))
      next
    }
    if (!identical(r_col$nulls, rust_col$nulls)) {
      bad <- which(r_col$nulls != rust_col$nulls)[[1L]]
      diffs <- c(diffs, sprintf(
        "%s.%s: null validity differs at row %d (R=%s, rust=%s)",
        file_name, col, bad, r_col$nulls[[bad]], rust_col$nulls[[bad]]
      ))
      next
    }
    if (!identical(r_col$non_null, rust_col$non_null)) {
      bad_idx <- which(r_col$non_null != rust_col$non_null)[[1L]]
      row_num <- which(!r_col$nulls)[[bad_idx]]
      diffs <- c(diffs, sprintf(
        "%s.%s: value differs at row %d (R=%s, rust=%s)",
        file_name, col, row_num,
        as.character(r_col$non_null[[bad_idx]]),
        as.character(rust_col$non_null[[bad_idx]])
      ))
    }
  }
  diffs
}

# Normalizes only the receipt fields the design specifies differ between R and
# Rust: gate.{implementation,version}, source.{tree vs commit} (after checking
# the hex value agrees), and files[*].sha256 (after checking each matches its
# own written Parquet bytes).
normalize_receipt <- function(receipt) {
  receipt$gate <- NULL
  receipt$source <- NULL
  receipt$files <- lapply(receipt$files, function(f) {
    f$sha256 <- NULL
    f
  })
  receipt
}

# Normalizes only the review fields that depend on gate identity or Parquet
# bytes: gate.{implementation,version}, receipt, and baseline.receipt.
normalize_review <- function(review) {
  review$gate <- NULL
  review$receipt <- NULL
  if (!is.null(review$baseline)) {
    review$baseline$receipt <- NULL
  }
  review
}

# Report files less written_bytes (which differs because Parquet bytes differ
# between R's arrow and arrow-rs).
report_files_without_written <- function(files) {
  lapply(files, function(f) {
    f$written_bytes <- NULL
    f
  })
}

r_ver <- h$gate_version("R")
rust_ver <- h$gate_version(gate_bin)

cases <- sort(list.dirs(h$cases_dir, full.names = FALSE, recursive = FALSE))
if (length(cases) == 0L) {
  stop("no corpus cases found in ", h$cases_dir)
}

failures <- character(0)

for (name in cases) {
  case_dir <- file.path(h$cases_dir, name)
  case <- jsonlite::read_json(file.path(case_dir, "case.json"))
  case_diffs <- character(0)

  if (!is.null(case$gate_min)) {
    min_ver <- package_version(case$gate_min)
    if (min_ver > package_version(r_ver)) {
      case_diffs <- c(case_diffs, sprintf(
        "R gate %s lags case gate_min %s", r_ver, case$gate_min
      ))
    }
    if (min_ver > package_version(rust_ver)) {
      case_diffs <- c(case_diffs, sprintf(
        "Rust gate %s lags case gate_min %s", rust_ver, case$gate_min
      ))
    }
  }
  if (length(case_diffs)) {
    failures <- c(failures, paste0(name, ": ", case_diffs))
    next
  }

  r_run <- h$run_case(name, "R")
  rust_run <- h$run_case(name, gate_bin)
  on.exit(unlink(c(r_run$root, rust_run$root), recursive = TRUE), add = TRUE)

  # 1. Outcome and category code (against each other and the corpus oracle).
  want_code <- if (identical(case$expect$result, "pass")) "pass" else case$expect$code
  if (!identical(r_run$code, rust_run$code)) {
    case_diffs <- c(case_diffs, sprintf(
      "outcome differs (R=%s, rust=%s, oracle=%s)",
      r_run$code, rust_run$code, want_code
    ))
  } else if (!identical(r_run$code, want_code)) {
    case_diffs <- c(case_diffs, sprintf(
      "both gates gave %s, oracle expects %s", r_run$code, want_code
    ))
  }

  if (!identical(r_run$report$result, rust_run$report$result) ||
      !identical(r_run$report$code, rust_run$report$code)) {
    case_diffs <- c(case_diffs, sprintf(
      "report result/code differs (R=%s/%s, rust=%s/%s)",
      r_run$report$result, as.character(r_run$report$code),
      rust_run$report$result, as.character(rust_run$report$code)
    ))
  }

  # 2. Located error codes (findings).
  r_findings <- h$finding_texts(r_run$report$findings)
  rust_findings <- h$finding_texts(rust_run$report$findings)
  if (!identical(r_findings, rust_findings)) {
    case_diffs <- c(case_diffs, sprintf(
      "findings differ:\n    R:    %s\n    rust: %s",
      paste(r_findings, collapse = ", "),
      paste(rust_findings, collapse = ", ")
    ))
  }
  if (identical(case$expect$result, "refused")) {
    oracle_findings <- h$finding_texts(case$expect$findings)
    if (!identical(r_findings, oracle_findings)) {
      case_diffs <- c(case_diffs, "findings disagree with case.json oracle")
    }
  }

  # 3. Report caps and staged file metadata (excluding written_bytes).
  if (!identical(h$canonical(r_run$report$caps), h$canonical(rust_run$report$caps))) {
    case_diffs <- c(case_diffs, "report caps differ")
  }
  if (!identical(
    h$canonical(report_files_without_written(r_run$report$files)),
    h$canonical(report_files_without_written(rust_run$report$files))
  )) {
    case_diffs <- c(case_diffs, sprintf(
      "report files (staged_bytes/rows) differ:\n    R:    %s\n    rust: %s",
      jsonlite::toJSON(report_files_without_written(r_run$report$files), auto_unbox = TRUE, null = "null"),
      jsonlite::toJSON(report_files_without_written(rust_run$report$files), auto_unbox = TRUE, null = "null")
    ))
  }

  # 4. Refusal vs pass artifacts.
  if (identical(r_run$code, "pass") && identical(rust_run$code, "pass")) {
    r_list <- h$listing(r_run$output)
    rust_list <- h$listing(rust_run$output)
    if (!identical(r_list, rust_list)) {
      case_diffs <- c(case_diffs, sprintf(
        "output listing differs (R=[%s], rust=[%s])",
        paste(r_list, collapse = ","),
        paste(rust_list, collapse = ",")
      ))
    } else {
      data_files <- setdiff(r_list, "receipt.json")
      for (f in data_files) {
        case_diffs <- c(case_diffs, compare_parquet(
          file.path(r_run$output, f),
          file.path(rust_run$output, f),
          f
        ))
      }

      # Receipt parity: exact key order, valid per-gate hashes, same source id,
      # identical schema/policy/suppressions.
      r_rec <- jsonlite::read_json(file.path(r_run$output, "receipt.json"))
      rust_rec <- jsonlite::read_json(file.path(rust_run$output, "receipt.json"))
      if (!identical(names(r_rec), names(rust_rec))) {
        case_diffs <- c(case_diffs, sprintf(
          "receipt top-level keys/order differ (R=[%s], rust=[%s])",
          paste(names(r_rec), collapse = ","),
          paste(names(rust_rec), collapse = ",")
        ))
      }
      if (!identical(r_rec$source$tree, rust_rec$source$commit)) {
        case_diffs <- c(case_diffs, sprintf(
          "receipt source id differs (R tree=%s, rust commit=%s)",
          as.character(r_rec$source$tree),
          as.character(rust_rec$source$commit)
        ))
      }
      if (!identical(r_rec$gate$implementation, "R") ||
          !identical(rust_rec$gate$implementation, "rust")) {
        case_diffs <- c(case_diffs, "receipt gate.implementation unexpected")
      }
      if (!identical(
        vapply(r_rec$files, `[[`, "", "sha256"),
        unname(tools::sha256sum(file.path(r_run$output, vapply(r_rec$files, `[[`, "", "name"))))
      )) {
        case_diffs <- c(case_diffs, "R receipt file sha256 mismatch")
      }
      if (!identical(
        vapply(rust_rec$files, `[[`, "", "sha256"),
        unname(tools::sha256sum(file.path(rust_run$output, vapply(rust_rec$files, `[[`, "", "name"))))
      )) {
        case_diffs <- c(case_diffs, "Rust receipt file sha256 mismatch")
      }
      r_norm <- normalize_receipt(r_rec)
      rust_norm <- normalize_receipt(rust_rec)
      if (!identical(r_norm, rust_norm)) {
        case_diffs <- c(case_diffs, sprintf(
          "receipt differs (modulo gate/source/sha256):\n    R:    %s\n    rust: %s",
          jsonlite::toJSON(r_norm, auto_unbox = TRUE, null = "null"),
          jsonlite::toJSON(rust_norm, auto_unbox = TRUE, null = "null")
        ))
      }

      # Review parity (modulo gate identity and receipt hashes).
      if (!file.exists(r_run$review_path) || !file.exists(rust_run$review_path)) {
        case_diffs <- c(case_diffs, "missing export_gate_review.json on pass")
      } else {
        r_rev <- normalize_review(jsonlite::read_json(r_run$review_path))
        rust_rev <- normalize_review(jsonlite::read_json(rust_run$review_path))
        if (!identical(h$canonical(r_rev), h$canonical(rust_rev))) {
          case_diffs <- c(case_diffs, sprintf(
            "review differs:\n    R:    %s\n    rust: %s",
            jsonlite::toJSON(r_rev, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(rust_rev, auto_unbox = TRUE, null = "null")
          ))
        }
      }
    }
  } else if (!identical(r_run$code, "pass") && !identical(rust_run$code, "pass")) {
    if (file.exists(r_run$output) != file.exists(rust_run$output)) {
      case_diffs <- c(case_diffs, sprintf(
        "output existence on refusal differs (R=%s, rust=%s)",
        file.exists(r_run$output), file.exists(rust_run$output)
      ))
    } else if (file.exists(r_run$output) &&
               !identical(h$listing(r_run$output), h$listing(rust_run$output))) {
      case_diffs <- c(case_diffs, "unchanged output listing differs on refusal")
    }
    if (file.exists(r_run$review_path) || file.exists(rust_run$review_path)) {
      case_diffs <- c(case_diffs, "review file written on refusal")
    }
  }

  unlink(c(r_run$root, rust_run$root), recursive = TRUE)
  if (length(case_diffs)) {
    failures <- c(failures, paste0(name, ": ", case_diffs))
  }
}

# Source-hash parity over the shared fixture.
fixture <- jsonlite::read_json(file.path(tests_dir, "source-hash.json"))
src_root <- tempfile("parity-source-")
for (fname in names(fixture$files)) {
  p <- file.path(src_root, fname)
  dir.create(dirname(p), recursive = TRUE, showWarnings = FALSE)
  writeBin(charToRaw(fixture$files[[fname]]), p)
}
src_paths <- unlist(fixture$paths)
r_src_hash <- h$gate$source_hash(src_root, src_paths)
rust_src_hash <- system2(gate_bin, shQuote(c("source-hash", src_root, src_paths)), stdout = TRUE)
unlink(src_root, recursive = TRUE)
if (!identical(r_src_hash, fixture$sha256) || !identical(rust_src_hash, fixture$sha256)) {
  failures <- c(failures, sprintf(
    "source-hash: differs (R=%s, rust=%s, oracle=%s)",
    r_src_hash, paste(rust_src_hash, collapse = ""), fixture$sha256
  ))
}

if (length(failures)) {
  cat(sprintf(
    "gate parity FAILED: %d disagreement(s) across %d cases (R %s vs rust %s)\n",
    length(failures), length(cases), r_ver, rust_ver
  ), file = stderr())
  for (msg in failures) {
    cat("  - ", msg, "\n", sep = "", file = stderr())
  }
  quit(status = 1L)
}

cat(sprintf(
  "gate parity passed: %d cases + source-hash compared, 0 disagreements (R %s vs rust %s)\n",
  length(cases), r_ver, rust_ver
))
