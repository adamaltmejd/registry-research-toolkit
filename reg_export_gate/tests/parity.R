#!/usr/bin/env Rscript
# Cross-gate parity check: runs the R gate (export_gate.R) and the Rust binary
# (reg-export-gate) over every case in reg_export_gate/tests/cases/ and checks
# that they agree directly (and against case.json and the case schema, the
# oracles) on:
#   - outcome (pass or refusal) and refusal category code;
#   - located findings (file, column, position, rule) and report caps/files;
#   - on a pass: output file listing, every published Parquet file's schema,
#     Arrow types against the schema type mapping (integer -> int64, etc.),
#     row count, null validity and exact cell values across ALL columns (not
#     only the subset listed in case.json's expect.export), unchanged dimension
#     values against the staged fixture, the receipt (validating each gate
#     object against its implementation/version and each source object against
#     its case id before normalising gate/source/per-file Parquet sha256), and
#     the review (validating each gate object before normalising gate and
#     receipt hashes).
#
# Raw Parquet bytes differ between R's arrow (which always writes ARROW:schema
# and its own created_by) and arrow-rs (which omits ARROW:schema); per-gate
# byte-identical determinism is asserted in each side's corpus suite
# (reg_export_gate/DESIGN.md, "The export is a rewrite" and "Review").
#
# Fails if export_gate.R and reg-export-gate diverge on any corpus case, skip a
# case, disagree on any located error code, write wrong Arrow types or differing
# published values (including unlisted columns and unchanged dimensions), or
# emit differing or malformed receipts/reviews.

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

# Schema type -> exported Arrow type (reg_export_gate/DESIGN.md, "The export is a rewrite").
SCHEMA_EXPORT_TYPES <- c(
  integer = "int64",
  double = "double",
  string = "string",
  boolean = "bool",
  date = "date32[day]"
)
SCHEMA_EXPORT_ARROW <- list(
  integer = function() arrow::int64(),
  double = function() arrow::float64(),
  string = function() arrow::utf8(),
  boolean = function() arrow::boolean(),
  date = function() arrow::date32()
)

# Renders any value (including NULL, length-0, NA, empty string, vectors) as a
# single non-empty character string so sprintf() can never drop a failure.
fmt_val <- function(x) {
  if (is.null(x)) {
    return("<null>")
  }
  if (length(x) == 0L) {
    return("<empty>")
  }
  if (length(x) > 1L) {
    return(paste0("[", paste(vapply(as.list(x), fmt_val, ""), collapse = ", "), "]"))
  }
  if (is.na(x)) {
    return("<NA>")
  }
  s <- as.character(x)[[1L]]
  if (!nzchar(s)) {
    return("<empty-string>")
  }
  s
}

# Records a scalar failure first, then replaces it with formatted details only
# if formatting succeeds and produces a length-1 non-empty string. A NULL or
# empty value in a detail formatter can therefore never silence a disagreement.
record_diff <- function(diffs, label, detail_fn = NULL) {
  idx <- length(diffs) + 1L
  diffs[[idx]] <- label
  if (!is.null(detail_fn)) {
    detail <- tryCatch(detail_fn(), error = function(e) NULL)
    if (is.character(detail) && length(detail) == 1L && !is.na(detail) && nzchar(detail)) {
      diffs[[idx]] <- detail
    }
  }
  diffs
}

# Tags an error with the failing operation name so the loop boundary always
# reports both the case name and the operation that failed.
run_step <- function(op, expr) {
  tryCatch(
    expr,
    error = function(e) {
      if (inherits(e, "parity_step_error")) {
        stop(e)
      }
      stop(structure(
        class = c("parity_step_error", "error", "condition"),
        list(
          message = sprintf("%s: %s", op, conditionMessage(e)),
          call = NULL,
          op = op
        )
      ))
    }
  )
}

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
column_tokens <- function(col, cast_to = NULL) {
  arr <- concat_column(col)
  if (!is.null(cast_to) && !arr$type$Equals(cast_to)) {
    arr <- arr$cast(cast_to)
  }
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

# Compares two exported Parquet files cell-by-cell across every column, checks
# every published column's Arrow type against the schema mapping, and checks
# unchanged dimension values against the staged fixture.
compare_parquet <- function(r_path, rust_path, staged_path, file_spec) {
  file_name <- file_spec$name
  diffs <- character(0)
  r_tbl <- run_step(
    sprintf("read R Parquet %s", file_name),
    arrow::read_parquet(r_path, as_data_frame = FALSE)
  )
  rust_tbl <- run_step(
    sprintf("read Rust Parquet %s", file_name),
    arrow::read_parquet(rust_path, as_data_frame = FALSE)
  )
  staged_tbl <- run_step(
    sprintf("read staged Parquet %s", file_name),
    arrow::read_parquet(staged_path, as_data_frame = FALSE)
  )
  pub_specs <- Filter(
    function(col) !col$role %in% c("check_only", "review_flag"),
    file_spec$columns
  )
  want_cols <- vapply(pub_specs, `[[`, "", "name")

  if (!identical(names(r_tbl), names(rust_tbl))) {
    return(record_diff(diffs, sprintf("%s: columns differ", file_name), function() {
      sprintf(
        "%s: columns differ (R=[%s], rust=[%s])",
        file_name,
        paste(names(r_tbl), collapse = ","),
        paste(names(rust_tbl), collapse = ",")
      )
    }))
  }
  if (!identical(names(r_tbl), want_cols)) {
    return(record_diff(diffs, sprintf("%s: columns differ from schema", file_name), function() {
      sprintf(
        "%s: columns differ from schema (got=[%s], schema=[%s])",
        file_name,
        paste(names(r_tbl), collapse = ","),
        paste(want_cols, collapse = ",")
      )
    }))
  }
  if (!identical(r_tbl$num_rows, rust_tbl$num_rows)) {
    return(record_diff(diffs, sprintf("%s: row count differs", file_name), function() {
      sprintf(
        "%s: row count differs (R=%s, rust=%s)",
        file_name,
        fmt_val(r_tbl$num_rows),
        fmt_val(rust_tbl$num_rows)
      )
    }))
  }
  if (!identical(r_tbl$num_rows, staged_tbl$num_rows)) {
    return(record_diff(diffs, sprintf("%s: row count differs from staged fixture", file_name), function() {
      sprintf(
        "%s: row count differs from staged fixture (exported=%s, staged=%s)",
        file_name,
        fmt_val(r_tbl$num_rows),
        fmt_val(staged_tbl$num_rows)
      )
    }))
  }

  for (col_spec in pub_specs) {
    col <- col_spec$name
    want_type <- SCHEMA_EXPORT_TYPES[[col_spec$type]]
    r_col <- run_step(
      sprintf("decode R column %s.%s", file_name, col),
      column_tokens(r_tbl[[col]])
    )
    rust_col <- run_step(
      sprintf("decode Rust column %s.%s", file_name, col),
      column_tokens(rust_tbl[[col]])
    )
    if (!identical(r_col$type, rust_col$type)) {
      diffs <- record_diff(diffs, sprintf("%s.%s: Arrow type differs", file_name, col), function() {
        sprintf(
          "%s.%s: Arrow type differs (R=%s, rust=%s, schema=%s)",
          file_name, col, fmt_val(r_col$type), fmt_val(rust_col$type), fmt_val(want_type)
        )
      })
      next
    }
    if (is.null(want_type) || !identical(r_col$type, want_type)) {
      diffs <- record_diff(diffs, sprintf("%s.%s: Arrow type differs from schema", file_name, col), function() {
        sprintf(
          "%s.%s: Arrow type differs from schema %s -> %s (R=%s, rust=%s)",
          file_name, col, fmt_val(col_spec$type), fmt_val(want_type),
          fmt_val(r_col$type), fmt_val(rust_col$type)
        )
      })
      next
    }
    if (!identical(r_col$nulls, rust_col$nulls)) {
      diffs <- record_diff(diffs, sprintf("%s.%s: null validity differs", file_name, col), function() {
        bad <- which(r_col$nulls != rust_col$nulls)[[1L]]
        sprintf(
          "%s.%s: null validity differs at row %d (R=%s, rust=%s)",
          file_name, col, bad, fmt_val(r_col$nulls[[bad]]), fmt_val(rust_col$nulls[[bad]])
        )
      })
      next
    }
    if (!identical(r_col$non_null, rust_col$non_null)) {
      diffs <- record_diff(diffs, sprintf("%s.%s: value differs", file_name, col), function() {
        bad_idx <- which(r_col$non_null != rust_col$non_null)[[1L]]
        row_num <- which(!r_col$nulls)[[bad_idx]]
        sprintf(
          "%s.%s: value differs at row %d (R=%s, rust=%s)",
          file_name, col, row_num,
          fmt_val(r_col$non_null[[bad_idx]]),
          fmt_val(rust_col$non_null[[bad_idx]])
        )
      })
      next
    }
    # Dimension columns are never suppressed or transformed: verify both gates
    # preserved the staged fixture's exact null validity and values.
    if (identical(col_spec$role, "dimension")) {
      if (!col %in% names(staged_tbl)) {
        diffs <- record_diff(
          diffs,
          sprintf("%s.%s: dimension missing from staged fixture", file_name, col)
        )
        next
      }
      cast_to <- SCHEMA_EXPORT_ARROW[[col_spec$type]]()
      staged_col <- run_step(
        sprintf("decode staged dimension %s.%s", file_name, col),
        column_tokens(staged_tbl[[col]], cast_to = cast_to)
      )
      if (!identical(r_col$nulls, staged_col$nulls)) {
        diffs <- record_diff(diffs, sprintf("%s.%s: dimension null validity differs from staged fixture", file_name, col), function() {
          bad <- which(r_col$nulls != staged_col$nulls)[[1L]]
          sprintf(
            "%s.%s: dimension null validity differs from staged fixture at row %d (exported=%s, staged=%s)",
            file_name, col, bad, fmt_val(r_col$nulls[[bad]]), fmt_val(staged_col$nulls[[bad]])
          )
        })
      } else if (!identical(r_col$non_null, staged_col$non_null)) {
        diffs <- record_diff(diffs, sprintf("%s.%s: dimension value differs from staged fixture", file_name, col), function() {
          bad_idx <- which(r_col$non_null != staged_col$non_null)[[1L]]
          row_num <- which(!r_col$nulls)[[bad_idx]]
          sprintf(
            "%s.%s: dimension value differs from staged fixture at row %d (exported=%s, staged=%s)",
            file_name, col, row_num,
            fmt_val(r_col$non_null[[bad_idx]]),
            fmt_val(staged_col$non_null[[bad_idx]])
          )
        })
      }
    }
  }
  diffs
}

# Normalizes only the receipt fields the design specifies differ between R and
# Rust: gate.{implementation,version} and source.{tree vs commit} (after exact
# per-gate validation), and files[*].sha256 (after checking each matches its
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
# bytes: gate.{implementation,version} (after exact per-gate validation),
# receipt, and baseline.receipt.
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
want_r_gate <- list(implementation = "R", version = r_ver)
want_rust_gate <- list(implementation = "rust", version = rust_ver)
want_receipt_keys <- c("format", "format_version", "gate", "schema", "policy", "source", "files")

cases <- sort(list.dirs(h$cases_dir, full.names = FALSE, recursive = FALSE))
if (length(cases) == 0L) {
  stop("no corpus cases found in ", h$cases_dir)
}

check_case <- function(name) {
  case_dir <- file.path(h$cases_dir, name)
  case <- run_step("read case.json", jsonlite::read_json(file.path(case_dir, "case.json")))
  case_diffs <- character(0)

  if (!is.null(case$gate_min)) {
    min_ver <- package_version(case$gate_min)
    if (min_ver > package_version(r_ver)) {
      case_diffs <- record_diff(case_diffs, "R gate lags case gate_min", function() {
        sprintf("R gate %s lags case gate_min %s", fmt_val(r_ver), fmt_val(case$gate_min))
      })
    }
    if (min_ver > package_version(rust_ver)) {
      case_diffs <- record_diff(case_diffs, "Rust gate lags case gate_min", function() {
        sprintf("Rust gate %s lags case gate_min %s", fmt_val(rust_ver), fmt_val(case$gate_min))
      })
    }
  }
  if (length(case_diffs)) {
    return(case_diffs)
  }

  r_run <- NULL
  rust_run <- NULL
  on.exit({
    roots <- c(
      if (!is.null(r_run)) r_run$root,
      if (!is.null(rust_run)) rust_run$root
    )
    if (length(roots)) {
      unlink(roots, recursive = TRUE)
    }
  }, add = TRUE)

  r_run <- run_step("run R gate", h$run_case(name, "R"))
  rust_run <- run_step("run Rust gate", h$run_case(name, gate_bin))

  # 1. Outcome and category code (against each other and the corpus oracle).
  want_code <- if (identical(case$expect$result, "pass")) "pass" else case$expect$code
  if (!identical(r_run$code, rust_run$code)) {
    case_diffs <- record_diff(case_diffs, "outcome differs", function() {
      sprintf(
        "outcome differs (R=%s, rust=%s, oracle=%s)",
        fmt_val(r_run$code), fmt_val(rust_run$code), fmt_val(want_code)
      )
    })
  } else if (!identical(r_run$code, want_code)) {
    case_diffs <- record_diff(case_diffs, "outcome disagrees with oracle", function() {
      sprintf(
        "both gates gave %s, oracle expects %s",
        fmt_val(r_run$code), fmt_val(want_code)
      )
    })
  }

  if (!identical(r_run$report$result, rust_run$report$result) ||
      !identical(r_run$report$code, rust_run$report$code)) {
    case_diffs <- record_diff(case_diffs, "report result/code differs", function() {
      sprintf(
        "report result/code differs (R=%s/%s, rust=%s/%s)",
        fmt_val(r_run$report$result), fmt_val(r_run$report$code),
        fmt_val(rust_run$report$result), fmt_val(rust_run$report$code)
      )
    })
  }

  # 2. Located error codes (findings).
  r_findings <- h$finding_texts(r_run$report$findings)
  rust_findings <- h$finding_texts(rust_run$report$findings)
  if (!identical(r_findings, rust_findings)) {
    case_diffs <- record_diff(case_diffs, "findings differ", function() {
      sprintf(
        "findings differ:\n    R:    %s\n    rust: %s",
        paste(r_findings, collapse = ", "),
        paste(rust_findings, collapse = ", ")
      )
    })
  }
  if (identical(case$expect$result, "refused")) {
    oracle_findings <- h$finding_texts(case$expect$findings)
    if (!identical(r_findings, oracle_findings)) {
      case_diffs <- record_diff(case_diffs, "findings disagree with case.json oracle")
    }
  }

  # 3. Report caps and staged file metadata (excluding written_bytes).
  if (!identical(h$canonical(r_run$report$caps), h$canonical(rust_run$report$caps))) {
    case_diffs <- record_diff(case_diffs, "report caps differ")
  }
  if (!identical(
    h$canonical(report_files_without_written(r_run$report$files)),
    h$canonical(report_files_without_written(rust_run$report$files))
  )) {
    case_diffs <- record_diff(case_diffs, "report files (staged_bytes/rows) differ", function() {
      sprintf(
        "report files (staged_bytes/rows) differ:\n    R:    %s\n    rust: %s",
        jsonlite::toJSON(report_files_without_written(r_run$report$files), auto_unbox = TRUE, null = "null"),
        jsonlite::toJSON(report_files_without_written(rust_run$report$files), auto_unbox = TRUE, null = "null")
      )
    })
  }

  # 4. Refusal vs pass artifacts.
  if (identical(r_run$code, "pass") && identical(rust_run$code, "pass")) {
    schema <- run_step("read schema.json", jsonlite::read_json(r_run$schema))
    declared <- vapply(schema$files, `[[`, "", "name")
    want_list <- sort(c(declared, "receipt.json"))
    r_list <- h$listing(r_run$output)
    rust_list <- h$listing(rust_run$output)
    if (!identical(r_list, rust_list)) {
      case_diffs <- record_diff(case_diffs, "output listing differs", function() {
        sprintf(
          "output listing differs (R=[%s], rust=[%s])",
          paste(r_list, collapse = ","),
          paste(rust_list, collapse = ",")
        )
      })
    } else if (!identical(r_list, want_list)) {
      case_diffs <- record_diff(case_diffs, "output listing differs from schema", function() {
        sprintf(
          "output listing differs from schema (got=[%s], schema=[%s])",
          paste(r_list, collapse = ","),
          paste(want_list, collapse = ",")
        )
      })
    } else {
      for (file_spec in schema$files) {
        f <- file_spec$name
        case_diffs <- c(case_diffs, compare_parquet(
          file.path(r_run$output, f),
          file.path(rust_run$output, f),
          file.path(r_run$staging, f),
          file_spec
        ))
      }

      # Receipt parity: exact top-level key order, exact per-gate `gate` and
      # `source` objects (no extra fields), valid per-gate file hashes, and
      # identical schema/policy/suppressions.
      r_rec <- run_step(
        "read R receipt.json",
        jsonlite::read_json(file.path(r_run$output, "receipt.json"))
      )
      rust_rec <- run_step(
        "read Rust receipt.json",
        jsonlite::read_json(file.path(rust_run$output, "receipt.json"))
      )
      if (!identical(names(r_rec), names(rust_rec))) {
        case_diffs <- record_diff(case_diffs, "receipt top-level keys/order differ", function() {
          sprintf(
            "receipt top-level keys/order differ (R=[%s], rust=[%s])",
            paste(names(r_rec), collapse = ","),
            paste(names(rust_rec), collapse = ",")
          )
        })
      } else if (!identical(names(r_rec), want_receipt_keys)) {
        case_diffs <- record_diff(case_diffs, "receipt top-level keys unexpected", function() {
          sprintf(
            "receipt top-level keys unexpected (got=[%s], want=[%s])",
            paste(names(r_rec), collapse = ","),
            paste(want_receipt_keys, collapse = ",")
          )
        })
      }
      if (!identical(r_rec$gate, want_r_gate)) {
        case_diffs <- record_diff(case_diffs, "R receipt gate object unexpected", function() {
          sprintf(
            "R receipt gate unexpected (got=%s, want=%s)",
            jsonlite::toJSON(r_rec$gate, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(want_r_gate, auto_unbox = TRUE, null = "null")
          )
        })
      }
      if (!identical(rust_rec$gate, want_rust_gate)) {
        case_diffs <- record_diff(case_diffs, "Rust receipt gate object unexpected", function() {
          sprintf(
            "Rust receipt gate unexpected (got=%s, want=%s)",
            jsonlite::toJSON(rust_rec$gate, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(want_rust_gate, auto_unbox = TRUE, null = "null")
          )
        })
      }
      want_source <- h$source_of(case)
      want_r_source <- list(tree = want_source)
      want_rust_source <- list(commit = want_source)
      if (!identical(r_rec$source, want_r_source)) {
        case_diffs <- record_diff(case_diffs, "R receipt source object unexpected", function() {
          sprintf(
            "R receipt source unexpected (got=%s, want=%s)",
            jsonlite::toJSON(r_rec$source, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(want_r_source, auto_unbox = TRUE, null = "null")
          )
        })
      }
      if (!identical(rust_rec$source, want_rust_source)) {
        case_diffs <- record_diff(case_diffs, "Rust receipt source object unexpected", function() {
          sprintf(
            "Rust receipt source unexpected (got=%s, want=%s)",
            jsonlite::toJSON(rust_rec$source, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(want_rust_source, auto_unbox = TRUE, null = "null")
          )
        })
      }
      r_sha_ok <- run_step("verify R receipt file sha256", identical(
        vapply(r_rec$files, `[[`, "", "sha256"),
        unname(tools::sha256sum(file.path(r_run$output, vapply(r_rec$files, `[[`, "", "name"))))
      ))
      if (!r_sha_ok) {
        case_diffs <- record_diff(case_diffs, "R receipt file sha256 mismatch")
      }
      rust_sha_ok <- run_step("verify Rust receipt file sha256", identical(
        vapply(rust_rec$files, `[[`, "", "sha256"),
        unname(tools::sha256sum(file.path(rust_run$output, vapply(rust_rec$files, `[[`, "", "name"))))
      ))
      if (!rust_sha_ok) {
        case_diffs <- record_diff(case_diffs, "Rust receipt file sha256 mismatch")
      }
      r_norm <- normalize_receipt(r_rec)
      rust_norm <- normalize_receipt(rust_rec)
      if (!identical(r_norm, rust_norm)) {
        case_diffs <- record_diff(case_diffs, "receipt differs (modulo gate/source/sha256)", function() {
          sprintf(
            "receipt differs (modulo gate/source/sha256):\n    R:    %s\n    rust: %s",
            jsonlite::toJSON(r_norm, auto_unbox = TRUE, null = "null"),
            jsonlite::toJSON(rust_norm, auto_unbox = TRUE, null = "null")
          )
        })
      }

      # Review parity (validating each gate object before normalising gate and
      # receipt hashes).
      if (!file.exists(r_run$review_path) || !file.exists(rust_run$review_path)) {
        case_diffs <- record_diff(case_diffs, "missing export_gate_review.json on pass")
      } else {
        r_rev_raw <- run_step("read R export_gate_review.json", jsonlite::read_json(r_run$review_path))
        rust_rev_raw <- run_step("read Rust export_gate_review.json", jsonlite::read_json(rust_run$review_path))
        if (!identical(r_rev_raw$gate, want_r_gate)) {
          case_diffs <- record_diff(case_diffs, "R review gate object unexpected", function() {
            sprintf(
              "R review gate unexpected (got=%s, want=%s)",
              jsonlite::toJSON(r_rev_raw$gate, auto_unbox = TRUE, null = "null"),
              jsonlite::toJSON(want_r_gate, auto_unbox = TRUE, null = "null")
            )
          })
        }
        if (!identical(rust_rev_raw$gate, want_rust_gate)) {
          case_diffs <- record_diff(case_diffs, "Rust review gate object unexpected", function() {
            sprintf(
              "Rust review gate unexpected (got=%s, want=%s)",
              jsonlite::toJSON(rust_rev_raw$gate, auto_unbox = TRUE, null = "null"),
              jsonlite::toJSON(want_rust_gate, auto_unbox = TRUE, null = "null")
            )
          })
        }
        r_rev <- normalize_review(r_rev_raw)
        rust_rev <- normalize_review(rust_rev_raw)
        if (!identical(h$canonical(r_rev), h$canonical(rust_rev))) {
          case_diffs <- record_diff(case_diffs, "review differs", function() {
            sprintf(
              "review differs:\n    R:    %s\n    rust: %s",
              jsonlite::toJSON(r_rev, auto_unbox = TRUE, null = "null"),
              jsonlite::toJSON(rust_rev, auto_unbox = TRUE, null = "null")
            )
          })
        }
      }
    }
  } else if (!identical(r_run$code, "pass") && !identical(rust_run$code, "pass")) {
    if (file.exists(r_run$output) != file.exists(rust_run$output)) {
      case_diffs <- record_diff(case_diffs, "output existence on refusal differs", function() {
        sprintf(
          "output existence on refusal differs (R=%s, rust=%s)",
          fmt_val(file.exists(r_run$output)), fmt_val(file.exists(rust_run$output))
        )
      })
    } else if (file.exists(r_run$output) &&
               !identical(h$listing(r_run$output), h$listing(rust_run$output))) {
      case_diffs <- record_diff(case_diffs, "unchanged output listing differs on refusal")
    }
    if (file.exists(r_run$review_path) || file.exists(rust_run$review_path)) {
      case_diffs <- record_diff(case_diffs, "review file written on refusal")
    }
  }

  case_diffs
}

failures <- character(0)
for (name in cases) {
  case_diffs <- tryCatch(
    check_case(name),
    error = function(e) {
      sprintf("error during %s", conditionMessage(e))
    }
  )
  if (length(case_diffs)) {
    failures <- c(failures, paste0(name, ": ", case_diffs))
  }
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
  "gate parity passed: %d cases compared, 0 disagreements (R %s vs rust %s)\n",
  length(cases), r_ver, rust_ver
))
