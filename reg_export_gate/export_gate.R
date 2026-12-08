# export_gate.R: the export gate's check for MONA (reg_export_gate).
#
# A pipeline's last step calls
#
#   export_gate(staging, output, schema, policy)
#
# over the complete candidate output in `staging`. It checks, in order: the
# inventory, each file's structure, the disclosure rules and an identifier
# backstop. Only if every file passes does it write each checked table afresh
# (the decoded data only, never the author's bytes) with receipt.json into a new
# folder beside `output` and rename that folder to `output`, so the files and
# the receipt appear together. Staging is left as it was. On any refusal there
# is no `output` folder and the call signals an error of class
# "export_gate_refusal" whose `code` is the refusal category. Findings name a
# schema file or column, or the position of one the schema does not declare,
# and a rule, never a value; they go to .diagnostics/export_gate_report.json
# beside `output`, never into it.
#
# After a pass it writes .diagnostics/export_gate_review.json: which rows are
# new, changed or removed since an approved export, named by
#
#   export_gate(staging, output, schema, policy,
#     baseline = <that export folder>, baseline_receipt = <its receipt SHA-256>)
#
# by row numbers and column names, never a value. It never changes the result.
#
# Rationale, the schema and policy formats and the refusal codes:
# reg_export_gate/DESIGN.md. Packages: base R (>= 4.2), jsonlite and arrow (>= 9),
# plus SHA-256 from tools::sha256sum (R >= 4.5) or else the digest package. A
# call installs any that are missing or too old into R's default library first.
#
# Fixed toolkit code: copy it unchanged. Its version is in every receipt.

EXPORT_GATE_VERSION <- "0.8.0"

export_gate <- local({
  RECEIPT <- "receipt.json"
  ARROW_FLOOR <- "9.0.0"
  REPORT <- "export_gate_report.json"
  REVIEW <- "export_gate_review.json"
  # The size caps (maintainer, 2026-11-04), the Rust gate's: a staging file and
  # its rewrite are at most 8 MiB, a staging file at most 100,000 rows.
  MAX_FILE_BYTES <- 8 * 1024 * 1024
  MAX_ROWS <- 100000
  # Schema type -> the Arrow types a Parquet column of that type may have.
  TYPES <- list(
    integer = c("int32", "int64"),
    double = "double",
    string = c("string", "large_string"),
    boolean = "bool",
    date = "date32[day]"
  )
  # Schema type -> the one Arrow type the gate writes it as (functions: arrow
  # is checked for at run time, not when the file is sourced).
  EXPORT_TYPES <- list(
    integer = function() arrow::int64(),
    double = function() arrow::float64(),
    string = function() arrow::utf8(),
    boolean = function() arrow::boolean(),
    date = function() arrow::date32()
  )
  ROLES <- c(
    "dimension",
    "count",
    "person_count",
    "statistic",
    "share",
    "check_only"
  )
  COUNT_ROLES <- c("count", "person_count")
  # A statistic or a share: it rests on a support.
  STATISTIC_ROLES <- c("statistic", "share")
  COLUMN_FIELDS <- c(
    "support",
    "units",
    "perturbation",
    "numerator",
    "denominator",
    "min_support",
    "group",
    "description"
  )
  SLUG <- "^[a-z0-9][a-z0-9_-]*$"
  FILE_NAME <- "^[a-z0-9][a-z0-9_-]*[.]parquet$"
  COLUMN_NAME <- "^[a-z][a-z0-9_]*$"
  # Personnummer and samordningsnummer shapes (day + 60), with or without the
  # century and the - or + separator, not inside a longer digit run. A backstop
  # only: organisationsnummer share the shape and also match.
  IDENTIFIER <- paste0(
    "(?<![0-9])(?:19|20)?[0-9]{2}(?:0[1-9]|1[0-2])",
    "(?:0[1-9]|[12][0-9]|3[01]|6[1-9]|[78][0-9]|9[01])[-+]?[0-9]{4}(?![0-9])"
  )

  # `file` and `column` are names the schema declares (or receipt.json). A file
  # or column it does not declare is located by `position` instead, since its
  # name is the author's and can be a value.
  finding <- function(
    rule,
    file = NA_character_,
    column = NA_character_,
    position = NA_integer_,
    detail = NA_character_
  ) {
    list(
      file = file,
      column = column,
      position = position,
      rule = rule,
      detail = detail
    )
  }

  # Ends the check with a refusal; caught in export_gate() below.
  refuse <- function(code, findings) {
    stop(structure(
      class = c("export_gate_stop", "condition"),
      list(message = code, call = NULL, code = code, findings = findings)
    ))
  }

  say <- function(...) cat(paste0(...), "\n", sep = "")

  is_string <- function(x) is.character(x) && length(x) == 1L && !is.na(x)
  is_count <- function(x) {
    is.numeric(x) && length(x) == 1L && !is.na(x) && x == round(x) && x >= 1
  }
  is_object <- function(x) is.list(x) && !is.null(names(x))
  is_array <- function(x) is.list(x) && is.null(names(x)) && length(x) > 0L
  closed <- function(x, required, optional = character()) {
    is_object(x) &&
      all(required %in% names(x)) &&
      all(names(x) %in% c(required, optional))
  }

  sha256 <- function(bytes) {
    tools_ns <- asNamespace("tools")
    if (exists("sha256sum", envir = tools_ns, inherits = FALSE)) {
      return(unname(get("sha256sum", envir = tools_ns)(bytes = bytes)))
    }
    digest::digest(bytes, algo = "sha256", serialize = FALSE)
  }
  has_sha256 <- function() {
    exists("sha256sum", envir = asNamespace("tools"), inherits = FALSE) ||
      requireNamespace("digest", quietly = TRUE)
  }

  read_bytes <- function(path) readBin(path, "raw", n = file.size(path))

  # A JSON file's parsed content and its SHA-256, or NULL if it is unreadable.
  read_json_file <- function(path) {
    if (!is_string(path) || !file.exists(path) || dir.exists(path)) {
      return(NULL)
    }
    tryCatch(
      {
        bytes <- read_bytes(path)
        # Marked UTF-8: unmarked text is native, which jsonlite converts to
        # UTF-8 first, and on MONA native is code page 1252.
        text <- rawToChar(bytes)
        Encoding(text) <- "UTF-8"
        doc <- jsonlite::parse_json(text, simplifyVector = FALSE)
        list(doc = doc, sha256 = sha256(bytes))
      },
      error = function(e) NULL,
      warning = function(w) NULL
    )
  }

  # ---- Setup: schema and policy ---------------------------------------------

  # Whether a column's role, type and fields fit together; `col_of` gives a
  # column of the same file by name. The Rust gate's valid_column.
  valid_column <- function(col, col_of) {
    names_role <- function(field, roles) {
      is.null(field) ||
        (is_string(field) && !is.null(col_of(field)) && col_of(field)$role %in% roles)
    }
    given <- function(field) !is.null(col[[field]])
    units_ok <- names_role(col$units, "check_only")
    perturbation <- given("perturbation")
    if (
      perturbation &&
        !(is.numeric(col$perturbation) &&
          length(col$perturbation) == 1L &&
          !is.na(col$perturbation) &&
          col$perturbation == round(col$perturbation) &&
          col$perturbation >= 0)
    ) {
      return(FALSE)
    }
    share_fields <- given("numerator") || given("denominator")
    group <- given("group")
    statistic_fields <- given("support") || share_fields || given("min_support") || group
    switch(
      col$role,
      dimension = ,
      # A check-only column is a true count.
      check_only = (col$role == "dimension" || col$type == "integer") &&
        !statistic_fields &&
        !given("units") &&
        !perturbation,
      # A count is a whole number; its suppression marker is null. A row
      # count's units are not its truth, so no perturbation bound is defined
      # for it.
      count = col$type == "integer" && units_ok && !statistic_fields && !perturbation,
      person_count = col$type == "integer" &&
        units_ok &&
        (!perturbation || given("units")) &&
        !statistic_fields,
      {
        support <- if (is_string(col$support)) col_of(col$support)
        # A group is tested against its support's truth, so the support has
        # one: it is check-only, or a count with units.
        support_has_truth <- !is.null(support) &&
          (support$role == "check_only" || !is.null(support$units))
        given("support") &&
          names_role(col$support, c(COUNT_ROLES, "check_only")) &&
          (!given("min_support") || is_count(col$min_support)) &&
          !given("units") &&
          !perturbation &&
          if (col$role == "share") {
            col$type == "double" &&
              given("numerator") &&
              given("denominator") &&
              names_role(col$numerator, "check_only") &&
              names_role(col$denominator, "check_only") &&
              !group
          } else {
            !share_fields &&
              (!group || (names_role(col$group, "check_only") && support_has_truth))
          }
      }
    )
  }

  valid_columns <- function(columns) {
    if (!is_array(columns)) {
      return(FALSE)
    }
    shape <- vapply(
      columns,
      function(col) {
        closed(col, c("name", "type", "role"), COLUMN_FIELDS) &&
          is_string(col$name) &&
          grepl(COLUMN_NAME, col$name) &&
          is_string(col$type) &&
          col$type %in% names(TYPES) &&
          is_string(col$role) &&
          col$role %in% ROLES
      },
      NA
    )
    if (!all(shape)) {
      return(FALSE)
    }
    names <- vapply(columns, function(col) col$name, "")
    if (anyDuplicated(names)) {
      return(FALSE)
    }
    col_of <- function(name) {
      at <- match(name, names)
      if (is.na(at)) NULL else columns[[at]]
    }
    # A check-only column no rule reads would be truth kept in staging for
    # nothing.
    referenced <- unlist(lapply(columns, function(col) {
      unlist(col[c("support", "units", "numerator", "denominator", "group")])
    }))
    roles <- vapply(columns, function(col) col$role, "")
    # At least one column is exported.
    any(roles != "check_only") &&
      all(names[roles == "check_only"] %in% referenced) &&
      all(vapply(columns, valid_column, NA, col_of = col_of))
  }

  load_schema <- function(path) {
    where <- if (is_string(path)) basename(path) else NA_character_
    read <- read_json_file(path)
    if (is.null(read)) {
      refuse("setup", list(finding("schema_unreadable", where)))
    }
    s <- read$doc
    if (!is_object(s) || !identical(s$format, "reg-export-gate/schema")) {
      refuse("setup", list(finding("schema_invalid", where)))
    }
    if (!identical(s$format_version, 1L)) {
      refuse("setup", list(finding("schema_version", where)))
    }
    if (
      is_array(s$files) &&
        any(vapply(
          s$files,
          function(f) is_object(f) && identical(f$name, RECEIPT),
          NA
        ))
    ) {
      refuse("setup", list(finding("schema_reserved_name", where)))
    }
    ok <- closed(
      s,
      c("format", "format_version", "name", "version", "files"),
      "description"
    ) &&
      is_string(s$name) &&
      grepl(SLUG, s$name) &&
      is_count(s$version) &&
      is_array(s$files) &&
      all(vapply(
        s$files,
        function(f) {
          closed(f, c("name", "columns"), "description") &&
            is_string(f$name) &&
            grepl(FILE_NAME, f$name) &&
            valid_columns(f$columns)
        },
        NA
      ))
    if (!ok || anyDuplicated(vapply(s$files, function(f) f$name, ""))) {
      refuse("setup", list(finding("schema_invalid", where)))
    }
    list(
      name = s$name,
      version = s$version,
      files = s$files,
      sha256 = read$sha256
    )
  }

  load_policy <- function(path, schema) {
    where <- if (is_string(path)) basename(path) else NA_character_
    if (!is_string(path) || !file.exists(path)) {
      refuse("setup", list(finding("policy_missing", where)))
    }
    read <- read_json_file(path)
    if (is.null(read)) {
      refuse("setup", list(finding("policy_unreadable", where)))
    }
    p <- read$doc
    if (!is_object(p) || !identical(p$format, "reg-export-gate/policy")) {
      refuse("setup", list(finding("policy_invalid", where)))
    }
    if (!identical(p$format_version, 1L)) {
      refuse("setup", list(finding("policy_version", where)))
    }
    ok <- closed(
      p,
      c(
        "format",
        "format_version",
        "name",
        "version",
        "schema",
        "min_cell_count"
      ),
      c(
        "description",
        "statistic_min_support",
        "statistic_significant_digits",
        "count_units_required"
      )
    ) &&
      (is.null(p$count_units_required) ||
        (is.logical(p$count_units_required) &&
          length(p$count_units_required) == 1L &&
          !is.na(p$count_units_required))) &&
      is_string(p$name) &&
      grepl(SLUG, p$name) &&
      is_count(p$version) &&
      closed(p$schema, c("name", "version")) &&
      is_string(p$schema$name) &&
      is_count(p$schema$version) &&
      is_count(p$min_cell_count) &&
      (is.null(p$statistic_min_support) || is_count(p$statistic_min_support)) &&
      # 17 digits name every double, so more would be no rule at all.
      (is.null(p$statistic_significant_digits) ||
        (is_count(p$statistic_significant_digits) &&
          p$statistic_significant_digits <= 17))
    if (!ok) {
      refuse("setup", list(finding("policy_invalid", where)))
    }
    # A column minimum raises the policy's, never lowers or restates it.
    lowers <- !is.null(p$statistic_min_support) &&
      any(vapply(
        unlist(lapply(schema$files, `[[`, "columns"), recursive = FALSE),
        function(col) !is.null(col$min_support) && col$min_support <= p$statistic_min_support,
        NA
      ))
    if (
      p$schema$name != schema$name ||
        p$schema$version != schema$version ||
        lowers
    ) {
      refuse("setup", list(finding("policy_schema_mismatch", where)))
    }
    if (isTRUE(p$count_units_required)) {
      for (f in schema$files) {
        for (col in f$columns) {
          if (col$role %in% COUNT_ROLES && is.null(col$units)) {
            refuse("setup", list(finding("units_required", f$name, col$name)))
          }
        }
      }
    }
    list(
      name = p$name,
      version = p$version,
      min_cell_count = p$min_cell_count,
      statistic_min_support = p$statistic_min_support,
      statistic_significant_digits = p$statistic_significant_digits,
      sha256 = read$sha256
    )
  }

  # ---- The four checks --------------------------------------------------------

  # The staging folder holds exactly the schema's files: none missing, none
  # extra, no hidden files, folders or links, no receipt of its own. A link is
  # caught where Sys.readlink() sees one (not on Windows); the rewrite below is
  # what guarantees only checked data leaves.
  check_inventory <- function(staging, schema) {
    expected <- vapply(schema$files, function(f) f$name, "")
    # Byte order, not the locale's, so a position means the same everywhere.
    present <- sort(
      list.files(staging, all.files = TRUE, no.. = TRUE, include.dirs = TRUE),
      method = "radix"
    )
    findings <- list()
    for (i in seq_along(present)) {
      name <- present[[i]]
      path <- file.path(staging, name)
      rule <- if (startsWith(name, ".")) {
        "hidden_file"
      } else if (name == RECEIPT) {
        "reserved_name"
      } else if (dir.exists(path) || nzchar(Sys.readlink(path))) {
        "not_a_file"
      } else if (!name %in% expected) {
        "extra_file"
      }
      if (!is.null(rule)) {
        findings[[length(findings) + 1L]] <- if (
          name %in% c(expected, RECEIPT)
        ) {
          finding(rule, name)
        } else {
          finding(rule, position = i)
        }
      }
    }
    for (name in setdiff(expected, present)) {
      findings[[length(findings) + 1L]] <- finding("missing_file", name)
    }
    if (length(findings)) refuse("inventory", findings)
  }

  quiet <- function(expr) {
    tryCatch(expr, error = function(e) NULL, warning = function(w) NULL)
  }

  # A file's bytes, at most the byte cap plus one, or NULL if unreadable.
  read_capped <- function(path) {
    quiet({
      con <- file(path, "rb")
      on.exit(close(con))
      readBin(con, "raw", n = MAX_FILE_BYTES + 1)
    })
  }

  # Each schema file, read once into memory (at most the byte cap plus one
  # byte) and parsed from those bytes, so no file handle stays open in staging.
  # The order is the Rust gate's: the byte cap, the footer's row count, the
  # columns against the schema, then the rows, counted again as decoded. The
  # result is a candidate with its columns (one per schema column, in schema
  # order) or its structure findings.
  read_candidate <- function(staging, spec) {
    decode_candidate(spec, read_capped(file.path(staging, spec$name)))
  }

  # The candidate decoded from a file's bytes (NULL: unreadable).
  decode_candidate <- function(spec, bytes) {
    file <- spec$name
    fail <- function(rule) {
      list(spec = spec, findings = list(finding(rule, file)))
    }
    if (is.null(bytes)) {
      return(fail("unreadable"))
    }
    if (length(bytes) > MAX_FILE_BYTES) {
      return(fail("too_large"))
    }
    reader <- quiet(arrow::ParquetFileReader$create(bytes))
    if (is.null(reader)) {
      return(fail("unreadable"))
    }
    # simplify: the footer's total only; the Rust gate also checks each row
    # group's count and their sum before decoding. The recount after decoding
    # below catches a footer that understates, at the cost of decoding it.
    if (reader$num_rows > MAX_ROWS) {
      return(fail("too_large"))
    }
    schema <- quiet(reader$GetSchema())
    if (is.null(schema)) {
      return(fail("unreadable"))
    }
    findings <- check_columns(spec, schema)
    if (length(findings)) {
      return(list(spec = spec, findings = findings))
    }
    table <- quiet(reader$ReadTable())
    if (is.null(table)) {
      return(fail("unreadable"))
    }
    if (table$num_rows > MAX_ROWS) {
      return(fail("too_large"))
    }
    have <- names(table)
    columns <- lapply(spec$columns, function(col) {
      column <- table$column(match(col$name, have) - 1L)
      if (is_dictionary(column$type)) {
        column$cast(column$type$value_type)
      } else {
        column
      }
    })
    names(columns) <- vapply(spec$columns, function(col) col$name, "")
    list(spec = spec, columns = columns)
  }

  # arrow R restores the author's Arrow types from the file's ARROW:schema
  # entry and has no switch to skip it; the Rust gate ignores it and takes
  # types from the Parquet types alone. The one hint that matters for an
  # accepted type is a dictionary (an R factor, a pandas category): its
  # Parquet type is its value type, so the gate reads it as that.
  is_dictionary <- function(type) type$id == arrow::Type$DICTIONARY
  field_type <- function(type) {
    if (is_dictionary(type)) type$value_type$ToString() else type$ToString()
  }

  # The file's columns are the schema's, in its order, each of an accepted
  # type. A duplicate name is column_order; its type is the first column's.
  check_columns <- function(spec, schema) {
    file <- spec$name
    findings <- list()
    want <- vapply(spec$columns, function(col) col$name, "")
    have <- names(schema)
    for (col in setdiff(want, have)) {
      findings <- c(findings, list(finding("missing_column", file, col)))
    }
    for (i in which(!have %in% want)) {
      findings <- c(findings, list(finding("extra_column", file, position = i)))
    }
    if (setequal(want, have) && !identical(want, have)) {
      findings <- c(findings, list(finding("column_order", file)))
    }
    for (col in spec$columns) {
      at <- match(col$name, have)
      if (!is.na(at) && !field_type(schema[[at]]$type) %in% TYPES[[col$type]]) {
        findings <- c(findings, list(finding("column_type", file, col$name)))
      }
    }
    findings
  }

  check_structure <- function(staging, schema) {
    candidates <- lapply(schema$files, function(f) read_candidate(staging, f))
    findings <- unlist(lapply(candidates, `[[`, "findings"), recursive = FALSE)
    if (length(findings)) {
      refuse("structure", findings)
    }
    candidates
  }

  # Null-ness is Arrow's validity, which is what the rewrite writes, never R's
  # NA conversion: R reads some valid values as NA (a NaN whose low word is
  # 1954, int32 INT_MIN, the int64 NA sentinel). So these rules use Arrow
  # compute functions, and such a NaN is a NaN, such an integer a value.
  any_true <- function(x) any(as.vector(x), na.rm = TRUE)
  is_null <- function(column) as.vector(arrow::call_function("is_null", column))

  compare <- function(f, x, y) as.vector(arrow::call_function(f, x, y))
  # Per row: the integer column is below `min` (NA where null). A minimum past
  # int64 (2^63 and up) is above every value; Arrow would clamp it to
  # INT64_MAX, letting that value pass.
  below_int <- function(column, min) {
    if (min >= 2^63) {
      return(!is_null(column))
    }
    compare(
      "less",
      column$cast(arrow::int64()),
      arrow::Scalar$create(min, arrow::int64())
    )
  }
  # The truth rules' two differences (a person count minus its units, a
  # denominator minus its numerator) are exact, with no wrap: the Rust gate
  # uses i128, R has none, so both sides are widened to Arrow's
  # decimal128(20, 0) and the difference is decimal128(21, 0), where any
  # difference of two int64 values fits. Bounds are built from text in that
  # type; one past 10^20 is above every such difference, so it is capped there.
  difference <- function(a, b) {
    wide <- arrow::decimal128(20L, 0L)
    arrow::call_function("subtract", a$cast(wide), b$cast(wide))
  }
  bound <- function(x) {
    x <- sign(x) * min(abs(x), 1e20)
    arrow::Scalar$create(sprintf("%.0f", x), arrow::utf8())$cast(
      arrow::decimal128(21L, 0L)
    )
  }
  # Per row: `k` of `n` true units, or the `n - k` beside them, is a small cell
  # (1 to `min - 1`) or negative. Zero singles out no one.
  small_split <- function(k, n, min) {
    small_k <- below_int(k, 0) |
      (!below_int(k, 1) & below_int(k, min))
    rest <- difference(n, k)
    small_rest <- compare("less", rest, bound(0)) |
      (compare("greater_equal", rest, bound(1)) & compare("less", rest, bound(min)))
    small_k | small_rest
  }

  # Whether two doubles are neighbours: their IEEE 754 bit patterns, as
  # integers, differ by one. The 64 bits are two 32-bit words built from the
  # bytes (an R integer has no 0x80000000: it is NA); their difference is exact
  # wherever it can be 1.
  adjacent <- function(x, y) {
    words <- function(v) {
      b <- matrix(
        as.double(writeBin(v, raw(), size = 8L, endian = "little")),
        nrow = 8L
      )
      rbind(
        b[1L, ] + 2^8 * b[2L, ] + 2^16 * b[3L, ] + 2^24 * b[4L, ],
        b[5L, ] + 2^8 * b[6L, ] + 2^16 * b[7L, ] + 2^24 * b[8L, ]
      )
    }
    a <- words(x)
    b <- words(y)
    abs((a[2L, ] - b[2L, ]) * 2^32 + (a[1L, ] - b[1L, ])) == 1
  }

  # NULL when every finite double is exactly its rendering with `digits`
  # significant digits, read back; else the finding's detail: "one_ulp" when a
  # value that is not is one unit in the last place from its rounding (most
  # likely a rounding computed in another precision), NA otherwise. C's sprintf rounds correctly; R's own parser (as.numeric) does
  # not at extreme exponents (1.23e-300, 9.99e307), so the rendering is read
  # back by jsonlite, which uses C's strtod. NaN is nan_value's finding; a value
  # R reads as NA (the 1954 NaN) is a NaN. Both C calls follow LC_NUMERIC, which
  # a Swedish session sets to a decimal comma, so it is "C" for the check.
  not_rounded <- function(column, digits) {
    numeric <- Sys.getlocale("LC_NUMERIC")
    on.exit(suppressWarnings(Sys.setlocale("LC_NUMERIC", numeric)), add = TRUE)
    suppressWarnings(Sys.setlocale("LC_NUMERIC", "C"))
    x <- as.vector(column)
    x <- x[!is_null(column)]
    x <- x[is.finite(x)]
    if (!length(x)) {
      return(NULL)
    }
    text <- sprintf("%.*e", as.integer(digits) - 1L, x)
    back <- as.double(jsonlite::parse_json(
      paste0("[", paste(text, collapse = ","), "]"),
      simplifyVector = TRUE
    ))
    off <- back != x
    if (!any(off)) {
      return(NULL)
    }
    if (any(adjacent(x[off], back[off]))) "one_ulp" else NA_character_
  }

  # Every count is at least the policy's minimum or null (suppressed), a
  # statistic is null wherever the count it rests on is suppressed, and no
  # double is NaN: a NaN carries about 51 payload bits through Parquet and the
  # rewrite, so a cell that looks suppressed could hold a value. Check-only
  # columns hold the true figures behind published ones; the truth rules test
  # them beside the published figures, whose floors stay. Findings are in the
  # Rust gate's order.
  check_disclosure <- function(candidates, policy) {
    findings <- list()
    min_cell <- policy$min_cell_count
    for (cand in candidates) {
      file <- cand$spec$name
      columns <- cand$columns
      specs <- cand$spec$columns
      names(specs) <- vapply(specs, function(col) col$name, "")
      add <- function(rule, col, detail = NA_character_) {
        findings <<- c(
          findings,
          list(finding(rule, file, col$name, detail = detail))
        )
      }
      for (col in specs) {
        column <- columns[[col$name]]
        rows <- !is_null(column)
        if (
          col$type == "double" &&
            any_true(arrow::call_function("is_nan", column))
        ) {
          add("nan_value", col)
        }
        if (col$role %in% COUNT_ROLES) {
          # A negative count is below any minimum.
          if (any_true(below_int(column, min_cell))) {
            add("min_cell_count", col)
          }
          if (!is.null(col$units)) {
            units <- columns[[col$units]]
            if (any(rows & is_null(units))) {
              add("unsupported_count", col)
            }
            if (any(rows & below_int(units, min_cell), na.rm = TRUE)) {
              add("count_units_too_small", col)
            }
            if (col$role == "person_count") {
              d <- if (is.null(col$perturbation)) 0 else col$perturbation
              off <- difference(column, units)
              beyond <- compare("greater", off, bound(d)) |
                compare("less", off, bound(-d))
              if (any(rows & beyond, na.rm = TRUE)) {
                add("count_perturbation_exceeded", col)
              }
            }
          }
        } else if (col$role %in% STATISTIC_ROLES) {
          support <- columns[[col$support]]
          support_spec <- specs[[col$support]]
          # A check-only support is its own truth; a count's truth is its units.
          truth <- if (support_spec$role == "check_only") {
            support
          } else if (!is.null(support_spec$units)) {
            columns[[support_spec$units]]
          }
          group <- if (!is.null(col$group)) columns[[col$group]]
          unsupported <- is_null(support)
          if (!is.null(truth)) unsupported <- unsupported | is_null(truth)
          if (!is.null(group)) unsupported <- unsupported | is_null(group)
          if (any(rows & unsupported)) {
            add("unsupported_statistic", col)
          }
          # The schema check ensured a group's support has a truth.
          if (
            !is.null(group) &&
              any(rows & small_split(group, truth, min_cell), na.rm = TRUE)
          ) {
            add("group_cell_too_small", col)
          }
          # A published support is floored by min_cell_count as a count; a
          # check-only support is not, so its minimum is at least that floor.
          floor <- if (support_spec$role == "check_only") min_cell
          min <- c(policy$statistic_min_support, col$min_support, floor)
          if (length(min)) {
            small <- below_int(support, max(min))
            if (!is.null(truth)) small <- small | below_int(truth, max(min))
            if (any(rows & small, na.rm = TRUE)) {
              add("statistic_support_too_small", col)
            }
          }
          if (col$role == "share") {
            k <- columns[[col$numerator]]
            n <- columns[[col$denominator]]
            if (any(rows & (is_null(k) | is_null(n)))) {
              add("unsupported_share", col)
            }
            if (any(rows & small_split(k, n, min_cell), na.rm = TRUE)) {
              add("share_cell_too_small", col)
            }
          }
          if (
            !is.null(policy$statistic_significant_digits) &&
              col$type == "double"
          ) {
            detail <- not_rounded(column, policy$statistic_significant_digits)
            if (!is.null(detail)) add("statistic_not_rounded", col, detail)
          }
        }
      }
    }
    if (length(findings)) refuse("disclosure", findings)
  }

  # A column's values as the digits and text the identifier scan reads: strings
  # as they are, integers and dates (as day numbers) in full, and doubles by
  # their whole-number part, since an identifier stored as a number is whole
  # and the digits of a fraction would match by chance.
  scan_text <- function(column, type) {
    switch(
      type,
      string = as.vector(column),
      integer = as.vector(column$cast(arrow::utf8())),
      date = as.vector(column$cast(arrow::int32())$cast(arrow::utf8())),
      double = {
        x <- as.vector(column)
        format(trunc(x[is.finite(x)]), scientific = FALSE, trim = TRUE)
      },
      character()
    )
  }

  # No value, text or number, has an identifier's shape. The files' key-value
  # metadata is not scanned: the gate never exports it.
  check_backstop <- function(candidates) {
    findings <- list()
    for (cand in candidates) {
      file <- cand$spec$name
      for (col in cand$spec$columns) {
        # A check-only value is never exported, so it is not scanned.
        if (col$role == "check_only") {
          next
        }
        values <- scan_text(cand$columns[[col$name]], col$type)
        if (any(grepl(IDENTIFIER, values[!is.na(values)], perl = TRUE))) {
          findings <- c(
            findings,
            list(finding("identifier_pattern", file, col$name))
          )
        }
      }
    }
    if (length(findings)) refuse("backstop", findings)
  }

  # ---- Receipt, report and the move -------------------------------------------

  write_json <- function(x, path) {
    text <- jsonlite::toJSON(x, auto_unbox = TRUE, pretty = TRUE, null = "null")
    writeBin(charToRaw(paste0(enc2utf8(as.character(text)), "\n")), path)
  }

  receipt <- function(schema, policy, written) {
    list(
      format = "reg-export-gate/receipt",
      format_version = 1L,
      gate = list(implementation = "R", version = EXPORT_GATE_VERSION),
      schema = list(
        name = schema$name,
        version = schema$version,
        sha256 = schema$sha256
      ),
      policy = list(
        name = policy$name,
        version = policy$version,
        sha256 = policy$sha256
      ),
      files = written
    )
  }

  # Writes a checked table afresh: new arrays of the schema's export types in
  # the schema's column order, so no key-value metadata, padding or encoding
  # choice of the author's file reaches the export. Every byte-affecting option
  # is pinned, so the same data writes the same bytes under one arrow release.
  # Arrow still adds its own ARROW:schema entry (derived from the schema built
  # here) and a created_by string naming its version.
  # Check-only columns are dropped here and only here: the true figures reach
  # no exported file and no receipt hash.
  write_checked <- function(cand, path) {
    exported <- Filter(function(col) col$role != "check_only", cand$spec$columns)
    columns <- lapply(exported, function(col) {
      type <- EXPORT_TYPES[[col$type]]()
      chunks <- cand$columns[[col$name]]$cast(type)$chunks
      do.call(arrow::concat_arrays, c(chunks, list(type = type)))
    })
    names(columns) <- vapply(exported, function(col) col$name, "")
    arrow::write_parquet(
      do.call(arrow::Table$create, columns),
      path,
      chunk_size = 1048576L,
      version = "2.4",
      compression = "uncompressed",
      use_dictionary = FALSE,
      write_statistics = FALSE
    )
    bytes <- read_bytes(path)
    list(name = cand$spec$name, sha256 = sha256(bytes), size = length(bytes))
  }

  # Writes the checked tables and the receipt into a new folder beside
  # `output`, then renames it to `output`: the files and the receipt appear
  # together or not at all. The folder is the gate's own, so on any failure it
  # is removed whole.
  export <- function(output, schema, policy, candidates) {
    fresh <- tempfile(".export-gate-", tmpdir = dirname(output))
    if (!dir.create(fresh, showWarnings = FALSE)) {
      refuse("setup", list(finding("export_not_writable")))
    }
    done <- FALSE
    on.exit(if (!done) unlink(fresh, recursive = TRUE), add = TRUE)
    written <- lapply(candidates, function(cand) {
      write_checked(cand, file.path(fresh, cand$spec$name))
    })
    # The rewrite is uncompressed, so a compressed staging file under the cap
    # can grow past it: such a file is too_large too.
    big <- Filter(function(w) w$size > MAX_FILE_BYTES, written)
    if (length(big)) {
      refuse("structure", lapply(big, function(w) finding("too_large", w$name)))
    }
    written <- lapply(written, function(w) w[c("name", "sha256")])
    write_json(receipt(schema, policy, written), file.path(fresh, RECEIPT))
    # file.rename() warns on failure; the failure is the refusal.
    if (!suppressWarnings(file.rename(fresh, output))) {
      refuse("setup", list(finding("move_failed")))
    }
    done <- TRUE
  }

  # Writes `x` as JSON to `path` without writing through what is there: into a
  # new file of a random name beside it, which then replaces the entry at
  # `path` (a planted link is replaced, never followed). Stops on failure.
  write_json_beside <- function(x, path) {
    fresh <- tempfile(".export-gate-", tmpdir = dirname(path))
    # Sys.readlink() is NA for no entry, "" for one that is not a link.
    link <- Sys.readlink(fresh)
    if (file.exists(fresh) || (!is.na(link) && nzchar(link))) {
      stop("temporary name taken")
    }
    on.exit(unlink(fresh))
    write_json(x, fresh)
    if (!file.rename(fresh, path)) {
      stop("not replaced")
    }
  }

  # Best effort: a report that cannot be written does not change the result.
  write_report <- function(dir, result, code, findings) {
    if (is.null(dir) || !requireNamespace("jsonlite", quietly = TRUE)) {
      return(invisible(FALSE))
    }
    tryCatch(
      {
        dir.create(dir, showWarnings = FALSE)
        write_json_beside(
          list(
            gate_version = EXPORT_GATE_VERSION,
            result = result,
            code = code,
            findings = lapply(findings, function(f) {
              lapply(f, function(v) if (is.na(v)) NULL else v)
            })
          ),
          file.path(dir, REPORT)
        )
        invisible(TRUE)
      },
      error = function(e) invisible(FALSE),
      warning = function(w) invisible(FALSE)
    )
  }

  # The review of this pass beside the report, and no other run's: removed
  # first, and written only when there is one. Best effort, as the report.
  write_review <- function(dir, review) {
    if (is.null(dir)) {
      return(invisible(FALSE))
    }
    path <- file.path(dir, REVIEW)
    tryCatch(
      {
        unlink(path)
        # Removed first, even where jsonlite is missing.
        if (!is.null(review) && requireNamespace("jsonlite", quietly = TRUE)) {
          write_json_beside(review, path)
        }
        invisible(TRUE)
      },
      error = function(e) invisible(FALSE),
      warning = function(w) invisible(FALSE)
    )
  }

  # The data file names a gate receipt lists, or NULL if `path` is not one.
  receipt_files <- function(path) {
    r <- read_json_file(path)$doc
    if (
      !is_object(r) ||
        !identical(r$format, "reg-export-gate/receipt") ||
        !is_array(r$files)
    ) {
      return(NULL)
    }
    names <- vapply(
      r$files,
      function(f) {
        ok <- is_object(f) && is_string(f$name) && grepl(FILE_NAME, f$name)
        if (ok) f$name else NA_character_
      },
      ""
    )
    if (anyNA(names)) NULL else names
  }

  # The prior export in `output` or an empty folder is removed before anything
  # is checked, so a refused run never leaves an old export looking current. A
  # prior export is a gate receipt and only files it lists, no folders; the
  # gate deletes exactly those. Anything else is not the gate's to delete.
  clear_output <- function(output) {
    if (!file.exists(output)) {
      return(invisible())
    }
    if (!dir.exists(output)) {
      refuse("setup", list(finding("output_not_gate_export")))
    }
    listing <- function() {
      list.files(output, all.files = TRUE, no.. = TRUE, include.dirs = TRUE)
    }
    present <- listing()
    if (length(present)) {
      listed <- receipt_files(file.path(output, RECEIPT))
      paths <- file.path(output, present)
      if (
        is.null(listed) ||
          !all(present %in% c(RECEIPT, listed)) ||
          any(dir.exists(paths))
      ) {
        refuse("setup", list(finding("output_not_gate_export")))
      }
      # A file that will not go is caught by the listing below.
      suppressWarnings(file.remove(paths))
    }
    if (length(listing())) {
      refuse("setup", list(finding("output_not_removable")))
    }
    # The folder was just listed empty. R has no portable removal of an empty
    # folder alone: unlink() skips folders unless recursive, and file.remove()
    # refuses them on Windows.
    unlink(output, recursive = TRUE)
    if (file.exists(output)) {
      refuse("setup", list(finding("output_not_removable")))
    }
  }

  # A path as on disk: resolved if it exists, else its resolved folder and name.
  resolved <- function(path) {
    if (file.exists(path)) {
      normalizePath(path, winslash = "/")
    } else {
      file.path(normalizePath(dirname(path), winslash = "/"), basename(path))
    }
  }
  inside <- function(a, b) a == b || startsWith(a, paste0(b, "/"))

  check_paths <- function(staging, output) {
    if (!is_string(staging) || !dir.exists(staging)) {
      refuse("setup", list(finding("staging_missing")))
    }
    if (!is_string(output) || !dir.exists(dirname(output))) {
      refuse("setup", list(finding("output_parent_missing")))
    }
    s <- normalizePath(staging, winslash = "/")
    # An existing output is resolved on disk, so another spelling of staging
    # (case, Unicode form, a link, a Windows short name) cannot pass as a
    # different folder and be emptied by clear_output(). An output that does
    # not exist yet cannot be staging.
    o <- if (dir.exists(output)) {
      normalizePath(output, winslash = "/")
    } else {
      file.path(
        normalizePath(dirname(output), winslash = "/"),
        basename(output)
      )
    }
    if (inside(o, s) || inside(s, o)) {
      refuse("setup", list(finding("paths_overlap")))
    }
  }

  # Whether the report and the review may be written or removed in `dir`, the
  # diagnostics folder: staging resolves, and `dir` is not a link and is
  # neither in nor around staging or the output. The Rust gate's rule.
  diagnostics_apart <- function(staging, output, dir) {
    if (
      is.null(dir) ||
        !is_string(staging) ||
        !dir.exists(staging) ||
        !dir.exists(dirname(dir))
    ) {
      return(FALSE)
    }
    link <- Sys.readlink(dir)
    if (!is.na(link) && nzchar(link)) {
      return(FALSE)
    }
    s <- normalizePath(staging, winslash = "/")
    d <- resolved(dir)
    o <- resolved(output)
    !(inside(d, s) || inside(s, d) || inside(d, o) || inside(o, d))
  }

  # The version R would use: a loaded namespace's own, else the installed one's,
  # else NULL. A loaded namespace is not replaced by installing over it.
  package_version_of <- function(pkg) {
    if (isNamespaceLoaded(pkg)) {
      getNamespaceVersion(pkg)
    } else if (nzchar(system.file(package = pkg))) {
      utils::packageVersion(pkg)
    }
  }

  # Same helper in reg_mona_runner/extract.R: each script is uploaded to
  # MONA alone. Installs each package into R's default library (.libPaths()[1])
  # from the repository R's options name (MONA's own mirror), so neither `lib`
  # nor `repos` is set. It installs only when that library is writable and a
  # mirror is set: otherwise install.packages() would prompt (personal library,
  # mirror menu) or add a library path. A failure is not reported here: the
  # caller checks the packages again and refuses, naming the package (one that
  # loads with a warning is internal_warning). Errors and warnings are caught:
  # run()'s handlers would otherwise report a failed install as internal_error
  # or internal_warning, without the package's name.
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

  # concat_arrays() and write_parquet(version = "2.4") arrived in arrow 8 and 9.
  check_packages <- function() {
    arrow_ok <- function() {
      v <- package_version_of("arrow")
      !is.null(v) && package_version(v) >= ARROW_FLOOR
    }
    install_missing(c(
      if (is.null(package_version_of("jsonlite"))) "jsonlite",
      # An arrow loaded below the floor cannot be replaced in this session.
      if (!arrow_ok() && !isNamespaceLoaded("arrow")) "arrow",
      if (!has_sha256()) "digest"
    ))
    missing <- c(
      if (!requireNamespace("jsonlite", quietly = TRUE)) "jsonlite_missing",
      if (!requireNamespace("arrow", quietly = TRUE)) {
        "arrow_missing"
      } else if (!arrow_ok()) {
        "arrow_too_old"
      },
      if (!has_sha256()) "sha256_missing"
    )
    if (length(missing)) {
      refuse("setup", lapply(missing, finding))
    }
  }

  # ---- Review ---------------------------------------------------------------

  # The review compares a passing export with an approved one, the baseline,
  # verified against the receipt hash the caller names: row numbers and column
  # names only, never a value. It never changes a pass or a refusal.
  # reg_export_gate/DESIGN.md, "Review"; the Rust gate's review.rs.

  SHA256_HEX <- "^[0-9a-f]{64}$"

  # The baseline's receipt and files (raw, by name), if `folder` is exactly a
  # gate export whose receipt.json hashes to `receipt`, each file to the hash
  # the receipt lists; else NULL.
  verify_baseline <- function(folder, receipt) {
    # `link/` would resolve through a link; the plain spelling does not.
    folder <- sub("(.)[/\\\\]+$", "\\1", folder)
    if (
      !grepl(SHA256_HEX, receipt) ||
        !dir.exists(folder) ||
        nzchar(Sys.readlink(folder))
    ) {
      return(NULL)
    }
    # Every entry before any is read: a regular file, no link. R has no file
    # type, so a FIFO or device (whose read would block) is told by its size
    # of 0, which no file of a gate export has.
    present <- list.files(
      folder,
      all.files = TRUE,
      no.. = TRUE,
      include.dirs = TRUE
    )
    paths <- file.path(folder, present)
    size <- file.size(paths)
    if (
      !RECEIPT %in% present ||
        any(dir.exists(paths)) ||
        any(nzchar(Sys.readlink(paths))) ||
        anyNA(size) ||
        any(size == 0)
    ) {
      return(NULL)
    }
    bytes <- read_capped(file.path(folder, RECEIPT))
    if (is.null(bytes) || length(bytes) > MAX_FILE_BYTES) {
      return(NULL)
    }
    if (sha256(bytes) != receipt) {
      return(NULL)
    }
    text <- rawToChar(bytes)
    Encoding(text) <- "UTF-8"
    doc <- quiet(jsonlite::parse_json(text, simplifyVector = FALSE))
    if (
      !is_object(doc) ||
        !identical(doc$format, "reg-export-gate/receipt") ||
        !is_array(doc$files)
    ) {
      return(NULL)
    }
    listed <- doc$files
    ok <- vapply(
      listed,
      function(f) {
        is_object(f) && is_string(f$name) && grepl(FILE_NAME, f$name) &&
          is_string(f$sha256)
      },
      NA
    )
    if (!all(ok)) {
      return(NULL)
    }
    names <- vapply(listed, function(f) f$name, "")
    if (anyDuplicated(names) || !setequal(present, c(RECEIPT, names))) {
      return(NULL)
    }
    files <- list()
    for (f in listed) {
      b <- read_capped(file.path(folder, f$name))
      if (is.null(b) || length(b) > MAX_FILE_BYTES || sha256(b) != f$sha256) {
        return(NULL)
      }
      files[[f$name]] <- b
    }
    list(doc = doc, files = files)
  }

  # Each cell of a column as a self-delimiting token, equal exactly when the
  # cells are: "N" for null (Arrow's validity), else the value's byte length,
  # ":" and its exact text (a double by its bits, -0 as 0).
  cell_tokens <- function(column) {
    arr <- do.call(
      arrow::concat_arrays,
      c(column$chunks, list(type = column$type))
    )
    text <- if (arr$type$ToString() == "double") {
      bits <- as.vector(arr$View(arrow::int64())$cast(arrow::utf8()))
      bits[bits == "-9223372036854775808"] <- "0"
      bits
    } else {
      as.vector(arr$cast(arrow::utf8()))
    }
    nulls <- is_null(arr)
    # recycle0: a zero-row column gives no token, not one ":".
    token <- paste0(nchar(text, type = "bytes"), ":", text, recycle0 = TRUE)
    token[nulls] <- "N"
    token
  }

  # An export file's rows (keys: its dimension cells; values: one token vector
  # per other column), or NULL unless its bytes decode to exactly `spec`.
  export_rows <- function(spec, bytes) {
    cand <- decode_candidate(spec, bytes)
    if (length(cand$findings)) {
      return(NULL)
    }
    tokens <- lapply(cand$columns, cell_tokens)
    dims <- vapply(spec$columns, function(col) col$role == "dimension", NA)
    n <- if (length(tokens)) length(tokens[[1L]]) else 0L
    keys <- if (any(dims)) {
      do.call(paste, c(unname(tokens[dims]), sep = "|", recycle0 = TRUE))
    } else {
      rep("", n)
    }
    list(keys = keys, values = tokens[!dims])
  }

  # One file compared; rows are 1-based. A key on more than one row on either
  # side cannot be matched: its rows are new and the baseline's removed.
  compare_rows <- function(name, current, baseline) {
    n <- length(current$keys)
    out <- list(
      name = name,
      status = "new",
      new = as.list(seq_len(n)),
      changed = list(),
      removed = list()
    )
    if (is.null(baseline)) {
      return(out)
    }
    cur <- current$keys
    base <- baseline$keys
    unmatched <- union(cur[duplicated(cur)], base[duplicated(base)])
    b <- match(cur, base)
    b[cur %in% unmatched] <- NA
    matched <- which(!is.na(b))
    # Per value column, the matched rows where it differs.
    differs <- lapply(names(current$values), function(col) {
      current$values[[col]][matched] != baseline$values[[col]][b[matched]]
    })
    any_differs <- Reduce(`|`, differs, logical(length(matched)))
    changed <- lapply(which(any_differs), function(j) {
      cols <- names(current$values)[vapply(differs, `[[`, NA, j)]
      i <- matched[[j]]
      list(row = i, baseline_row = b[[i]], columns = as.list(cols))
    })
    new <- which(is.na(b))
    removed <- which(!base %in% cur | base %in% unmatched)
    out$status <- if (length(new) || length(changed) || length(removed)) {
      "changed"
    } else {
      "unchanged"
    }
    out$new <- as.list(new)
    out$changed <- changed
    out$removed <- as.list(removed)
    out
  }

  # The review of the export in `output` against the baseline (NULL: none).
  review <- function(output, schema, policy, baseline, baseline_receipt) {
    verified <- if (!is.null(baseline)) {
      verify_baseline(baseline, baseline_receipt)
    }
    pinned <- function(key, sha) {
      if (!is.null(verified)) identical(verified$doc[[key]]$sha256, sha)
    }
    state <- if (!is.null(baseline)) {
      list(
        receipt = if (grepl(SHA256_HEX, baseline_receipt)) baseline_receipt,
        verified = !is.null(verified),
        same_schema = pinned("schema", schema$sha256),
        same_policy = pinned("policy", policy$sha256)
      )
    }
    files <- lapply(schema$files, function(spec) {
      published <- function(col) col$role != "check_only"
      spec$columns <- Filter(published, spec$columns)
      current <- export_rows(spec, read_capped(file.path(output, spec$name)))
      if (is.null(current)) {
        stop("the gate's own export does not decode")
      }
      prior <- verified$files[[spec$name]]
      if (!is.null(prior)) {
        prior <- export_rows(spec, prior)
      }
      compare_rows(spec$name, current, prior)
    })
    list(
      format = "reg-export-gate/review",
      format_version = 1L,
      gate = list(implementation = "R", version = EXPORT_GATE_VERSION),
      receipt = sha256(read_bytes(file.path(output, RECEIPT))),
      baseline = state,
      files = files
    )
  }

  run <- function(
    staging,
    output,
    schema_path,
    policy_path,
    baseline,
    receipt
  ) {
    # A baseline comes with its receipt hash, both strings, or neither. (The
    # Rust binary refuses this as a usage error.)
    if (
      !identical(is.null(baseline), is.null(receipt)) ||
        (!is.null(baseline) && !(is_string(baseline) && is_string(receipt)))
    ) {
      refuse("setup", list(finding("baseline_invalid")))
    }
    check_paths(staging, output)
    check_packages()
    clear_output(output)
    schema <- load_schema(schema_path)
    policy <- load_policy(policy_path, schema)
    check_inventory(staging, schema)
    candidates <- check_structure(staging, schema)
    check_disclosure(candidates, policy)
    check_backstop(candidates)
    export(output, schema, policy, candidates)
    list(n = length(candidates), schema = schema, policy = policy)
  }

  function(
    staging,
    output,
    schema,
    policy,
    baseline = NULL,
    baseline_receipt = NULL
  ) {
    diagnostics <- if (is_string(output)) {
      file.path(dirname(output), ".diagnostics")
    }
    outcome <- tryCatch(
      withCallingHandlers(
        list(
          written = run(
            staging,
            output,
            schema,
            policy,
            baseline,
            baseline_receipt
          )
        ),
        # An R warning can quote a value: it refuses instead of printing.
        warning = function(w) {
          refuse("setup", list(finding("internal_warning")))
        }
      ),
      export_gate_stop = function(s) s,
      # Reported by its class alone: R and Arrow messages can quote values.
      error = function(e) {
        list(
          code = "setup",
          findings = list(finding(paste0("internal_error:", class(e)[1L])))
        )
      }
    )
    stopped <- if (is.null(outcome$written)) outcome
    # Checked after the run, when the output is as it will stay.
    report_dir <- if (
      isTRUE(quiet(diagnostics_apart(staging, output, diagnostics)))
    ) {
      diagnostics
    }
    written <- outcome$written
    if (is.null(stopped)) {
      write_report(report_dir, "pass", NULL, list())
      # Apart from the check: no review, or a review that fails, changes a pass.
      write_review(
        report_dir,
        tryCatch(
          review(
            output,
            written$schema,
            written$policy,
            baseline,
            baseline_receipt
          ),
          error = function(e) NULL,
          warning = function(w) NULL
        )
      )
      say("export gate ", EXPORT_GATE_VERSION, ": pass, ", written$n, " files")
      say("  written with receipt.json to ", output)
      return(invisible("pass"))
    }
    reported <- write_report(
      report_dir,
      "refused",
      stopped$code,
      stopped$findings
    )
    write_review(report_dir, NULL)
    say("export gate ", EXPORT_GATE_VERSION, ": refused (", stopped$code, ")")
    for (f in stopped$findings) {
      say(
        "  ",
        f$rule,
        if (!is.na(f$file)) paste0(" file=", f$file),
        if (!is.na(f$column)) paste0(" column=", f$column),
        if (!is.na(f$position)) paste0(" position=", f$position),
        if (!is.na(f$detail)) paste0(" detail=", f$detail)
      )
    }
    stop(structure(
      class = c("export_gate_refusal", "error", "condition"),
      list(
        message = paste0(
          "export gate refused (",
          stopped$code,
          ")",
          # Only a report this run wrote: an older one may sit there.
          if (isTRUE(reported)) {
            paste0("; report in ", file.path(diagnostics, REPORT))
          } else {
            "; no report written"
          }
        ),
        call = NULL,
        code = stopped$code
      )
    ))
  }
})
