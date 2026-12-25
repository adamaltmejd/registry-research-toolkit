# export_gate.R: the export gate's check for MONA (reg_export_gate).
#
# run.R takes the code's tree hash before the pipeline runs,
#
#   source <- source_hash(".", c("run.R", "src"))
#
# and the pipeline's last step calls
#
#   export_gate(staging, output, schema, policy, source)
#
# over the complete candidate output in `staging`; the receipt records the
# source. It checks, in order: the
# inventory, each file's structure (and that the true figures and cell keys
# the pipeline supplies are possible), then disclosure. It applies the
# disclosure control itself: it writes every published count from its true
# count and cell key (the cell key method, the policy's p-table), suppresses
# (nulls) what rests on too few true persons and rounds every statistic. An
# identifier backstop scans what it publishes. Only if every file passes does
# it write each published table afresh (the decoded data only, never the
# author's bytes) with receipt.json into a new folder beside `output` and
# rename that folder to `output`, so the files and the receipt appear
# together. Staging is left as it was. On any refusal there is no `output`
# folder and the call signals an error of class "export_gate_refusal" whose
# `code` is the refusal category. Findings name a schema file or column, or
# the position of one the schema does not declare, and a rule, never a value;
# they go to .diagnostics/export_gate_report.json beside `output`, never into
# it.
#
# After a pass it writes .diagnostics/export_gate_review.json: which rows are
# new, changed or removed since an approved export, named by
#
#   export_gate(staging, output, schema, policy, source,
#     baseline = <that export folder>, baseline_receipt = <its receipt SHA-256>)
#
# and each row's review flags (the pipeline's, then the gate's dominance and
# balanced_panel), by row numbers, column names and the policy's flag codes,
# never a value. It never changes the result.
#
# Rationale, the schema and policy formats and the refusal codes:
# reg_export_gate/DESIGN.md. Packages: base R (>= 4.2), jsonlite and arrow (>= 9),
# plus SHA-256 from tools::sha256sum (R >= 4.5) or else the digest package. A
# call installs any that are missing or too old into R's default library first.
#
# Fixed toolkit code: copy it unchanged. Its version is in every receipt.

EXPORT_GATE_VERSION <- "0.16.0"

export_gate <- local({
  RECEIPT <- "receipt.json"
  # The receipt format this gate writes, and the only one a baseline verifies
  # under.
  RECEIPT_VERSION <- 4L
  ARROW_FLOOR <- "9.0.0"
  REPORT <- "export_gate_report.json"
  REVIEW <- "export_gate_review.json"
  # The one key size: cell_key.R's, keys modulo 2^26.
  KEY_BITS <- 26L
  # A data file's size caps, the Rust gate's: a policy's where it sets none
  # (maintainer, 2026-11-04), and the most a policy may set, which a sealed
  # export is read back under whatever policy wrote it (maintainer,
  # 2026-12-15). A staging file and its rewrite are within the bytes, a staging
  # file within the rows.
  DEFAULT_CAPS <- list(bytes = 8 * 1024 * 1024, rows = 100000)
  CEILING_CAPS <- list(bytes = 64 * 1024 * 1024, rows = 1000000)
  # A receipt or review lists row numbers, so it may grow past the files' cap;
  # the Rust gate's MAX_RECORD_BYTES.
  MAX_RECORD_BYTES <- 64 * 1024 * 1024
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
    "check_only",
    "review_flag"
  )
  # Gate-written: absent from staging.
  COUNT_ROLES <- c("count", "person_count")
  # Never exported.
  UNPUBLISHED_ROLES <- c("check_only", "review_flag")
  COLUMN_FIELDS <- c(
    "support",
    "unit_support",
    "units",
    "cell_key",
    "persons",
    "min_support",
    "parameters",
    "cells",
    "dominance",
    "nonzero",
    "values",
    "required",
    "description"
  )
  # The support file's dimension naming each cell, and the gate's own review
  # flags, in the order a row lists them after the pipeline's.
  CELL <- "cell"
  DOMINANCE <- "dominance"
  BALANCED_PANEL <- "balanced_panel"
  CELL_KEY_ZERO <- "cell_key_zero"
  ZERO_CONTRIBUTORS <- "zero_contributors"
  SMALL_SHARE <- "small_share"
  ID_LIKE_LABELS <- "id_like_labels"
  # The model statistics the residual degrees-of-freedom rule suppresses.
  DF_SCOPE <- c(
    "estimate",
    "std_error",
    "p_value",
    "ci_lower",
    "ci_upper",
    "first_stage_f",
    "r_squared",
    "wald_chi2",
    "clusters"
  )
  # The model columns some rules read by name (DESIGN.md, "The gate applies
  # the disclosure control"); a file holding a statistic of one of these names
  # (or, for inference, a dimension) gets their rules.
  SUPPLIED <- c("p_value", "ci_lower", "ci_upper")
  # The inference class (R8, DESIGN.md): every model statistic but the
  # estimate, each of which on an intercept-only fit gives back the standard
  # error, or is suppressed with them all. The intercept-only rule suppresses
  # it; setup requires it double, beside the parameter count. A model
  # statistic added to the schema joins it unless it cannot reveal the
  # standard error.
  INFERENCE_CLASS <- c(
    "std_error", "p_value", "ci_lower", "ci_upper",
    "first_stage_f", "r_squared", "wald_chi2"
  )
  SLUG <- "^[a-z0-9][a-z0-9_-]*$"
  FILE_NAME <- "^[a-z0-9][a-z0-9_-]*[.]parquet$"
  COLUMN_NAME <- "^[a-z][a-z0-9_]*$"
  INT64_MAX <- "9223372036854775807"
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
    position = NA_integer_
  ) {
    list(
      file = file,
      column = column,
      position = position,
      rule = rule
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
  # A JSON integer literal in int32 (jsonlite gives those as R integers; 10.0, 1e1
  # and anything past int32 arrive as doubles), the range the Rust gate's i32
  # fields take, so both gates accept and refuse the same values.
  is_count <- function(x) {
    is.integer(x) && length(x) == 1L && !is.na(x) && x >= 1L
  }
  is_flag <- function(x) is.logical(x) && length(x) == 1L && !is.na(x)
  is_object <- function(x) is.list(x) && !is.null(names(x))
  is_array <- function(x) is.list(x) && is.null(names(x)) && length(x) > 0L
  closed <- function(x, required, optional = character()) {
    is_object(x) &&
      !anyDuplicated(names(x)) &&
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

  # The stock schema this gate reads (`reg_export_gate/schemas/`; the Rust gate
  # takes it from its compiled-in copy): keep it equal to the schema file's version.
  STOCK_SCHEMA <- list(name = "aggregates", version = 6L)

  # The line beside a setup refusal when the project pins another version of
  # the stock schema than this gate reads, or NULL.
  stale_pin_note <- function(schema, policy) {
    # Never aborts or replaces the refusal it sits beside: a failed read is no note.
    tryCatch(
      {
        policy_doc <- read_json_file(policy)$doc
        docs <- list(
          read_json_file(schema)$doc,
          if (is_object(policy_doc)) policy_doc$schema
        )
        for (d in docs) {
          if (
            is_object(d) &&
              identical(d$name, STOCK_SCHEMA$name) &&
              is_int(d$version, -.Machine$integer.max) &&
              d$version != STOCK_SCHEMA$version
          ) {
            return(paste0(
              "this gate reads ",
              STOCK_SCHEMA$name,
              " schema version ",
              STOCK_SCHEMA$version,
              "; the project pins version ",
              d$version,
              ": move the project to the plugin's current pinned files, see ",
              "\"Schema migrations\" in the regkit plugin's research skill, ",
              "references/export-gate.md"
            ))
          }
        }
        NULL
      },
      error = function(e) NULL,
      warning = function(w) NULL
    )
  }


  # ---- Setup: schema and policy ---------------------------------------------

  is_int <- function(x, min) {
    is.integer(x) && length(x) == 1L && !is.na(x) && x >= min
  }
  # A non-empty list of distinct strings.
  is_strings <- function(x) {
    is_array(x) && all(vapply(x, is_string, NA)) && !anyDuplicated(unlist(x))
  }

  # Whether a column's role, type and fields fit together; `col_of` gives a
  # column of the same file by name. The Rust gate's valid_column.
  valid_column <- function(col, col_of) {
    names_role <- function(field, roles) {
      is_string(field) && !is.null(col_of(field)) && col_of(field)$role %in% roles
    }
    given <- function(field) !is.null(col[[field]])
    optional <- function(field, roles) !given(field) || names_role(col[[field]], roles)
    count_fields <- given("units") || given("cell_key") || given("persons")
    statistic_fields <- any(vapply(
      c("support", "unit_support", "min_support", "parameters", "cells", "dominance", "nonzero"),
      given,
      NA
    ))
    plain <- !count_fields && !statistic_fields && !given("values") && !given("required")
    switch(
      col$role,
      dimension = !count_fields &&
        !statistic_fields &&
        (!given("values") || (col$type == "string" && is_strings(col$values))) &&
        (!given("required") || is_flag(col$required)),
      # A check-only column is a truth, a cell key or a dominance share;
      # valid_columns() checks which, and its type.
      check_only = plain,
      review_flag = col$type == "string" && plain,
      count = ,
      person_count = col$type == "integer" &&
        optional("units", "check_only") &&
        optional("cell_key", "check_only") &&
        optional("persons", "check_only") &&
        !(given("units") && identical(col$units, col$cell_key)) &&
        !statistic_fields &&
        !given("values") &&
        !given("required"),
      statistic = given("support") &&
        names_role(col$support, c(COUNT_ROLES, "check_only")) &&
        optional("unit_support", "check_only") &&
        optional("parameters", "check_only") &&
        optional("nonzero", "check_only") &&
        # A magnitude's contributors are counted beside its shares.
        (!given("dominance") || given("nonzero")) &&
        (!given("min_support") || is_count(col$min_support)) &&
        (!given("cells") || is_flag(col$cells)) &&
        (!given("dominance") ||
          (is_strings(col$dominance) &&
            length(col$dominance) == 2L &&
            all(vapply(col$dominance, names_role, NA, roles = "check_only")))) &&
        !count_fields &&
        !given("values") &&
        !given("required")
    )
  }

  valid_columns <- function(file) {
    columns <- file$columns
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
    cells <- file$cells
    if (
      !is.null(cells) &&
        !(closed(cells, c("file", "within")) &&
          is_string(cells$file) &&
          is_string(cells$within) &&
          identical(col_of(cells$within)$role, "check_only"))
    ) {
      return(FALSE)
    }
    # A check-only column is exactly one of a truth, a key (both integers) and
    # a dominance share (a double), so some rule reads it and as one thing.
    truths <- c(
      unlist(lapply(columns, function(col) {
        unlist(col[c("support", "unit_support", "units", "persons", "parameters", "nonzero")])
      })),
      cells$within
    )
    keys <- unlist(lapply(columns, function(col) col$cell_key))
    shares <- unlist(lapply(columns, function(col) unlist(col$dominance)))
    roles <- vapply(columns, function(col) col$role, "")
    types <- vapply(columns, function(col) col$type, "")
    check_only <- roles == "check_only"
    uses <- (names %in% truths) + (names %in% keys) + (names %in% shares)
    used <- all(uses[check_only] == 1L) &&
      all(types[check_only] %in% c("integer", "double")) &&
      all((types[check_only] == "double") == (names[check_only] %in% shares))
    # The parameters the degrees-of-freedom and intercept-only rules read.
    rank <- col_of("rank")
    parameters <- identical(rank$role, "statistic") && !is.null(rank$parameters) &&
      identical(col_of("n_obs")$role %in% COUNT_ROLES, TRUE)
    # At least one column is exported.
    any(!roles %in% UNPUBLISHED_ROLES) &&
      sum(roles == "review_flag") <= 1L &&
      used &&
      all(vapply(columns, valid_column, NA, col_of = col_of)) &&
      all(vapply(columns, function(col) is.null(col$cells) || !is.null(cells), NA)) &&
      # The degrees-of-freedom rule reads parameters on rank beside the n_obs
      # count only: declared anywhere else, the rule would not run. wald_chi2
      # names the fit parameters, the fewest of any fit its row rests on, and
      # only the dedicated fit_params_true (dedicated keeps it to that field):
      # a test across models with the total, or any count, in their place
      # would hide an intercept-only fit it spans.
      all(vapply(columns, function(col) {
        is.null(col$parameters) ||
          (col$name == "rank" && identical(col_of("n_obs")$role %in% COUNT_ROLES, TRUE)) ||
          (col$name == "wald_chi2" && parameters &&
            identical(col$parameters, "fit_params_true") &&
            identical(col_of("fit_params_true")$role, "check_only") &&
            identical(col_of("fit_params_true")$type, "integer"))
      }, NA)) &&
      all(vapply(columns, function(col) {
        col$role != "statistic" || col$name != "wald_chi2" || !is.null(col$parameters)
      }, NA)) &&
      # The cluster rules read clusters as a count only: as a statistic
      # (aggregates version 4), they would not run.
      all(vapply(columns, function(col) col$name != "clusters" || col$role %in% COUNT_ROLES, NA)) &&
      # The cluster and intercept-only rules suppress the inference class as
      # doubles, the intercept-only rule on the parameters rank names beside
      # n_obs: of another type, or without those parameters, one would publish
      # where a rule would suppress it. A dimension of those names is published
      # as staged, under no rule, so it is refused too; a count (the gate
      # writes it) or an unpublished column is not the figure.
      all(vapply(columns, function(col) {
        !col$name %in% INFERENCE_CLASS ||
          (col$role != "dimension" &&
            (col$role != "statistic" || (col$type == "double" && parameters)))
      }, NA)) &&
      dedicated(file)
  }

  # Every field of a file that names a column, as the names it reads: a
  # support resolved through the count it names to that count's truth (any
  # column with units), then each truth, key, parameter count, share and the
  # cells' within. The Rust gate's columns_naming.
  named_in <- function(file) {
    by_name <- function(name) Find(function(col) identical(col$name, name), file$columns)
    support_truth <- function(s) {
      count <- by_name(s)
      if (!is.null(count) && !is.null(count$units)) count$units else s
    }
    c(
      unlist(lapply(file$columns, function(col) {
        c(
          unlist(col[c("unit_support", "units", "persons", "cell_key", "parameters", "nonzero")]),
          if (!is.null(col$support)) support_truth(col$support),
          unlist(col$dominance)
        )
      })),
      file$cells$within
    )
  }

  # One column, one role (DESIGN.md, "Bindings"): each truth a disclosure rule
  # reads as one thing only, rank's parameters, wald_chi2's fit parameters, the
  # n_obs count's rows and the cluster count's clusters, is a column no other
  # field names, and a statistic's non-zero contributors one that only nonzero
  # fields name, whatever role the naming columns declare. Shared with a
  # support or another count, a rule would read the wrong figure: 10 schools
  # as the parameters of an intercept-only fit. The Rust gate's dedicated.
  dedicated <- function(file) {
    named <- named_in(file)
    field <- function(name, key) {
      col <- Find(function(col) identical(col$name, name), file$columns)
      col[[key]]
    }
    read <- c(
      field("rank", "parameters"), field("wald_chi2", "parameters"),
      field("n_obs", "units"), field("clusters", "units")
    )
    nonzero <- unlist(lapply(file$columns, function(col) col$nonzero))
    all(vapply(read, function(truth) sum(named == truth) == 1L, NA)) &&
      all(vapply(nonzero, function(truth) sum(named == truth) == sum(nonzero == truth), NA))
  }

  # The support file a file's `cells` names: another file of the schema that
  # names no cells itself, with a string dimension `cell` and exactly one
  # count. Each of its other dimensions that the naming file has is a
  # dimension there of the same type. The Rust gate's valid_cells.
  valid_cells <- function(files, file) {
    if (is.null(file$cells)) {
      return(TRUE)
    }
    names <- vapply(files, function(f) f$name, "")
    at <- match(file$cells$file, names)
    if (is.na(at) || identical(names[[at]], file$name)) {
      return(FALSE)
    }
    support <- files[[at]]
    col_in <- function(f, name) Filter(function(c) identical(c$name, name), f$columns)
    cell <- col_in(support, CELL)
    dims <- Filter(function(c) c$role == "dimension" && c$name != CELL, support$columns)
    shared <- vapply(dims, function(d) {
      own <- col_in(file, d$name)
      !length(own) || (own[[1L]]$role == "dimension" && own[[1L]]$type == d$type)
    }, NA)
    is.null(support$cells) &&
      sum(vapply(support$columns, function(c) c$role %in% COUNT_ROLES, NA)) == 1L &&
      length(cell) == 1L &&
      cell[[1L]]$role == "dimension" &&
      cell[[1L]]$type == "string" &&
      all(shared)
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
          closed(f, c("name", "columns"), c("cells", "description")) &&
            is_string(f$name) &&
            grepl(FILE_NAME, f$name) &&
            valid_columns(f)
        },
        NA
      ))
    ok <- ok && all(vapply(s$files, valid_cells, NA, files = s$files))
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

  # The policy's cell key as vectors (one entry per p-table row), or NULL
  # unless it is valid: every true count from 0 to the last has rows whose
  # intervals tile [0, 1); no noise exceeds d; a true 0 publishes 0 and no
  # true count publishes a negative count or one in 1..js. A truth past the last
  # row draws that row's noise, so every such truth that is published (at or
  # above `floor`) must land above js with the row's smallest noise. Bounds are
  # the doubles jsonlite (C strtod) parses, as the Rust gate's are.
  cell_key_of <- function(ck, floor) {
    if (
      !closed(ck, c("key_bits", "d", "v", "js", "ptable")) ||
        !identical(ck$key_bits, KEY_BITS) ||
        !is_int(ck$d, 0L) ||
        !(is.numeric(ck$v) && length(ck$v) == 1L) ||
        !is_int(ck$js, 0L) ||
        !is_array(ck$ptable)
    ) {
      return(NULL)
    }
    number <- function(x) is.numeric(x) && length(x) == 1L && !is.na(x)
    rows_ok <- vapply(
      ck$ptable,
      function(r) {
        is.list(r) &&
          is.null(names(r)) &&
          length(r) == 4L &&
          is_int(r[[1L]], 0L) &&
          is_int(r[[2L]], -.Machine$integer.max) &&
          number(r[[3L]]) &&
          number(r[[4L]])
      },
      NA
    )
    if (!all(rows_ok)) {
      return(NULL)
    }
    field <- function(k) vapply(ck$ptable, function(r) as.double(r[[k]]), 0)
    out <- list(
      key_bits = ck$key_bits,
      d = ck$d,
      truth = field(1L),
      noise = field(2L),
      lo = field(3L),
      hi = field(4L)
    )
    for (i in seq(0, max(out$truth))) {
      at <- which(out$truth == i)
      at <- at[order(out$lo[at])]
      n <- length(at)
      published <- i + out$noise[at]
      tiles <- n > 0L &&
        out$lo[at[1L]] == 0 &&
        out$hi[at[n]] == 1 &&
        all(out$lo[at][-1L] == out$hi[at][-n]) &&
        all(out$lo[at] < out$hi[at])
      if (
        !tiles ||
          any(abs(out$noise[at]) > ck$d) ||
          any(published < 0) ||
          any(published >= 1 & published <= ck$js) ||
          (i == 0 && any(published != 0))
      ) {
        return(NULL)
      }
    }
    last <- max(out$truth)
    if (max(last + 1, floor) + min(out$noise[out$truth == last]) <= ck$js) {
      return(NULL)
    }
    out
  }

  # The dominance rule: one (n, k) pair per n (1 or 2, all two shares can
  # evaluate), each k in (0, 1] (the double jsonlite's strtod parses, as the
  # Rust gate's), and `dominance` among the review flags.
  valid_dominance <- function(rules, flags) {
    ok <- is_array(rules) &&
      all(vapply(rules, function(r) {
        is.list(r) && is.null(names(r)) && length(r) == 2L &&
          is_int(r[[1L]], 1L) && r[[1L]] <= 2L &&
          is.numeric(r[[2L]]) && length(r[[2L]]) == 1L && !is.na(r[[2L]]) &&
          r[[2L]] > 0 && r[[2L]] <= 1
      }, NA))
    ok && !anyDuplicated(vapply(rules, function(r) r[[1L]], 0L)) && DOMINANCE %in% flags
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
        "min_cell_count",
        "cell_key",
        "r_squared_min_rank"
      ),
      c(
        "description",
        "statistic_significant_digits",
        "min_contributors",
        "dominance",
        "review_flags",
        "exact_units",
        "max_file_bytes",
        "max_rows"
      )
    ) &&
      is_string(p$name) &&
      grepl(SLUG, p$name) &&
      is_count(p$version) &&
      closed(p$schema, c("name", "version")) &&
      is_string(p$schema$name) &&
      is_count(p$schema$version) &&
      is_count(p$min_cell_count) &&
      (is.null(p$min_contributors) || is_count(p$min_contributors)) &&
      # 17 digits name every double, so more would be no rule at all.
      (is.null(p$statistic_significant_digits) ||
        (is_count(p$statistic_significant_digits) &&
          p$statistic_significant_digits <= 17)) &&
      (is.null(p$review_flags) ||
        (is_strings(p$review_flags) &&
          all(grepl(COLUMN_NAME, unlist(p$review_flags))))) &&
      (is.null(p$dominance) || valid_dominance(p$dominance, unlist(p$review_flags))) &&
      (is.null(p$exact_units) ||
        (is_strings(p$exact_units) &&
          all(grepl(COLUMN_NAME, unlist(p$exact_units))))) &&
      # Each size cap the policy names is at least 1 and at most the ceiling's;
      # only an absent one takes the default (jsonlite reads a null as NULL).
      (!"max_file_bytes" %in% names(p) ||
        (is_count(p$max_file_bytes) && p$max_file_bytes <= CEILING_CAPS$bytes)) &&
      (!"max_rows" %in% names(p) || (is_count(p$max_rows) && p$max_rows <= CEILING_CAPS$rows)) &&
      is_count(p$r_squared_min_rank)
    cell_key <- if (ok) cell_key_of(p$cell_key, p$min_cell_count)
    if (is.null(cell_key)) {
      refuse("setup", list(finding("policy_invalid", where)))
    }
    columns <- unlist(lapply(schema$files, `[[`, "columns"), recursive = FALSE)
    # A column minimum raises the floor, never restates or lowers it.
    lowers <- any(vapply(
      columns,
      function(col) !is.null(col$min_support) && col$min_support <= p$min_cell_count,
      NA
    ))
    unflagged <- is.null(p$review_flags) &&
      any(vapply(columns, function(col) col$role == "review_flag", NA))
    # The gate's own flags need their rule and their code.
    shares <- is.null(p$dominance) &&
      any(vapply(columns, function(col) !is.null(col$dominance), NA))
    contributors <- is.null(p$min_contributors) &&
      any(vapply(columns, function(col) !is.null(col$nonzero), NA))
    panels <- !BALANCED_PANEL %in% unlist(p$review_flags) &&
      any(vapply(columns, function(col) !is.null(col$persons), NA))
    if (
      p$schema$name != schema$name ||
        p$schema$version != schema$version ||
        lowers ||
        unflagged ||
        shares ||
        panels ||
        contributors
    ) {
      refuse("setup", list(finding("policy_schema_mismatch", where)))
    }
    # Every count names its truth and its cell key: the gate writes it from them.
    for (f in schema$files) {
      for (col in f$columns) {
        if (col$role %in% COUNT_ROLES && (is.null(col$units) || is.null(col$cell_key))) {
          refuse("setup", list(finding("units_required", f$name, col$name)))
        }
      }
    }
    # A public unit's count drops only its own noise and floor: every n_units
    # the list can reach (beside a string unit) must be a count of units on its
    # persons, which keep their floor, and its truth named by nothing but its
    # own units and statistics' unit_support, whatever role the naming columns
    # declare (another count of any role, a persons link or a support reads it
    # as persons), or the exact count would publish persons.
    if (length(p$exact_units)) {
      for (f in schema$files) {
        col_of <- function(name) Filter(function(col) identical(col$name, name), f$columns)
        unit <- col_of("unit")
        has_unit <- length(unit) &&
          identical(unit[[1L]]$role, "dimension") &&
          identical(unit[[1L]]$type, "string")
        n_units <- col_of("n_units")
        if (has_unit && length(n_units) && n_units[[1L]]$role %in% COUNT_ROLES) {
          col <- n_units[[1L]]
          # Its truth is named only as its own units and as a statistic's
          # unit_support, whatever role the naming columns declare: any other
          # field naming it (another count of any role, a persons link, a
          # support) reads it as persons.
          named <- named_in(f)
          unit_supports <- unlist(lapply(f$columns, function(c) c$unit_support))
          shared <- sum(named == col$units) - sum(unit_supports == col$units) > 1L
          # Its persons are the truth of a gate-written n_persons in the same
          # file: a swap with no person count beside it leaves nothing else
          # naming the persons' truth, so only that binding shows the persons
          # are persons.
          n_persons <- col_of("n_persons")
          floored <- length(n_persons) &&
            n_persons[[1L]]$role %in% COUNT_ROLES &&
            !is.null(n_persons[[1L]]$units) &&
            identical(n_persons[[1L]]$units, col$persons)
          if (col$role != "count" || is.null(col$persons) || shared || !floored) {
            refuse("setup", list(finding("exact_units_without_persons", f$name, col$name)))
          }
        }
      }
    }
    list(
      name = p$name,
      version = p$version,
      min_cell_count = p$min_cell_count,
      min_contributors = p$min_contributors,
      statistic_significant_digits = p$statistic_significant_digits,
      dominance = p$dominance,
      cell_key = cell_key,
      review_flags = unlist(p$review_flags),
      exact_units = unlist(p$exact_units),
      caps = list(
        bytes = if (is.null(p$max_file_bytes)) DEFAULT_CAPS$bytes else p$max_file_bytes,
        rows = if (is.null(p$max_rows)) DEFAULT_CAPS$rows else p$max_rows
      ),
      r_squared_min_rank = p$r_squared_min_rank,
      sha256 = read$sha256
    )
  }

  # ---- The checks ---------------------------------------------------------------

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

  # A file's bytes, at most `cap` plus one, or NULL if unreadable.
  read_capped <- function(path, cap) {
    quiet({
      con <- file(path, "rb")
      on.exit(close(con))
      readBin(con, "raw", n = cap + 1)
    })
  }

  # Each schema file, read once into memory (at most the policy's byte cap plus one
  # byte) and parsed from those bytes, so no file handle stays open in staging.
  # The order is the Rust gate's: the byte cap, the footer's row count, the
  # columns against the schema, then the rows, counted again as decoded. The
  # result is a candidate with its columns (one per staged column: the
  # schema's less its gate-written counts, in schema order) or its structure
  # findings.
  read_candidate <- function(staging, spec, caps) {
    bytes <- read_capped(file.path(staging, spec$name), caps$bytes)
    cand <- decode_candidate(only(spec, staged), bytes, caps)
    cand$spec <- spec
    # One array per column: compute functions then take each column whole.
    cand$columns <- lapply(cand$columns, function(column) {
      do.call(arrow::concat_arrays, c(column$chunks, list(type = column$type)))
    })
    cand
  }

  # The candidate decoded from a file's bytes (NULL: unreadable) under `caps`,
  # with `rows`, the footer's declared rows where it was read (for the report).
  decode_candidate <- function(spec, bytes, caps) {
    file <- spec$name
    rows <- NULL
    fail <- function(rule) {
      list(spec = spec, findings = list(finding(rule, file)), rows = rows)
    }
    if (is.null(bytes)) {
      return(fail("unreadable"))
    }
    if (length(bytes) > caps$bytes) {
      return(fail("too_large"))
    }
    reader <- quiet(arrow::ParquetFileReader$create(bytes))
    if (is.null(reader)) {
      return(fail("unreadable"))
    }
    rows <- reader$num_rows
    # simplify: the footer's total only; the Rust gate also checks each row
    # group's count and their sum before decoding. The recount after decoding
    # below catches a footer that understates, at the cost of decoding it.
    if (rows > caps$rows) {
      return(fail("too_large"))
    }
    schema <- quiet(reader$GetSchema())
    if (is.null(schema)) {
      return(fail("unreadable"))
    }
    findings <- check_columns(spec, schema)
    if (length(findings)) {
      return(list(spec = spec, findings = findings, rows = rows))
    }
    table <- quiet(reader$ReadTable())
    if (is.null(table)) {
      return(fail("unreadable"))
    }
    if (table$num_rows > caps$rows) {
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
    # Arrow R reads a string column's bytes unchecked, where the Rust reader
    # refuses text that is not UTF-8. It errors on bytes holding a NUL.
    text <- vapply(spec$columns, function(col) col$type == "string", NA)
    utf8 <- function(c) isTRUE(quiet(all(validUTF8(as.vector(c)))))
    if (!all(vapply(columns[text], utf8, NA))) {
      return(fail("unreadable"))
    }
    list(spec = spec, columns = columns, rows = rows)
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

  # The file spec with only the columns `keep` admits; the staged ones (the
  # pipeline writes them) and the published ones (the export holds them).
  only <- function(spec, keep) {
    spec$columns <- Filter(keep, spec$columns)
    spec
  }
  staged <- function(col) !col$role %in% COUNT_ROLES
  published <- function(col) !col$role %in% UNPUBLISHED_ROLES

  # Null-ness is Arrow's validity, which is what the rewrite writes, never R's
  # NA conversion: R reads some valid values as NA (a NaN whose low word is
  # 1954, int32 INT_MIN, the int64 NA sentinel). So these rules use Arrow
  # compute functions, and such a NaN is a NaN, such an integer a value.
  any_true <- function(x) any(as.vector(x), na.rm = TRUE)
  is_null <- function(column) as.vector(arrow::call_function("is_null", column))

  compare <- function(f, x, y) as.vector(arrow::call_function(f, x, y))
  int64 <- function(x) arrow::Scalar$create(x, arrow::int64())
  # Per row: the integer column is below `min` (NA where null). A minimum past
  # int64 (2^63 and up) is above every value; Arrow would clamp it to
  # INT64_MAX, letting that value pass.
  below_int <- function(column, min) {
    if (min >= 2^63) {
      return(!is_null(column))
    }
    compare("less", column$cast(arrow::int64()), int64(min))
  }
  # Sums and differences of truths are exact, with no wrap: the Rust gate uses
  # i128, R has none, so both sides are widened to Arrow's decimal128(20, 0)
  # and the result is decimal128(21, 0), where any sum or difference of two
  # int64 values fits. Bounds are built from text in that type; one past 10^20
  # is above every such result, so it is capped there.
  wide <- function(a) a$cast(arrow::decimal128(20L, 0L))
  difference <- function(a, b) arrow::call_function("subtract", wide(a), wide(b))
  decimal <- function(text) {
    arrow::Scalar$create(text, arrow::utf8())$cast(arrow::decimal128(21L, 0L))
  }
  bound <- function(x) decimal(sprintf("%.0f", sign(x) * min(abs(x), 1e20)))
  # Per row: `x` true units is a small cell (1 to `min - 1`). Zero singles out
  # no one.
  small <- function(x, min) !below_int(x, 1) & below_int(x, min)

  # A decoded file's column by name, and the check-only column holding the
  # truth a statistic's support rests on (the support itself when check-only,
  # else the support count's units).
  spec_of <- function(cand, name) {
    for (col in cand$spec$columns) {
      if (identical(col$name, name)) return(col)
    }
  }
  truth_of <- function(cand, support) {
    s <- spec_of(cand, support)
    if (s$role == "check_only") support else s$units
  }
  # A model column (DESIGN.md, "The gate applies the disclosure control"): the
  # column of that name if it has that role and type, else NULL.
  model_column <- function(cand, name, role = "statistic", type = NULL) {
    s <- spec_of(cand, name)
    if (!is.null(s) && s$role == role && (is.null(type) || s$type == type)) {
      cand$columns[[name]]
    }
  }

  # A gate-written count of this name, as a model column.
  model_count <- function(cand, name) {
    s <- spec_of(cand, name)
    if (!is.null(s) && s$role %in% COUNT_ROLES) s
  }

  # Per row, whether `col` is the n_units count on a row whose unit the policy
  # declares public: counted exactly, floored on its persons only.
  exact_rows <- function(cand, col, policy) {
    n <- if (length(cand$columns)) cand$columns[[1L]]$length() else 0L
    unit <- model_column(cand, "unit", role = "dimension", type = "string")
    if (col$name != "n_units" || !col$role %in% COUNT_ROLES || is.null(unit)) {
      return(rep(FALSE, n))
    }
    v <- as.vector(unit)
    !is.na(v) & v %in% policy$exact_units
  }

  # The structure rules on values: what the pipeline supplies must be possible
  # evidence before any figure is written from it. The Rust gate's rules.rs.
  check_values <- function(cand, policy) {
    found <- character()
    add <- function(rule, column) found <<- union(found, paste(rule, column, sep = "\t"))
    columns <- cand$columns
    ck <- policy$cell_key
    for (col in cand$spec$columns) {
      if (!col$role %in% COUNT_ROLES) next
      truth <- columns[[col$units]]
      key <- columns[[col$cell_key]]$cast(arrow::int64())
      # A public unit is counted without its key, which may then be null.
      exact <- exact_rows(cand, col, policy)
      bad <- (is_null(truth) & !is_null(key)) |
        (!is_null(truth) & is_null(key) & !exact) |
        compare("less", key, int64(0)) |
        compare("greater_equal", key, int64(2^ck$key_bits)) |
        (compare("equal", truth$cast(arrow::int64()), int64(0)) &
          compare("not_equal", key, int64(0)))
      if (any(bad, na.rm = TRUE)) add("cell_key_invalid", col$cell_key)
      # Its published count must fit int64.
      over <- compare(
        "greater",
        arrow::call_function("add", wide(truth), decimal(as.character(ck$d))),
        decimal(INT64_MAX)
      )
      if (any(over, na.rm = TRUE)) add("truth_invalid", col$units)
    }
    truths <- unique(c(
      unlist(lapply(cand$spec$columns, function(col) {
        c(
          col$units,
          col$persons,
          col$unit_support,
          col$parameters,
          col$nonzero,
          if (!is.null(col$support)) truth_of(cand, col$support)
        )
      })),
      cand$spec$cells$within
    ))
    for (name in truths) {
      if (any_true(below_int(columns[[name]], 0))) add("truth_invalid", name)
    }
    # No more contributors than the row's persons, or units where it has them.
    for (col in cand$spec$columns) {
      if (is.null(col$nonzero)) next
      k <- columns[[col$nonzero]]$cast(arrow::int64())
      for (name in c(truth_of(cand, col$support), col$unit_support)) {
        if (any(compare("greater", k, columns[[name]]$cast(arrow::int64())), na.rm = TRUE)) {
          add("truth_invalid", col$nonzero)
        }
      }
    }
    # A count resting on persons counts something of theirs: never without
    # them, and estimation rows hold each of the model's persons at least once.
    for (col in cand$spec$columns) {
      if (!col$role %in% COUNT_ROLES || is.null(col$persons)) next
      x <- columns[[col$units]]$cast(arrow::int64())
      p <- columns[[col$persons]]$cast(arrow::int64())
      bad <- !is_null(x) & is_null(p)
      if (col$name == "n_obs") bad <- bad | (compare("less", x, p) %in% TRUE)
      if (any(bad)) add("truth_invalid", col$units)
    }
    # Every estimated parameter, so never fewer than the published rank.
    rank <- model_column(cand, "rank", type = "integer")
    parameters <- spec_of(cand, "rank")$parameters
    if (!is.null(rank) && !is.null(parameters)) {
      p <- columns[[parameters]]$cast(arrow::int64())
      if (any(compare("less", p, rank$cast(arrow::int64())), na.rm = TRUE)) {
        add("truth_invalid", parameters)
      }
    }
    for (col in cand$spec$columns) {
      if (isTRUE(col$required) && any(is_null(columns[[col$name]]))) {
        add("design_invalid", col$name)
      }
      if (!is.null(col$values)) {
        v <- as.vector(columns[[col$name]])
        if (any(!is.na(v) & !v %in% unlist(col$values))) add("design_invalid", col$name)
      }
    }
    for (name in c("rank", "restrictions")) {
      x <- model_column(cand, name, type = "integer")
      if (!is.null(x) && any_true(below_int(x, 1))) add("design_invalid", name)
    }
    rank <- model_column(cand, "rank", type = "integer")
    estimate <- model_column(cand, "estimate", type = "double")
    if (!is.null(rank) && !is.null(estimate) && any(is_null(rank) & !is_null(estimate))) {
      add("design_invalid", "rank")
    }
    for (name in c("std_error", "wald_chi2", "first_stage_f")) {
      x <- model_column(cand, name, type = "double")
      if (!is.null(x) && any_true(compare("less", x, arrow::Scalar$create(0)))) {
        add("design_invalid", name)
      }
    }
    r2 <- model_column(cand, "r_squared", type = "double")
    if (!is.null(r2) && any_true(compare("greater", r2, arrow::Scalar$create(1)))) {
      add("design_invalid", "r_squared")
    }
    clusters <- model_count(cand, "clusters")
    if (!is.null(clusters)) {
      # Bounded by the estimation rows where the file counts them (else by its
      # persons): one-way clustering by cutoff can have more clusters than
      # persons.
      g <- columns[[clusters$units]]
      n_obs <- model_count(cand, "n_obs")
      bound <- if (is.null(n_obs)) clusters$persons else n_obs$units
      bad <- below_int(g, 1)
      if (!is.null(bound)) {
        bad <- bad |
          compare("greater", g$cast(arrow::int64()), columns[[bound]]$cast(arrow::int64()))
      }
      if (any(bad, na.rm = TRUE)) add("design_invalid", clusters$units)
    }
    inference <- model_column(cand, "inference", role = "dimension", type = "string")
    if (!is.null(inference)) {
      kind <- as.vector(inference)
      supplied <- Filter(Negate(is.null), lapply(SUPPLIED, function(s) {
        model_column(cand, s, type = "double")
      }))
      any_supplied <- Reduce(`|`, lapply(supplied, function(x) !is_null(x)), logical(length(kind)))
      # Labelled exactly when some inference is supplied.
      if (any(!is.na(kind) != any_supplied)) add("design_invalid", "inference")
      # A normal row's p-value follows from its interval, so it is the reader's.
      p <- model_column(cand, "p_value", type = "double")
      if (!is.null(p) && any(kind %in% "normal" & !is_null(p))) add("design_invalid", "p_value")
    }
    # A row names its second unit exactly when it counts it.
    unit <- model_column(cand, "unit", role = "dimension", type = "string")
    n_units <- model_count(cand, "n_units")
    if (!is.null(unit) && !is.null(n_units)) {
      if (any(is_null(unit) != is_null(columns[[n_units$units]]))) add("design_invalid", "unit")
    }
    # A statistic's dominance shares: both null or both set, with
    # 0 <= s1 <= s12 <= 1. A NaN is left to the disclosure step (nan_value).
    for (col in cand$spec$columns) {
      if (is.null(col$dominance)) next
      shares <- unlist(col$dominance)
      s1 <- as.vector(columns[[shares[[1L]]]])
      s12 <- as.vector(columns[[shares[[2L]]]])
      n1 <- is_null(columns[[shares[[1L]]]])
      n12 <- is_null(columns[[shares[[2L]]]])
      nan <- (!n1 & is.nan(s1)) | (!n12 & is.nan(s12))
      both <- !n1 & !n12 & !nan
      bad <- (n1 != n12) | (both & !(0 <= s1 & s1 <= s12 & s12 <= 1))
      if (any(bad, na.rm = TRUE)) add("design_invalid", shares[[1L]])
    }
    for (col in cand$spec$columns) {
      if (col$role == "review_flag") {
        v <- as.vector(columns[[col$name]])
        if (any(!is.na(v) & !v %in% policy$review_flags)) add("review_flag_invalid", col$name)
      }
    }
    lapply(strsplit(found, "\t", fixed = TRUE), function(x) {
      finding(x[[1L]], cand$spec$name, x[[2L]])
    })
  }

  # Each value's dense rank among the array's values (NA where null): equal
  # values share a rank, and ranks order as the int64 values do, exactly.
  dense_rank <- function(arr) {
    out <- rep(NA_integer_, arr$length())
    nn <- arr$length() - arr$null_count
    if (nn == 0L) {
      return(out)
    }
    # Ascending, nulls last.
    at <- as.integer(as.vector(arr$SortIndices(descending = FALSE)))[seq_len(nn)]
    sorted <- arrow::call_function("take", arr, arrow::Array$create(at, arrow::int64()))
    step <- if (nn > 1L) {
      as.vector(compare("not_equal", sorted$Slice(1L, nn - 1L), sorted$Slice(0L, nn - 1L)))
    }
    out[at + 1L] <- cumsum(c(TRUE, step))
    out
  }

  # Support cells (DESIGN.md, "Support cells"): a file naming `cells` rests
  # each row on the support file's rows whose dimensions, other than `cell`,
  # equal its own; a dimension the row's file lacks must be null in the
  # support row. Gives each naming file's cells (per row: whether it has a cell,
  # whether one is small, and the first small one's name) and the join's
  # structure findings: two support rows with the same dimensions and cell, or
  # one that matches no row (design_invalid, on cell), a null cell truth
  # (design_invalid) and a cell above its row's `within` truth, or beside a
  # row without it (truth_invalid). The Rust gate's cells.rs.
  join_cells <- function(schema, candidates, floor) {
    names(candidates) <- vapply(candidates, function(c) c$spec$name, "")
    decoded <- Filter(function(c) !length(c$findings), candidates)
    found <- character()
    add <- function(rule, file, column) {
      found <<- union(found, paste(rule, file, column, sep = "\t"))
    }
    shape <- function(spec) {
      dims <- Filter(function(c) c$role == "dimension" && c$name != CELL, spec$columns)
      count <- Filter(function(c) c$role %in% COUNT_ROLES, spec$columns)[[1L]]
      # A small cell is named only where its count's own floor is the only rule
      # that can suppress it (no persons, and not clusters, which the cluster rule
      # suppresses), so the name tells nothing more.
      list(
        dims = vapply(dims, function(c) c$name, ""),
        truth = count$units,
        nameable = is.null(count$persons) && !identical(count$name, "clusters")
      )
    }
    # Prefixed, so a key of no dimensions is not "", which no list name matches.
    key_of <- function(cand, dims, n) {
      parts <- lapply(dims, function(d) tokens(cand$columns[[d]]))
      do.call(paste, c(list(rep("k", n)), parts, sep = "|"))
    }
    matched <- list()
    cells <- list()
    for (cand in decoded) {
      spec <- cand$spec$cells
      support <- if (!is.null(spec)) decoded[[spec$file]]
      if (is.null(support)) next
      sh <- shape(support$spec)
      n <- if (length(cand$columns)) cand$columns[[1L]]$length() else 0L
      ns <- if (length(support$columns)) support$columns[[1L]]$length() else 0L
      own <- Filter(function(d) identical(spec_of(cand, d)$role, "dimension"), sh$dims)
      fits <- rep(TRUE, ns)
      for (d in setdiff(sh$dims, own)) fits <- fits & is_null(support$columns[[d]])
      fkey <- key_of(cand, own, n)
      skey <- key_of(support, own, ns)
      hit <- fits & skey %in% fkey
      prior <- matched[[spec$file]]
      matched[[spec$file]] <- if (is.null(prior)) hit else prior | hit
      truth <- support$columns[[sh$truth]]$cast(arrow::int64())
      within <- cand$columns[[spec$within]]$cast(arrow::int64())
      # Per key, summarized so memory stays linear in the rows however many
      # cells share a key: whether a cell has a truth, whether one is small,
      # and the largest truth, which no row of the key may be below or lack.
      present <- hit & !is_null(truth)
      has <- fkey %in% skey[present]
      ranks <- dense_rank(arrow::concat_arrays(truth, within))
      t_rank <- ranks[seq_len(ns)]
      w_rank <- ranks[ns + seq_len(n)]
      largest <- if (any(present)) tapply(t_rank[present], skey[present], max)
      above <- has & (is.na(w_rank) | largest[fkey] > w_rank)
      if (any(above %in% TRUE)) add("truth_invalid", spec$file, sh$truth)
      # A row's first small cell in the support file's order, the cell the
      # receipt names; its own count is suppressed in the support file.
      is_small <- present & small(truth, floor) %in% TRUE
      first <- match(fkey, skey[is_small])
      cells[[cand$spec$name]] <- list(
        has = has,
        small = !is.na(first),
        cell = if (sh$nameable) {
          as.vector(support$columns[[CELL]])[is_small][first]
        } else {
          rep(NA_character_, n)
        }
      )
    }
    named <- unique(unlist(lapply(schema$files, function(f) f$cells$file)))
    for (support in decoded[intersect(names(decoded), named)]) {
      name <- support$spec$name
      sh <- shape(support$spec)
      ns <- if (length(support$columns)) support$columns[[1L]]$length() else 0L
      if (any(is_null(support$columns[[sh$truth]]))) add("design_invalid", name, sh$truth)
      naming <- Filter(function(f) identical(f$cells$file, name), schema$files)
      naming_decoded <- all(vapply(naming, function(f) f$name %in% names(decoded), NA))
      # An orphan is told only once every file naming it decoded.
      orphan <- naming_decoded &&
        (is.null(matched[[name]]) || !all(matched[[name]]))
      dims <- Filter(function(c) c$role == "dimension", support$spec$columns)
      key <- key_of(support, vapply(dims, function(c) c$name, ""), ns)
      if (anyDuplicated(key) || (orphan && ns > 0L)) add("design_invalid", name, CELL)
    }
    list(
      cells = cells,
      findings = lapply(strsplit(found, "\t", fixed = TRUE), function(x) {
        finding(x[[1L]], x[[2L]], x[[3L]])
      })
    )
  }

  check_structure <- function(staging, schema, policy, sizes) {
    candidates <- lapply(schema$files, function(f) read_candidate(staging, f, policy$caps))
    # The report's sizes: each file's size on disk (a stat beside the capped
    # read; null, not "NA", for one gone since the inventory) and the rows its
    # footer declares.
    sizes$files <- lapply(candidates, function(cand) {
      size <- file.size(file.path(staging, cand$spec$name))
      list(
        file = cand$spec$name,
        staged_bytes = if (!is.na(size)) size,
        rows = cand$rows,
        written_bytes = NULL
      )
    })
    findings <- unlist(lapply(candidates, `[[`, "findings"), recursive = FALSE)
    decoded <- Filter(function(cand) !length(cand$findings), candidates)
    joined <- join_cells(schema, candidates, policy$min_cell_count)
    findings <- c(
      findings,
      unlist(lapply(decoded, check_values, policy = policy), recursive = FALSE),
      joined$findings
    )
    if (length(findings)) {
      refuse("structure", findings)
    }
    lapply(candidates, function(cand) {
      cand$cells <- joined$cells[[cand$spec$name]]
      cand
    })
  }

  # The degrees-of-freedom rule's inputs, where the file has them: the n_obs
  # count and the check-only parameters rank names. NULL otherwise.
  df_of <- function(cand) {
    rank <- spec_of(cand, "rank")
    n_obs <- model_count(cand, "n_obs")
    if (!is.null(rank) && rank$role == "statistic" && !is.null(rank$parameters) && !is.null(n_obs)) {
      list(n_obs = n_obs, parameters = rank$parameters)
    }
  }

  # Per row: whether rank's parameters make it a model of two or more; not in a
  # file without them, or where the count is null.
  regression_rows <- function(cand) {
    df <- df_of(cand)
    if (is.null(df)) {
      return(rep(FALSE, if (length(cand$columns)) cand$columns[[1L]]$length() else 0L))
    }
    compare("greater", cand$columns[[df$parameters]], int64(1)) %in% TRUE
  }

  # Per row: whether a statistic's nonzero is read: everywhere but on a
  # regression's term, the cell statistic estimate on a regression row. Any
  # other figure beside it, a project's own mean included, is read.
  contributor_rows <- function(cand, col) {
    term <- isTRUE(col$cells) && col$name == "estimate"
    !(regression_rows(cand) & term)
  }

  # Refused: a NaN in any double column, whatever its role (a NaN carries about
  # 51 payload bits through Parquet and the rewrite, so a cell that looks
  # suppressed could hold a value), and a non-null statistic without its
  # evidence: its truth null, no support cell where it rests on cells, the
  # non-zero contributors its nonzero names null (where they are read), or, for
  # a model statistic, its estimation rows or parameters null.
  check_disclosure <- function(candidates) {
    findings <- list()
    for (cand in candidates) {
      columns <- cand$columns
      for (col in Filter(staged, cand$spec$columns)) {
        column <- columns[[col$name]]
        add <- function(rule) {
          findings[[length(findings) + 1L]] <<- finding(rule, cand$spec$name, col$name)
        }
        if (col$type == "double" && any_true(arrow::call_function("is_nan", column))) {
          add("nan_value")
        }
        if (col$role == "statistic") {
          unsupported <- is_null(columns[[truth_of(cand, col$support)]])
          if (isTRUE(col$cells) && !is.null(cand$cells)) {
            unsupported <- unsupported | !cand$cells$has
          }
          df <- df_of(cand)
          if (!is.null(df) && col$name %in% DF_SCOPE) {
            unsupported <- unsupported |
              is_null(columns[[df$n_obs$units]]) |
              is_null(columns[[df$parameters]])
          }
          # The fit parameters a statistic other than rank names (wald_chi2),
          # which the intercept-only rule reads.
          if (!is.null(col$parameters) && col$name != "rank") {
            unsupported <- unsupported | is_null(columns[[col$parameters]])
          }
          # The non-zero contributors the statistic names, where they are read.
          if (!is.null(col$nonzero)) {
            needs <- contributor_rows(cand, col)
            unsupported <- unsupported | (needs & is_null(columns[[col$nonzero]]))
          }
          if (any(!is_null(column) & unsupported)) add("unsupported_statistic")
        }
      }
      # The cluster count is a model figure too: never without the
      # degrees-of-freedom rule's truths.
      df <- df_of(cand)
      clusters <- model_count(cand, "clusters")
      if (!is.null(df) && !is.null(clusters)) {
        unsupported <- is_null(columns[[df$n_obs$units]]) | is_null(columns[[df$parameters]])
        if (any(!is_null(columns[[clusters$units]]) & unsupported)) {
          findings[[length(findings) + 1L]] <- finding(
            "unsupported_statistic",
            cand$spec$name,
            clusters$name
          )
        }
      }
    }
    if (length(findings)) refuse("disclosure", findings)
  }

  # The p-table's noise for each true count and cell key: the row of the count
  # (the last row, for a larger count) whose interval holds the key as a
  # fraction, compared as the exact double key / 2^key_bits (a key below 2^53),
  # as the Rust gate compares it. NA where the truth is null.
  noise_of <- function(truth, key, ck) {
    row <- as.vector(arrow::call_function(
      "min_element_wise",
      truth$cast(arrow::int64()),
      int64(max(ck$truth))
    ))
    row[is_null(truth)] <- NA
    at_key <- as.vector(key$cast(arrow::float64())) / 2^ck$key_bits
    noise <- rep(NA_real_, length(row))
    for (r in unique(row[!is.na(row)])) {
      at <- which(row == r)
      rows <- which(ck$truth == r)
      rows <- rows[order(ck$lo[rows])]
      noise[at] <- ck$noise[rows][findInterval(at_key[at], ck$lo[rows])]
    }
    noise
  }

  # Each finite double rendered with `digits` significant digits and read back:
  # the double nearest that decimal. C's sprintf rounds correctly; R's own
  # parser (as.numeric) does not at extreme exponents (1.23e-300, 9.99e307), so
  # the rendering is read back by jsonlite, which uses C's strtod. Both C calls
  # follow LC_NUMERIC, which a Swedish session sets to a decimal comma, so it is
  # "C" here.
  rounded <- function(x, digits) {
    numeric <- Sys.getlocale("LC_NUMERIC")
    on.exit(suppressWarnings(Sys.setlocale("LC_NUMERIC", numeric)), add = TRUE)
    suppressWarnings(Sys.setlocale("LC_NUMERIC", "C"))
    ok <- is.finite(x)
    if (any(ok)) {
      text <- sprintf("%.*e", as.integer(digits) - 1L, x[ok])
      x[ok] <- as.double(jsonlite::parse_json(
        paste0("[", paste(text, collapse = ","), "]"),
        simplifyVector = TRUE
      ))
    }
    x
  }

  # Per row: whether the published count `y` of `x` true rows gives back
  # exactly `p` persons to a reader who knows the panel's design: its periods
  # T >= 2 and its missing rows m. The true rows lie within d of `y`.
  # - Missing rows known: the reader adds m back, so the persons are the P with
  #   |y + m - TP| <= d. As x = Tp - m, `p` is the only one when
  #   T > d + |y - x|. The gate cannot see T; it takes the shortest design that
  #   holds the rows, T = ceil(x / p) (fewer than p rows missing), so every
  #   count of 2d + 1 or more rows a person is flagged whatever the draw.
  # - Missing rows only bounded (up to m = |x - Tp|): `p` is the only P with
  #   |y - TP| <= d + m when T > d + m + |y - Tp|. T less the right side rises
  #   with T until T passes both x / p and y / p, then falls, so only the two T
  #   beside the larger quotient can meet it. With top = max(x, y),
  #   T = top %/% p and r = top - Tp (no overflow), x - Tp is (x - top) + r,
  #   and one T more takes p off it. Kept beside the first: for a small p
  #   against a large d it can flag a longer design the first does not.
  # Exact in Arrow integers and decimals, as the Rust gate is in i128.
  divides_back <- function(x, y, p, d) {
    ok <- !is_null(x) & !is_null(y) & !is_null(p) & compare("greater", p, int64(0)) %in% TRUE
    one <- arrow::call_function(
      "if_else", arrow::Array$create(ok), p, arrow::Array$create(rep(1, length(ok)))$cast(arrow::int64())
    )
    x <- x$cast(arrow::int64())
    q <- arrow::call_function("divide", x, one)
    rest <- compare("greater", difference(x, arrow::call_function("multiply", q, one)), bound(0))
    shortest <- arrow::call_function(
      "add", wide(q), wide(arrow::Array$create(as.integer(rest))$cast(arrow::int64()))
    )
    known <- compare("greater_equal", shortest, bound(2)) & compare(
      "greater", shortest, arrow::call_function("add", arrow::call_function("abs", difference(y, x)), bound(d))
    )
    top <- arrow::call_function("max_element_wise", x, y)
    t <- arrow::call_function("divide", top, one)
    r <- wide(arrow::call_function("subtract", top, arrow::call_function("multiply", t, one)))
    dx <- difference(x, top)
    dy <- difference(y, top)
    meets <- function(t, shift) {
      gap <- function(dz) {
        arrow::call_function("abs", arrow::call_function(
          "subtract", arrow::call_function("add", dz, r), shift
        ))
      }
      need <- arrow::call_function("add", arrow::call_function("add", gap(dx), gap(dy)), bound(d))
      compare("greater_equal", t, bound(2)) & compare("greater", t, need)
    }
    at <- meets(wide(t), bound(0))
    above <- meets(arrow::call_function("add", wide(t), bound(1)), wide(one))
    ok & ((known | at | above) %in% TRUE)
  }

  # Per row: a count's cell key is 0 beside a true 1 or more. A public unit's
  # count takes no key.
  zero_key <- function(key, truth, exact) {
    !exact & below_int(truth, 1) %in% FALSE & compare("equal", key$cast(arrow::int64()), int64(0)) %in% TRUE
  }

  # One file under the disclosure control, in one pass on the truths: each
  # count written as its truth plus the p-table's noise for its cell key, then
  # the value-dependent rules null what falls below the floor, each cell under
  # the first rule that reaches it: a count's truth and its persons
  # (count_units_too_small), a count whose key is 0 (cell_key_zero), a
  # statistic's support and second unit, its row's support cells
  # (cell_too_small), its non-zero contributors (contributors_too_small), the
  # residual degrees of freedom, the cluster count, a clustered model's inference, an intercept-only fit's
  # inference class. A cell the pipeline left null is not the gate's and is not
  # recorded. Each double statistic is rounded. Gives the published columns
  # (export types), the suppressions and each row's review flags.
  publish <- function(cand, policy) {
    columns <- cand$columns
    floor <- policy$min_cell_count
    pub <- Filter(published, cand$spec$columns)
    n <- if (length(columns)) columns[[1L]]$length() else 0L
    rules <- lapply(pub, function(col) rep(NA_character_, n))
    names(rules) <- vapply(pub, function(col) col$name, "")
    # Per published column and row, the support cell a cell_too_small names.
    cells_at <- rules
    written <- list()
    # Per row, whether a count's key is 0 beside a truth: the reviewer is told.
    keyless <- rep(FALSE, n)
    suppress <- function(name, rows, rule, cell = NULL) {
      if (is.null(rules[[name]])) return(invisible())
      hit <- rows & is.na(rules[[name]])
      if (!spec_of(cand, name)$role %in% COUNT_ROLES) hit <- hit & !is_null(columns[[name]])
      # A count the gate wrote null (its truth null) is the pipeline's.
      if (!is.null(written[[name]])) hit <- hit & !is_null(written[[name]])
      hit[is.na(hit)] <- FALSE
      rules[[name]][hit] <<- rule
      if (!is.null(cell)) cells_at[[name]][hit] <<- cell[hit]
    }
    for (col in cand$spec$columns) {
      if (!col$role %in% COUNT_ROLES) next
      truth <- columns[[col$units]]
      noise <- noise_of(truth, columns[[col$cell_key]], policy$cell_key)
      # A public unit's count is its truth.
      exact <- exact_rows(cand, col, policy)
      noise[exact] <- 0
      written[[col$name]] <- arrow::call_function(
        "add",
        truth$cast(arrow::int64()),
        arrow::Array$create(noise)$cast(arrow::int64())
      )
      # Floored on its own truth (a public unit's count only on its persons;
      # the cluster count's own floor is the cluster rule's, so its reason never
      # tells which truth tripped it) and on the persons it counts for; a null
      # count is the pipeline's, not the gate's.
      own <- !exact & !identical(model_count(cand, "clusters")$name, col$name)
      thin <- small(truth, floor) %in% TRUE & own
      if (!is.null(col$persons)) {
        thin <- thin | (!is_null(truth) & small(columns[[col$persons]], floor) %in% TRUE)
      }
      suppress(col$name, thin, "count_units_too_small")
      # A key of 0 beside a true 1 or more is a forgotten key (an honest sum is
      # 0 once in 2^26): its noise would be no secret.
      lost <- zero_key(columns[[col$cell_key]], truth, exact)
      suppress(col$name, lost, "cell_key_zero")
      keyless <- keyless | lost
    }
    for (col in cand$spec$columns) {
      if (col$role != "statistic") next
      min <- max(floor, col$min_support)
      below <- below_int(columns[[truth_of(cand, col$support)]], min) %in% TRUE
      # A row's second unit, where it has one, at the same minimum.
      if (!is.null(col$unit_support)) {
        below <- below | below_int(columns[[col$unit_support]], min) %in% TRUE
      }
      suppress(col$name, below, "statistic_support_too_small")
    }
    # A row with a support cell of 1 to the floor less one loses every
    # statistic resting on its cells.
    if (!is.null(cand$cells)) {
      for (col in cand$spec$columns) {
        if (isTRUE(col$cells)) {
          suppress(col$name, cand$cells$small, "cell_too_small", cand$cells$cell)
        }
      }
    }
    # A statistic with 1 to min_contributors less one non-zero contributors goes:
    # it times the published N is their total, which one of two can take their
    # own value from. A regression's term is not read (contributor_rows()). A
    # cell statistic on any row but a regression's takes every statistic on the
    # row's cells with it; on a regression row it goes alone, the model's terms
    # staying.
    for (col in cand$spec$columns) {
      if (is.null(col$nonzero)) next
      few <- small(columns[[col$nonzero]], policy$min_contributors) %in% TRUE &
        contributor_rows(cand, col)
      suppress(col$name, few, "contributors_too_small")
      if (isTRUE(col$cells)) {
        whole <- few & !regression_rows(cand)
        for (c in Filter(function(c) isTRUE(c$cells), cand$spec$columns)) {
          suppress(c$name, whole, "contributors_too_small")
        }
      }
    }
    # The count the gate wrote on a truth (before suppression): the published N
    # the cluster rule reads. NULL if no count rests on it.
    published_on <- function(truth) {
      count <- Filter(function(col) {
        col$role %in% COUNT_ROLES && identical(col$units, truth)
      }, cand$spec$columns)
      if (length(count)) written[[count[[1L]]$name]]
    }
    # Where the published estimation rows less every estimated parameter are
    # below the floor plus D, the model statistics are suppressed: the
    # published n_obs and the parameters the researcher knows, never a truth
    # the reader cannot see.
    df <- df_of(cand)
    if (!is.null(df)) {
      thin <- compare(
        "less",
        difference(written[[df$n_obs$name]], columns[[df$parameters]]),
        bound(as.double(floor) + as.double(policy$cell_key$d))
      ) %in% TRUE
      for (name in DF_SCOPE) {
        if (!is.null(model_column(cand, name)) ||
          (identical(name, "clusters") && !is.null(model_count(cand, name)))) {
          suppress(name, thin, "residual_df_too_small")
        }
      }
    }
    # The cluster count, written and floored on its persons like any count, is
    # published only on at least the floor of true clusters and at least 2D
    # below the published N (the count on its persons), both as the gate wrote
    # them, under one reason, so the receipt never tells which tripped;
    # whenever it is suppressed, the row's supplied inference goes with it. A
    # clustered model's supplied inference always goes, but for an interval
    # labelled normal beside a published G.
    clusters <- model_count(cand, "clusters")
    if (!is.null(clusters)) {
      g <- written[["clusters"]]
      n_published <- if (!is.null(clusters$persons)) published_on(clusters$persons)
      thin <- if (is.null(n_published)) {
        rep(TRUE, n)
      } else {
        compare("less", difference(n_published, g), bound(2 * policy$cell_key$d)) |
          is_null(n_published)
      }
      # The true clusters' floor, under the same reason.
      thin <- (thin %in% TRUE) | (small(columns[[clusters$units]], floor) %in% TRUE)
      suppress("clusters", thin, "cluster_count_too_small")
      gone <- !is_null(g) & !is.na(rules$clusters)
      for (s in SUPPLIED) {
        if (!is.null(model_column(cand, s, type = "double"))) {
          suppress(s, gone, "cluster_count_too_small")
        }
      }
      # Supplied inference on a clustered model goes whatever G, unless it is an
      # interval labelled normal: a resampling figure's attainable values (a
      # p-value's smallest is 2 / 2^G for a wild-cluster test; an interval's
      # bounds are as discrete) are a function of the true G, which the
      # published G hides only by noise, and the gate cannot tell a resampling
      # figure from its label alone, so a missing or other label fails closed.
      # A normal row carries no p-value (design_invalid).
      kind <- model_column(cand, "inference", role = "dimension", type = "string")
      normal <- if (is.null(kind)) rep(FALSE, n) else as.vector(kind) %in% "normal"
      clustered <- !is_null(columns[[clusters$units]])
      for (s in SUPPLIED) {
        if (!is.null(model_column(cand, s, type = "double"))) {
          hit <- if (identical(s, "p_value")) clustered else clustered & !normal
          suppress(s, hit, "clustered_inference")
        }
      }
    }
    # An intercept-only fit (one parameter, a comparison group's mean) keeps
    # only its estimate: it loses the inference class, every figure that gives
    # its standard error back (COS, 2026-12-17). Its standard error is the
    # group's SD over the square root of the true N, so beside a published SD
    # it pins N (maintainer, 2026-12-17). A model with covariates keeps its
    # intercept's. The parameters are the degrees-of-freedom rule's, which the
    # researcher knows.
    # A test that spans an intercept-only fit (wald_chi2's fit parameters, the
    # fewest of any fit it rests on) is one too: a joint Wald statistic over
    # such fits solves for their standard errors.
    if (!is.null(df)) {
      lone <- compare("less_equal", columns[[df$parameters]], int64(1)) %in% TRUE
      wald <- spec_of(cand, "wald_chi2")
      if (identical(wald$role, "statistic") && !is.null(wald$parameters)) {
        lone <- lone | compare("less_equal", columns[[wald$parameters]], int64(1)) %in% TRUE
      }
      for (s in INFERENCE_CLASS) {
        if (!is.null(model_column(cand, s, type = "double"))) {
          suppress(s, lone, "intercept_only")
        }
      }
    }
    # r_squared on a low-rank fit (published rank below r_squared_min_rank, or
    # null) is suppressed (few_parameters): on a 2-parameter OLS fit, R^2 beside
    # the slope and classical SE gives N = 2 + t^2(1 - R^2)/R^2 (#2915). Reads
    # only the published rank (never params_true, which counts realized
    # fixed-effect levels), so the suppression reveals nothing not already
    # published.
    if (!is.null(model_column(cand, "r_squared", type = "double"))) {
      rank <- model_column(cand, "rank", type = "integer")
      low <- if (is.null(rank)) {
        rep(TRUE, n)
      } else {
        is_null(rank) |
          !is.na(rules[["rank"]]) |
          (below_int(rank, policy$r_squared_min_rank) %in% TRUE)
      }
      suppress("r_squared", low, "few_parameters")
    }
    digits <- policy$statistic_significant_digits
    out <- lapply(pub, function(col) {
      type <- EXPORT_TYPES[[col$type]]()
      column <- if (col$role %in% COUNT_ROLES) {
        written[[col$name]]
      } else if (col$role == "statistic" && col$type == "double" && !is.null(digits)) {
        arrow::Array$create(rounded(as.vector(columns[[col$name]]), digits), type = type)
      } else {
        columns[[col$name]]
      }
      if (inherits(column, "ChunkedArray")) {
        column <- do.call(arrow::concat_arrays, c(column$chunks, list(type = column$type)))
      }
      column <- column$cast(type)
      nulled <- !is.na(rules[[col$name]])
      if (any(nulled)) {
        column <- arrow::call_function(
          "if_else",
          arrow::Array$create(nulled),
          arrow::Array$create(rep(NA, n))$cast(type),
          column
        )
      }
      column
    })
    names(out) <- names(rules)
    suppressed <- list()
    # By column, then rule, then cell (null first), each by bytes.
    for (name in names(rules)) {
      rule_of <- rules[[name]]
      cell_of <- cells_at[[name]]
      hit <- which(!is.na(rule_of))
      if (!length(hit)) next
      # One sorted pass: the rows by cause, each cause's rows ascending.
      hit <- hit[order(rule_of[hit], cell_of[hit], hit, method = "radix", na.last = FALSE)]
      r <- rule_of[hit]
      cl <- cell_of[hit]
      m <- length(hit)
      a <- cl[-1L]
      b <- cl[-m]
      same <- r[-1L] == r[-m] & ((is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b))
      starts <- which(c(TRUE, !same))
      ends <- c(starts[-1L] - 1L, m)
      for (k in seq_along(starts)) {
        at <- starts[[k]]:ends[[k]]
        cell <- cl[[at[[1L]]]]
        suppressed[[length(suppressed) + 1L]] <- list(
          column = name,
          rule = r[[at[[1L]]]],
          cell = if (!is.na(cell)) cell,
          rows = as.list(hit[at])
        )
      }
    }
    # Each row's review flags: the pipeline's code, then the gate's, in a fixed
    # order, each once. The gate flags a published magnitude the policy's
    # dominance rule reaches, and a published count that divides back to its
    # exact persons (balanced_panel). A suppressed figure gets none.
    by_row <- rep(list(character()), n)
    for (col in cand$spec$columns) {
      if (col$role == "review_flag") {
        codes <- as.vector(columns[[col$name]])
        for (row in which(!is.na(codes))) by_row[[row]] <- codes[[row]]
      }
    }
    flag <- function(rows, code) {
      for (row in which(rows)) by_row[[row]] <<- union(by_row[[row]], code)
    }
    for (col in cand$spec$columns) {
      if (is.null(col$dominance)) next
      shares <- unlist(col$dominance)
      s1 <- as.vector(columns[[shares[[1L]]]])
      s12 <- as.vector(columns[[shares[[2L]]]])
      reached <- rep(FALSE, n)
      for (r in policy$dominance) {
        share <- if (r[[1L]] == 1L) s1 else s12
        reached <- reached | (share >= r[[2L]]) %in% TRUE
      }
      flag(reached & !is_null(columns[[col$name]]) & is.na(rules[[col$name]]), DOMINANCE)
    }
    for (col in cand$spec$columns) {
      if (!col$role %in% COUNT_ROLES || is.null(col$persons)) next
      x <- columns[[col$units]]$cast(arrow::int64())
      p <- columns[[col$persons]]$cast(arrow::int64())
      y <- written[[col$name]]
      d <- policy$cell_key$d
      hit <- divides_back(x, y, p, d)
      # A public unit's count carries no noise to hide the persons behind, so
      # its flag reads only what is published: the count, and the persons'
      # published count within D (none published: flagged).
      exact <- exact_rows(cand, col, policy)
      if (any(exact)) {
        on <- Filter(function(c) {
          c$role %in% COUNT_ROLES && identical(c$units, col$persons)
        }, cand$spec$columns)
        wide_hit <- rep(TRUE, n)
        if (length(on)) {
          n_pub <- written[[on[[1L]]$name]]
          known <- !is_null(n_pub) & is.na(rules[[on[[1L]]$name]])
          # With no noise on the rows, y rows give back any P of 1 to y - 1
          # (divides_back(y, y, P, 0)), so the window [N - D, N + D] meets
          # that range where N - y < D, N >= 1 - D and y >= 2, compared so
          # no int64 sum can overflow.
          n64 <- n_pub$cast(arrow::int64())
          y64 <- y$cast(arrow::int64())
          meets <- compare("less", arrow::call_function("subtract", n64, y64), int64(d)) &
            compare("greater_equal", n64, int64(1 - d)) &
            compare("greater_equal", y64, int64(2))
          wide_hit <- !known | (meets %in% TRUE)
        }
        hit[exact] <- wide_hit[exact]
      }
      flag(hit & !is_null(y) & is.na(rules[[col$name]]), BALANCED_PANEL)
    }
    flag(keyless, CELL_KEY_ZERO)
    # A published figure that is not zero beside no non-zero contributor: the two
    # contradict each other, as after a failed merge filled with 0 (a demeaned
    # mean can do it honestly).
    for (col in cand$spec$columns) {
      if (is.null(col$nonzero) || col$type != "double") next
      none <- compare("equal", columns[[col$nonzero]]$cast(arrow::int64()), int64(0)) %in% TRUE &
        contributor_rows(cand, col)
      zero <- as.vector(columns[[col$name]]) == 0
      flag(none & zero %in% FALSE & !is_null(columns[[col$name]]) & is.na(rules[[col$name]]), ZERO_CONTRIBUTORS)
    }
    # A published mean between 0 and 1 that reads as a share of under the floor's
    # persons (and units, where the row has them), on either side.
    statistic <- model_column(cand, "statistic", role = "dimension", type = "string")
    value <- model_column(cand, "value", type = "double")
    if (!is.null(statistic) && !is.null(value)) {
      spec <- spec_of(cand, "value")
      number <- function(name) as.vector(columns[[name]]$cast(arrow::float64(), safe = FALSE))
      size <- number(truth_of(cand, spec$support))
      if (!is.null(spec$unit_support)) {
        size <- pmin(size, number(spec$unit_support), na.rm = TRUE)
      }
      v <- as.vector(value)
      share <- as.vector(statistic) %in% "mean" & v > 0 & v < 1 &
        (v * size < floor | (1 - v) * size < floor)
      flag(share %in% TRUE & is.na(rules[["value"]]), SMALL_SHARE)
    }
    # A table (one value of `table`, else the file) of 20 or more rows, with a
    # free-text label beside `table` and 90% or more of its counts suppressed: its
    # labels may be ids, and the reviewer reads them.
    counted <- Filter(function(col) col$role %in% COUNT_ROLES, cand$spec$columns)
    labels <- Filter(function(col) {
      col$role == "dimension" && col$type == "string" && col$name != "table" &&
        is.null(col$values)
    }, cand$spec$columns)
    if (length(counted) && length(labels)) {
      per_row <- function(f, of) Reduce(`+`, lapply(of, f), integer(n))
      supplied <- per_row(function(col) !is_null(written[[col$name]]), counted)
      nulled <- per_row(function(col) !is.na(rules[[col$name]]), counted)
      labelled <- per_row(function(col) !is_null(columns[[col$name]]), labels) > 0L
      table <- model_column(cand, "table", role = "dimension", type = "string")
      of <- if (is.null(table)) rep("", n) else tokens(table)
      hit <- logical(n)
      for (rows in split(seq_len(n), of)) {
        total <- sum(supplied[rows])
        if (length(rows) >= 20L && any(labelled[rows]) && total > 0L &&
          10 * sum(nulled[rows]) >= 9 * total) {
          hit[rows] <- TRUE
        }
      }
      flag(hit, ID_LIKE_LABELS)
    }
    flags <- list()
    for (row in which(lengths(by_row) > 0L)) {
      flags[[length(flags) + 1L]] <- list(row = row, codes = as.list(by_row[[row]]))
    }
    list(
      spec = only(cand$spec, published),
      columns = out,
      suppressed = suppressed,
      flags = flags
    )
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

  # No published value, text or number, has an identifier's shape: the scan
  # reads what the gate publishes, its counts and rounded figures included. The
  # files' key-value metadata is not scanned: the gate never exports it.
  check_backstop <- function(tables) {
    findings <- list()
    for (table in tables) {
      for (col in table$spec$columns) {
        values <- scan_text(table$columns[[col$name]], col$type)
        if (any(grepl(IDENTIFIER, values[!is.na(values)], perl = TRUE))) {
          findings <- c(
            findings,
            list(finding("identifier_pattern", table$spec$name, col$name))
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

  receipt <- function(schema, policy, source, written) {
    list(
      format = "reg-export-gate/receipt",
      format_version = RECEIPT_VERSION,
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
      source = list(tree = source),
      files = written
    )
  }

  # Writes a published table afresh: new arrays of the schema's export types in
  # the schema's column order, so no key-value metadata, padding or encoding
  # choice of the author's file reaches the export. Every byte-affecting option
  # is pinned, so the same data writes the same bytes under one arrow release.
  # Arrow still adds its own ARROW:schema entry (derived from the schema built
  # here) and a created_by string naming its version. The check-only and
  # review-flag columns were dropped when the gate published the file: the
  # true figures and cell keys reach no exported file and no receipt hash.
  write_checked <- function(table, path) {
    arrow::write_parquet(
      do.call(arrow::Table$create, table$columns),
      path,
      chunk_size = 1048576L,
      version = "2.4",
      compression = "uncompressed",
      use_dictionary = FALSE,
      write_statistics = FALSE
    )
    bytes <- read_bytes(path)
    list(
      name = table$spec$name,
      sha256 = sha256(bytes),
      suppressed = table$suppressed,
      size = length(bytes)
    )
  }

  # Writes the published tables and the receipt into a new folder beside
  # `output`, then renames it to `output`: the files and the receipt appear
  # together or not at all. The folder is the gate's own, so on any failure it
  # is removed whole.
  export <- function(output, schema, policy, source, tables, sizes) {
    fresh <- tempfile(".export-gate-", tmpdir = dirname(output))
    if (!dir.create(fresh, showWarnings = FALSE)) {
      refuse("setup", list(finding("export_not_writable")))
    }
    done <- FALSE
    on.exit(if (!done) unlink(fresh, recursive = TRUE), add = TRUE)
    written <- lapply(tables, function(table) {
      write_checked(table, file.path(fresh, table$spec$name))
    })
    for (i in seq_along(written)) {
      sizes$files[[i]]$written_bytes <- written[[i]]$size
    }
    # The rewrite is uncompressed, so a compressed staging file under the cap
    # can grow past it: such a file is too_large too.
    big <- Filter(function(w) w$size > policy$caps$bytes, written)
    if (length(big)) {
      refuse("structure", lapply(big, function(w) finding("too_large", w$name)))
    }
    written <- lapply(written, function(w) w[c("name", "sha256", "suppressed")])
    write_json(receipt(schema, policy, source, written), file.path(fresh, RECEIPT))
    # So a receipt the gate writes is one it can read back.
    if (file.size(file.path(fresh, RECEIPT)) > MAX_RECORD_BYTES) {
      refuse("structure", list(finding("too_large", RECEIPT)))
    }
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

  # The report: the result, the findings and the sizes the run reached. Best
  # effort: a report that cannot be written does not change the result.
  write_report <- function(dir, result, code, findings, sizes) {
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
            }),
            caps = sizes$caps,
            files = sizes$files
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

  # ---- Source id ----------------------------------------------------------------

  # The tree hash of `paths` (files or folders, relative to `root`): the
  # SHA-256 of a manifest with one line "<SHA-256 of the file>  <path>\n" per
  # regular file under them, by its relative path with / separators, sorted by
  # bytes: sha256sum's lines over those files, sorted and hashed. Each file is
  # hashed with CRLF read as LF (run.R's rule for its pins), so an upload that
  # rewrites line endings keeps the hash; a lone CR, which R reads as a line
  # break, is hashed as it is. MONA's run.R
  # passes it to export_gate() as `source`, taken before the pipeline runs;
  # `reg-export-gate source-hash` gives the same for a commit's folder. A path
  # that is not /-separated names (none empty, . or ..), a link anywhere on
  # or under it, or a name holding a newline stops with an error. R cannot tell
  # a FIFO or device from a file, and on Windows Sys.readlink() may not see a
  # junction.
  source_hash <- function(root, paths) {
    if (!has_sha256()) install_missing("digest")
    if (!has_sha256()) stop("source_hash needs tools::sha256sum (R >= 4.5) or digest")
    is_link <- function(path) {
      link <- Sys.readlink(path)
      !is.na(link) && nzchar(link)
    }
    walk <- function(rel) {
      path <- file.path(root, rel)
      if (is_link(path)) stop("source_hash: a link")
      if (dir.exists(path)) {
        entries <- list.files(path, all.files = TRUE, no.. = TRUE)
        unlist(lapply(entries, function(e) walk(paste0(rel, "/", e))))
      } else if (file.exists(path)) {
        rel
      } else {
        stop("source_hash: an entry is missing")
      }
    }
    # One grammar in both gates: /-separated names, none empty, . or .., none
    # holding \ or : (a Windows separator or drive), and no folder on the way
    # a link (it would hash files outside the root).
    paths <- sub("/+$", "", paths)
    parts <- strsplit(paths, "/", fixed = TRUE)
    inside <- vapply(seq_along(paths), function(i) {
      p <- parts[[i]]
      length(p) > 0L && !startsWith(paths[[i]], "/") &&
        all(nzchar(p) & p != "." & p != ".." & !grepl("[\\\\:]", p))
    }, NA)
    if (!length(paths) || !all(inside)) {
      stop("source_hash: a path outside the root")
    }
    for (p in parts) {
      for (depth in seq_len(length(p) - 1L)) {
        on_way <- file.path(root, paste(p[seq_len(depth)], collapse = "/"))
        if (is_link(on_way) || !dir.exists(on_way)) stop("source_hash: a link on the way")
      }
    }
    files <- unique(unlist(lapply(paths, walk)))
    # Each file resolves inside the root: Sys.readlink cannot see a Windows
    # junction, which would hash bytes from outside the code.
    base <- paste0(sub("/+$", "", normalizePath(root, winslash = "/", mustWork = TRUE)), "/")
    real <- normalizePath(file.path(root, files), winslash = "/", mustWork = TRUE)
    if (!all(startsWith(real, base))) stop("source_hash: a file outside the root")
    files <- sort(enc2utf8(files), method = "radix")
    if (any(grepl("\n", files, fixed = TRUE))) stop("source_hash: a name holding a newline")
    lines <- vapply(files, function(f) {
      bytes <- read_bytes(file.path(root, f))
      n <- length(bytes)
      crlf <- if (n > 1L) which(bytes[-n] == as.raw(13L) & bytes[-1L] == as.raw(10L))
      if (length(crlf)) bytes <- bytes[-crlf]
      paste0(sha256(bytes), "  ", f, "\n")
    }, "")
    sha256(charToRaw(enc2utf8(paste(lines, collapse = ""))))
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
    bytes <- read_capped(file.path(folder, RECEIPT), MAX_RECORD_BYTES)
    if (is.null(bytes) || length(bytes) > MAX_RECORD_BYTES) {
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
        !identical(doc$format_version, RECEIPT_VERSION) ||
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
      b <- read_capped(file.path(folder, f$name), CEILING_CAPS$bytes)
      if (is.null(b) || length(b) > CEILING_CAPS$bytes || sha256(b) != f$sha256) {
        return(NULL)
      }
      files[[f$name]] <- b
    }
    list(doc = doc, files = files)
  }

  # Each cell of an array as a self-delimiting token, equal exactly when the
  # cells are: "N" for null (Arrow's validity), else the value's byte length,
  # ":" and its exact text (a double by its bits, -0 as 0). The review's rows
  # and the support join's keys.
  tokens <- function(arr) {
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
  cell_tokens <- function(column) {
    tokens(do.call(arrow::concat_arrays, c(column$chunks, list(type = column$type))))
  }

  # An export file's rows (keys: its dimension cells; values: one token vector
  # per other column), or NULL unless its bytes decode to exactly `spec`, under
  # the ceiling: a baseline may have been written under another policy's caps.
  export_rows <- function(spec, bytes) {
    cand <- decode_candidate(spec, bytes, CEILING_CAPS)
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

  # The review of the export in `output` against the baseline (NULL: none),
  # with each file's review flags by row.
  review <- function(output, schema, policy, flags, baseline, baseline_receipt) {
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
    files <- Map(function(spec, flags) {
      spec <- only(spec, published)
      bytes <- read_capped(file.path(output, spec$name), CEILING_CAPS$bytes)
      current <- export_rows(spec, bytes)
      if (is.null(current)) {
        stop("the gate's own export does not decode")
      }
      prior <- verified$files[[spec$name]]
      if (!is.null(prior)) {
        prior <- export_rows(spec, prior)
      }
      out <- compare_rows(spec$name, current, prior)
      out$flags <- flags
      out
    }, schema$files, flags)
    list(
      format = "reg-export-gate/review",
      format_version = 3L,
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
    source,
    baseline,
    receipt,
    sizes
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
    sizes$caps <- list(max_file_bytes = policy$caps$bytes, max_rows = policy$caps$rows)
    # The tree hash run.R took of the code before the pipeline ran; any other
    # text could carry a value into the receipt.
    if (!is_string(source) || !grepl(SHA256_HEX, source)) {
      refuse("setup", list(finding("source_invalid")))
    }
    check_inventory(staging, schema)
    candidates <- check_structure(staging, schema, policy, sizes)
    check_disclosure(candidates)
    tables <- lapply(candidates, publish, policy = policy)
    check_backstop(tables)
    export(output, schema, policy, source, tables, sizes)
    list(
      n = length(tables),
      schema = schema,
      policy = policy,
      flags = lapply(tables, `[[`, "flags")
    )
  }

  function(
    staging,
    output,
    schema,
    policy,
    source,
    baseline = NULL,
    baseline_receipt = NULL
  ) {
    diagnostics <- if (is_string(output)) {
      file.path(dirname(output), ".diagnostics")
    }
    # What the report says of sizes, filled in as the run reaches them.
    sizes <- new.env()
    sizes$files <- list()
    outcome <- tryCatch(
      withCallingHandlers(
        list(
          written = run(
            staging,
            output,
            schema,
            policy,
            if (!missing(source)) source,
            baseline,
            baseline_receipt,
            sizes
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
      write_report(report_dir, "pass", NULL, list(), sizes)
      # Apart from the check: no review, or a review that fails, changes a pass.
      write_review(
        report_dir,
        tryCatch(
          review(
            output,
            written$schema,
            written$policy,
            written$flags,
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
      stopped$findings,
      sizes
    )
    write_review(report_dir, NULL)
    say("export gate ", EXPORT_GATE_VERSION, ": refused (", stopped$code, ")")
    for (f in stopped$findings) {
      say(
        "  ",
        f$rule,
        if (!is.na(f$file)) paste0(" file=", f$file),
        if (!is.na(f$column)) paste0(" column=", f$column),
        if (!is.na(f$position)) paste0(" position=", f$position)
      )
    }
    if (identical(stopped$code, "setup")) {
      note <- stale_pin_note(schema, policy)
      if (!is.null(note)) say("  ", note)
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

# The tree hash of the code a MONA run.R uploads (`source_hash(root, paths)`),
# taken before the pipeline runs and passed to export_gate() as `source`.
source_hash <- environment(export_gate)$source_hash
