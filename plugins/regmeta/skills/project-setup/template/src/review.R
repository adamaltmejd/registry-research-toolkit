# The review copies in output/review/, for the researcher to read on the server before
# sending an export out. The gate's review (.diagnostics/export_gate_review.json) names
# rows and columns only; the values come from the export and the approved baseline.
#   _changes.csv          per file, and per value of a `table` dimension: status and
#                         row counts (new, changed, removed, unchanged, flagged) and the
#                         columns left out of the copies (dropped_columns)
#   <file>.csv            the new and changed rows (review.change,
#                         review.changed_columns, review.flags, review.suppressed);
#                         beside each changed column, its approved value in
#                         <column>.approved
#   <file>.removed.csv    the baseline's rows this export no longer has
#   unchanged/<file>.csv  rows equal to the approved export's (with review.flags and
#                         review.suppressed)
# review.flags is the row's review flags from the gate's review, space-separated: the
# pipeline's code, then the gate's own (dominance, balanced_panel);
# review.suppressed lists the cells the gate suppressed (column:rule, from the receipt):
# report those as suppressed by the gate, the pipeline's own nulls as not applicable.
# Without a review (`review` NULL) every row is new. `baseline` is the verified baseline
# export folder, or NULL.

write_review_copies <- function(export, baseline, review, schema, dir) {
  rows <- function(x) as.integer(unlist(x))
  read <- function(folder, name) {
    as.data.frame(arrow::read_parquet(file.path(folder, name)))
  }
  dir.create(dir)
  receipt <- jsonlite::read_json(file.path(export, "receipt.json"))
  changes <- list()
  for (spec in jsonlite::read_json(schema)$files) {
    name <- spec$name
    stem <- sub("\\.parquet$", "", name)
    current <- read(export, name)
    entry <- Find(function(f) identical(f$name, name), review$files)
    if (is.null(entry)) {
      entry <- list(status = "new", new = seq_len(nrow(current)))
    }
    new <- rows(entry$new)
    changed <- rows(lapply(entry$changed, `[[`, "row"))
    approved_rows <- rows(lapply(entry$changed, `[[`, "baseline_row"))
    changed_columns <- lapply(entry$changed, function(x) unlist(x$columns))
    removed <- rows(entry$removed)
    prior <- if (length(changed) || length(removed)) read(baseline, name)
    # Per row: the review flags (the pipeline's, then the gate's) and the gate's
    # suppressions.
    flag <- rep("", nrow(current))
    for (f in entry$flags) {
      flag[[f$row]] <- paste(unlist(f$codes), collapse = " ")
    }
    suppressed <- rep("", nrow(current))
    listed_file <- Find(function(f) identical(f$name, name), receipt$files)
    for (s in listed_file$suppressed) {
      at <- rows(s$rows)
      cell <- paste0(s$column, ":", s$rule)
      suppressed[at] <- trimws(paste(suppressed[at], cell))
    }
    # Display only: a column null on every row, with no suppression and no change, is
    # left out of the copies of the current rows; the export keeps the schema layout.
    empty <- character()
    if (nrow(current)) {
      empty <- setdiff(
        names(current)[vapply(current, function(x) all(is.na(x)), NA)],
        c(
          vapply(listed_file$suppressed, function(s) s$column, ""),
          unlist(changed_columns)
        )
      )
    }

    change <- rep("unchanged", nrow(current))
    change[new] <- "new"
    change[changed] <- "changed"
    shown <- sort(c(new, changed))
    if (length(shown)) {
      listed <- rep("", nrow(current))
      listed[changed] <- vapply(changed_columns, paste, "", collapse = " ")
      at <- match(changed, shown)
      # A schema column name is [a-z0-9_] only, so a name with a dot never collides
      # with a published column.
      out <- list(
        review.change = change[shown],
        review.changed_columns = listed[shown],
        review.flags = flag[shown],
        review.suppressed = suppressed[shown]
      )
      for (col in setdiff(names(current), empty)) {
        out[[col]] <- current[[col]][shown]
        if (col %in% unlist(changed_columns)) {
          approved <- prior[[col]][rep(NA_integer_, length(shown))]
          approved[at] <- prior[[col]][approved_rows]
          out[[paste0(col, ".approved")]] <- approved
        }
      }
      write.csv(
        data.frame(out, check.names = FALSE),
        file.path(dir, paste0(stem, ".csv")),
        row.names = FALSE,
        na = ""
      )
    }
    if (length(removed)) {
      write.csv(
        prior[removed, , drop = FALSE],
        file.path(dir, paste0(stem, ".removed.csv")),
        row.names = FALSE,
        na = ""
      )
    }
    if (any(change == "unchanged")) {
      dir.create(file.path(dir, "unchanged"), showWarnings = FALSE)
      kept <- change == "unchanged"
      write.csv(
        data.frame(
          review.flags = flag[kept],
          review.suppressed = suppressed[kept],
          current[kept, setdiff(names(current), empty), drop = FALSE],
          check.names = FALSE
        ),
        file.path(dir, "unchanged", paste0(stem, ".csv")),
        row.names = FALSE,
        na = ""
      )
    }

    # flagged: rows with a review flag, unchanged ones included (a flag can change
    # while the values stay).
    count <- function(table, status, change, removed, flags, dropped = "") {
      data.frame(
        file = name,
        table = table,
        status = status,
        new = sum(change == "new"),
        changed = sum(change == "changed"),
        removed = removed,
        unchanged = sum(change == "unchanged"),
        flagged = sum(nzchar(flags)),
        dropped_columns = dropped
      )
    }
    changes[[length(changes) + 1]] <- count(
      NA,
      entry$status,
      change,
      length(removed),
      flag,
      paste(empty, collapse = " ")
    )
    # What the researcher thinks of as a table: a value of the `table` dimension.
    by_table <- any(vapply(
      spec$columns,
      function(col) col$name == "table" && col$role == "dimension",
      NA
    ))
    if (by_table) {
      gone <- prior$table[removed]
      # A null table value gets its own line, "(null)".
      tables <- unique(c(current$table, gone))
      for (t in sort(tables, method = "radix", na.last = TRUE)) {
        here <- change[current$table %in% t]
        lost <- sum(gone %in% t)
        status <- if (!length(here)) {
          "removed"
        } else if (all(here == "new") && !lost) {
          "new"
        } else if (all(here == "unchanged") && !lost) {
          "unchanged"
        } else {
          "changed"
        }
        label <- if (is.na(t)) "(null)" else t
        changes[[length(changes) + 1]] <- count(
          label,
          status,
          here,
          lost,
          flag[current$table %in% t]
        )
      }
    }
  }
  write.csv(
    do.call(rbind, changes),
    file.path(dir, "_changes.csv"),
    row.names = FALSE,
    na = ""
  )
}
