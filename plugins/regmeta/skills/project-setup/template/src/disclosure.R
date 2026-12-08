# The disclosure stage's shared parts. Only a disclosure function makes a publishable
# number, in this order: suppress, perturb, round (the policy in src/, floor 5).
MIN_CELL <- 5L

# The marker that a key file has been made here. It sits outside keys/, so a key file
# that goes missing is noticed.
keys_made <- function() {
  file.path(dirname(dirname(Sys.getenv("REGMETA_KEYS"))), "cell_keys.made")
}

# The key file's identity, as a target that always runs and that every disclosure step
# takes: a new epoch or a new key file runs those steps again. A key file that was made
# and is gone stops the run: new keys would give tables already published new noise,
# and only the researcher decides that.
key_state <- function() {
  keys <- Sys.getenv("REGMETA_KEYS")
  if (!file.exists(keys)) {
    if (file.exists(keys_made())) {
      stop(
        "the cell-key file is missing (",
        keys,
        "). Restore it. To start over with new keys, the researcher deletes ",
        keys_made()
      )
    }
    return("none")
  }
  made <- if (file.exists(keys_made())) readLines(keys_made()) else ""
  paste(ck_keys_read(keys)$key_epoch[[1]], made)
}

# The cell keys for one disclosure step, from all the person-level rows it counts (each
# table the step perturbs counts some of them). The key file is made on the
# first run and gains keys for new persons; existing keys never change, and a new key
# epoch is only ever the researcher's decision. The key file is read once, by the
# extension, and the step passes that table to each perturbed_counts() call: the file
# holds every person the project ever counted, and reading it per table is what makes a
# step slow.
step_keys <- function(persons, id = "person_id") {
  keys <- Sys.getenv("REGMETA_KEYS")
  ids <- unique(persons[[id]])
  if (file.exists(keys)) {
    table <- ck_keys_extend(ids, keys)
    added <- attr(table, "added")
    if (added > 0) message("cell keys: added ", added, " persons")
    return(table)
  }
  key_state() # stops if a key file that was made is gone
  message("==== CELL KEYS: creating a new key file, epoch 1 (", keys, ") ====")
  ck_keys_create(ids, keys)
  writeLines(format(Sys.time(), tz = "UTC", usetz = TRUE), keys_made())
  ck_keys_read(keys)
}

# Perturbed person counts by `by`, from person-level rows and the step's keys
# (step_keys()): every published count comes from here, `n_persons` with its check-only
# `n_true`, NA where either is below the floor.
perturbed_counts <- function(persons, by, keys, id = "person_id") {
  ck_perturb(persons, by, id, keys, MIN_CELL)
}

# `x` rounded to `digits` significant digits (the policy's: 4 in aggregates-min5) through
# the export gate's own check: each finite value written with sprintf("%.*e") and read
# back by C's strtod (through jsonlite, as the gate does: R's own parser misreads
# extreme exponents), both in the C numeric locale. So every value it returns passes
# `statistic_not_rounded` on any platform, where signif() can compute in long double and
# land one unit in the last place off. NA stays NA; NaN and infinities are returned as
# they are (the gate refuses NaN: a suppressed value is NA).
round_statistic <- function(x, digits) {
  x <- as.double(x)
  at <- is.finite(x)
  if (!any(at)) {
    return(x)
  }
  numeric <- Sys.getlocale("LC_NUMERIC")
  on.exit(suppressWarnings(Sys.setlocale("LC_NUMERIC", numeric)), add = TRUE)
  suppressWarnings(Sys.setlocale("LC_NUMERIC", "C"))
  text <- sprintf("%.*e", as.integer(digits) - 1L, x[at])
  x[at] <- as.double(jsonlite::parse_json(
    paste0("[", paste(text, collapse = ","), "]"),
    simplifyVector = TRUE
  ))
  # A value next to the largest double rounds up past it.
  if (!all(is.finite(x[at]))) {
    stop("round_statistic: a value rounds beyond the largest double")
  }
  x
}

# Every disclosed result, bound into the schema's files. A result is a list of data
# frames named by schema file ("counts.parquet", "statistics.parquet", ...).
release_tables <- function(...) {
  results <- list(...)
  files <- unique(unlist(lapply(results, names)))
  setNames(
    lapply(files, function(file) {
      do.call(rbind, lapply(results, function(r) r[[file]]))
    }),
    files
  )
}
