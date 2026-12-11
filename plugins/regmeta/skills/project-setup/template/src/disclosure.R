# The disclosure stage's shared parts. The pipeline writes each count as its true
# persons and their cell key, and each statistic as computed; the export gate writes
# the published counts (cell key method), suppresses what rests on fewer than 10 true
# persons and rounds (the policy in src/). Nothing here perturbs, suppresses or rounds.
#
# The key file is written by one step, `cell_keys` (prepare_keys()), before any table:
# the table steps only read it, so parallel workers never write it at once.

# The key file's folder: the epoch file sits beside the key file.
keys_folder <- function() dirname(keys_path())

keys_path <- function() {
  keys <- Sys.getenv("RRT_KEYS")
  if (!nzchar(keys)) {
    stop("RRT_KEYS is not set: run the pipeline through run.R or reg-run")
  }
  keys
}

# The marker that a key file has been made here. It sits beside the key file (never in
# the project tree), so a key file that goes missing is noticed.
keys_made <- function() {
  file.path(keys_folder(), "cell_keys.made")
}

# The epoch this run used, written beside the key file for the runner to read (it
# never leaves the server).
write_epoch <- function(epoch) {
  writeLines(as.character(epoch), file.path(keys_folder(), "epoch"))
}

# The key step: makes the key file on the first run (epoch 1) and adds keys for the
# persons it lacks, in the same epoch; existing keys never change. Give it every input
# whose persons a table counts (data frames with an `id` column, or id vectors). The
# pipeline's `cell_keys` target, which always runs and which every table step takes:
# its value changes only with a new key file or epoch, which reruns those steps.
#
# A key file that was made and is gone stops the run: new keys would give tables
# already published new noise, and only the researcher decides that. RRT_NEW_EPOCH=1
# (set by the runner when a human arms `reg-run keys new-epoch`) starts a new epoch
# here: every key is replaced, so a table published under both epochs loses its
# protection.
prepare_keys <- function(..., id = "person_id") {
  keys <- keys_path()
  ids <- unique(unlist(lapply(list(...), function(x) {
    ck_id_text(if (is.data.frame(x)) x[[id]] else x)
  })))
  made <- keys_made()
  if (!file.exists(keys)) {
    if (file.exists(made)) {
      stop(
        "the cell-key file is missing (",
        keys,
        "). Restore it. To start over with new keys, the researcher deletes ",
        made
      )
    }
    if (!length(ids)) {
      return("none")
    }
    message("==== CELL KEYS: creating a new key file, epoch 1 ====")
    dir.create(keys_folder(), recursive = TRUE, showWarnings = FALSE)
    ck_keys_create(ids, keys)
    writeLines(format(Sys.time(), tz = "UTC", usetz = TRUE), made)
  } else if (identical(Sys.getenv("RRT_NEW_EPOCH"), "1")) {
    epoch <- ck_keys_create(
      union(ck_keys_read(keys)$id, ids),
      keys,
      new_epoch = TRUE
    )
    message("==== CELL KEYS: new key epoch ", epoch, " ====")
  } else if (length(ids)) {
    added <- attr(ck_keys_extend(ids, keys), "added")
    if (added > 0) message("cell keys: added ", added, " persons")
  }
  epoch <- ck_keys_read(keys)$key_epoch[[1]]
  write_epoch(epoch)
  made_at <- if (file.exists(made)) readLines(made) else ""
  paste(epoch, made_at)
}

# The keys for one table step, read once and passed to each count in the step: the
# file holds every person the project ever counted. `cell_keys` is the pipeline's
# target, taken so the step runs after the key step and again after a new epoch.
read_keys <- function(cell_keys) {
  if (identical(cell_keys, "none")) {
    stop("no cell keys: give prepare_keys() the inputs whose persons this step counts")
  }
  ck_keys_read(keys_path())
}

# True person counts and cell keys by `by`, from person-level rows and the step's keys
# (read_keys()): every published count comes from here, as `n_true` and `n_key`, both
# check-only; the gate writes `n_persons` from them. A cell's count is never computed
# any other way.
cell_counts <- function(persons, by, keys, id = "person_id") {
  ck_key_sum(persons, by, id, keys)
}

# Every staged regression term's truths and keys, from the group the pipeline declares
# for it: the toolkit infers no group from a model. `terms` are the terms the step
# stages (names(coef(fit)), say); `ids` the person id of each estimation row, in the
# model's order (the rows of a complete estimation frame the model was fitted on with
# na.action = na.fail, so the two cannot differ); `groups` a named list, term -> a
# logical vector over those rows, TRUE for the persons the term's estimate rests on
# (the research skill, "Regression terms", has the common shapes). A staged term with
# no declared group stops the step (`cell_key_missing_group`), as does a group for a
# term not staged or two groups for one term. `weights`, finite numbers, for a weighted
# fit (`weights(fit)`): rows with weight 0 are outside the estimation sample and are
# dropped.
#
# Returns one row per term, in `terms` order: `n_true`, `n_key` over the estimation
# rows, `k_true`, `k_key` over the term's group, `k_ones`, `k_zeros` (the group's
# persons with a 1 and with a 0 when `outcome` is a 0/1 outcome, else NA) and
# `review_flag`. Every call returns the same columns, so the terms of several models
# bind into one table; staging keeps only the schema's columns.
#
# A term of a 0/1 outcome whose group has fewer than 10 persons with a 1, or with a 0,
# gets the review flag `discrete_outcome`: its estimate times its published N gives
# that count back almost exactly.
# simplify: the flag is an interim reviewer prompt, not a check; it goes when the gate
# checks a binary outcome's ones and zeros as truths with the floor on both (#2673).
term_counts <- function(
  terms,
  ids,
  groups,
  keys,
  outcome = NULL,
  weights = NULL,
  floor = 10L
) {
  n <- length(ids)
  missing_group <- setdiff(terms, names(groups))
  if (length(missing_group)) {
    stop(
      "cell_key_missing_group: declare the group of ",
      paste(missing_group, collapse = ", ")
    )
  }
  doubled <- unique(names(groups)[duplicated(names(groups))])
  if (length(doubled)) {
    stop(
      "cell_key_missing_group: one group per term, not two: ",
      paste(doubled, collapse = ", ")
    )
  }
  extra <- setdiff(names(groups), terms)
  if (length(extra)) {
    stop(
      "cell_key_missing_group: a group for a term not staged: ",
      paste(extra, collapse = ", ")
    )
  }
  for (term in terms) {
    g <- groups[[term]]
    if (!is.logical(g) || length(g) != n || anyNA(g)) {
      stop("the group of ", term, " must be TRUE or FALSE on every estimation row")
    }
  }
  binary <- function(y) length(y) == n && !anyNA(y) && all(y %in% c(0, 1))
  if (!is.null(outcome) && !binary(outcome)) {
    stop("outcome must be 0 or 1 on every estimation row")
  }
  used <- rep(TRUE, n)
  if (!is.null(weights)) {
    if (
      !is.numeric(weights) || length(weights) != n ||
        !all(is.finite(weights)) || any(weights < 0)
    ) {
      stop("weights must be finite numbers, 0 or more, on every estimation row")
    }
    used <- weights > 0
  }
  # Distinct persons and their cell key over the marked rows, through ck_key_sum().
  sums <- function(rows) {
    persons <- data.frame(person_id = ids[rows & used])
    cell <- ck_key_sum(persons, character(), "person_id", keys)
    if (nrow(cell)) c(cell$n_true, cell$n_key) else c(0L, 0L)
  }
  model <- sums(rep(TRUE, n))
  out <- data.frame(
    term = terms,
    n_true = model[[1]],
    n_key = model[[2]],
    k_true = NA_integer_,
    k_key = NA_integer_,
    k_ones = NA_integer_,
    k_zeros = NA_integer_,
    review_flag = NA_character_
  )
  for (i in seq_along(terms)) {
    rows <- groups[[terms[[i]]]]
    group <- sums(rows)
    out$k_true[[i]] <- group[[1]]
    out$k_key[[i]] <- group[[2]]
    if (!is.null(outcome)) {
      out$k_ones[[i]] <- sums(rows & outcome == 1)[[1]]
      out$k_zeros[[i]] <- sums(rows & outcome == 0)[[1]]
      if (out$k_ones[[i]] < floor || out$k_zeros[[i]] < floor) {
        out$review_flag[[i]] <- "discrete_outcome"
      }
    }
  }
  out
}

# Every disclosed result, bound into the schema's files. A result is a list of data
# frames named by schema file ("counts.parquet", "statistics.parquet", ...). A
# statistic that is not finite (0/0, a mean over an empty subset) is null, "not
# applicable": the gate refuses a NaN, and the mock data may never produce one.
release_tables <- function(...) {
  results <- list(...)
  files <- unique(unlist(lapply(results, names)))
  tables <- lapply(files, function(file) {
    table <- do.call(rbind, lapply(results, function(r) r[[file]]))
    for (col in names(table)) {
      x <- table[[col]]
      # is.na() is TRUE for NaN as well, so test NaN and infinity themselves.
      bad <- if (is.double(x)) is.nan(x) | is.infinite(x) else FALSE
      if (any(bad)) {
        x[bad] <- NA
        table[[col]] <- x
      }
    }
    table
  })
  setNames(tables, files)
}
