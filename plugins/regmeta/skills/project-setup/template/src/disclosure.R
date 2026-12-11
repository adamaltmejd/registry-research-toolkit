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

# The marker that a key file has been made here. It sits outside keys/, so a key file
# that goes missing is noticed.
keys_made <- function() {
  file.path(dirname(keys_folder()), "cell_keys.made")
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

# Every regression term's truths and keys at once, from the model's matrix and the
# person id of each of its rows (ck_term_sums() in cell_key.R): `n_true`, `n_key` for
# the model, `k_true`, `k_key` for each term's group. For a 0/1 outcome pass `outcome`:
# a term whose group has fewer than 10 persons with a 1, or with a 0, gets the review
# flag `discrete_outcome`, since the term's share times its published N gives that
# count back almost exactly. The flag goes to the reviewer; the gate does not check
# this yet. Every call returns the same columns (NA where they do not apply), so the
# terms of models with and without a binary outcome bind into one table.
# simplify: the flag is an interim reviewer prompt, not a check; it goes when the gate
# checks a binary outcome's ones and zeros as truths with the floor on both (#2673).
term_counts <- function(
  x,
  ids,
  keys,
  outcome = NULL,
  continuous = NULL,
  weights = NULL,
  floor = 10L
) {
  terms <- ck_term_sums(x, ids, keys, outcome, continuous, weights)
  terms$review_flag <- NA_character_
  if (is.null(outcome)) {
    terms$k_ones <- NA_integer_
    terms$k_zeros <- NA_integer_
  } else {
    rare <- terms$k_ones < floor | terms$k_zeros < floor
    terms$review_flag[rare] <- "discrete_outcome"
  }
  columns <- c("n_true", "n_key", "k_true", "k_key", "k_ones", "k_zeros")
  terms[c("term", columns, "review_flag")]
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
