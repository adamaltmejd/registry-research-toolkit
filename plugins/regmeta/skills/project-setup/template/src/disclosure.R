# The disclosure stage's shared parts. The pipeline writes each count as its true
# persons and their cell key, and each statistic as computed; the export gate writes
# the published counts (cell key method), suppresses what rests on fewer than 10 true
# persons and rounds (the policy in src/). Nothing here perturbs, suppresses or rounds.

# The key file's folder: the epoch file sits beside the key file.
keys_folder <- function() dirname(Sys.getenv("REGMETA_KEYS"))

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

# The key file's identity, as a target that always runs and that every disclosure step
# takes: a new epoch or a new key file runs those steps again. A key file that was made
# and is gone stops the run: new keys would give tables already published new noise,
# and only the researcher decides that. REGMETA_NEW_EPOCH=1 (set by the runner when a
# human arms `reg-run keys new-epoch`) starts a new epoch here, once, before any step:
# every key is replaced, so a table published under both epochs loses its protection.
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
  if (identical(Sys.getenv("REGMETA_NEW_EPOCH"), "1")) {
    epoch <- ck_keys_create(ck_keys_read(keys)$id, keys, new_epoch = TRUE)
    message("==== CELL KEYS: new key epoch ", epoch, " ====")
  }
  epoch <- ck_keys_read(keys)$key_epoch[[1]]
  write_epoch(epoch)
  made <- if (file.exists(keys_made())) readLines(keys_made()) else ""
  paste(epoch, made)
}

# The cell keys for one disclosure step, from all the person-level rows it counts (each
# table the step counts some of them). The key file is made on the first run and gains
# keys for new persons; existing keys never change, and a new key epoch is only ever
# the researcher's decision. The key file is read once, by the extension, and the step
# passes that table to each cell_counts() call: the file holds every person the project
# ever counted, and reading it per table is what makes a step slow.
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
  write_epoch(1L)
  ck_keys_read(keys)
}

# True person counts and cell keys by `by`, from person-level rows and the step's keys
# (step_keys()): every published count comes from here, as `n_true` and `n_key`, both
# check-only; the gate writes `n_persons` from them. A cell's count is never computed
# any other way.
cell_counts <- function(persons, by, keys, id = "person_id") {
  ck_key_sum(persons, by, id, keys)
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
