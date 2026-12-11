# Cell keys for a pipeline's disclosure stage: each cell's true person count
# and its cell key, which the toolkit's export gate (0.9.0 and later) turns into
# the published count with the cell key method. A project copies this file
# unchanged and records its SHA-256, like export_gate.R. Base R plus the openssl
# package, for the record keys.
#
# CELL_KEY_VERSION names this file's method; a project pins it.
#
# The method (toolkit issue #2524; reg_export_gate/DESIGN.md, "The disclosure
# control"): every person has a secret record key; a cell's key is the sum of
# its distinct persons' record keys, modulo 2^26. The pipeline writes the true
# count and that key as two check-only columns; the gate looks them up in the
# policy's p-table, writes the perturbed count, suppresses what rests on too few
# true persons and drops both columns. Same keys and same data give the same
# output, whatever the row order. A cell with one person more gets an unrelated
# key, so differencing two tables does not recover a person.
#
# Record keys are integers in [0, 2^26), stored in the key file. Integer keys
# make the sum exact (below 2^53 for up to 2^27 persons per cell), so row order
# cannot change it.
#
# Functions:
#   ck_keys_create(ids, path, new_epoch = FALSE)  write the key file
#   ck_keys_extend(ids, path)                     add keys for new persons
#   ck_keys_read(path)                            the key file, read and checked
#   ck_key_sum(data, by, id, keys)                true counts and cell keys by cell
#   ck_term_sums(x, ids, keys, ...)               the same for every regression term
#
# The key file stays on the server that holds the data, never in Git, never
# exported. Its epoch is returned with every result (attribute "key_epoch"); the
# pipeline writes it to the project's run record on the server, never to the
# export.

CELL_KEY_VERSION <- "0.6.0"

CK_MODULUS <- 2^26

ck_stop <- function(code, message) {
  stop(structure(
    class = c("cell_key_refusal", "error", "condition"),
    list(message = paste0(code, ": ", message), call = NULL, code = code)
  ))
}

# Record keys from the operating system's cryptographic generator (openssl),
# never R's generator, so no seed can reproduce them. Four random bytes per key,
# the top six bits masked off: 2^26 divides 2^32, so every key is equally likely.
# openssl is the helper's one package, for the record keys.
ck_openssl <- function() {
  if (!requireNamespace("openssl", quietly = TRUE)) {
    ck_stop(
      "cell_key_openssl_missing",
      paste(
        "the cell-key helper needs the openssl R package;",
        "install it with install.packages(\"openssl\")"
      )
    )
  }
}

ck_draw <- function(n) {
  ck_openssl()
  b <- matrix(as.integer(openssl::rand_bytes(4L * n)), nrow = 4L)
  b[1L, ] + 256L * b[2L, ] + 65536L * b[3L, ] + 16777216L * bitwAnd(b[4L, ], 3L)
}

# Person ids as text, one text per distinct id: character and factor ids as
# they are, integer ids in full, and double ids only when whole and below 2^53,
# where "%.0f" writes each distinct value differently (x + 0 turns -0 into 0).
# Anything else could give two persons one key, so it is refused.
ck_id_text <- function(x) {
  if (is.character(x) || is.factor(x)) {
    return(as.character(x))
  }
  if (is.integer(x) && is.null(attr(x, "class"))) {
    return(as.character(x))
  }
  if (is.double(x) && is.null(attr(x, "class"))) {
    ok <- is.na(x) | (is.finite(x) & x == round(x) & abs(x) < 2^53)
    if (all(ok)) {
      return(ifelse(is.na(x), NA_character_, sprintf("%.0f", x + 0)))
    }
  }
  ck_stop(
    "cell_key_bad_id",
    paste(
      "person ids must be character, integer, or whole numbers below 2^53;",
      "convert the id column to character"
    )
  )
}

ck_ids <- function(ids) {
  ids <- unique(ck_id_text(ids))
  if (anyNA(ids) || any(ids == "")) {
    ck_stop("cell_key_bad_id", "a person id is missing or empty")
  }
  ids
}

# Write to a temporary file beside the key file, created owner-only (umask
# 077, so mode 0600 before any content), read it back, and only then rename it
# over the key file. Any warning or mismatch keeps the old file and refuses.
# On Windows the umask has no effect: the folder's access rights apply.
# Returns the table read back, which is now the key file's.
ck_keys_write <- function(keys, path) {
  tmp <- tempfile("cell_key_", tmpdir = dirname(path), fileext = ".tmp")
  old_umask <- Sys.umask("077")
  on.exit(Sys.umask(old_umask), add = TRUE)
  back <- tryCatch(
    {
      withCallingHandlers(
        utils::write.csv(keys, tmp, row.names = FALSE),
        warning = function(w) stop(conditionMessage(w))
      )
      back <- ck_keys_read(tmp)
      same <- nrow(back) == nrow(keys) && identical(back$id, keys$id) &&
        identical(back$key, as.integer(keys$key))
      if (same) back
    },
    error = function(e) NULL
  )
  if (is.null(back) || !file.rename(tmp, path)) {
    unlink(tmp, expand = FALSE)
    ck_stop(
      "cell_key_write_failed",
      "could not write the key file; the previous key file is unchanged"
    )
  }
  back
}

# One update of the key file at a time: a lock directory beside it, held from
# the read through the replace. dir.create() is atomic, so a second update
# refuses instead of writing over the first one's new keys.
ck_with_lock <- function(path, update) {
  lock <- paste0(path, ".lock")
  if (!dir.create(lock, showWarnings = FALSE)) {
    ck_stop(
      "cell_key_locked",
      paste(
        "another update of the key file is running (lock", lock, "exists);",
        "wait for it, or delete that folder if no update is running"
      )
    )
  }
  on.exit(unlink(lock, recursive = TRUE, expand = FALSE), add = TRUE)
  update()
}

#' Read and check a key file: columns key_epoch, id, key. The table is marked
#' (class "cell_keys") as read and checked here, so ck_key_sum() can take it in place
#' of the path: a step that counts many tables reads the key file once.
ck_keys_read <- function(path) {
  if (!file.exists(path)) {
    ck_stop("cell_key_no_key_file", "no key file at the given path")
  }
  # na.strings: an id "NA" is an id, as ck_keys_write() wrote it.
  keys <- utils::read.csv(
    path,
    colClasses = c(key_epoch = "integer", id = "character", key = "integer"),
    na.strings = character()
  )
  ok <- identical(names(keys), c("key_epoch", "id", "key")) &&
    nrow(keys) > 0 &&
    !anyNA(keys) &&
    length(unique(keys$key_epoch)) == 1 &&
    keys$key_epoch[[1]] >= 1 &&
    !anyDuplicated(keys$id) &&
    all(keys$key >= 0 & keys$key < CK_MODULUS)
  if (!ok) {
    ck_stop("cell_key_bad_key_file", "the key file is not a valid key file")
  }
  class(keys) <- c("cell_keys", class(keys))
  keys
}

#' Write a key file for `ids`, epoch 1. If the file exists, refuses unless
#' `new_epoch = TRUE`, which replaces every key and raises the epoch by one:
#' tables under different epochs carry independent noise, so publishing the
#' same table under two epochs lets a reader average the noise away. Only on
#' the researcher's explicit request.
ck_keys_create <- function(ids, path, new_epoch = FALSE) {
  ids <- ck_ids(ids)
  ck_with_lock(path, function() {
    epoch <- 1L
    if (file.exists(path)) {
      if (!isTRUE(new_epoch)) {
        ck_stop(
          "cell_key_file_exists",
          "a key file exists; a new key epoch needs new_epoch = TRUE"
        )
      }
      epoch <- ck_keys_read(path)$key_epoch[[1]] + 1L
    }
    ck_keys_write(
      data.frame(key_epoch = epoch, id = ids, key = ck_draw(length(ids))),
      path
    )
    invisible(epoch)
  })
}

#' Add keys for persons in `ids` the key file lacks, in the same epoch.
#' Existing keys never change, so earlier tables stay consistent. Returns,
#' invisibly, the key file's table as ck_keys_read() gives it, with attribute
#' "added" (the number of persons added): a step passes it to ck_key_sum()
#' without reading the file again.
ck_keys_extend <- function(ids, path) {
  ids <- ck_ids(ids)
  ck_with_lock(path, function() {
    keys <- ck_keys_read(path)
    new <- setdiff(ids, keys$id)
    if (length(new) > 0) {
      keys <- ck_keys_write(
        rbind(
          keys,
          data.frame(key_epoch = keys$key_epoch[[1]], id = new, key = ck_draw(length(new)))
        ),
        path
      )
    }
    attr(keys, "added") <- length(new)
    invisible(keys)
  })
}

# One integer code per distinct combination of the `by` columns, by exact
# value (match(), not factor(), whose labels merge numbers that print alike);
# NA is its own value, so a string "NA" and a missing value never merge. No
# `by` is one cell, the overall total.
ck_cells <- function(frame, by) {
  if (length(by) == 0) {
    return(rep(1L, nrow(frame)))
  }
  # A factor by its level codes: an explicit NA level and a missing value differ.
  value <- function(x) if (is.factor(x)) as.integer(x) else x
  codes <- lapply(unname(as.list(frame[by])), function(x) {
    x <- value(x)
    match(x, unique(x))
  })
  key <- do.call(paste, c(codes, list(sep = ".")))
  match(key, unique(key))
}

# The key file's table, from its path or from the table ck_keys_read() returned.
ck_keys_table <- function(keys) {
  if (inherits(keys, "cell_keys")) {
    keys
  } else if (is.character(keys) && length(keys) == 1L) {
    ck_keys_read(keys)
  } else {
    ck_stop(
      "cell_key_bad_keys",
      "keys must be the key file's path or the table ck_keys_read() returned"
    )
  }
}

# Each id's record key, as a double (sums of them stay exact), from the key table.
# Refuses ids the key file lacks: the pipeline's key step adds every person first.
ck_record_keys <- function(ids, k) {
  record_key <- k$key[match(ids, k$id)]
  missing <- length(unique(ids[is.na(record_key)]))
  if (missing > 0) {
    ck_stop(
      "cell_key_missing_ids",
      paste(missing, "persons have no record key; add them with ck_keys_extend()")
    )
  }
  as.double(record_key)
}

#' True person counts and cell keys by `by`.
#'
#' `data` holds one row per person and cell at least (duplicates are dropped:
#' a cell counts distinct persons); `id` names its person-id column; `keys` is
#' the key file's path, or the table ck_keys_read() returned for it: a step that
#' counts many tables reads the file once and passes the table to each call.
#' Returns one row per non-empty cell, in `by` order: the `by` columns, `n_true`
#' (the true distinct persons) and `n_key` (the sum of their record keys modulo
#' 2^26), both check-only: the gate writes the published count from them and
#' never exports either. Rename the two columns to the schema's (`k_true` and
#' `k_key` for a group, say). Attribute "key_epoch": write it to the run record.
ck_key_sum <- function(data, by, id, keys) {
  if (!all(c(by, id) %in% names(data))) {
    ck_stop("cell_key_bad_column", "a by or id column is not in data")
  }
  persons <- unique(data[c(by, id)])
  ids <- ck_id_text(persons[[id]])
  if (anyNA(ids)) {
    ck_stop("cell_key_bad_id", "a person id is missing")
  }
  k <- ck_keys_table(keys)
  record_key <- ck_record_keys(ids, k)

  if (nrow(persons) == 0) {
    # An unused output: zero rows, as the export expects.
    out <- persons[0, by, drop = FALSE]
    out$n_true <- integer()
    out$n_key <- integer()
    attr(out, "key_epoch") <- k$key_epoch[[1]]
    return(out)
  }

  cell <- ck_cells(persons, by)
  first <- !duplicated(cell)
  out <- persons[first, by, drop = FALSE]
  out <- out[order(cell[first]), , drop = FALSE]
  # Exact: integer keys below 2^26, sums below 2^53.
  key_sum <- rowsum(record_key, cell, reorder = TRUE)[, 1] %% CK_MODULUS
  out$n_true <- as.integer(tabulate(cell))
  out$n_key <- as.integer(key_sum)
  # Rows in `by` order, not input order, so a rerun on reordered data is identical.
  if (length(by) > 0) {
    out <- out[do.call(order, unname(as.list(out[by]))), , drop = FALSE]
  }
  rownames(out) <- NULL
  attr(out, "key_epoch") <- k$key_epoch[[1]]
  out
}

#' True person counts and cell keys for every term of a regression at once.
#'
#' `x` is the model's matrix (`model.matrix(fit)`: one row per observation the
#' model used, one named column per term); `ids` the person id of each row;
#' `keys` as for ck_key_sum(). `weights`, for a weighted fit (`weights(fit)`, or a
#' glm's `fit$prior.weights`): a row with weight 0 is not in the estimation sample
#' and is dropped, as R's own counts drop it.
#'
#' A term's group (reg_export_gate/DESIGN.md, "Schema format", a statistic's
#' `group`): for a 0/1 column (a factor level, an interaction of dummies), the
#' persons with a 1; for the intercept, the column named "(Intercept)", the persons
#' with a 0 in every other 0/1 column (the reference level of every categorical
#' regressor); for a continuous term, the whole sample, unless it also enters an
#' interaction with dummies: then its coefficient is the slope of the reference
#' group alone (`z` in `y ~ treat * z` is the slope where `treat` is 0), and its
#' group is the persons with a 0 in every dummy it interacts with; for an
#' interaction of dummies with continuous terms (`treat:z`), the persons where
#' every dummy part is 1, since the term's estimate rests on them alone. A person
#' with several rows is in a group when any of their rows is.
#'
#' Only those groups are known, so anything else is refused: a factor coded other
#' than as 0/1 dummies (a contrast but `contr.treatment` or `contr.SAS`, as
#' `attr(x, "contrasts")` records it), which would pass for a continuous term; a
#' column that is not 0/1 and is neither from `model.matrix()` (attribute "assign",
#' factors treatment-coded) nor named in `continuous`; and an interaction with a
#' part that is neither a 0/1 column of `x` (its dummy) nor continuous (a column of
#' `x` that is not 0/1, or a name in `continuous`). So `y ~ grp * z` and
#' `y ~ 0 + grp + grp:z` (with `continuous = "z"`) resolve, and `y ~ grp:z`, whose
#' dummies are not columns, is refused.
#'
#' Returns one row per column of `x`, in its order: `term`; `n_true` and `n_key`,
#' the model's distinct persons and their cell key; `k_true` and `k_key`, the
#' term's group's. With `outcome` (0 or 1 on each row, for a binary outcome),
#' also `k_ones` and `k_zeros`: the group's distinct persons with a 1 and with a 0
#' (a person with both is in both). All are true, check-only figures; staging
#' keeps only the schema's columns, so `k_ones` and `k_zeros` never leave.
#' Attribute "key_epoch" as for ck_key_sum().
ck_term_sums <- function(
  x,
  ids,
  keys,
  outcome = NULL,
  continuous = NULL,
  weights = NULL
) {
  if (!is.matrix(x) || !is.numeric(x) || is.null(colnames(x)) || anyNA(x)) {
    ck_stop(
      "cell_key_bad_matrix",
      "x must be a numeric model matrix with column names and no missing value"
    )
  }
  if (length(ids) != nrow(x)) {
    ck_stop("cell_key_bad_matrix", "ids must give the person of each row of x")
  }
  binary_outcome <- function(y) !anyNA(y) && all(y == 0 | y == 1)
  if (
    !is.null(outcome) &&
      (length(outcome) != nrow(x) || !is.numeric(outcome) && !is.logical(outcome) ||
        !binary_outcome(outcome))
  ) {
    ck_stop("cell_key_bad_outcome", "outcome must be 0 or 1 on every row of x")
  }
  dummies <- c("contr.treatment", "contr.SAS")
  treatment <- vapply(
    attr(x, "contrasts"),
    function(c) is.character(c) && length(c) == 1L && c %in% dummies,
    NA
  )
  if (!all(treatment)) {
    ck_stop(
      "cell_key_bad_contrasts",
      "a factor is not coded as 0/1 dummies: use contr.treatment"
    )
  }
  from_model <- !is.null(attr(x, "assign"))
  if (!is.null(weights)) {
    if (
      length(weights) != nrow(x) || !is.numeric(weights) || anyNA(weights) ||
        any(weights < 0)
    ) {
      ck_stop("cell_key_bad_weights", "weights must be 0 or more on every row of x")
    }
    used <- weights > 0
    x <- x[used, , drop = FALSE]
    ids <- ids[used]
    if (!is.null(outcome)) outcome <- outcome[used]
  }
  text <- ck_id_text(ids)
  if (anyNA(text)) {
    ck_stop("cell_key_bad_id", "a person id is missing")
  }
  k <- ck_keys_table(keys)
  persons <- unique(text)
  person <- match(text, persons) # each row's person
  record_key <- ck_record_keys(persons, k)

  # The distinct persons of the rows marked in `rows`, and their cell key. Exact:
  # integer keys below 2^26, sums below 2^53.
  in_group <- function(rows) {
    hit <- logical(length(persons))
    hit[person[rows]] <- TRUE
    hit
  }
  key_of <- function(hit) as.integer(sum(record_key[hit]) %% CK_MODULUS)

  terms <- colnames(x)
  everyone <- rep(TRUE, nrow(x))
  intercept <- terms == "(Intercept)"
  binary <- vapply(seq_len(ncol(x)), function(j) binary_outcome(x[, j]), NA)
  reference <- everyone
  for (j in which(binary & !intercept)) {
    reference <- reference & x[, j] == 0
  }
  unresolved <- function(term, why) {
    ck_stop("cell_key_bad_matrix", paste0("no known group for `", term, "`: ", why))
  }
  # The rows of a term's group (above).
  group_rows <- function(j) {
    term <- terms[[j]]
    if (intercept[[j]]) {
      return(reference)
    }
    if (binary[[j]]) {
      return(x[, j] == 1)
    }
    parts <- strsplit(term, ":", fixed = TRUE)[[1]]
    if (length(parts) == 1L) {
      if (from_model || term %in% continuous) {
        # The reference group's slope: a 0 in every dummy the term interacts with.
        rows <- everyone
        interactions <- strsplit(terms[grepl(":", terms, fixed = TRUE)], ":", fixed = TRUE)
        for (other in interactions) {
          if (!term %in% other) next
          for (at in match(other, terms)) {
            if (!is.na(at) && binary[[at]] && !intercept[[at]]) {
              rows <- rows & x[, at] == 0
            }
          }
        }
        return(rows)
      }
      unresolved(term, "not 0/1, and not named in `continuous`")
    }
    rows <- everyone
    for (part in parts) {
      at <- match(part, terms)
      if (!is.na(at) && binary[[at]] && !intercept[[at]]) {
        rows <- rows & x[, at] == 1
      } else if (!(part %in% continuous || !is.na(at) && !binary[[at]])) {
        unresolved(
          term,
          paste0(
            "`",
            part,
            "` is neither a 0/1 column (keep the dummies' main effects in the ",
            "model) nor continuous (a column, or a name in `continuous`)"
          )
        )
      }
    }
    rows
  }

  model <- in_group(everyone)
  out <- data.frame(
    term = terms,
    n_true = sum(model),
    n_key = key_of(model),
    k_true = NA_integer_,
    k_key = NA_integer_
  )
  if (!is.null(outcome)) {
    out$k_ones <- NA_integer_
    out$k_zeros <- NA_integer_
  }
  for (j in seq_len(ncol(x))) {
    rows <- group_rows(j)
    group <- in_group(rows)
    out$k_true[[j]] <- sum(group)
    out$k_key[[j]] <- key_of(group)
    if (!is.null(outcome)) {
      out$k_ones[[j]] <- sum(in_group(rows & outcome == 1))
      out$k_zeros[[j]] <- sum(in_group(rows & outcome == 0))
    }
  }
  attr(out, "key_epoch") <- k$key_epoch[[1]]
  out
}
