# The disclosure stage's shared parts. The pipeline writes each count as its true
# persons and their cell key, and each statistic as computed; the export gate writes
# the published counts (cell key method), suppresses what rests on fewer than 10 true
# persons and rounds (the policy in src/). Nothing here perturbs, suppresses or rounds.
#
# Fixed staging defaults (not gate rules):
# - Never stage a mean of a nonlinear function of a variable (X^2, log(X)) beside its
#   mean and SD, and use one SD convention only (R's sample sd(), never beside a
#   population SD or mean squared deviation).
# - Never stage r_squared of a dummy-only model beside its group means and SDs.
# - Never stage a minimum, a maximum or a percentile (the median included) outside
#   quantiles.parquet: it can be one person's value.
# - Never stage a share or an exact count as a statistic: a small share gives its
#   count back (3 of 1,200 as 0.0025), and both belong in counts.parquet.
# - Every mean, SD and intercept-only coefficient row (a control mean) carries
#   `nonzero_true`, the persons with a non-zero value, from dominance_shares() with the
#   dominance shares: the gate suppresses the figure on 1 or 2.
# - Quantiles on an integer scale use type = 1 (no interpolation:
#   quantile(x, probs, type = 1)).
#
# The key file is written by one step, `cell_keys` (prepare_keys()), before any table:
# the table steps only read it, so parallel workers never write it at once.

# The key file's folder: the epoch file sits beside the key file.
keys_folder <- function() dirname(keys_path())

keys_path <- function() {
  keys <- Sys.getenv("REG_KEYS")
  if (!nzchar(keys)) {
    stop("REG_KEYS is not set: run the pipeline through run.R or reg-run")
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
# units it lacks, in the same epoch; existing keys never change. Give it every input
# whose persons a table counts (data frames with an `id` column, or id vectors), and,
# named by unit, the ids of any other unit a table counts (`school = school_ids`). The
# pipeline's `cell_keys` target, which always runs and which every table step takes:
# its value changes only with a new key file or epoch, which reruns those steps.
#
# A key file that was made and is gone stops the run: new keys would give tables
# already published new noise, and only the researcher decides that. REG_NEW_EPOCH=1
# (set by the runner when a human arms `reg-run keys new-epoch`) starts a new epoch
# here: every key is replaced, so a table published under both epochs loses its
# protection.
prepare_keys <- function(..., id = "person_id") {
  keys <- keys_path()
  inputs <- list(...)
  named <- if (is.null(names(inputs))) {
    rep(FALSE, length(inputs))
  } else {
    nzchar(names(inputs))
  }
  persons <- lapply(inputs[!named], function(x) {
    ck_id_text(if (is.data.frame(x)) x[[id]] else x)
  })
  ids <- c(
    if (length(persons)) list(person = unique(unlist(persons))),
    lapply(inputs[named], function(x) unique(ck_id_text(x)))
  )
  ids <- lapply(split(ids, names(ids)), function(x) unique(unlist(x)))
  ids <- ids[lengths(ids) > 0]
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
  } else if (identical(Sys.getenv("REG_NEW_EPOCH"), "1")) {
    # A file an older cell_key.R wrote in the machine's encoding is refused: the new
    # epoch keys the ids of this run alone.
    old <- tryCatch(
      ck_keys_read(keys),
      cell_key_refusal = function(e) {
        # Only the encoding refusal; a structurally bad file still stops the run.
        if (!identical(e$code, "cell_key_key_file_not_utf8")) stop(e)
        NULL
      }
    )
    every <- c(if (!is.null(old)) split(old$id, old$unit), ids)
    every <- lapply(split(every, names(every)), function(x) unique(unlist(x)))
    epoch <- ck_keys_create(every, keys, new_epoch = TRUE)
    message("==== CELL KEYS: new key epoch ", epoch, " ====")
  } else if (length(ids)) {
    added <- attr(ck_keys_extend(ids, keys), "added")
    if (added > 0) message("cell keys: added ", added, " ids")
  }
  epoch <- ck_keys_read(keys)$key_epoch[[1]]
  write_epoch(epoch)
  made_at <- if (file.exists(made)) readLines(made) else ""
  paste(epoch, made_at)
}

# The keys for one table step, read once and passed to each count in the step: the
# file holds every unit the project ever counted. `cell_keys` is the pipeline's
# target, taken so the step runs after the key step and again after a new epoch.
read_keys <- function(cell_keys) {
  if (identical(cell_keys, "none")) {
    stop(
      "no cell keys: give prepare_keys() the inputs whose persons this step counts"
    )
  }
  ck_keys_read(keys_path())
}

# True person counts and cell keys by `by`, from person-level rows and the step's keys
# (read_keys()): every published count comes from here, as `n_true` and `n_key`, both
# check-only; the gate writes `n_persons` from them. A cell's count is never computed
# any other way, but for rows too many to load: cell_key.R's ck_key_sum_db() gives the same
# counts and keys from a DuckDB query.
#
# A count of a second unit beside the persons (a household, a school; a statistic of a
# household-level variable needs one): `unit` names it (the schema's `unit` column), and
# the call says what one unit is, exactly one of:
# - `unit_id`, the column of its ids, whose keys prepare_keys() made under that name
#   (`cell_counts(rows, by, keys, unit = "school", unit_id = "school_id")`);
# - `unit_rows = TRUE`: every row is one unit, keyed by its person, for units that
#   repeat persons (`unit = "person_year"`, one row per person and year).
# Adds `unit`, `units_true` and `units_key`; the gate writes `n_units`, floored on its
# units and on the persons.
cell_counts <- function(
  persons,
  by,
  keys,
  id = "person_id",
  unit = NULL,
  unit_id = NULL,
  unit_rows = FALSE
) {
  if (is.null(unit) != (is.null(unit_id) && !isTRUE(unit_rows))) {
    stop("a unit needs unit_id or unit_rows = TRUE, and either needs a unit")
  }
  if (!is.null(unit_id) && isTRUE(unit_rows)) {
    stop("a unit is counted by unit_id or by rows, not both")
  }
  out <- ck_key_sum(persons, by, id, keys)
  if (is.null(unit)) {
    return(out)
  }
  units <- if (isTRUE(unit_rows)) {
    ck_key_sum(persons, by, id, keys, rows = TRUE)
  } else {
    ck_key_sum(persons, by, unit_id, keys, unit = unit)
  }
  # Both are the non-empty cells of the same rows, in `by` order.
  stopifnot(identical(units[by], out[by]))
  out$unit <- rep(unit, nrow(out))
  out$units_true <- units$n_true
  out$units_key <- units$n_key
  out
}

# What a statistic by `by` rests on beyond its persons: `nonzero_true`, the units with
# a non-zero value (the gate suppresses a mean or SD on 1 or 2, since times N it is
# their total), and the two dominance shares (the gate's dominance flag): the largest
# unit's share of the cell's total, `top_1_share`, and the two largest units' combined
# share, `top_2_share`, each unit's rows summed first (a person's years are one
# contribution). Pass what the statistic uses: its `weight` column (the shares are then
# of weight times value) and, as `id`, the protected unit's id (a firm's, where the
# statistic is over firms). Shares only for a variable that is non-negative by definition
# (a turnover, a gross wage): a negative value stops the step. A variable that can be
# negative (disposable income, a change, profits and losses) takes `shares = FALSE`,
# which leaves both columns out; the pipeline sets `dominance` itself where a few units
# may dominate. Rows with a null value are left out, as a mean leaves them out. A zero
# total gives 0 for both.
#
# `nonzero_true` counts the units (`id`) whose weighted sum of `raw` is not zero, so a
# weight of 0 counts for none. Where `id` is not the person (a firm's), or the row counts
# a second unit (cell_counts()'s `unit_id`), name the other id column as `also_id`
# ("person_id", the school's): it is the fewer of the two.
#
# A mean of a transformed variable (demeaned, standardized, logged) gets the shares and
# the count of the raw one: name the statistic's variable as `value` and the variable it
# was made from as `raw` (`value = "income_demeaned", raw = "income"`). A demeaned total
# is near zero, so its shares say nothing, but the mean still rests on the same large
# contributions. The same holds for a mean published as a coefficient row (a control
# mean): its count and shares go on that row.
dominance_shares <- function(
  rows,
  by,
  value,
  id = "person_id",
  weight = NULL,
  raw = value,
  shares = TRUE,
  also_id = NULL
) {
  for (col in c(by, value, raw, id, weight, also_id)) {
    if (!col %in% names(rows)) stop("dominance_shares: no column ", col)
  }
  if (!is.numeric(rows[[raw]])) {
    stop("dominance_shares: ", raw, " is not numeric")
  }
  rows <- rows[!is.na(rows[[value]]) & !is.na(rows[[raw]]), , drop = FALSE]
  w <- if (is.null(weight)) rep(1, nrow(rows)) else rows[[weight]]
  if (!is.numeric(w) || !all(is.finite(w)) || any(w < 0)) {
    stop("dominance_shares: weights must be finite numbers, 0 or more")
  }
  if (shares && any(rows[[raw]] < 0)) {
    stop("dominance_shares: ", raw, " has a negative value; pass shares = FALSE")
  }
  amount <- rows[[raw]] * w
  cell <- ck_cells(rows, by)
  cells <- max(cell, 0L)
  # One contribution per unit and cell: the unit's rows summed.
  contributions <- function(column) {
    pair <- paste(cell, ck_id_text(rows[[column]]))
    unit <- match(pair, unique(pair))
    sum <- rowsum(amount, unit, reorder = TRUE)[, 1]
    list(sum = sum, cell = cell[match(seq_along(sum), unit)])
  }
  # The units of each cell whose sum is not zero.
  nonzero <- function(x) tabulate(x$cell[x$sum != 0], cells)
  units <- contributions(id)
  count <- nonzero(units)
  if (!is.null(also_id)) count <- pmin(count, nonzero(contributions(also_id)))
  first <- !duplicated(cell)
  out <- rows[first, by, drop = FALSE]
  out <- out[order(cell[first]), , drop = FALSE]
  out$nonzero_true <- count
  if (!shares) {
    return(sorted_by(out, by))
  }
  contribution <- units$sum
  unit_cell <- units$cell
  # Each cell's contributions, largest first.
  o <- order(unit_cell, -contribution)
  rank <- sequence(tabulate(unit_cell))
  top_1 <- contribution[o][rank == 1]
  top_2 <- rowsum(contribution[o] * (rank <= 2), unit_cell[o], reorder = TRUE)[,
    1
  ]
  total <- rowsum(contribution, unit_cell, reorder = TRUE)[, 1]
  share <- function(x) ifelse(total == 0, 0, pmin(pmax(x / total, 0), 1))
  out$top_1_share <- share(top_1)
  out$top_2_share <- share(top_2)
  sorted_by(out, by)
}

# `out` ordered by its `by` columns, without row names.
sorted_by <- function(out, by) {
  if (length(by) > 0) {
    out <- out[do.call(order, unname(as.list(out[by]))), , drop = FALSE]
  }
  rownames(out) <- NULL
  out
}

# The parameters of a fixest fit for `params`: its coefficients (collinear ones are
# already dropped) plus an upper bound on the identified fixed-effect parameters, so the
# count is never below the identified number (an undercount would loosen the degrees-of-
# freedom rule). `fit$nparams` counts every absorbed level, redundant ones across
# dimensions (unconnected blocks of two dimensions, nested dimensions) too. Per dimension
# a group adds at most min(its parameters, its rows): an intercept and each slope
# variable, so a group of one row identifies one parameter, not two. Dimensions sum, less
# the redundancy of the dimensions that carry an intercept (their indicators each sum to
# the constant): one per such dimension after the first. A slope-only dimension (`[[w]]`)
# has no intercept and gets none. Two plain dimensions are counted exactly, less one per
# connected component of their levels (a person-by-year design split in unconnected
# blocks).
# It takes the fit as estimated, never an aggregated (`agg`) one or a `fixest_multi`, and
# stops on a fit without the fields it reads, rather than guess.
fixest_params <- function(fit) {
  if (
    !inherits(fit, "fixest") ||
    inherits(fit, "fixest_multi") ||
    isTRUE(fit$is_agg) ||
    !is.null(fit$summary_flags$agg)
  ) {
    stop("fixest_params: pass one estimated fixest fit (no multiple estimation, no agg)")
  }
  n_coef <- length(stats::coef(fit, agg = FALSE))
  sizes <- fit$fixef_sizes
  if (is.null(sizes) || length(sizes) == 0L) {
    return(as.integer(n_coef))
  }
  ids <- fit$fixef_id
  flag <- fit$slope_flag
  if (is.null(flag)) {
    flag <- rep(0L, length(sizes))
  }
  if (length(ids) != length(sizes) || length(flag) != length(sizes)) {
    stop("fixest_params: the fit's fixed-effect fields are not the expected ones")
  }
  # A flag of 0 or above: the intercept and that many slopes; below 0: slopes alone.
  per_group <- (flag >= 0L) + abs(flag)
  fe <- sum(vapply(
    seq_along(ids),
    function(d) sum(pmin(per_group[[d]], tabulate(ids[[d]]))),
    0
  ))
  with_intercept <- sum(flag >= 0L)
  redundant <- max(with_intercept - 1L, 0L)
  if (length(ids) == 2L && all(flag == 0L)) {
    redundant <- fe_components(ids[[1]], ids[[2]])
  }
  as.integer(n_coef + fe - redundant)
}

# The connected components of two fixed-effect dimensions: levels are linked by the rows
# that hold both. Labels fall to the smallest linked one, with pointer jumping, until
# stable.
fe_components <- function(a, b) {
  a <- match(a, unique(a))
  b <- match(b, unique(b)) + max(a)
  lab <- seq_len(max(b))
  repeat {
    low <- pmin(lab[a], lab[b])
    # The smallest label seen at each level (the last assignment wins).
    ord <- order(low, decreasing = TRUE)
    new <- lab
    new[a[ord]] <- pmin(new[a[ord]], low[ord])
    new[b[ord]] <- pmin(new[b[ord]], low[ord])
    new <- new[new]
    if (identical(new, lab)) break
    lab <- new
  }
  length(unique(lab))
}

# A model's staged terms and their support cells, from one declaration: the toolkit
# infers nothing from a model. `terms` are the terms the step stages (names(coef(fit)),
# a first stage's endogenous variable for its F); `ids` the person id of each
# estimation row, in the model's order (the rows of a complete estimation frame the
# model was fitted on with na.action = na.fail, so the two cannot differ); `cells` a
# named list, term -> a named list of cells, each a logical vector over those rows, TRUE
# for the persons in that cell (the research skill, "Regression terms", has the common
# shapes: `list(treat = list(above = d$z >= 0, below = d$z < 0))`). `params` is every
# estimated parameter, absorbed fixed-effect levels included, after collinear columns
# are dropped (`params_true`; the published `rank` counts only the non-absorbed ones).
# `at` holds the row's other keys (table, model, outcome, group_1 to group_5), set on
# the terms and on their cells alike, so a cell cannot be staged under another row's
# keys.
#
# With a 0/1 `outcome`, each cell is also split into its persons with a 1 and with a 0
# (`<cell>_1`, `<cell>_0`), which the gate floors like any cell and publishes, so a
# reader derives a share from noisy counts. A term on a 0/1 outcome whose smallest cell
# has fewer than `discrete_below` persons gets the review flag `discrete_outcome`: a
# share on a few hundred persons can give its exact denominator. `weights`, finite
# numbers, for a weighted fit (`weights(fit)`): rows with weight 0 are outside the
# estimation sample and count nowhere.
#
# A model with clustered errors: `clusters`, the cluster id of each estimation row, and
# `cluster_unit`, the unit whose keys prepare_keys() made for those ids ("person" when
# clustering by person; `cutoff = cutoff_ids` given to prepare_keys() and
# `cluster_unit = "cutoff"`, say). Writes `clusters_true` and `clusters_key` on every row,
# from which the gate writes `clusters` like any count. Under multiway clustering pass the
# dimension with fewer clusters.
#
# Returns a result (release_tables()): "coefficients.parquet", one row per term in
# `terms` order with `at`, `term`, `n_true`, `n_key` (the persons), `obs_true`,
# `obs_key` (the estimation rows), `params_true`, `clusters_true` and `clusters_key`
# (null unless clustered) and `review_flag`; and "support.parquet", one row per cell.
# Add the estimates and `rank` to the coefficient rows.
term_counts <- function(
  terms,
  ids,
  cells,
  keys,
  params,
  at,
  outcome = NULL,
  weights = NULL,
  discrete_below = 300L,
  clusters = NULL,
  cluster_unit = "person"
) {
  missing_cells <- setdiff(terms, names(cells))
  if (length(missing_cells)) {
    stop(
      "cell_key_missing_cells: declare the cells of ",
      paste(missing_cells, collapse = ", ")
    )
  }
  doubled <- unique(names(cells)[duplicated(names(cells))])
  if (length(doubled)) {
    stop(
      "cell_key_missing_cells: one declaration per term, not two: ",
      paste(doubled, collapse = ", ")
    )
  }
  extra <- setdiff(names(cells), terms)
  if (length(extra)) {
    stop(
      "cell_key_missing_cells: cells for a term not staged: ",
      paste(extra, collapse = ", ")
    )
  }
  declared_counts(
    terms,
    ids,
    cells[terms],
    keys,
    params,
    at,
    outcome,
    weights,
    discrete_below,
    clusters,
    cluster_unit,
    "coefficients.parquet"
  )
}

# A model's row and its support cells (term null), as term_counts() gives a term's:
# `cells` is the named list of the model's cells. For models.parquet, whose r_squared
# and wald_chi2 rest on cells; `clusters` as there. `fits` is the list of fits the row
# rests on: a model row's own fit, or every fit a test spans; `fit_params_true` is the
# fewest parameters of any of them (an lm or glm fit's rank, fixest_params() for a
# fixest fit), so a test that spans an intercept-only fit loses its Wald statistic as
# that fit's inference does. Add `rank` and the statistics to the row; leave
# `r_squared` null for a dummy-only model published beside its group means and SDs.
model_counts <- function(
  ids,
  cells,
  keys,
  params,
  fits,
  at,
  outcome = NULL,
  weights = NULL,
  discrete_below = 300L,
  clusters = NULL,
  cluster_unit = "person"
) {
  if (!is.list(fits) || inherits(fits, "lm") || inherits(fits, "fixest") || !length(fits)) {
    stop("fits must be a list of the fits the row rests on: its own, or every fit a test spans")
  }
  out <- declared_counts(
    NA_character_,
    ids,
    list(cells),
    keys,
    params,
    at,
    outcome,
    weights,
    discrete_below,
    clusters,
    cluster_unit,
    "models.parquet"
  )
  fewest <- min(vapply(fits, function(fit) as.integer(fit_parameters(fit)), 0L))
  out[["models.parquet"]]$fit_params_true <- fewest
  out
}

# A fit's parameter count, as `params` counts it: fixest_params() for a fixest fit, the
# rank of an lm or glm fit. Stops on any other fit rather than guess.
fit_parameters <- function(fit) {
  if (inherits(fit, "fixest")) {
    return(fixest_params(fit))
  }
  if (inherits(fit, "lm") && is.numeric(fit$rank)) {
    return(as.integer(fit$rank))
  }
  stop("fit_parameters: pass an lm, glm or fixest fit")
}

declared_counts <- function(
  terms,
  ids,
  cells,
  keys,
  params,
  at,
  outcome,
  weights,
  discrete_below,
  clusters,
  cluster_unit,
  file
) {
  n <- length(ids)
  label <- function(term) if (is.na(term)) "the model" else term
  for (i in seq_along(terms)) {
    declared <- cells[[i]]
    names_ok <- is.list(declared) &&
      length(declared) > 0 &&
      !is.null(names(declared)) &&
      all(nzchar(names(declared))) &&
      !anyDuplicated(names(declared))
    if (!names_ok) {
      stop(
        "the cells of ",
        label(terms[[i]]),
        " must be a list of named cells, each once"
      )
    }
    for (cell in declared) {
      if (!is.logical(cell) || length(cell) != n || anyNA(cell)) {
        stop(
          "each cell of ",
          label(terms[[i]]),
          " must be TRUE or FALSE on every estimation row"
        )
      }
    }
  }
  whole <- is.numeric(params) &&
    length(params) == 1 &&
    is.finite(params) &&
    params >= 1 &&
    params == round(params) &&
    params <= .Machine$integer.max
  if (!whole) {
    stop(
      "params must be the model's parameter count, a whole number, ",
      "absorbed levels included"
    )
  }
  keys_ok <- is.list(at) &&
    !is.null(names(at)) &&
    all(
      names(at) %in%
        c(
          "table",
          "model",
          "outcome",
          paste0("group_", 1:5)
        )
    ) &&
    all(lengths(at) == 1)
  if (!keys_ok) {
    stop(
      "at must name the row's keys: table, model, outcome, group_1 to group_5"
    )
  }
  binary <- function(y) length(y) == n && !anyNA(y) && all(y %in% c(0, 1))
  if (!is.null(outcome) && !binary(outcome)) {
    stop("outcome must be 0 or 1 on every estimation row")
  }
  used <- rep(TRUE, n)
  if (!is.null(weights)) {
    if (
      !is.numeric(weights) ||
        length(weights) != n ||
        !all(is.finite(weights)) ||
        any(weights < 0)
    ) {
      stop("weights must be finite numbers, 0 or more, on every estimation row")
    }
    used <- weights > 0
  }
  # The count and cell key over the marked rows: distinct persons, or every row.
  sums <- function(marked, rows = FALSE) {
    counted <- data.frame(person_id = ids[marked & used])
    cell <- ck_key_sum(counted, character(), "person_id", keys, rows = rows)
    if (nrow(cell)) c(cell$n_true, cell$n_key) else c(0L, 0L)
  }
  everyone <- rep(TRUE, n)
  persons <- sums(everyone)
  obs <- sums(everyone, rows = TRUE)
  groups <- c(NA_integer_, NA_integer_)
  if (!is.null(clusters)) {
    if (length(clusters) != n || anyNA(clusters)) {
      stop("clusters must be a cluster id on every estimation row")
    }
    counted <- data.frame(cluster = clusters[used])
    g <- ck_key_sum(counted, character(), "cluster", keys, unit = cluster_unit)
    groups <- if (nrow(g)) c(g$n_true, g$n_key) else c(0L, 0L)
  }
  rows <- data.frame(
    term = terms,
    n_true = persons[[1]],
    n_key = persons[[2]],
    obs_true = obs[[1]],
    obs_key = obs[[2]],
    params_true = as.integer(params),
    clusters_true = as.integer(groups[[1]]),
    clusters_key = as.integer(groups[[2]]),
    review_flag = NA_character_
  )
  support <- list()
  for (i in seq_along(terms)) {
    declared <- cells[[i]]
    if (!is.null(outcome)) {
      split <- unlist(
        lapply(names(declared), function(name) {
          setNames(
            list(
              declared[[name]] & outcome == 1,
              declared[[name]] & outcome == 0
            ),
            paste0(name, c("_1", "_0"))
          )
        }),
        recursive = FALSE
      )
      clash <- intersect(names(split), names(declared))
      if (length(clash)) {
        stop(
          "a cell of ",
          label(terms[[i]]),
          " is named like a split: ",
          clash[[1]]
        )
      }
      sides <- vapply(declared, function(cell) sums(cell)[[1]], 0L)
      if (min(sides) < discrete_below) {
        rows$review_flag[[i]] <- "discrete_outcome"
      }
      declared <- c(declared, split)
    }
    counted <- vapply(declared, sums, c(0L, 0L))
    support[[i]] <- data.frame(
      term = rep(terms[[i]], length(declared)),
      cell = names(declared),
      cell_true = counted[1, ],
      cell_key = counted[2, ]
    )
  }
  support <- do.call(rbind, support)
  for (key in names(at)) {
    rows[[key]] <- rep(at[[key]], nrow(rows))
    support[[key]] <- rep(at[[key]], nrow(support))
  }
  rownames(support) <- NULL
  setNames(list(rows, support), c(file, "support.parquet"))
}

# Every disclosed result, bound into the schema's files. A result is a list of data
# frames named by schema file ("counts.parquet", "statistics.parquet", ...). Tables of
# one file may have different columns: a column one lacks is null there. A statistic
# that is not finite (0/0, a mean over an empty subset) is null, "not applicable": the
# gate refuses a NaN, and the mock data may never produce one.
release_tables <- function(...) {
  results <- list(...)
  files <- unique(unlist(lapply(results, names)))
  tables <- lapply(files, function(file) {
    parts <- Filter(Negate(is.null), lapply(results, function(r) r[[file]]))
    columns <- unique(unlist(lapply(parts, names)))
    parts <- lapply(parts, function(part) {
      for (col in setdiff(columns, names(part))) {
        part[[col]] <- rep(NA, nrow(part))
      }
      as.data.frame(part)[columns]
    })
    table <- do.call(rbind, parts)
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
