# q001: individual disposable income by sex and year.

# The analysis returns person-level rows (one per person and cell, with the values the
# statistics need), never counts or statistics.
income_by_sex <- function(lisa) {
  # Assertions run on mock and real data alike.
  stopifnot(
    !anyNA(lisa$person_id),
    !anyDuplicated(lisa[c("person_id", "year")])
  )
  sex <- unname(c("1" = "man", "2" = "woman")[as.character(lisa$sex)])
  data.frame(
    person_id = lisa$person_id,
    year = lisa$year,
    group_1 = ifelse(is.na(sex), "unknown", sex),
    income = lisa$income
  )
}

# The disclosure stage for this question: suppress, perturb, round.
# `cell_keys` is the pipeline's target, taken only as a dependency: a new key epoch or
# key file runs this step again. The step reads the keys once, for all its tables.
disclose_income_by_sex <- function(persons, cell_keys) {
  by <- c("year", "group_1")
  keys <- step_keys(persons)
  counts <- perturbed_counts(persons, by, keys)
  counts$table <- "income_by_sex"

  # A mean rests on the persons with a value, so its support is counted on them.
  valued <- persons[!is.na(persons$income), ]
  stats <- perturbed_counts(valued, by, keys)
  means <- aggregate(income ~ year + group_1, valued, mean)
  stats <- merge(stats, means, by = by, all.x = TRUE, sort = TRUE)
  stats$value <- ifelse(
    stats$n_true < MIN_CELL,
    NA_real_,
    round_statistic(stats$income, 4)
  )
  stats$table <- "income_by_sex"
  stats$statistic <- "mean_disposable_income"

  list("counts.parquet" = counts, "statistics.parquet" = stats)
}
