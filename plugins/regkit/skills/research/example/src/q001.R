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

# The disclosure stage for this question: each count as its true persons and cell key,
# each statistic as computed. The gate perturbs, suppresses and rounds.
# `cell_keys` is the key step's target: the step runs after it, and again after a new
# key epoch or key file. The step reads the keys once, for all its tables.
disclose_income_by_sex <- function(persons, cell_keys) {
  by <- c("year", "group_1")
  keys <- read_keys(cell_keys)
  counts <- cell_counts(persons, by, keys)
  counts$table <- "income_by_sex"

  # A mean rests on the persons with a value, so its count is of them.
  valued <- persons[!is.na(persons$income), ]
  stats <- cell_counts(valued, by, keys)
  means <- aggregate(income ~ year + group_1, valued, mean)
  stats <- merge(stats, means, by = by, all.x = TRUE, sort = TRUE)
  # The persons with a non-zero income: the gate suppresses the mean on 1 or 2. No
  # dominance shares: disposable income can be negative, and the shares are only
  # for a variable that is non-negative by definition (dominance_shares()).
  contributors <- dominance_shares(valued, by, "income", shares = FALSE)
  stats <- merge(stats, contributors, by = by, all.x = TRUE, sort = TRUE)
  stats$value <- stats$income
  stats$table <- "income_by_sex"
  stats$statistic <- "mean"
  stats$variable <- "disposable_income"

  list("counts.parquet" = counts, "statistics.parquet" = stats)
}
