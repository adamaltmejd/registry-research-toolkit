# The reporting helper: the figures an export under gate 0.14.0 does not publish, derived
# locally from an approved, imported export (reg_export_gate/DESIGN.md, "Publish a
# minimal set"). Reporting, not research design: it reads only the export's files.
#
#   source("<plugin>/skills/research/scripts/derived.R")
#   d <- derived_inference("results/<date>", absorbing = c("<model>", ...))
#   d$coefficients; d$models
#
# Degrees of freedom are the published estimation rows less the rank, `n_obs` - `rank`,
# and only for a model that absorbs nothing: the published `rank` leaves out absorbed
# fixed-effect levels, so for a model in `absorbing` (its `model` names) every figure
# that needs degrees of freedom is null. Name every model that absorbs levels there.
#
# Every N it uses is the published, perturbed `n_obs`, and every cluster count G the
# published, perturbed `clusters`, so each derived figure is labelled `basis`
# ("perturbed n_obs", or "perturbed n_obs and clusters" on a clustered row) and its
# error is bounded by the count noise (at most 5 in N or G): degrees of freedom off by
# at most 5; adjusted R-squared by about 5 (1 - R2)(rank - 1) / N^2; the model F by a
# relative 5 / (N - rank); a t-reference quantile by about 5 q (1 + q^2) / (4 df^2). A
# normal or chi-squared reference does not use N; the few-cluster reference moves with
# G as a t reference moves with N. A row the gate suppressed (a null estimate or figure)
# derives nothing.
#
# Base R and arrow. Never run it on a mock export as if it were a result.

derived_inference <- function(dir, absorbing = character()) {
  basis <- function(clusters) {
    ifelse(is.na(clusters), "perturbed n_obs", "perturbed n_obs and clusters")
  }
  read <- function(name) {
    path <- file.path(dir, name)
    if (file.exists(path)) as.data.frame(arrow::read_parquet(path))
  }
  q <- stats::qnorm(0.975)
  t_ref <- function(estimate, se, df) {
    ok <- !is.na(df) & df >= 1
    df <- ifelse(ok, df, NA_real_)
    stat <- estimate / se
    crit <- stats::qt(0.975, df)
    list(
      p = 2 * stats::pt(-abs(stat), df),
      lower = estimate - crit * se,
      upper = estimate + crit * se
    )
  }

  coefficients <- read("coefficients.parquet")
  if (!is.null(coefficients) && nrow(coefficients)) {
    x <- coefficients
    x$df <- ifelse(
      x$model %in% absorbing,
      NA_real_,
      as.double(x$n_obs) - as.double(x$rank)
    )
    z <- x$estimate / x$std_error
    x$p_value_normal <- 2 * stats::pnorm(-abs(z))
    x$ci_lower_normal <- x$estimate - q * x$std_error
    x$ci_upper_normal <- x$estimate + q * x$std_error
    t <- t_ref(x$estimate, x$std_error, x$df)
    x$p_value_t <- t$p
    x$ci_lower_t <- t$lower
    x$ci_upper_t <- t$upper
    # A clustered model's few-cluster reference: t with G - 1 degrees of freedom, on
    # the published cluster count, perturbed like N. Null where the gate suppressed it.
    g <- t_ref(x$estimate, x$std_error, as.double(x$clusters) - 1)
    x$p_value_cluster_t <- g$p
    x$ci_lower_cluster_t <- g$lower
    x$ci_upper_cluster_t <- g$upper
    x$basis <- basis(x$clusters)
    coefficients <- x
  }

  models <- read("models.parquet")
  if (!is.null(models) && nrow(models)) {
    x <- models
    n <- ifelse(x$model %in% absorbing, NA_real_, as.double(x$n_obs))
    rank <- as.double(x$rank)
    r2 <- x$r_squared
    x$df <- n - rank
    x$adj_r_squared <- 1 - (1 - r2) * (n - 1) / (n - rank)
    # The classical F of a least-squares model with an intercept (the template
    # publishes r_squared only for one): rank - 1 restrictions.
    # An R-squared published as 1 (rounded from 0.99995 or more) leaves F unbounded at
    # the published precision: no F is derived.
    f_ok <- !is.na(rank) & rank > 1 & !is.na(x$df) & x$df >= 1 & !is.na(r2) & r2 < 1
    x$f <- ifelse(f_ok, r2 * (n - rank) / ((1 - r2) * (rank - 1)), NA_real_)
    x$f_p_value <- ifelse(
      f_ok,
      stats::pf(x$f, rank - 1, n - rank, lower.tail = FALSE),
      NA_real_
    )
    x$wald_p_value <- stats::pchisq(
      x$wald_chi2,
      as.double(x$restrictions),
      lower.tail = FALSE
    )
    # A test row under clustered errors: the Wald quadratic form divided by its
    # restrictions, F = wald_chi2 / restrictions, on F(restrictions, G - 1) with the
    # published (perturbed) cluster count G. Null where the gate suppressed a figure.
    q_df <- as.double(x$restrictions)
    g_df <- as.double(x$clusters) - 1
    f_ok <- !is.na(q_df) & q_df >= 1 & !is.na(g_df) & g_df >= 1
    x$wald_f <- ifelse(f_ok, x$wald_chi2 / q_df, NA_real_)
    x$wald_f_p_value <- ifelse(
      f_ok,
      stats::pf(x$wald_f, q_df, g_df, lower.tail = FALSE),
      NA_real_
    )
    x$basis <- basis(x$clusters)
    models <- x
  }

  list(coefficients = coefficients, models = models)
}
