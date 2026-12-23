# The job on a runner server (runner.toml: run = "Rscript src/make.R"), and in its mock
# run, `reg-run local pipeline`. Builds the pipeline into the runner's cache and exits
# non-zero when a step failed, so the run ends `code_error` and never reaches the gate
# with a partial staging folder. The runner reads only the exit status.
#
#   Rscript src/make.R [script]   script: the targets script; by default _targets.yaml's
#                                 for TAR_PROJECT, else src/pipeline.R
#
# The run is mock unless the runner sets REG_MODE=real. A mock run also fails on a step
# that warned, and shows the warnings; a real run lists those steps by name in its log,
# which only a human reads. ALLOWED_WARNINGS lists the warnings a mock run lets a step
# raise. With TAR_PROJECT set (a _targets.yaml project), the store is that project's folder
# in the cache, so jobs that share a cache keep one store each. The log has a time on each
# line (a reporter _targets.yaml names wins) and ends the build with one line per step: how
# many of its branches, or the step itself, were computed and reused.

# The warnings a mock run lets a target raise: target name -> regular expressions, with
# the reason in a comment beside each. targets joins a target's warnings with ". ", and
# each piece between those must match at least one pattern of its target (a pattern may
# match part of a piece; anchor it with ^ and $ to match all). A warning that no
# pattern matches fails the run, so the code never downgrades warnings itself; one whose
# own text holds ". " is split too, so list a pattern for each part. Real runs only list
# the targets, whatever they raised. Example:
#   fit_main = c(
#     "essentially perfect fit" # mock data fits exactly; real data does not
#   )
ALLOWED_WARNINGS <- list()

# Everything below is in local(), in an environment whose parent is base, not the global
# one. The pipeline is built in this process with the global environment to itself, and
# nothing its script defines there replaces a variable or a function (`quit`, say) that
# the block uses. So the block sees base R only: call anything else as `package::name`.
# Not in a `callr` child (tar_make()'s default), which is a process group of its own,
# so stopping the job would not stop it.
block <- list2env(
  list(allowed_warnings = ALLOWED_WARNINGS),
  parent = baseenv()
)
local(envir = block, {
  args <- commandArgs(TRUE)
  project <- Sys.getenv("TAR_PROJECT")
  script <- if (length(args)) {
    args[[1]]
  } else if (nzchar(project)) {
    targets::tar_config_get("script") # _targets.yaml's, for that project
  } else {
    file.path("src", "pipeline.R")
  }
  store <- Sys.getenv("REG_CACHE")
  if (!nzchar(store)) {
    stop("REG_CACHE is not set: start the job with reg-run")
  }
  if (nzchar(project)) {
    store <- file.path(store, project)
  }
  mode <- if (identical(Sys.getenv("REG_MODE"), "real")) "real" else "mock"
  cat("==== MODE:", toupper(mode), "====\n")

  # A reporter _targets.yaml names, for this project or one it inherits from, wins.
  reporter <- targets::tar_config_get("reporter_make") # stops on circular `inherits`
  config <- targets::tar_config_yaml()
  name <- Sys.getenv("TAR_PROJECT", "main")
  while (
    !is.null(config[[name]]$inherits) && is.null(config[[name]]$reporter_make)
  ) {
    name <- config[[name]]$inherits
  }
  if (is.null(config[[name]]$reporter_make)) {
    reporter <- "timestamp" # a time on each line
  }

  # A build that stops before it starts would leave the last run's progress to be read.
  targets::tar_destroy(destroy = "progress", store = store, ask = FALSE)

  # The error goes to the job's log, which only a human on the server reads.
  failed <- tryCatch(
    {
      targets::tar_make(
        script = script,
        store = store,
        reporter = reporter,
        callr_function = NULL,
        envir = globalenv()
      )
      FALSE
    },
    error = function(e) {
      message("tar_make: ", conditionMessage(e))
      TRUE
    }
  )
  # No progress at all when the pipeline failed before its first target.
  progress <- tryCatch(
    targets::tar_progress(fields = NULL, store = store),
    error = function(e) data.frame(name = character(), progress = character())
  )
  # Names and counts only. A pattern's own row is left out: its branches are counted.
  built <- progress[progress$type != "pattern", ]
  cat("==== STEPS ====\n")
  for (step in unique(built$parent)) {
    of_step <- built$progress[built$parent == step]
    cat(
      step,
      ": ",
      sum(of_step == "completed"),
      " computed, ",
      sum(of_step == "skipped"),
      " reused\n",
      sep = ""
    )
  }
  errored <- progress$name[progress$progress == "errored"]
  if (failed || length(errored)) {
    message("==== FAILED: ", paste(errored, collapse = ", "), " ====")
    quit(save = "no", status = 1)
  }

  # The steps whose result came with warnings, by name only: a warning's text can hold
  # row values.
  meta <- targets::tar_meta(
    fields = "warnings",
    targets_only = TRUE,
    store = store
  )
  warned <- meta$name[!is.na(meta$warnings) & meta$name %in% progress$name]
  warned <- sort(warned, method = "radix")
  cat(
    "==== TARGETS WITH WARNINGS:",
    if (length(warned)) paste(warned, collapse = ", ") else "none",
    "====\n"
  )
  if (mode == "mock") {
    # A target stays warned if any warning (a piece of the joined text) matches no pattern.
    allowed <- function(name, text) {
      pieces <- strsplit(text, ". ", fixed = TRUE)[[1]]
      all(vapply(
        pieces,
        function(piece) {
          any(vapply(allowed_warnings[[name]], grepl, NA, x = piece))
        },
        NA
      ))
    }
    warned <- warned[
      !vapply(
        warned,
        function(name) {
          allowed(name, meta$warnings[meta$name == name])
        },
        NA
      )
    ]
  }
  if (mode == "mock" && length(warned)) {
    # Mock data holds no real values, so a mock run shows the warnings themselves.
    shown <- meta[meta$name %in% warned, ]
    cat(paste0(shown$name, ": ", shown$warnings, "\n"), sep = "")
    cat(
      "A mock run stops on target warnings: fix the cause or list it in ALLOWED_WARNINGS with its reason.\n"
    )
    quit(save = "no", status = 1)
  }
})
