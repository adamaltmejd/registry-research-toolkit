# The job on a runner server (runner.toml: run = "Rscript src/make.R"), and in its mock
# run, `reg-run local pipeline`. Builds the pipeline into the runner's cache and exits
# non-zero when a step failed, so the run ends `code_error` and never reaches the gate
# with a partial staging folder. The runner reads only the exit status.
#
#   Rscript src/make.R [script]   script: the targets script; by default _targets.yaml's
#                                 for TAR_PROJECT, else src/pipeline.R
#
# The run is mock unless the runner sets RRT_MODE=real. A mock run also fails on a step
# that warned, and shows the warnings; a real run lists those steps by name in its log,
# which only a human reads. ALLOWED_WARNINGS lists the warnings a mock run lets a step raise. With TAR_PROJECT set (a _targets.yaml project), the store
# is that project's folder in the cache, so jobs that share a cache keep one store each.

# The warnings a mock run lets a target raise: target name -> regular expressions, each
# matching one whole warning text, with the reason in a comment beside it. A target's
# warning that no pattern matches still fails the run, so the code never downgrades
# warnings itself. Real runs only list the targets, whatever they raised. Example:
#   fit_main = c(
#     "essentially perfect fit" # mock data fits exactly; real data does not
#   )
ALLOWED_WARNINGS <- list()

args <- commandArgs(TRUE)
project <- Sys.getenv("TAR_PROJECT")
script <- if (length(args)) {
  args[[1]]
} else if (nzchar(project)) {
  targets::tar_config_get("script") # _targets.yaml's, for that project
} else {
  file.path("src", "pipeline.R")
}
store <- Sys.getenv("RRT_CACHE")
if (!nzchar(store)) {
  stop("RRT_CACHE is not set: start the job with reg-run")
}
if (nzchar(project)) {
  store <- file.path(store, project)
}
mode <- if (identical(Sys.getenv("RRT_MODE"), "real")) "real" else "mock"
cat("==== MODE:", toupper(mode), "====\n")

# The error goes to the job's log, which only a human on the server reads.
failed <- tryCatch(
  {
    targets::tar_make(script = script, store = store)
    FALSE
  },
  error = function(e) {
    message("tar_make: ", conditionMessage(e))
    TRUE
  }
)
# No progress at all when the pipeline failed before its first target.
progress <- tryCatch(
  targets::tar_progress(store = store),
  error = function(e) data.frame(name = character(), progress = character())
)
errored <- progress$name[progress$progress == "errored"]
if (failed || length(errored)) {
  message("==== FAILED: ", paste(errored, collapse = ", "), " ====")
  quit(save = "no", status = 1)
}

# The steps whose result came with warnings, by name only: a warning's text can hold
# row values.
meta <- targets::tar_meta(fields = "warnings", targets_only = TRUE, store = store)
warned <- meta$name[!is.na(meta$warnings) & meta$name %in% progress$name]
warned <- sort(warned, method = "radix")
cat(
  "==== TARGETS WITH WARNINGS:",
  if (length(warned)) paste(warned, collapse = ", ") else "none",
  "====\n"
)
# Warning text left once the target's allowed patterns are removed from it.
if (mode == "mock") {
  left <- vapply(warned, function(name) {
    text <- meta$warnings[meta$name == name]
    for (pattern in ALLOWED_WARNINGS[[name]]) text <- gsub(pattern, "", text)
    text
  }, "")
  warned <- warned[grepl("[[:alnum:]]", left)]
}
if (mode == "mock" && length(warned)) {
  # Mock data holds no real values, so a mock run shows the warnings themselves.
  shown <- meta[meta$name %in% warned, ]
  cat(paste0(shown$name, ": ", shown$warnings, "\n"), sep = "")
  cat("A mock run stops on target warnings: fix the cause or list it in ALLOWED_WARNINGS with its reason.\n")
  quit(save = "no", status = 1)
}
