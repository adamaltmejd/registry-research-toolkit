options(echo = FALSE) # the batch runner: keep the code out of the .Rout

# The runner. Submit this file as it is: it takes no arguments.
#   On MONA:  upload it once to the project folder, submit it to the batch runner.
#   Locally:  Rscript run.R   (a mock run, on .regkit/mock-data/)
# A run is real when DATA_DIR exists and there is no mock data, and mock when the mock
# data exists and DATA_DIR does not; with both or neither it stops. A mock run keeps
# its own keys, staging and archive (.regkit/mock-run/) and output (output/mock/), so
# it never touches a real run's.
# Order: prepare -> pipeline (src/, ending in staging) -> export gate, with only the
# review copies and the manifest after it.
# Each batch uploads every file in src/; this file does not change between batches.
# data/ holds the project's own reference files, uploaded when one changes.

# ---- Settings (written by project-setup; nothing here is edited on MONA) ----
# The delivered files' absolute folder on the server that holds them: never data/ or a
# folder in it, which holds the project's own reference files.
DATA_DIR <- ""
SCHEMA <- "aggregates.schema.json" # in src/
POLICY <- "aggregates-min10.policy.json" # in src/
# The pinned files in src/: SHA-256 of each, line endings normalized to LF.
PINS <- c(
  "export_gate.R" = "17d9bed857b3f744c9466c49b77acff92fa15a901c6f54b2c6b6424a62ab5768",
  "aggregates.schema.json" = "d5db5b13dc0b76f91a22c10e477c21acb348c5766d7482651a6c76c67855ac3a",
  "aggregates-min10.policy.json" = "3ae1d9686b9b5ae8f3aa2b1164c86b195193fbaa845ce9d1f7518c702f2fa542",
  "cell_key.R" = "fd376f6610a3722489b76e8c0f8cf746de763ed4e72058b2ac0c2ca9ff957d54"
)
# Every package the run loads. Locally the same names are in rproject.toml (rv).
PACKAGES <- c(
  "targets",
  "arrow",
  "jsonlite",
  "openssl",
  "data.table",
  "haven"
)
# -----------------------------------------------------------------------------

say <- function(...) cat(format(Sys.time(), "%H:%M:%S"), ..., "\n")

# The project folder is where this file is, under Rscript and under a batch runner.
project_dir <- function() {
  args <- commandArgs(FALSE)
  file <- sub("^--file=", "", args[grepl("^--file=", args)])
  if (!length(file) && "-f" %in% args) {
    file <- args[match("-f", args) + 1]
  }
  dir <- if (length(file)) dirname(normalizePath(file[1])) else getwd()
  if (!dir.exists(file.path(dir, "src"))) {
    stop(
      "no src/ folder beside run.R in ",
      dir,
      ": start run.R from the project folder"
    )
  }
  dir
}
setwd(project_dir())
say("project folder:", getwd())

# ---- Prepare ----
mock_data <- file.path(".regkit", "mock-data")
delivered <- nzchar(DATA_DIR) && dir.exists(DATA_DIR)
# Unless this is a confirmed mock run, the last real export, its review copies and its
# manifest go first, before any check can stop the run: a run that stops must never
# leave the previous batch's export looking like this one's.
if (delivered || !dir.exists(mock_data)) {
  real_output <- file.path("output", c("export", "review", "run_manifest.json"))
  unlink(real_output, recursive = TRUE)
  if (any(file.exists(real_output))) {
    stop("could not remove the previous run's output")
  }
}
if (delivered == dir.exists(mock_data)) {
  stop(
    if (delivered) "both" else "neither",
    " the delivered data (DATA_DIR, '",
    DATA_DIR,
    if (delivered) "') and" else "') nor",
    " mock data (",
    mock_data,
    ") exist: a run reads exactly one. ",
    if (delivered) {
      "Remove the mock data from this folder"
    } else {
      "On the server, check DATA_DIR in run.R; locally, make the mock data"
    }
  )
}
mock <- !delivered
mode <- if (mock) "mock" else "real"
say("==== MODE:", toupper(mode), "====")
if (!mock) {
  # The source id hashes data/, and the delivery would be read as reference files.
  same_path <- function(x) {
    x <- normalizePath(x, winslash = "/", mustWork = FALSE)
    if (.Platform$OS.type == "windows") tolower(x) else x
  }
  delivered <- same_path(DATA_DIR)
  own <- same_path(file.path(getwd(), "data"))
  if (delivered == own || startsWith(delivered, paste0(own, "/"))) {
    stop(
      "DATA_DIR is the project's data/ folder or a folder in it: data/ holds the ",
      "project's own reference files. Keep the delivered files in another folder"
    )
  }
}

# A mock run's state and output are its own, so it never reads the real keys or
# replaces the real export.
state <- if (mock) file.path(".regkit", "mock-run") else ".regkit"
out <- if (mock) file.path("output", "mock") else "output"
staging <- file.path(state, "staging")
export <- file.path(out, "export")
review <- file.path(out, "review")
manifest <- file.path(out, "run_manifest.json")
gate_review <- file.path(out, ".diagnostics", "export_gate_review.json")
keys_file <- file.path(state, "keys", "cell_keys.csv")
# Every export that passed, by the first 16 hex of its receipt's SHA-256: the export
# and its manifest. Data-side: never uploaded, committed or exported.
archive <- file.path(state, "exports")
# The receipt SHA-256 of each export imported after review, newest last.
APPROVED <- "approved.txt"
dir.create(dirname(keys_file), recursive = TRUE, showWarnings = FALSE)
dir.create(out, recursive = TRUE, showWarnings = FALSE)
# Nothing from an earlier run of this mode may look current, whatever fails below:
# this comes before every other check.
unlink(c(export, review, manifest), recursive = TRUE)
if (any(file.exists(c(export, review, manifest)))) {
  stop("could not remove the previous run's output")
}

# src/ holds exactly the files a run uses: SRC_FILES in src/pipeline.R (the files the
# pipeline sources), pipeline.R, staging.R, review.R, the pinned files and, once an
# export is approved, approved.txt. A file a batch did not upload (renamed or removed
# locally, still on the server) stops the run, mock runs too.
src_files <- function() {
  for (e in parse(file.path("src", "pipeline.R"), keep.source = FALSE)) {
    if (
      is.call(e) &&
        (identical(e[[1]], quote(`<-`)) || identical(e[[1]], quote(`=`))) &&
        identical(e[[2]], quote(SRC_FILES))
    ) {
      # Read as a literal, never evaluated: no project code runs before the source
      # hash is taken.
      value <- e[[3]]
      args <- if (is.call(value) && identical(value[[1]], quote(c))) {
        as.list(value)[-1]
      } else {
        list(value)
      }
      if (
        !all(vapply(args, function(a) is.character(a) && length(a) == 1, NA))
      ) {
        stop("SRC_FILES in src/pipeline.R must be a literal c(\"<file>\", ...)")
      }
      return(vapply(args, identity, ""))
    }
  }
  stop("src/pipeline.R does not set SRC_FILES, the files it sources")
}
listed <- src_files()
used <- c(listed, "pipeline.R", "staging.R", "review.R", names(PINS))
# Hidden files too: the source hash covers every file in src/.
unlisted <- setdiff(
  list.files("src", all.files = TRUE, no.. = TRUE),
  c(used, APPROVED)
)
if (length(unlisted)) {
  stop(
    "src/ holds files that SRC_FILES in src/pipeline.R does not list: ",
    paste(unlisted, collapse = ", "),
    ". List them, or remove them (on the server: empty src/ before each upload)"
  )
}
absent <- setdiff(used, list.files("src"))
if (length(absent)) {
  stop(
    "not in src/: ",
    paste(absent, collapse = ", "),
    ". Upload every file in src/"
  )
}
# data/ is flat, like src/: the upload form keeps no folders.
data_files <- list.files("data", all.files = TRUE, no.. = TRUE)
if (any(dir.exists(file.path("data", data_files)))) {
  stop("data/ holds a folder: keep its files flat")
}
say("src/ and data/: ok")

# MONA's batch R reads a file in code page 1252, not UTF-8, so a non-ASCII character in
# code changes on the real run only (DATA_DIR included). Code is ASCII: text in code is
# written with \uXXXX escapes ("V\u00e5rd"); a comment may hold any text.
non_ascii_lines <- function(path) {
  bytes <- readBin(path, "raw", file.size(path))
  if (all(bytes < as.raw(0x80))) {
    return(integer())
  }
  # Each run of non-ASCII bytes becomes a word that is not in the file and is valid in
  # a name, a string and a comment alike, so the parser places it whatever the file's
  # encoding.
  text <- rawToChar(bytes)
  mark <- "NONASCIIxMARK"
  while (grepl(mark, text, fixed = TRUE, useBytes = TRUE)) {
    mark <- paste0(mark, "x")
  }
  text <- gsub("[\x80-\xff]+", mark, text, useBytes = TRUE)
  marked <- function(text) grep(mark, strsplit(text, "\n")[[1]], fixed = TRUE)
  tokens <- tryCatch(
    utils::getParseData(parse(text = text, keep.source = TRUE)),
    error = function(e) NULL
  )
  if (is.null(tokens)) {
    return(marked(text)) # not valid R: every line that holds one
  }
  code <- tokens[tokens$terminal & tokens$token != "COMMENT", ]
  # getParseText, not $text: a long string's $text is a placeholder. A token that
  # spans lines (a string) counts from its first.
  hits <- Map(
    function(first, text) first - 1L + marked(text),
    code$line1,
    utils::getParseText(code, code$id)
  )
  sort(unique(unlist(hits)))
}
non_ascii <- character()
for (path in c("run.R", list.files("src", "[.][Rr]$", full.names = TRUE))) {
  lines <- non_ascii_lines(path)
  if (length(lines)) {
    lines <- paste(lines, collapse = ", ")
    non_ascii <- c(non_ascii, paste(path, "line", lines))
  }
}
if (length(non_ascii)) {
  stop(
    "non-ASCII characters in code, which MONA's R reads as code page 1252: ",
    paste(non_ascii, collapse = "; "),
    ". Write them as \\uXXXX escapes, e.g. \"V\\u00e5rd\""
  )
}
say("code: ASCII")

data_dir <- if (mock) mock_data else DATA_DIR

missing <- PACKAGES[
  !vapply(PACKAGES, requireNamespace, logical(1), quietly = TRUE)
]
if (file.exists("rproject.toml")) {
  # Locally rv owns the library. A package named in only one of the two lists would
  # first fail on the server, after an upload.
  # simplify: reads one package per line of `dependencies = [...]`, as rv writes it.
  toml <- sub("#.*", "", readLines("rproject.toml", warn = FALSE))
  from <- grep("^dependencies\\s*=\\s*\\[", toml)
  to <- from + grep("\\]\\s*$", toml[from:length(toml)])[1] - 1
  deps <- grep("\"", toml[from:to], value = TRUE)
  named <- ifelse(
    grepl("name\\s*=", deps),
    sub(".*name\\s*=\\s*\"([^\"]+)\".*", "\\1", deps),
    sub("^[^\"]*\"([^\"]+)\".*", "\\1", deps)
  )
  if (!setequal(named, PACKAGES)) {
    stop(
      "PACKAGES in run.R and dependencies in rproject.toml differ: ",
      paste(
        union(setdiff(named, PACKAGES), setdiff(PACKAGES, named)),
        collapse = ", "
      )
    )
  }
  if (length(missing)) {
    stop("not installed: ", paste(missing, collapse = ", "), ". Run: rv sync")
  }
}
if (length(missing)) {
  say("installing packages:", paste(missing, collapse = ", "))
  install.packages(missing)
  missing <- missing[
    !vapply(missing, requireNamespace, logical(1), quietly = TRUE)
  ]
  if (length(missing)) {
    stop("could not install: ", paste(missing, collapse = ", "))
  }
}

# A file's identity: SHA-256 of its bytes with CRLF read as LF, so an upload that
# rewrites line endings does not change it; a lone CR, which R reads as a line break,
# stays. The gate's source_hash() hashes each file the same way.
sha256 <- function(bytes) paste(as.character(openssl::sha256(bytes)))
file_hash <- function(path) {
  bytes <- readBin(path, "raw", file.size(path))
  n <- length(bytes)
  crlf <- if (n > 1L) {
    which(bytes[-n] == as.raw(13L) & bytes[-1L] == as.raw(10L))
  }
  sha256(if (length(crlf)) bytes[-crlf] else bytes)
}
for (name in names(PINS)) {
  if (file_hash(file.path("src", name)) != PINS[[name]]) {
    stop("src/", name, " is not the pinned file")
  }
}
say("pinned files: ok")

# The source id: the gate's tree hash of run.R, src/ and data/ (when the project has
# one), taken before any project code runs, so it cannot depend on the data. The receipt
# records the hash, the manifest and the console its first 8 hex digits. The researcher
# matches it to a commit with `reg-export-gate source-hash <checkout> run.R src [data]`.
# The pinned helpers are loaded here, just after their pin check: nothing the pipeline
# writes later can change what runs.
source(file.path("src", "export_gate.R"))
source(file.path("src", "cell_key.R"))
source_tree <- source_hash(
  ".",
  c("run.R", "src", if (dir.exists("data")) "data")
)
source_id <- substr(source_tree, 1, 8)

# ---- Pipeline ----
# src/pipeline.R declares the steps as targets and ends in the target `staged`, which
# writes the disclosure-treated tables to staging (REG_EXPORT) on every run. Unchanged
# steps are skipped; their results are in .regkit/targets/.
unlink(staging, recursive = TRUE)
Sys.setenv(
  REG_MODE = mode,
  REG_DATA = normalizePath(data_dir),
  REG_EXPORT = file.path(getwd(), staging),
  REG_KEYS = file.path(getwd(), keys_file)
)
# One store per mode: a real run never reuses a mock run's results.
store <- file.path(".regkit", "targets", mode)

# targets does not rerun a step when R or a package changes, so the store records the
# versions each result was made with. A record holds only for the very result it was
# written for: a result with none, or rebuilt by a run cut off before recording, is
# "unknown", never given the installed versions.
# simplify: PACKAGES only, not their dependencies; record those too if an update of one
# is ever what moves a result.
versions <- c(
  list(R = as.character(getRversion())),
  lapply(setNames(nm = PACKAGES), function(p) as.character(packageVersion(p)))
)
record_file <- file.path(store, "built_with.rds")
read_record <- function() {
  tryCatch(
    readRDS(record_file),
    error = function(e) list(),
    warning = function(w) list()
  )
}
target_meta <- function() {
  targets::tar_meta(
    fields = c("type", "parent", "data", "time", "seconds"),
    targets_only = TRUE,
    store = store
  )
}
stamps <- function(meta) {
  setNames(paste(meta$data, as.numeric(meta$time), meta$seconds), meta$name)
}
# A failure here never stops the run, nor replaces the pipeline's own error: what it
# did not record no longer matches its stamp, so it reads as "unknown".
record_made <- function() {
  tryCatch(
    {
      progress <- targets::tar_progress(store = store)
      made <- progress$name[progress$progress == "completed"]
      if (length(made)) {
        stamp <- stamps(target_meta())
        record <- read_record()
        record[made] <- lapply(made, function(name) {
          list(stamp = unname(stamp[name]), versions = versions)
        })
        saveRDS(record, record_file)
      }
    },
    error = function(e) say("versions not recorded:", conditionMessage(e))
  )
}

say("pipeline: start")
# So that the progress read below is this run's, also when it stops before any step.
targets::tar_destroy(destroy = "progress", ask = FALSE, store = store)
tryCatch(
  targets::tar_make(script = file.path("src", "pipeline.R"), store = store),
  finally = record_made()
)
# The steps whose result came with warnings, a skipped step's from its last build. By
# name only: a warning's text can hold row values.
meta <- targets::tar_meta(
  fields = "warnings",
  targets_only = TRUE,
  store = store
)
ran <- targets::tar_progress(store = store)$name
warned <- meta$name[!is.na(meta$warnings) & meta$name %in% ran]
warned <- sort(warned, method = "radix")
warned_text <- if (length(warned)) {
  paste0(length(warned), " (", paste(warned, collapse = ", "), ")")
} else {
  "none"
}
say("pipeline: done; targets with warnings:", warned_text)
if (mock && length(warned)) {
  stop(
    "a mock run stops on target warnings. Read them with targets::tar_meta(",
    "fields = warnings, store = \"",
    store,
    "\")"
  )
}
if (!length(list.files(staging))) {
  stop(
    "the pipeline wrote nothing to staging: its last target is `staged` (src/staging.R)"
  )
}
# This run's results and what each was made with. A pattern is only its branches.
results <- target_meta()
results <- results[results$name %in% ran & results$type != "pattern", ]
results <- results[order(results$name, method = "radix"), ]
stamp <- stamps(results)
record <- read_record()
built_with <- lapply(setNames(nm = results$name), function(name) {
  if (identical(record[[name]]$stamp, stamp[[name]])) {
    record[[name]]$versions
  } else {
    "unknown"
  }
})


# ---- The baseline: the last approved export, as archived on this server ----
# The last line of src/approved.txt names it by its receipt's SHA-256. The gate verifies
# the archived copy against that hash; a missing or changed one, or none, only means
# that every row is reviewed as new. It never changes a pass or a refusal.
approved <- if (file.exists(file.path("src", APPROVED))) {
  lines <- trimws(readLines(file.path("src", APPROVED), warn = FALSE))
  lines[nzchar(lines)]
}
baseline <- if (length(approved)) approved[[length(approved)]]
baseline_ok <- !is.null(baseline) && grepl("^[0-9a-f]{64}$", baseline)
baseline_dir <- if (baseline_ok) file.path(archive, substr(baseline, 1, 16))

# ---- Export gate: the last step. A refusal stops the run here. ----
export_gate(
  staging = staging,
  output = export,
  schema = file.path("src", SCHEMA),
  policy = file.path("src", POLICY),
  source = source_tree,
  baseline = if (baseline_ok) file.path(baseline_dir, "export"),
  baseline_receipt = if (baseline_ok) baseline
)

# ---- After a pass: the record of what ran, the reading copies, the archive. ----
# None of it leaves. The record must be written: if it fails, the export goes too, so a
# run that did not finish leaves nothing. The review copies and the archive only help
# the reviewer: a failure in either is reported and the export stays. A baseline that
# cannot be used means reviewing everything.
or <- function(x, y) if (is.null(x)) y else x
or_remove_export <- function(expr) {
  tryCatch(expr, error = function(e) {
    unlink(c(export, review, manifest), recursive = TRUE)
    stop(e)
  })
}

or_remove_export({
  receipt_path <- file.path(export, "receipt.json")
  receipt <- sha256(readBin(receipt_path, "raw", file.size(receipt_path)))
  # Sorted by bytes, so the list does not depend on the machine's locale.
  ran <- c(
    "run.R",
    file.path("src", sort(list.files("src"), method = "radix")),
    file.path("data", sort(data_files, method = "radix"))
  )
  hashes <- vapply(ran, file_hash, "")
  keys <- Sys.getenv("REG_KEYS")
  key_epoch <- if (file.exists(keys)) {
    ck_keys_read(keys)$key_epoch[[1]]
  } else {
    NA
  }
})

# The gate's review of this export against this baseline: rows and columns only.
# Without one, every row is new.
reviewed <- tryCatch(
  {
    found <- if (file.exists(gate_review)) jsonlite::read_json(gate_review)
    same <- identical(found$receipt, receipt) &&
      identical(found$baseline$receipt, if (baseline_ok) baseline)
    if (same) found
  },
  error = function(e) NULL
)
verified <- isTRUE(reviewed$baseline$verified)
# The verified baseline's archived record, for the console: its source id, run time and
# key epoch, each "unknown" where the file or the field is missing or not one value.
# A key epoch that is null there was "none" (no key file).
prior <- c(source_id = "unknown", time = "unknown", key_epoch = "unknown")
if (verified) {
  doc <- tryCatch(
    jsonlite::read_json(file.path(baseline_dir, "run_manifest.json")),
    error = function(e) NULL,
    warning = function(w) NULL
  )
  if (is.list(doc) && !is.null(names(doc))) {
    for (key in names(prior)) {
      x <- doc[[key]]
      if (key == "key_epoch" && key %in% names(doc) && is.null(x)) {
        prior[[key]] <- "none"
      } else if (
        (is.character(x) || is.numeric(x)) && length(x) == 1 && !is.na(x)
      ) {
        prior[[key]] <- format(x)
      }
    }
  }
}
# Whether this run is compared with an approved export, for the key epoch warning: it
# stays when the review falls back to every row new.
compared <- verified
render <- function(baseline_export, reviewed) {
  tryCatch(
    {
      unlink(review, recursive = TRUE)
      # review.R is loaded only here, after the gate call, so no project file runs
      # between the source hash and the gate; a file that fails to load is a review
      # failure like any other, and the export and its manifest stand.
      copies <- new.env()
      sys.source(file.path("src", "review.R"), envir = copies)
      copies$write_review_copies(
        export,
        baseline_export,
        reviewed,
        file.path("src", SCHEMA),
        review
      )
      TRUE
    },
    error = function(e) {
      unlink(review, recursive = TRUE)
      FALSE
    }
  )
}
review_failed <- !render(
  if (verified) file.path(baseline_dir, "export"),
  reviewed
)
copies_ok <- !review_failed
if (review_failed) {
  # Against no baseline: every row new.
  reviewed <- NULL
  verified <- FALSE
  copies_ok <- render(NULL, NULL)
}

or_remove_export(
  jsonlite::write_json(
    list(
      mode = mode,
      time = format(Sys.time(), tz = "UTC", usetz = TRUE),
      source_id = source_id,
      source_tree = source_tree,
      files = as.list(hashes),
      export_gate = EXPORT_GATE_VERSION,
      cell_key = CELL_KEY_VERSION,
      target_warnings = as.list(warned),
      r = versions$R,
      packages = versions[PACKAGES],
      built_with = built_with,
      key_epoch = key_epoch,
      receipt = receipt,
      baseline = or(baseline, NA),
      baseline_verified = if (is.null(baseline)) NA else verified
    ),
    manifest,
    auto_unbox = TRUE,
    pretty = TRUE
  )
)

# An export already archived keeps its first copy: the run that made it first. A new
# one is copied into a temporary folder and renamed, so a half-written copy never
# stands under the hash.
archived <- file.path(archive, substr(receipt, 1, 16))
archived_ok <- dir.exists(archived) ||
  {
    new <- file.path(archive, paste0("new-", substr(receipt, 1, 16)))
    ok <- tryCatch(
      {
        unlink(new, recursive = TRUE)
        dir.create(file.path(new, "export"), recursive = TRUE)
        copied <- c(
          file.copy(
            list.files(export, full.names = TRUE),
            file.path(new, "export")
          ),
          file.copy(manifest, new)
        )
        all(copied) && file.rename(new, archived)
      },
      error = function(e) FALSE
    )
    if (!ok) {
      unlink(new, recursive = TRUE)
    }
    ok
  }

short <- substr(or(baseline, ""), 1, 16)
baseline_text <- if (is.null(baseline)) {
  "none, review everything"
} else if (!baseline_ok) {
  paste0(
    "the last line of src/",
    APPROVED,
    " is not a SHA-256, review everything"
  )
} else if (review_failed) {
  paste0(short, ", but its review could not be written: review everything")
} else if (is.null(reviewed)) {
  paste0(short, ", but the gate wrote no review: review everything")
} else if (!verified) {
  paste0(short, " is not archived here or has changed, review everything")
} else {
  paste0(
    short,
    ", source id ",
    prior[["source_id"]],
    ", run ",
    prior[["time"]]
  )
}
say("export:", export, "| reading copies:", review)
say("==== SOURCE ID:", source_id, "====")
say("==== TARGETS WITH WARNINGS:", warned_text, "====")
say("==== BASELINE:", baseline_text, "====")
# A new key epoch draws new noise for every count, so the baseline's counts and these
# can be differenced.
epoch <- function(x) if (is.null(x) || is.na(x)) "none" else format(x)
if (compared && prior[["key_epoch"]] == "unknown") {
  say(paste0(
    "==== KEY EPOCH OF THE BASELINE UNKNOWN (now ",
    epoch(key_epoch),
    "): treat every count as new noise ===="
  ))
} else if (compared && prior[["key_epoch"]] != epoch(key_epoch)) {
  say(paste0(
    "==== KEY EPOCH CHANGED since the baseline (",
    prior[["key_epoch"]],
    " -> ",
    epoch(key_epoch),
    "): every count has new noise ===="
  ))
}
# Kept results made with other versions than the installed ones, by name. A branch
# goes by its target's name.
label <- ifelse(is.na(results$parent), results$name, results$parent)
named <- function(hit) {
  paste(sort(unique(label[hit]), method = "radix"), collapse = ", ")
}
changed <- FALSE
for (p in names(versions)) {
  was <- vapply(
    built_with,
    function(v) if (is.list(v) && !is.null(v[[p]])) v[[p]] else versions[[p]],
    ""
  )
  old <- was != versions[[p]]
  if (any(old)) {
    changed <- TRUE
    say(paste0(
      "==== VERSION CHANGED: ",
      p,
      " is ",
      versions[[p]],
      " now, but was ",
      paste(sort(unique(was[old]), method = "radix"), collapse = ", "),
      " when these results were made: ",
      named(old),
      " ===="
    ))
  }
}
unknown <- !vapply(built_with, is.list, NA)
if (any(unknown)) {
  say("==== VERSIONS UNKNOWN for these results:", named(unknown), "====")
}
if (changed || any(unknown)) {
  say(
    "==== To remake them: delete .regkit/targets/ (never .regkit/keys/), run again ===="
  )
}
if (!copies_ok) {
  say("==== REVIEW COPIES NOT WRITTEN: read the tables in", export, "====")
}
if (!archived_ok) {
  say(
    "==== NOT ARCHIVED in",
    archived,
    ": a later run cannot review against this export ===="
  )
}
