# Shared raw-file reader for the R creation stages (`-l R`).
#
# A stage reads one JSON file per game, team or athlete from the raw repo. A
# read that FAILED (HTTP 429, a 5xx, a dropped connection, a cut-off body) is
# not an absent file: it is retried, and when it keeps failing the season stops
# before anything is written or uploaded. Until 2026-12-27 the stages dropped
# such a game without a word (9 of 2,757 men's games in one run).
#
# The retry rules are those of the Python build (http_get in
# python/*_data_build/ingest.py). The file is the same in hoopR-mbb-data,
# hoopR-nba-data, wehoop-wbb-data and wehoop-wnba-data: change all four together
# (tests/test_raw_download_helper_r.py).
#
# Use it as
#   reads <- furrr::future_map(ids, function(x) raw_read(x, url_of(x), parse))
#   df <- raw_bind(reads, "team_box 2027", absent = "fail")
# Build the URL with paste0(), not glue(): future does not look inside a glue
# string, so a global named only there is missing in the workers.

raw_attempts <- 5L # attempts per file for a 5xx or a transport error
raw_throttled_attempts <- 10L # for a 429 or a rate-limit 403
raw_backoff_cap <- 30 # seconds
raw_retry_after_cap <- 120 # seconds a server's Retry-After is honoured up to
raw_give_up_after <- 20L # failed files in one R process before it stops trying
raw_show <- 10L # ids named in a message

raw_sleep <- function(seconds) Sys.sleep(seconds) # the test replaces it

# One GET into `path`: list(status, headers), or an error for a transport
# failure (curl reports a body shorter than Content-Length as one).
raw_http_get <- function(url, path) {
  config <- httr::config(connecttimeout = 30, low_speed_limit = 1, low_speed_time = 60)
  pat <- Sys.getenv("GITHUB_PAT", Sys.getenv("GH_TOKEN"))
  if (nzchar(pat) && startsWith(url, "https://api.github.com/")) {
    config <- c(config, httr::add_headers(Authorization = paste("token", pat)))
  }
  resp <- httr::GET(url, config, httr::write_disk(path, overwrite = TRUE))
  list(status = httr::status_code(resp), headers = httr::headers(resp))
}

# Seconds before the next attempt: the server's Retry-After or rate-limit reset
# (capped), otherwise 1, 2, 4, ... up to the cap.
raw_retry_delay <- function(headers, attempt) {
  backoff <- min(2^(attempt - 1), raw_backoff_cap)
  number <- function(name) {
    value <- headers[[name]]
    if (is.null(value)) NA_real_ else suppressWarnings(as.numeric(value))
  }
  after <- number("retry-after")
  if (!is.na(after)) {
    return(min(max(after, 0), raw_retry_after_cap))
  }
  reset <- number("x-ratelimit-reset")
  if (identical(headers[["x-ratelimit-remaining"]], "0") && !is.na(reset)) {
    return(min(max(reset - as.numeric(Sys.time()), 0), raw_retry_after_cap))
  }
  backoff
}

# A 403 that is a rate limit (retry), not a refusal (do not).
raw_rate_limited <- function(headers, path) {
  if (!is.null(headers[["retry-after"]]) || identical(headers[["x-ratelimit-remaining"]], "0")) {
    return(TRUE)
  }
  body <- paste(readLines(path, n = 5L, warn = FALSE), collapse = " ")
  grepl("rate limit", substr(body, 1, 300), ignore.case = TRUE, useBytes = TRUE)
}

raw_stop <- function(message) {
  stop(structure(
    class = c("raw_download_error", "error", "condition"),
    list(message = message, call = NULL)
  ))
}

# The path of a downloaded copy of `url` (a local path is returned as it is), or
# NULL when the file is absent (404). Every other failure raises
# `raw_download_error` once the retries are used up.
raw_fetch <- function(url) {
  url <- as.character(url)
  if (!grepl("^https?://", url)) {
    return(if (file.exists(url)) url)
  }
  path <- tempfile("raw_")
  why <- "no attempt"
  for (attempt in seq_len(raw_throttled_attempts)) {
    headers <- list()
    throttled <- FALSE
    resp <- tryCatch(raw_http_get(url, path), error = function(e) e)
    if (inherits(resp, "error")) {
      why <- conditionMessage(resp)
    } else {
      headers <- resp$headers
      if (resp$status == 200L) {
        return(path)
      }
      why <- paste("HTTP", resp$status)
      throttled <- resp$status == 429L ||
        (resp$status == 403L && raw_rate_limited(headers, path))
      unlink(path)
      if (resp$status == 404L) {
        return(NULL)
      }
      if (!throttled && resp$status < 500L) {
        break
      }
    }
    if (attempt >= (if (throttled) raw_throttled_attempts else raw_attempts)) {
      break
    }
    delay <- raw_retry_delay(headers, attempt)
    # jitter, so the workers do not all come back at once
    raw_sleep(if (throttled) delay + stats::runif(1, 0, 0.5) * min(2^(attempt - 1), raw_backoff_cap) else delay)
  }
  unlink(path)
  raw_stop(sprintf("%s after %d attempt%s", why, attempt, if (attempt == 1L) "" else "s"))
}

# Read one JSON file and parse it: list(id, status, value, why, warned).
# `parse` takes the path of the downloaded file. status is "ok", "absent" (404),
# "failed" (it could not be downloaded), "invalid" (not JSON) or "unparsed"
# (`parse` raised). A warning from `parse` is kept for the report and does not
# drop the game.
raw_read <- function(id, url, parse) {
  out <- list(id = as.character(id), status = "ok", value = NULL, why = "", warned = character())
  given_up <- getOption("sdv.raw_failed_files", 0L)
  if (given_up >= raw_give_up_after) {
    out$status <- "failed"
    out$not_tried <- TRUE
    out$why <- sprintf("not tried, %d downloads had already failed", given_up)
    return(out)
  }
  path <- tryCatch(raw_fetch(url), raw_download_error = function(e) e)
  if (inherits(path, "raw_download_error")) {
    options(sdv.raw_failed_files = given_up + 1L)
    out$status <- "failed"
    out$why <- conditionMessage(path)
    return(out)
  }
  if (is.null(path)) {
    out$status <- "absent"
    out$why <- "no such file"
    return(out)
  }
  if (!identical(path, as.character(url))) {
    on.exit(unlink(path), add = TRUE)
  }
  text <- paste(readLines(path, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
  if (!isTRUE(as.logical(jsonlite::validate(text)))) {
    out$status <- "invalid"
    out$why <- "the file is not valid JSON"
    return(out)
  }
  value <- tryCatch(
    withCallingHandlers(parse(path), warning = function(w) {
      out$warned <<- c(out$warned, conditionMessage(w))
      invokeRestart("muffleWarning")
    }),
    error = function(e) e
  )
  if (inherits(value, "error")) {
    out$status <- "unparsed"
    out$why <- conditionMessage(value)
  } else {
    out["value"] <- list(value)
  }
  out
}

# The parsed values of `reads`, in order (NULL where there is none), after
# reporting every file that has none. Raises `raw_download_error` when a file
# could not be downloaded, and with absent = "fail" also when one does not exist
# or is not JSON. absent = "report" names the files that do not exist,
# absent = "count" only counts them.
raw_collect <- function(reads, what, absent = c("report", "count", "fail")) {
  absent <- match.arg(absent)
  status <- vapply(reads, function(r) r$status, character(1))
  named <- function(rows, detail = TRUE) {
    shown <- utils::head(rows, raw_show)
    text <- vapply(shown, function(r) if (detail) paste0(r$id, " (", r$why, ")") else r$id, character(1))
    more <- length(rows) - length(shown)
    paste0(paste(text, collapse = ", "), if (more > 0) paste(" and", more, "more") else "")
  }

  # cli_alert_warning's "! " is what R/run_summary.R looks for in the log
  warn <- function(text) cli::cli_alert_warning("{Sys.time()}: {text}")
  # A message names the first few; the log also gets every id. Files never tried are only counted: they can be a
  # whole season, and say nothing about the file.
  list_all <- function(rows) {
    if (length(rows) <= raw_show) return(invisible())
    tried <- Filter(function(r) !isTRUE(r$not_tried), rows)
    ids <- vapply(tried, function(r) as.character(r$id), character(1))
    rest <- length(rows) - length(tried)
    cli::cli_verbatim(paste0(
      "  all ids: ", paste(ids, collapse = " "), if (rest > 0) sprintf(" (and %d not tried)", rest) else ""
    ))
  }

  warned <- Filter(function(r) length(r$warned) > 0, reads)
  if (length(warned) > 0) {
    warn(sprintf(
      "%s: %d of %d files parsed with a warning, their rows are kept: %s. First warning: %s",
      what, length(warned), length(reads), named(warned, detail = FALSE), warned[[1]]$warned[[1]]
    ))
  }
  unparsed <- reads[status == "unparsed" | (absent != "fail" & status == "invalid")]
  if (length(unparsed) > 0) {
    warn(sprintf(
      "%s: %d of %d files could not be parsed and are LEFT OUT: %s",
      what, length(unparsed), length(reads), named(unparsed)
    ))
    list_all(unparsed)
  }
  missing <- reads[status == "absent"]
  if (length(missing) > 0 && absent != "fail") {
    warn(sprintf(
      "%s: %d of %d files do not exist%s",
      what, length(missing), length(reads),
      if (absent == "report") paste0(": ", named(missing, detail = FALSE)) else ""
    ))
    if (absent == "report") list_all(missing)
  }
  failed <- reads[status == "failed" | (absent == "fail" & status %in% c("absent", "invalid"))]
  if (length(failed) > 0) {
    list_all(failed)
    # Let the next season try again. The workers keep their own count of failed files and outlive a season, and
    # changing the plan ends them; the stages call plan("multisession") again before each season's reads.
    options(sdv.raw_failed_files = 0L)
    future::plan("sequential")
    raw_stop(sprintf(
      "%s: %d of %d files could not be read, so the season is not built: %s",
      what, length(failed), length(reads), named(failed)
    ))
  }
  lapply(reads, function(r) r$value)
}

raw_bind <- function(reads, what, absent = c("report", "count", "fail")) {
  dplyr::bind_rows(raw_collect(reads, what, absent))
}

# raw_fetch() for a file that is read by itself, so the error has to name it.
raw_fetch_one <- function(url) {
  tryCatch(raw_fetch(url), raw_download_error = function(e) {
    raw_stop(paste0("could not download ", url, ": ", conditionMessage(e)))
  })
}

# A season's schedule (.rds). It lists the games, so an absent one is a failure.
raw_schedule <- function(url) {
  path <- raw_fetch_one(url)
  if (is.null(path)) {
    raw_stop(paste("no schedule at", url))
  }
  sched <- tryCatch(readRDS(path), error = function(e) {
    raw_stop(paste0("unreadable schedule at ", url, ": ", conditionMessage(e)))
  })
  data.table::setDT(sched)
  sched
}

# The numeric file names in a folder of the raw repo; none when the folder does
# not exist. `api_url` is a GitHub contents (.../contents/<folder>) or git trees
# (.../git/trees/main:<folder>) address. A contents listing silently ends at
# 1,000 files, so one that long is an error: use the trees address there.
raw_folder_ids <- function(api_url) {
  path <- raw_fetch_one(api_url)
  if (is.null(path)) {
    return(integer())
  }
  listing <- tryCatch(jsonlite::fromJSON(path, simplifyDataFrame = TRUE), error = function(e) NULL)
  is_tree <- !is.data.frame(listing) && is.data.frame(listing[["tree"]])
  names <- if (is_tree) listing$tree$path else if (is.data.frame(listing)) listing$name
  if (is.null(names)) {
    raw_stop(paste("unexpected folder listing at", api_url))
  }
  if (if (is_tree) isTRUE(listing$truncated) else length(names) >= 1000L) {
    raw_stop(paste("GitHub cut the folder listing short at", api_url))
  }
  ids <- sub("\\.json$", "", names)
  as.integer(ids[grepl("^[0-9]+$", ids)])
}

# Stages 05 and later carry on with the next season after an error. A failed
# download must still end the script with a non-zero exit code: call
# raw_note_season() in the handler and raw_stop_if_failed() on the last line.
raw_note_season <- function(season, e) {
  if (inherits(e, "raw_download_error")) {
    options(sdv.raw_failed_seasons = c(getOption("sdv.raw_failed_seasons"), season))
  }
  invisible(NULL)
}

raw_stop_if_failed <- function(what) {
  failed <- getOption("sdv.raw_failed_seasons")
  if (length(failed) > 0) {
    stop(what, " was not rebuilt for ", paste(failed, collapse = ", "), ": raw files could not be read", call. = FALSE)
  }
  invisible(NULL)
}
