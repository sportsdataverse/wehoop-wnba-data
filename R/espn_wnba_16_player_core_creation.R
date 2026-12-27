#!/usr/bin/env Rscript

gcol <- gc()

suppressPackageStartupMessages({
  library(optparse)
  library(dplyr)
})

# Stage 16 -- player_core. Twin of python/espn_wnba_16_player_core_creation.py.
#
# Athlete identity + bio for the athletes who appeared in a season. Until
# 2026-08-03 this dataset had NO R producer: it was the one released dataset
# only the Python pipeline could build, which is a parity gap under the
# dual-pipeline policy. Closing it needed the projection to exist in wehoop
# first (wehoop::espn_basketball_player_core), because this repo's rule is that
# ESPN JSON parsing lives in wehoop, not here.
#
# What the season partition MEANS: "the athletes who appeared in season Y, with
# their CURRENT bio". The season dimension is participation -- it is NOT the
# bio's vintage. ESPN overwrites height/weight/jersey in place, so era-correct
# bio is not obtainable from any ESPN endpoint, and current_team_id is the
# athlete's team TODAY, not their season team (that lives in player_box).

option_list <- list(
  make_option(c("-s", "--start_year"),
    type = "integer", default = NULL,
    help = "Start season (end year, e.g. 2026 = 2025-26)"
  ),
  make_option(c("-e", "--end_year"),
    type = "integer", default = NULL,
    help = "End season (end year); defaults to --start_year"
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
if (is.null(opt$start_year)) stop("--start_year is required")
if (is.null(opt$end_year)) opt$end_year <- opt$start_year

years_vec <- opt$start_year:opt$end_year

# Athlete-keyed raw payloads: wnba/player_core/json/{athlete_id}.json. The
# core-v2 athlete resource takes no season parameter, so the tree is FLAT --
# one file per athlete, serving every season they played.
raw_base <- "https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw/main/wnba/player_core/json"

# --- helpers ---------------------------------------------------------------

source(file.path("R", "raw_download_helper.R"))

# "Who played in season Y" comes from the already-released player_box. Only the
# ID SET is needed, not identity columns -- player_core *is* the identity
# source, so unlike player_season_stats there is no identity lookup to graft on.
season_athlete_ids <- function(season) {
  pb <- tryCatch(
    wehoop::load_wnba_player_box(seasons = season),
    error = function(e) {
      cli::cli_alert_warning(
        "{Sys.time()}: could not load player_box for {season}: {e$message}"
      )
      NULL
    }
  )
  if (is.null(pb) || nrow(pb) == 0) return(integer())
  ids <- suppressWarnings(as.integer(as.data.frame(pb)[["athlete_id"]]))
  sort(unique(ids[!is.na(ids)]))
}

parse_one_athlete <- function(athlete_id, path) {
  payload <- jsonlite::fromJSON(path, simplifyVector = FALSE)
  wehoop::espn_basketball_player_core(payload, athlete_id = athlete_id)
}

# --- main loop -------------------------------------------------------------

player_core_paths <- function(y) {
  root <- file.path("wnba", "player_core")
  list(
    rds = file.path(root, "rds", sprintf("player_core_%d.rds", y)),
    parquet = file.path(root, "parquet", sprintf("player_core_%d.parquet", y)),
    manifest = file.path(root, "wnba_player_core_in_data_repo.csv")
  )
}

# The daily rollback stages the entire wnba tree and roster readers use the
# canonical Parquet directly. Keep pending writes outside both until upload
# succeeds. Install the consumer-facing Parquet last.
publish_player_core <- function(paths, write_files, upload) {
  scratch <- tempfile(".player-core-", tmpdir = ".")
  if (!dir.create(scratch)) stop("Cannot stage player core")
  on.exit(unlink(scratch, recursive = TRUE), add = TRUE)
  staged <- lapply(paths, function(p) file.path(scratch, basename(p)))
  prior <- lapply(staged, function(p) paste0(p, ".previous"))
  for (key in names(paths)) {
    path <- paths[[key]]
    if (!dir.exists(dirname(path)) && !dir.create(dirname(path), recursive = TRUE)) {
      stop("Cannot create ", dirname(path))
    }
    if (file.exists(path) && !file.copy(path, prior[[key]])) stop("Cannot back up ", path)
  }
  if (file.exists(prior$manifest) && !file.copy(prior$manifest, staged$manifest)) {
    stop("Cannot stage the player core manifest")
  }
  write_files(staged)
  if (!all(file.exists(unlist(staged))) || any(file.size(unlist(staged)) == 0)) {
    stop("Incomplete staged player core")
  }
  upload()
  installed <- character()
  for (key in c("rds", "manifest", "parquet")) {
    if (!file.rename(staged[[key]], paths[[key]])) {
      # Preserve every original if any rollback step fails. Still restore the
      # other files, even when a newly installed file cannot be removed.
      on.exit(NULL)
      restored <- vapply(rev(installed), function(k) {
        tryCatch(
          if (file.exists(prior[[k]])) {
            file.rename(prior[[k]], paths[[k]])
          } else {
            file.remove(paths[[k]])
          },
          error = function(e) FALSE
        )
      }, logical(1))
      if (!all(restored)) stop("Inspect player core backups in ", scratch)
      unlink(scratch, recursive = TRUE)
      stop("Cannot install ", paths[[key]])
    }
    installed <- c(installed, key)
  }
}

build_season_player_core <- function(y) {
  athlete_ids <- season_athlete_ids(y)
  if (length(athlete_ids) == 0) {
    cli::cli_alert_warning(
      "{Sys.time()}: no player_box athletes for {y}; skipping player_core"
    )
    return(invisible(NULL))
  }

  cli::cli_progress_step(
    msg = "Compiling {y} ESPN WNBA player core ({length(athlete_ids)} athletes)",
    msg_done = "Compiled {y} ESPN WNBA player core!"
  )

  future::plan("multisession")
  reads <- furrr::future_map(
    athlete_ids,
    function(a) {
      raw_read(a, paste0(raw_base, "/", a, ".json"), function(path) parse_one_athlete(a, path))
    },
    .options = furrr::furrr_options(seed = TRUE)
  )
  # an athlete without a scraped core file is normal
  core <- raw_bind(reads, glue::glue("player_core {y}"), absent = "count")

  if (is.null(core) || nrow(core) == 0) {
    cli::cli_alert_warning("{Sys.time()}: no player_core rows parsed for {y}")
    return(invisible(NULL))
  }

  # The projection is a pure athlete record and deliberately takes no season --
  # a core record is not season data. The season belongs to the PARTITION, so
  # it is stamped here, keeping the released frame self-describing when seasons
  # are concatenated. Column order matches the python twin: season first.
  core <- core %>%
    dplyr::distinct() %>%
    dplyr::mutate(season = as.integer(y)) %>%
    dplyr::relocate(season) %>%
    wehoop:::make_wehoop_data(
      "ESPN WNBA Player Core from hoopR data repository",
      Sys.time()
    )

  manifest_row <- tibble::tibble(
    season           = as.integer(y),
    row_count        = as.integer(nrow(core)),
    generated_at_utc = format(Sys.time(), tz = "UTC", usetz = TRUE),
    source_endpoint  = glue::glue("{raw_base}/<athlete_id>.json")
  )
  publish_player_core(player_core_paths(y), function(staged) {
    saveRDS(core, staged$rds)
    arrow::write_parquet(core, staged$parquet)
    data.table::fwrite(manifest_row, staged$manifest, append = file.exists(staged$manifest))
  }, function() {
    cli::cli_progress_step(
      msg = "Updating {y} ESPN WNBA Player Core GitHub Release",
      msg_done = "Updated {y} ESPN WNBA Player Core GitHub Release!"
    )

    retry_rate <- purrr::rate_backoff(pause_base = 1, pause_min = 1, max_times = 5)
    purrr::insistently(
      sportsdataversedata::sportsdataverse_save,
      rate = retry_rate,
      quiet = FALSE
    )(
      data_frame = core,
      file_name = glue::glue("player_core_{y}"),
      sportsdataverse_type = "player core data",
      release_tag = "espn_wnba_player_core",
      # No hoopR loader ships for this dataset yet -- the python registry records
      # the same. Point at the release rather than inventing a function name.
      pkg_function = "sportsdataverse-data release espn_wnba_player_core",
      file_types = c("rds", "csv", "parquet"),
      .token = Sys.getenv("GITHUB_PAT")
    )
  })

  rm(core)
  gc()
  invisible(NULL)
}

tictoc::tic()
purrr::walk(years_vec, function(y) {
  tryCatch(
    build_season_player_core(y),
    error = function(e) {
      cli::cli_alert_danger(
        "{Sys.time()}: player_core season {y} failed: {e$message}"
      )
      raw_note_season(y, e)
    }
  )
})
tictoc::toc()

cli::cli_progress_message("")
rm(years_vec)
gcol <- gc()
# A season whose raw files could not be read ends the script with an error
raw_stop_if_failed("player_core")
