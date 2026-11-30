rm(list = ls())
gcol <- gc()

suppressPackageStartupMessages(suppressMessages(library(dplyr)))
suppressPackageStartupMessages(suppressMessages(library(magrittr)))
suppressPackageStartupMessages(suppressMessages(library(jsonlite)))
suppressPackageStartupMessages(suppressMessages(library(purrr)))
suppressPackageStartupMessages(suppressMessages(library(progressr)))
suppressPackageStartupMessages(suppressMessages(library(data.table)))
suppressPackageStartupMessages(suppressMessages(library(arrow)))
suppressPackageStartupMessages(suppressMessages(library(glue)))
suppressPackageStartupMessages(suppressMessages(library(optparse)))
suppressPackageStartupMessages(suppressMessages(library(tibble)))
suppressPackageStartupMessages(suppressMessages(library(tidyr)))
suppressPackageStartupMessages(suppressMessages(library(rlang)))

option_list <- list(
  make_option(
    c("-s", "--start_year"),
    action = "store",
    default = wehoop:::most_recent_wnba_season(),
    type = "integer",
    help = "Start year of the seasons to process"
  ),
  make_option(
    c("-e", "--end_year"),
    action = "store",
    default = wehoop:::most_recent_wnba_season(),
    type = "integer",
    help = "End year of the seasons to process"
  )
)
opt <- parse_args(OptionParser(option_list = option_list))
options(stringsAsFactors = FALSE)
options(scipen = 999)
years_vec <- opt$s:opt$e

raw_base <- "https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw/main/wnba/player_season_stats/json"
gh_api_base <- "https://api.github.com/repos/sportsdataverse/wehoop-wnba-raw/contents/wnba/player_season_stats/json"

# Source of athlete identity: team_rosters JSONs are scraped earlier in the
# same umbrella workflow and contain firstName/lastName/displayName/jersey
# per-athlete. We build a season-scoped athlete_id -> identity lookup once
# and join on athlete_id because the ESPN player-stats endpoint itself
# returns no athlete identity (only position + teamId/teamSlug).
team_rosters_base <- "https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw/main/wnba/team_rosters/json"
team_rosters_api  <- "https://api.github.com/repos/sportsdataverse/wehoop-wnba-raw/contents/wnba/team_rosters/json"

# --- helpers ---------------------------------------------------------------

safe_chr <- function(x) {
  if (is.null(x)) return(NA_character_)
  if (length(x) == 0) return(NA_character_)
  as.character(x[[1]])
}

# Coalesce-style for character scalars (NA / "" treated as missing)
`%|%` <- function(a, b) {
  if (is.null(a) || length(a) == 0) return(b)
  if (is.na(a) || !nzchar(a)) return(b)
  a
}

list_athlete_ids <- function(season) {
  api_url <- glue::glue("{gh_api_base}/{season}")
  pat <- Sys.getenv("GITHUB_PAT")
  resp <- tryCatch(
    expr = {
      if (nzchar(pat)) {
        jsonlite::fromJSON(
          httr::content(
            httr::GET(
              api_url,
              httr::add_headers(Authorization = paste("token", pat))
            ),
            as = "text",
            encoding = "UTF-8"
          ),
          simplifyDataFrame = TRUE
        )
      } else {
        jsonlite::fromJSON(api_url, simplifyDataFrame = TRUE)
      }
    },
    error = function(e) {
      message(glue::glue(
        "{Sys.time()}: Could not list player_season_stats for {season}: {e$message}"
      ))
      NULL
    }
  )
  if (is.null(resp) || length(resp) == 0) return(integer())
  if (!is.data.frame(resp) || !"name" %in% colnames(resp)) return(integer())
  ids <- sub("\\.json$", "", resp$name)
  suppressWarnings(as.integer(ids[grepl("^[0-9]+$", ids)]))
}

# Same shape as list_athlete_ids but for the team_rosters dir; returns the
# team_id of each per-team roster JSON available for the season.
list_team_ids_for_season <- function(season) {
  api_url <- glue::glue("{team_rosters_api}/{season}")
  pat <- Sys.getenv("GITHUB_PAT")
  resp <- tryCatch(
    expr = {
      if (nzchar(pat)) {
        jsonlite::fromJSON(
          httr::content(
            httr::GET(
              api_url,
              httr::add_headers(Authorization = paste("token", pat))
            ),
            as = "text",
            encoding = "UTF-8"
          ),
          simplifyDataFrame = TRUE
        )
      } else {
        jsonlite::fromJSON(api_url, simplifyDataFrame = TRUE)
      }
    },
    error = function(e) {
      message(glue::glue(
        "{Sys.time()}: could not list team_rosters for {season}: {e$message}"
      ))
      NULL
    }
  )
  if (is.null(resp) || length(resp) == 0) return(integer())
  if (!is.data.frame(resp) || !"name" %in% colnames(resp)) return(integer())
  ids <- sub("\\.json$", "", resp$name)
  suppressWarnings(as.integer(ids[grepl("^[0-9]+$", ids)]))
}

# Build a season-scoped athlete_id -> identity list by walking team_rosters
# JSONs. Identity slots match what extract_athlete_meta() produces so the
# downstream parse_one_category() call site needs no signature change.
build_athlete_identity_lookup <- function(season) {
  team_ids <- list_team_ids_for_season(season)
  if (length(team_ids) == 0) return(list())
  lookup <- list()
  for (tid in team_ids) {
    url <- glue::glue("{team_rosters_base}/{season}/{tid}.json")
    roster <- tryCatch(
      jsonlite::fromJSON(url, simplifyVector = FALSE),
      error = function(e) NULL
    )
    if (is.null(roster)) next
    athletes <- roster[["athletes"]] %||% list()
    for (ath in athletes) {
      aid <- suppressWarnings(as.integer(safe_chr(ath[["id"]])))
      if (is.na(aid)) next
      lookup[[as.character(aid)]] <- list(
        display_name          = safe_chr(ath[["displayName"]]) %|% safe_chr(ath[["fullName"]]),
        first_name            = safe_chr(ath[["firstName"]]),
        last_name             = safe_chr(ath[["lastName"]]),
        position_abbreviation = safe_chr(ath[["position"]][["abbreviation"]]),
        jersey                = safe_chr(ath[["jersey"]]),
        team_id               = as.integer(tid),
        team_display_name     = NA_character_
      )
    }
  }
  lookup
}

# One category's row for `season`: list(row = the statistics[] entry or NULL,
# vals = its values). A category's flat `totals` is ESPN's CAREER line; the
# season line is the statistics[] entry whose season.year matches
# (wehoop-wnba-data#29). A traded player has one stint per team plus a
# "{season} Totals" row: prefer it, else the last stint. `legacy` (no category
# of the payload has a `statistics` key) is the only case that reads `totals`.
# Same rule as sportsdataverse-py's helper_wbb_player_season_stats (#1094).
season_row <- function(category, season, legacy) {
  if (legacy) {
    return(list(row = NULL, vals = category[["totals"]] %||% category[["values"]] %||% list()))
  }
  matches <- Filter(function(s) {
    identical(suppressWarnings(as.integer(safe_chr(s[["season"]][["year"]]))), as.integer(season))
  }, category[["statistics"]] %||% list())
  if (length(matches) == 0) return(list(row = NULL, vals = list()))
  for (s in matches) {
    slug <- safe_chr(s[["teamSlug"]])
    if (!is.na(slug) && grepl("totals", slug, ignore.case = TRUE)) {
      return(list(row = s, vals = s[["stats"]] %||% list()))
    }
  }
  last <- matches[[length(matches)]]
  list(row = last, vals = last[["stats"]] %||% list())
}

parse_one_category <- function(season, athlete_id, athlete_meta, category, totals) {
  if (length(totals) == 0) return(NULL)

  labels <- unlist(category[["labels"]] %||% list(), use.names = FALSE)
  names_ <- unlist(category[["names"]] %||% list(), use.names = FALSE)
  display_names <- unlist(
    category[["displayNames"]] %||% list(),
    use.names = FALSE
  )
  descriptions <- unlist(
    category[["descriptions"]] %||% list(),
    use.names = FALSE
  )

  vals <- as.character(unlist(totals, use.names = FALSE))
  n <- length(vals)
  if (n == 0) return(NULL)

  pad <- function(x, n) {
    if (length(x) == 0) return(rep(NA_character_, n))
    if (length(x) >= n) return(as.character(x[seq_len(n)]))
    c(as.character(x), rep(NA_character_, n - length(x)))
  }

  cat_name <- safe_chr(category[["name"]]) %|%
    safe_chr(category[["displayName"]]) %|%
    NA_character_

  num_val <- suppressWarnings(as.numeric(vals))

  split_made_attempted(tibble::tibble(
    season = season,
    athlete_id = as.integer(athlete_id),
    athlete_display_name = athlete_meta$display_name,
    athlete_first_name = athlete_meta$first_name,
    athlete_last_name = athlete_meta$last_name,
    athlete_position_abbreviation = athlete_meta$position_abbreviation,
    athlete_jersey = athlete_meta$jersey,
    team_id = athlete_meta$team_id,
    team_display_name = athlete_meta$team_display_name,
    category = cat_name,
    stat_label = pad(labels, n),
    stat_name = pad(names_, n),
    stat_display_name = pad(display_names, n),
    stat_description = pad(descriptions, n),
    display_value = vals,
    value = num_val
  ))
}

# Port of sportsdataverse-py #1201 (`_split_made_attempted` in
# sportsdataverse/wbb/wbb_season_producers.py; hoopR-nba-data's espn_nba_05 carries
# the same port), so this chain stays row-identical to the Python build. ESPN ships
# FGM/FGA, 3PM/3PA and FTM/FTA as one "made-attempted" text value with a null
# `value`. Each such row keeps its place and is followed by a made row and an
# attempted row (`freeThrowsMade` 83, label FTM; `freeThrowsAttempted` 111, label
# FTA). Per-game averages ("2.3-3.1") split the same way. A row whose name or value
# does not split into two parts, or whose parts its category already names, gets
# nothing added. Base R only: the offline CI R gate installs no dplyr.
split_made_attempted <- function(df) {
  if (is.null(df) || nrow(df) == 0) return(df)
  rx <- "^(\\d+(?:\\.\\d+)?)-(\\d+(?:\\.\\d+)?)$"
  n_hits <- function(x, s) lengths(regmatches(x, gregexpr(s, x, fixed = TRUE)))
  blank_na <- function(x) ifelse(is.na(x), "", x)
  nm <- blank_na(df$stat_name)
  dv <- blank_na(df$display_value)
  parts <- list(sub("-.*$", "", nm), sub("^[^-]*-", "", nm))
  seen <- paste(df$category, df$stat_name, sep = "\r")
  taken <- paste(df$category, parts[[1]], sep = "\r") %in% seen |
    paste(df$category, parts[[2]], sep = "\r") %in% seen
  split <- n_hits(nm, "-") == 1 & grepl(rx, dv, perl = TRUE) & !taken
  if (!any(split)) return(df)

  desc <- blank_na(df$stat_description)
  one_desc <- n_hits(desc, ".-") == 1
  desc_parts <- list(sub("\\.-.*$", "", desc), sub("^.*?\\.-", "", desc, perl = TRUE))
  label <- df$stat_label
  disp <- blank_na(df$stat_display_name)
  idx <- which(split)

  kids <- lapply(1:2, function(k) {
    counts <- sub(rx, paste0("\\", k), dv[idx], perl = TRUE)
    dn <- gsub("Made-Attempted", c("Made", "Attempted")[k], disp[idx], fixed = TRUE)
    kid <- df[idx, , drop = FALSE]
    kid$stat_label <- ifelse(is.na(label[idx]) | label[idx] == "", NA_character_,
                             paste0(label[idx], c("M", "A")[k]))
    kid$stat_name <- parts[[k]][idx]
    kid$stat_display_name <- ifelse(dn == "", NA_character_, dn)
    kid$stat_description <- ifelse(one_desc[idx],
                                   paste0(sub("\\.+$", "", desc_parts[[k]][idx]), "."),
                                   NA_character_)
    kid$display_value <- counts
    kid$value <- as.numeric(counts)
    kid$.row <- idx
    kid$.k <- k
    kid
  })
  df$.row <- seq_len(nrow(df))
  df$.k <- 0L
  out <- rbind(df, kids[[1]], kids[[2]])
  out <- out[order(out$.row, out$.k), , drop = FALSE]
  out$.row <- NULL
  out$.k <- NULL
  out
}

extract_athlete_meta <- function(raw, athlete_id, identity_lookup, chosen = NULL) {
  ident <- identity_lookup[[as.character(athlete_id)]]
  if (is.null(ident)) ident <- list()

  # Team fields come from the chosen season row (season_row()): its teamId,
  # and its teamSlug looked up in the stats JSON's `teams` map. A traded
  # player's Totals row names no team, so both fall back to the roster identity.
  teams_map <- raw[["teams"]] %||% list()
  team_slug <- safe_chr(chosen[["teamSlug"]])
  team_block <- if (!is.na(team_slug)) teams_map[[team_slug]] %||% list() else list()
  team_display <- safe_chr(team_block[["displayName"]])
  row_team_id <- suppressWarnings(as.integer(safe_chr(chosen[["teamId"]])))

  list(
    display_name          = ident$display_name          %|% safe_chr(raw[["athlete"]][["displayName"]]),
    first_name            = ident$first_name            %|% safe_chr(raw[["athlete"]][["firstName"]]),
    last_name             = ident$last_name             %|% safe_chr(raw[["athlete"]][["lastName"]]),
    position_abbreviation = ident$position_abbreviation %|% safe_chr(raw[["athlete"]][["position"]][["abbreviation"]]),
    jersey                = ident$jersey                %|% safe_chr(raw[["athlete"]][["jersey"]]),
    team_id               = row_team_id %|% ident$team_id %|% suppressWarnings(as.integer(safe_chr(team_block[["id"]]))),
    team_display_name     = team_display                %|% ident$team_display_name
  )
}

parse_one_athlete <- function(season, athlete_id, identity_lookup, raw_base) {
  # raw_base threaded as an arg (not a free var in glue) so furrr's globals
  # scanner exports it to worker processes — bare {raw_base} inside glue is
  # NSE that the static scan can't see.
  url <- glue::glue("{raw_base}/{season}/{athlete_id}.json")
  raw <- tryCatch(
    jsonlite::fromJSON(url, simplifyVector = FALSE),
    error = function(e) {
      message(glue::glue(
        "{Sys.time()}: skip player_season_stats {season}/{athlete_id}: {e$message}"
      ))
      NULL
    }
  )
  if (is.null(raw)) return(NULL)

  categories <- raw[["categories"]] %||%
    raw[["statCategories"]] %||%
    raw[["splits"]][["categories"]] %||%
    list()
  if (length(categories) == 0) return(NULL)

  legacy <- all(vapply(categories, function(cat) is.null(cat[["statistics"]]), logical(1)))
  rows <- lapply(categories, season_row, season = season, legacy = legacy)
  chosen <- Find(Negate(is.null), lapply(rows, `[[`, "row"))
  meta <- extract_athlete_meta(raw, athlete_id, identity_lookup, chosen)

  purrr::map_dfr(seq_along(categories), function(i) {
    parse_one_category(season, athlete_id, meta, categories[[i]], rows[[i]]$vals)
  })
}

# --- main loop -------------------------------------------------------------

build_season_player_stats <- function(y) {
  athlete_ids <- list_athlete_ids(y)
  if (length(athlete_ids) == 0) {
    message(glue::glue(
      "{Sys.time()}: no player_season_stats in raw repo for {y}; skipping"
    ))
    return(invisible(NULL))
  }

  # Build season-scoped athlete identity lookup once; ~14 small JSON reads.
  identity_lookup <- build_athlete_identity_lookup(y)
  if (length(identity_lookup) == 0) {
    message(glue::glue(
      "{Sys.time()}: no team_rosters identity for {y}; player rows will have NA names"
    ))
  }

  cli::cli_progress_step(
    msg = "Compiling {y} ESPN WNBA player season stats ({length(athlete_ids)} athletes)",
    msg_done = "Compiled {y} ESPN WNBA player season stats!"
  )

  future::plan("multisession")
  stats <- furrr::future_map_dfr(
    athlete_ids,
    function(a) {
      tryCatch(
        parse_one_athlete(y, a, identity_lookup, raw_base),
        error = function(e) {
          message(glue::glue(
            "{Sys.time()}: player_season_stats issue for {a}: {e$message}"
          ))
          NULL
        }
      )
    },
    .options = furrr::furrr_options(seed = TRUE)
  )

  if (nrow(stats) == 0) {
    message(glue::glue(
      "{Sys.time()}: no player_season_stats rows parsed for {y}"
    ))
    return(invisible(NULL))
  }

  stats <- stats %>%
    dplyr::distinct() %>%
    wehoop:::make_wehoop_data(
      "ESPN WNBA Player Season Stats from wehoop data repository",
      Sys.time()
    )

  ifelse(
    !dir.exists(file.path("wnba/player_season_stats")),
    dir.create(file.path("wnba/player_season_stats"), recursive = TRUE),
    FALSE
  )
  ifelse(
    !dir.exists(file.path("wnba/player_season_stats/rds")),
    dir.create(file.path("wnba/player_season_stats/rds"), recursive = TRUE),
    FALSE
  )
  ifelse(
    !dir.exists(file.path("wnba/player_season_stats/parquet")),
    dir.create(
      file.path("wnba/player_season_stats/parquet"),
      recursive = TRUE
    ),
    FALSE
  )

  saveRDS(
    stats,
    glue::glue("wnba/player_season_stats/rds/player_season_stats_{y}.rds")
  )
  arrow::write_parquet(
    stats,
    glue::glue(
      "wnba/player_season_stats/parquet/player_season_stats_{y}.parquet"
    ),
    compression = "zstd",
    compression_level = 22
  )

  cli::cli_progress_step(
    msg = "Updating {y} ESPN WNBA Player Season Stats GitHub Release",
    msg_done = "Updated {y} ESPN WNBA Player Season Stats GitHub Release!"
  )

  retry_rate <- purrr::rate_backoff(
    pause_base = 1,
    pause_min = 60,
    max_times = 10
  )
  purrr::insistently(
    sportsdataversedata::sportsdataverse_save,
    rate = retry_rate,
    quiet = FALSE
  )(
    data_frame = stats,
    file_name = glue::glue("player_season_stats_{y}"),
    sportsdataverse_type = "player season stats data",
    release_tag = "espn_wnba_player_season_stats",
    pkg_function = "wehoop::load_wnba_player_stats()",
    file_types = c("rds", "csv", "parquet"),
    .token = Sys.getenv("GITHUB_PAT")
  )

  # --- Manifest row append --------------------------------------------------
  manifest_path <- "wnba/player_season_stats/wnba_player_season_stats_in_data_repo.csv"
  manifest_row <- tibble::tibble(
    season           = as.integer(y),
    row_count        = as.integer(nrow(stats)),
    generated_at_utc = format(Sys.time(), tz = "UTC", usetz = TRUE),
    source_endpoint  = glue::glue("{raw_base}/{y}/<athlete_id>.json")
  )
  if (file.exists(manifest_path)) {
    data.table::fwrite(manifest_row, manifest_path, append = TRUE)
  } else {
    data.table::fwrite(manifest_row, manifest_path)
  }

  rm(stats)
  gc()
  invisible(NULL)
}

tictoc::tic()
purrr::walk(years_vec, build_season_player_stats)
tictoc::toc()

# --- Manifest upload (idempotent -- overwrites release asset on each run) ----
tryCatch({
  source(file.path("R", "manifest_upload_helper.R"), local = TRUE)
  upload_wnba_manifest(
    manifest_path        = "wnba/player_season_stats/wnba_player_season_stats_in_data_repo.csv",
    release_tag          = "espn_wnba_player_season_stats",
    file_name            = "wnba_player_season_stats_in_data_repo",
    sportsdataverse_type = "player season stats manifest",
    pkg_function         = "wehoop::load_wnba_player_stats_manifest()"
  )
}, error = function(e) {
  cli::cli_alert_warning(
    "{Sys.time()}: player_season_stats manifest upload failed (non-fatal): {e$message}"
  )
})

cli::cli_progress_message("")
rm(years_vec)
gcol <- gc()
