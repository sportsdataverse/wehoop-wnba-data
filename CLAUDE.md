# CLAUDE.md — wehoop-wnba-data

R compiler (`DESCRIPTION` package `wehoop.wnba`, not on CRAN) that reshapes
per-game ESPN WNBA JSON from the paired
[wehoop-wnba-raw](https://github.com/sportsdataverse/wehoop-wnba-raw) into
season-level parquet/csv/rds, then uploads them as GitHub Releases on
`sportsdataverse/sportsdataverse-data`. The `wehoop` package's `load_wnba_*()`
loaders read those releases via piggyback URLs.

Pipeline: `ESPN -> wehoop-wnba-raw --push--> wehoop-wnba-data [HERE] --release--> sportsdataverse-data --> wehoop`.

## Commands (verified)

Driven by the single entrypoint `scripts/daily_wnba_data_processor.sh`
(getopts `-s -e -l`; loops seasons, builds each dataset, commits + pushes).
`-l python` is the default (`wnba_data_build`); `-l R` is the retained
rollback over `espn_wnba_01`…`10`; `-l derived` builds only `percentiles`; `-l schedules` builds only the
schedules, to correct past seasons (`schedules_only` on the daily workflow). `scripts/daily_wnba_R_processor.sh` is a
deprecation shim that execs it with `-l R`. Reads raw JSON from
`raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw`, not a local clone.

```sh
bash scripts/daily_wnba_data_processor.sh -s 2025 -e 2025        # full daily compile (python)
bash scripts/daily_wnba_data_processor.sh -s 2025 -e 2025 -l R   # R rollback
bash scripts/daily_wnba_data_processor.sh -s 2004 -e 2026 -l derived   # build + PUBLISH only percentiles
bash scripts/daily_wnba_data_processor.sh -s 1997 -e 2001 -l schedules # build + PUBLISH only the schedules
Rscript R/espn_wnba_01_pbp_creation.R -s 2025 -e 2025     # any single creation script
```

Daily SCRIPTS array runs in order: `espn_wnba_01_pbp` (also writes schedules +
the `shots` filtered subset), `_02_team_box`, `_03_player_box`, `_04_rosters`,
`_05_player_season_stats`, `_06_team_season_stats`, `_07_standings`,
`_09_game_rosters`, `_10_officials`, then `wnba_11_team_crosswalk`,
`wnba_12_schedule_crosswalk`, `wnba_13_player_crosswalk`.
One **derived** dataset (17) comes last: `percentiles`, 99-rung ladders of
team-game rates from sportsdataverse-py's `analytics` functions, built from the
tree's team_box + schedules, 2004 on (ESPN has boxes for only 197 of 2003's 255
games). The daily workflow builds and publishes it, unless the repo variable
`SDV_PUBLISH_DERIVED` is `0`; it is skipped when an input was not rebuilt that run.
A local run needs `SDV_PUBLISH_DERIVED=1`, and `-l R` never builds it; a failure there warns and never
fails the run. A backfill is `-l derived`.

`espn_wnba_08_draft_creation.R` is NOT in the daily flow — draft runs annually.
One-time bootstraps live in `ops/init/` (run from the repo root):
`0000_create_wehoop_releases_init.R` (creates release tags idempotently),
`0001_push_existing_release_data.R`. `R/run_summary.R` writes a CI summary.

A failed download never drops a game silently: the R stages read the raw repo only through `R/raw_download_helper.R`
(the same file in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and wehoop-wnba-data: change all four), which retries a
429, a 5xx, a rate-limit 403 or a broken transfer like the Python build does. A file that still cannot be downloaded stops
that season's dataset before it is built, names the ids and ends the script with an error. For 01 to 03 a listed game with
no file (404), or one that is not JSON, does the same. A game that downloads and cannot be parsed is left out and named in
the log. When 01 or 02 fails, `-l R` skips the later ones of 01 to 03, which read its schedule, and puts back that season's
earlier schedule. The weekly roster refresh runs `espn_wnba_04` the same way: it fails instead of publishing a roster with teams
missing.

`GITHUB_PAT` is required for uploads (CI injects `secrets.SDV_GH_TOKEN`).

**Every `R/espn_wnba_*_creation.R` stage publishes to the LIVE release when it
runs — there is no dry-run flag.** (Stages 01–03 publish, and write the tree, only
with `SDV_R_UPLOAD_PBP=1`; `ops/output_parity.sh` sets it behind the wrapper below.) Running one locally to inspect its output
overwrites production; that is how the 2025 pbp/shots/team_box assets were
overwritten on 2026-08-07. Blanking `GITHUB_PAT` is not a workaround (the save
is wrapped in `insistently(pause_min = 60, max_times = 10)`, so it retries for
~10 minutes and only then fails). Use `ops/_r_no_publish.R`, which replaces the
publisher before sourcing the stage and aborts if that swap fails.

`ops/output_parity.sh -d <dataset> -s <season>` is the weekly R↔Python **output**
parity check (`.github/workflows/weekly_output_parity.yml`, Mondays 09:00 UTC).
`tests/test_r_python_parity.py` proves the two chains declare the same datasets;
this proves they produce the same values. It rebuilds both sides into temp dirs
— the chains share one output path and clobber each other, so the checked-in
tree only ever holds whichever ran last — and runs the R chain from stage 01,
because the stages feed each other (02 reads stage 01's `schedules/rds`).
Exit 1 means the two differ, 2 that the check could not run.

## Outputs

Local committed output under `wnba/<dataset>/{rds,csv,parquet}/`; each script
also uploads to its release tag on `sportsdataverse-data` (asset shape
`<tag>/<file_prefix>_<season>.{rds,csv,parquet}`):

`espn_wnba_schedules`, `espn_wnba_pbp`, `espn_wnba_shots` (derived),
`espn_wnba_team_boxscores`, `espn_wnba_player_boxscores`, `espn_wnba_rosters`,
`espn_wnba_player_season_stats`, `espn_wnba_team_season_stats`,
`espn_wnba_standings`, `espn_wnba_draft` (annual), `espn_wnba_game_rosters`,
`espn_wnba_officials` — one tag per creation script, read by `wehoop::load_wnba_*()`.

## CI

- `.github/workflows/daily_wnba.yml` — cron (`0 14 UTC`, May 1 to November 7) +
  `repository_dispatch` type `daily_wnba_data` (fired by the raw repo) +
  `workflow_dispatch`. Extracts years from the dispatch commit message
  (`Start:`/`End:` regex), defaulting to `wehoop::most_recent_wnba_season()`.
- `.github/workflows/annual_wnba_draft.yml` — the **ESPN** draft only, built by
  `wnba_data_build --dataset draft --publish` (`espn_wnba_08_draft_creation.R`
  is the R fallback); triggered by `repository_dispatch` type
  `annual_wnba_draft` from the raw repo. The WNBA **Stats API** draft is not
  built here: it belongs to `wehoop-wnba-stats-data`'s own
  `annual_wnba_stats_draft.yml`.
- `.github/workflows/weekly_wnba.yml` — Sunday `0 6 UTC` roster refresh.
- `.github/workflows/tests.yml` — offline gate on every push/PR: pytest
  (release-parity + R↔Python stage-parity suites), ruff, `bash -n`, and the
  generated-docs drift check (`python -m wnba_data_build.docs --check
  --no-live`). Its sparse checkout MUST include `R/` or the parity gate finds
  zero R stages and reds out main.
- `.github/workflows/orphan_scripts.yml` — shared gate: every script in
  `scripts/`/`ops/` must be referenced by a runbook, workflow, or other script.

### Publish guard (`python/wnba_data_build/publish_guard.py`)

Before any upload, `publish_dataset` downloads the published parquet and refuses (`PublishGuardError`; the
release keeps its file, the dataset is marked failed) when the new one lost data: rows or distinct ids down
more than 1% (roster rows 20%), a published column gone or now all null, a key id newly null on over 5% of
rows, more than 1% (and more than five) of the schedule's finals missing from a box score file, or under 95%
of the players with minutes in the season stats. A failed download also refuses. The module docstring has
the evidence for each number.

- **The loss is intended:** run `daily_wnba.yml` by hand with `skip_publish_guard` ticked, or set
  `SDV_SKIP_PUBLISH_GUARD=1` for a local or droplet run. The findings are then logged instead.
- **A refused file doesn't stay in the tree**: the season's files and its manifest row go back to the last
  commit, so later steps and the commit use the last good version. The log names the temporary directory
  that holds the refused files.
- The R rollback path (`-l R`) and the R roster refresh don't go through it.
- The module, its test and its fixtures are the same in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and
  wehoop-wnba-data: change all four together.

### Past-season rosters

ESPN's roster endpoint only answers with today's roster, so a capture can hold a later season's players (the
2024 and 2025 ones do; the payload's `season.year` says so). When most of a season's captures are from a later one,
`rosters_builder` ignores them all and builds the season from the built `game_rosters`, `player_core` and `player_box`
under `wnba/`; `player_season_stats` ignores them too, for the player's team. Any season from 2002 builds, from `python/`
as the daily script does:
`uv run python -m wnba_data_build --dataset rosters -s 2002 -e 2025 --base ../wnba --raw-root <raw checkout or URL>`.

- `roster_source` marks each row: `derived_from_box_scores` when built this way, `espn_team_page` when captured. The files published
  before it (2024 to 2026) lack it, and the R script (the weekly refresh) adds it from 2027 on so 2026 stays as it is.
- A season with only later captures fails (exit 1) when one of those three files is missing, so the daily order
  builds `rosters` after `game_rosters`.
- `age`, `experience_years` and the `status_*` columns are null in a season built this way. The published 2024 and
  2025 files have them (2026 values), so the publish guard refuses the first rebuild of those two seasons without
  `skip_publish_guard` / `SDV_SKIP_PUBLISH_GUARD=1`.
- ESPN's game rosters for 250521017 and 250717003 (2005) also list 22 players of earlier squads. `_drop_misfiled` leaves
  out three or more players a team lists only in the same one game without a minute played.
- When only a few teams' captures are from a later season, those teams and any without a capture come from the game rosters, the rest from
  their captures. The build fails (exit 1) when the three files are missing or `game_rosters` is older than `player_box`.
- The R script (`espn_wnba_04`) can't build from the game rosters: with even one such capture it publishes nothing.

## Generated docs

`docs/datasets/*.md` and the dataset table below (and in the README) are generated by
`python -m wnba_data_build.docs`; `tests.yml` drift-gates them with `--check --no-live`.

## Datasets

<!-- BEGIN GENERATED: datasets -->
| Script | Dataset | Release tag | Last published |
|---|---|---|---|
| [`python/espn_wnba_01_pbp_creation.py`](python/espn_wnba_01_pbp_creation.py) | [`pbp`](docs/datasets/pbp.md) | [`espn_wnba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_pbp) | 2026-12-23 |
| [`python/espn_wnba_02_team_box_creation.py`](python/espn_wnba_02_team_box_creation.py) | [`team_box`](docs/datasets/team_box.md) | [`espn_wnba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_boxscores) | 2026-12-23 |
| [`python/espn_wnba_03_player_box_creation.py`](python/espn_wnba_03_player_box_creation.py) | [`player_box`](docs/datasets/player_box.md) | [`espn_wnba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_boxscores) | 2026-12-23 |
| [`python/espn_wnba_04_rosters_creation.py`](python/espn_wnba_04_rosters_creation.py) | [`rosters`](docs/datasets/rosters.md) | [`espn_wnba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_rosters) | 2026-12-23 |
| [`python/espn_wnba_05_player_season_stats_creation.py`](python/espn_wnba_05_player_season_stats_creation.py) | [`player_season_stats`](docs/datasets/player_season_stats.md) | [`espn_wnba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_season_stats) | 2026-11-30 |
| [`python/espn_wnba_06_team_season_stats_creation.py`](python/espn_wnba_06_team_season_stats_creation.py) | [`team_season_stats`](docs/datasets/team_season_stats.md) | [`espn_wnba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_season_stats) | 2026-12-23 |
| [`python/espn_wnba_07_standings_creation.py`](python/espn_wnba_07_standings_creation.py) | [`standings`](docs/datasets/standings.md) | [`espn_wnba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_standings) | 2026-11-13 |
| [`python/espn_wnba_08_draft_creation.py`](python/espn_wnba_08_draft_creation.py) | [`draft`](docs/datasets/draft.md) | [`espn_wnba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_draft) | 2026-12-23 |
| [`python/espn_wnba_09_game_rosters_creation.py`](python/espn_wnba_09_game_rosters_creation.py) | [`game_rosters`](docs/datasets/game_rosters.md) | [`espn_wnba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_rosters) | 2026-12-23 |
| [`python/espn_wnba_10_officials_creation.py`](python/espn_wnba_10_officials_creation.py) | [`officials`](docs/datasets/officials.md) | [`espn_wnba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_officials) | 2026-12-23 |
| [`python/espn_wnba_11_team_crosswalk_creation.py`](python/espn_wnba_11_team_crosswalk_creation.py) | [`team_crosswalk`](docs/datasets/team_crosswalk.md) | [`wnba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | 2026-12-06 |
| [`python/espn_wnba_12_schedule_crosswalk_creation.py`](python/espn_wnba_12_schedule_crosswalk_creation.py) | [`schedule_crosswalk`](docs/datasets/schedule_crosswalk.md) | [`wnba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | 2026-12-06 |
| [`python/espn_wnba_13_player_crosswalk_creation.py`](python/espn_wnba_13_player_crosswalk_creation.py) | [`player_crosswalk`](docs/datasets/player_crosswalk.md) | [`wnba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | 2026-12-06 |
| [`python/espn_wnba_14_schedules_creation.py`](python/espn_wnba_14_schedules_creation.py) | [`schedules`](docs/datasets/schedules.md) | [`espn_wnba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_schedules) | 2026-12-23 |
| [`python/espn_wnba_15_shots_creation.py`](python/espn_wnba_15_shots_creation.py) | [`shots`](docs/datasets/shots.md) | [`espn_wnba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_shots) | 2026-12-23 |
| [`python/espn_wnba_16_player_core_creation.py`](python/espn_wnba_16_player_core_creation.py) | [`player_core`](docs/datasets/player_core.md) | [`espn_wnba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_core) | 2026-11-13 |
| [`python/espn_wnba_17_percentiles_creation.py`](python/espn_wnba_17_percentiles_creation.py) | [`percentiles`](docs/datasets/percentiles.md) | [`espn_wnba_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_percentiles) | 2026-12-23 |
<!-- END GENERATED: datasets -->

## Alt-source crosswalk fill (droplet cron)

`bash scripts/cron_alt_fill.sh -s YYYY [-e YYYY] [-n]` runs on the droplet, not in a workflow:
`/mnt/sdv_repos/bin/alt_daily.sh` (12:45 ET) calls it after parsing the season's CBS / Fox / Yahoo
box scores into `wehoop-wnba-alt-data`. It fills the WNBA schedule + player crosswalks' Fox / Yahoo legs (`python -m wnba_data_build --fill-alt`: offline, fills only the null Fox / Yahoo legs (ids and names: `fox_player`, `yahoo_player_name`, ...), refuses to drop data); a crosswalk is published, committed and pushed only when its parquet changed. `-n` is a dry run into a temp tree.
