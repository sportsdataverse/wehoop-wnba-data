# **wehoop-wnba-data** <a href='https://wehoop.sportsdataverse.org/'><img alt="wehoop hex logo" src='https://raw.githubusercontent.com/sportsdataverse/wehoop/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Season-level ESPN WNBA data (schedules, play-by-play, shots, box scores, rosters and more), rebuilt daily in season and read by the `wehoop` R package and `sportsdataverse` for Python.**

<!-- badges: start -->

[![daily build](https://img.shields.io/github/actions/workflow/status/sportsdataverse/wehoop-wnba-data/daily_wnba.yml?branch=main&label=daily%20build&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/daily_wnba.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/wehoop-wnba-data/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/wehoop-wnba-data/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![R and Python parity](https://img.shields.io/github/actions/workflow/status/sportsdataverse/wehoop-wnba-data/weekly_output_parity.yml?branch=main&label=R%20and%20Python%20parity&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/weekly_output_parity.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/wehoop-wnba-data?style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/wehoop-wnba-data?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/wehoop-wnba-data)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->
## **wehoop ESPN WNBA workflow diagram**

[`wehoop-wnba-raw`](https://github.com/sportsdataverse/wehoop-wnba-raw) scrapes ESPN and stores
one JSON file per game. This repository compiles those files into one table per season and
publishes them as GitHub releases on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
  graph LR;
    A[wehoop-wnba-raw]-->B[wehoop-wnba-data];
    B[wehoop-wnba-data]-->C1[espn_wnba_schedules];
    B[wehoop-wnba-data]-->C2[espn_wnba_pbp];
    B[wehoop-wnba-data]-->C3[espn_wnba_team_boxscores];
    B[wehoop-wnba-data]-->C4[espn_wnba_player_boxscores];
    B[wehoop-wnba-data]-->C5[espn_wnba_rosters];
    B[wehoop-wnba-data]-->C6[espn_wnba_game_rosters];
    B[wehoop-wnba-data]-->C7[espn_wnba_player_core];
    B[wehoop-wnba-data]-->C8[espn_wnba_player_season_stats];
    B[wehoop-wnba-data]-->C9[espn_wnba_team_season_stats];
    B[wehoop-wnba-data]-->C10[espn_wnba_standings];
    B[wehoop-wnba-data]-->C11[espn_wnba_officials];
    B[wehoop-wnba-data]-->C12[espn_wnba_shots];
    B[wehoop-wnba-data]-->C13[espn_wnba_draft];
    B[wehoop-wnba-data]-->C14[wnba_crosswalk];
```

```mermaid
flowchart TB;
    subgraph A[wehoop-wnba-raw];
        direction TB;
        A0[scripts/daily_wnba_scraper.sh]-->A1[python/espn_wnba_01_schedules_scrape.py];
        A1[python/espn_wnba_01_schedules_scrape.py]-->A2[python/espn_wnba_02_pbp_scrape.py];
        A2[python/espn_wnba_02_pbp_scrape.py]-->A3[python/espn_wnba_03_standings_scrape.py];
        A3[python/espn_wnba_03_standings_scrape.py]-->A4[python/espn_wnba_04_game_rosters_scrape.py];
        A4[python/espn_wnba_04_game_rosters_scrape.py]-->A5[python/espn_wnba_05_draft_scrape.py];
        A5[python/espn_wnba_05_draft_scrape.py]-->A6[python/espn_wnba_06_player_stats_scrape.py];
        A6[python/espn_wnba_06_player_stats_scrape.py]-->A7[python/espn_wnba_07_team_stats_scrape.py];
        A7[python/espn_wnba_07_team_stats_scrape.py]-->A8[python/espn_wnba_08_team_rosters_scrape.py];
        A8[python/espn_wnba_08_team_rosters_scrape.py]-->A9[python/espn_wnba_09_player_core_scrape.py];
        A9[python/espn_wnba_09_player_core_scrape.py]-->A10[python/espn_wnba_10_officials_scrape.py];
    end;

    subgraph B[wehoop-wnba-data];
        direction TB;
        B0[scripts/daily_wnba_data_processor.sh]-->B1[python/espn_wnba_01_pbp_creation.py];
        B1[python/espn_wnba_01_pbp_creation.py]-->B2[python/espn_wnba_02_team_box_creation.py];
        B2[python/espn_wnba_02_team_box_creation.py]-->B3[python/espn_wnba_03_player_box_creation.py];
        B3[python/espn_wnba_03_player_box_creation.py]-->B4[python/espn_wnba_04_rosters_creation.py];
        B4[python/espn_wnba_04_rosters_creation.py]-->B5[python/espn_wnba_05_player_season_stats_creation.py];
        B5[python/espn_wnba_05_player_season_stats_creation.py]-->B6[python/espn_wnba_06_team_season_stats_creation.py];
        B6[python/espn_wnba_06_team_season_stats_creation.py]-->B7[python/espn_wnba_07_standings_creation.py];
        B7[python/espn_wnba_07_standings_creation.py]-->B8[python/espn_wnba_08_draft_creation.py];
        B8[python/espn_wnba_08_draft_creation.py]-->B9[python/espn_wnba_09_game_rosters_creation.py];
        B9[python/espn_wnba_09_game_rosters_creation.py]-->B10[python/espn_wnba_10_officials_creation.py];
        B10[python/espn_wnba_10_officials_creation.py]-->B11[python/espn_wnba_11_team_crosswalk_creation.py];
        B11[python/espn_wnba_11_team_crosswalk_creation.py]-->B12[python/espn_wnba_12_schedule_crosswalk_creation.py];
        B12[python/espn_wnba_12_schedule_crosswalk_creation.py]-->B13[python/espn_wnba_13_player_crosswalk_creation.py];
        B13[python/espn_wnba_13_player_crosswalk_creation.py]-->B14[python/espn_wnba_14_schedules_creation.py];
        B14[python/espn_wnba_14_schedules_creation.py]-->B15[python/espn_wnba_15_shots_creation.py];
        B15[python/espn_wnba_15_shots_creation.py]-->B16[python/espn_wnba_16_player_core_creation.py];
        B16[python/espn_wnba_16_player_core_creation.py]-->B17[python/espn_wnba_17_percentiles_creation.py];
    end;

    subgraph C[sportsdataverse-data Releases];
        direction TB;
        C1[espn_wnba_schedules];
        C2[espn_wnba_pbp];
        C3[espn_wnba_team_boxscores];
        C4[espn_wnba_player_boxscores];
        C5[espn_wnba_rosters];
        C6[espn_wnba_game_rosters];
        C7[espn_wnba_player_core];
        C8[espn_wnba_player_season_stats];
        C9[espn_wnba_team_season_stats];
        C10[espn_wnba_standings];
        C11[espn_wnba_officials];
        C12[espn_wnba_shots];
        C13[espn_wnba_draft];
        C14[wnba_crosswalk];
    end;

    A-->B;
    B-->C;
```

`scripts/daily_wnba_scraper.sh` and `scripts/daily_wnba_data_processor.sh` are the
daily drivers (the `00` role); stage numbers are intended build order, not run order.
`scripts/annual_wnba_draft_scraper.sh` covers the mid-April draft the daily cron window misses.

## **What it produces**

Each release holds one file per season, as `parquet`, `csv` and `rds`. The `parquet` files are also
committed here under `wnba/<dataset>/`. A season is the calendar year it is played in.

| Release tag | What it holds | Seasons | R | Python |
|---|---|---|---|---|
| [`espn_wnba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_schedules) | One row per game | 1997 to current | `load_wnba_schedule()` | `load_wnba_schedule()` |
| [`espn_wnba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_pbp) | One row per play | 2002 to current | `load_wnba_pbp()` | `load_wnba_pbp()` |
| [`espn_wnba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_shots) | The shooting plays from the play-by-play | 2002 to current | `load_wnba_shots()` | `load_wnba_shots()` |
| [`espn_wnba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_boxscores) | One row per team per game | 2003 to current | `load_wnba_team_box()` | `load_wnba_team_boxscore()` |
| [`espn_wnba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_boxscores) | One row per player per game | 2002 to current | `load_wnba_player_box()` | `load_wnba_player_boxscore()` |
| [`espn_wnba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_rosters) | One row per rostered player per game | 2002 to current | `load_wnba_game_rosters()` | `load_wnba_game_rosters()` |
| [`espn_wnba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_officials) | Officials assigned to each game | 2003 to current | `load_wnba_officials()` | `load_wnba_officials()` |
| [`espn_wnba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_rosters) | Season rosters | 2024 to current | `load_wnba_rosters()` | `load_wnba_rosters()` |
| [`espn_wnba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_core) | Player profile records | 2002 to current | `load_wnba_player_core()` | `load_wnba_player_core()` |
| [`espn_wnba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_season_stats) | Player season statistics | 1997 to current | `load_wnba_player_stats()` | `load_wnba_player_season_stats()` |
| [`espn_wnba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_season_stats) | Team season statistics | 1997 to current | `load_wnba_team_stats()` | `load_wnba_team_season_stats()` |
| [`espn_wnba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_standings) | Season standings | 2002 to current | `load_wnba_standings()` | `load_wnba_standings()` |
| [`espn_wnba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_draft) | Draft picks, updated each April | 2018 to current | `load_wnba_draft()` | `load_wnba_draft()` |
| [`wnba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | Team, schedule and player ids matched across sources | 2002 to current | `load_wnba_team_crosswalk()`, `load_wnba_schedule_crosswalk()`, `load_wnba_player_crosswalk()` | `load_wnba_team_crosswalk()`, `load_wnba_schedule_crosswalk()`, `load_wnba_player_crosswalk()` |

Women's college basketball has the same releases, built by
[`wehoop-wbb-data`](https://github.com/sportsdataverse/wehoop-wbb-data): [schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_schedules) · [play-by-play](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_pbp) · [team box scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_team_boxscores) · [player box scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_player_boxscores).

### Datasets

The columns of every dataset are listed in [`docs/datasets/`](docs/datasets/).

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

## **Usage**

### Load the data

In R:

```r
library(wehoop)

pbp <- load_wnba_pbp(seasons = 2026)
player_box <- load_wnba_player_box(seasons = 2024:2026)
```

In Python:

```python
from sportsdataverse.wnba import load_wnba_pbp

pbp = load_wnba_pbp(seasons=[2026])
```

### Rebuild it

| Command | What it does |
|---|---|
| `bash scripts/daily_wnba_data_processor.sh -s 2026 -e 2026` | Builds every daily dataset for the season range, **publishes the releases** and commits the files |
| `python -m wnba_data_build --dataset pbp -s 2026 -e 2026` (from `python/`) | Builds one dataset locally. It uploads only with `--publish`; `--dry-run` prints what would be uploaded |
| `bash scripts/cron_crosswalks.sh -s 2026 -n` | Dry run of the crosswalk build. Without `-n` it publishes |
| `bash ops/output_parity.sh -d pbp -s 2025` | Builds one season with both R and Python in temporary folders and compares the values |

- **Reprocess or recreate:** the processor always rebuilds a season from the stored JSON, read
  over HTTP from `wehoop-wnba-raw`. It never calls ESPN. Set `WEHOOP_WNBA_RAW_ROOT` to read a
  local checkout. To fetch a game again, run the scraper in `wehoop-wnba-raw`.
- **Python builds the data.** `-l R` runs the older R stages as a fallback.
- **The R stages publish when they run** and have no dry-run option. To look at one's output
  safely, run it through `ops/_r_no_publish.R`.
- **A publish is refused when a rebuilt file lost data**, for example rows, columns or finished
  games. If the loss is intended, tick `skip_publish_guard` when running `daily_wnba.yml` by
  hand, or set `SDV_SKIP_PUBLISH_GUARD=1`.
- **Two datasets run apart from the daily job:** the draft (each April) and the crosswalks,
  which need WNBA Stats data that GitHub's runners cannot reach.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
wehoop-wnba-data/
├── R/   # R pipeline stages and publish toolchain
│   ├── espn_wnba_01_pbp_creation.R
│   ├── espn_wnba_02_team_box_creation.R
│   ├── espn_wnba_03_player_box_creation.R
│   ├── espn_wnba_04_rosters_creation.R
│   ├── espn_wnba_05_player_season_stats_creation.R
│   ├── espn_wnba_06_team_season_stats_creation.R
│   ├── espn_wnba_07_standings_creation.R
│   ├── espn_wnba_08_draft_creation.R
│   ├── espn_wnba_09_game_rosters_creation.R
│   ├── espn_wnba_10_officials_creation.R
│   ├── espn_wnba_16_player_core_creation.R
│   ├── manifest_upload_helper.R
│   ├── raw_download_helper.R
│   ├── minify_json_folders.R
│   ├── run_summary.R
│   ├── wnba_11_team_crosswalk_creation.R
│   ├── wnba_12_schedule_crosswalk_creation.R
│   └── wnba_13_player_crosswalk_creation.R
├── docs/   # explainers, model reports and dataset docs
│   └── datasets/
├── logs/   # per-run logs (gitignored where large)
├── ops/   # cron definitions and runbooks
│   ├── init/
│   ├── _r_no_publish.R
│   └── output_parity.sh
├── python/   # Python pipeline stages, numbered in build order
│   ├── wnba_data_build/
│   ├── espn_wnba_01_pbp_creation.py
│   ├── espn_wnba_02_team_box_creation.py
│   ├── espn_wnba_03_player_box_creation.py
│   ├── espn_wnba_04_rosters_creation.py
│   ├── espn_wnba_05_player_season_stats_creation.py
│   ├── espn_wnba_06_team_season_stats_creation.py
│   ├── espn_wnba_07_standings_creation.py
│   ├── espn_wnba_08_draft_creation.py
│   ├── espn_wnba_09_game_rosters_creation.py
│   ├── espn_wnba_10_officials_creation.py
│   ├── espn_wnba_11_team_crosswalk_creation.py
│   ├── espn_wnba_12_schedule_crosswalk_creation.py
│   ├── espn_wnba_13_player_crosswalk_creation.py
│   ├── espn_wnba_14_schedules_creation.py
│   ├── espn_wnba_15_shots_creation.py
│   ├── espn_wnba_16_player_core_creation.py
│   └── espn_wnba_17_percentiles_creation.py
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── cron_alt_fill.sh
│   ├── cron_crosswalks.sh
│   ├── daily_wnba_R_processor.sh
│   └── daily_wnba_data_processor.sh
├── tests/   # test suite
│   ├── fixtures/
│   ├── wnba_data_build/
│   ├── __init__.py
│   ├── test_daily_processor_modes.py
│   ├── test_daily_processor_pbp_skip.py
│   ├── test_daily_processor_r_chain.py
│   ├── test_output_parity_harness.py
│   ├── test_r_player_season_stats.py
│   ├── test_r_python_parity.py
│   ├── test_r_upload_gate.py
│   └── test_raw_download_helper_r.py
├── themes/   # plot themes
└── wnba/
    ├── crosswalk/
    ├── draft/
    ├── game_rosters/
    ├── officials/
    ├── pbp/
    ├── player_box/
    ├── player_core/
    ├── player_season_stats/
    └── … 6 more
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| [Dataset docs (column-level, generated)](docs/datasets/) | 17 files, one per item | 2026-12-22 |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![annual_wnba_draft.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/annual_wnba_draft.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/annual_wnba_draft.yml) | day 15 08:00 UTC in Apr; day 16 08:00 UTC in Apr | 2026-12-05 |
| [![daily_wnba.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/daily_wnba.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/daily_wnba.yml) | daily 14:00 UTC in May-Oct | 2026-12-15 |
| [![orphan_scripts.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/orphan_scripts.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/orphan_scripts.yml) | on push / PR / dispatch | 2026-12-22 |
| [![tests.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/tests.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/tests.yml) | on push / PR / dispatch | 2026-12-22 |
| [![weekly_output_parity.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/weekly_output_parity.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/weekly_output_parity.yml) | Mondays 09:00 UTC | 2026-12-22 |
| [![weekly_wnba.yml](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/weekly_wnba.yml/badge.svg)](https://github.com/sportsdataverse/wehoop-wnba-data/actions/workflows/weekly_wnba.yml) | Sundays 06:00 UTC | 2026-12-20 |

| release tag | assets | size | last publish |
|---|---:|---:|---|
| [`espn_wnba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_schedules) | 100 | 37.6 MB | 2026-11-13 |
| [`espn_wnba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_pbp) | 79 | 2,030.9 MB | 2026-12-12 |
| [`espn_wnba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_shots) | 80 | 140.9 MB | 2026-12-12 |
| [`espn_wnba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_boxscores) | 76 | 8.1 MB | 2026-12-11 |
| [`espn_wnba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_boxscores) | 79 | 67.2 MB | 2026-12-11 |
| [`espn_wnba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_rosters) | 80 | 29.1 MB | 2026-11-13 |
| [`espn_wnba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_officials) | 77 | 1.5 MB | 2026-11-22 |
| [`espn_wnba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_rosters) | 14 | 0.4 MB | 2026-12-20 |
| [`espn_wnba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_core) | 79 | 2.3 MB | 2026-11-13 |
| [`espn_wnba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_season_stats) | 95 | 39.4 MB | 2026-11-30 |
| [`espn_wnba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_season_stats) | 95 | 4.0 MB | 2026-11-13 |
| [`espn_wnba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_standings) | 80 | 1.9 MB | 2026-11-13 |
| [`espn_wnba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_draft) | 32 | 0.2 MB | 2026-11-13 |
| [`wnba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | 232 | 2.5 MB | 2026-12-06 |

<!-- END GENERATED: status -->

## **Consumers**

The packages that read what this repo produces:

- **R:** [`wehoop`](https://wehoop.sportsdataverse.org/)
- **Python:** [`sportsdataverse.wnba`](https://py.sportsdataverse.org/)

Related repositories:

- [wehoop-wbb-raw repository (source: ESPN)](https://github.com/sportsdataverse/wehoop-wbb-raw)
- [wehoop-wbb-data repository (source: ESPN)](https://github.com/sportsdataverse/wehoop-wbb-data)
- [wehoop-wnba-raw repository (source: ESPN)](https://github.com/sportsdataverse/wehoop-wnba-raw)
- [wehoop-wnba-stats-raw repository (source: WNBA Stats)](https://github.com/sportsdataverse/wehoop-wnba-stats-raw)
- [wehoop-wnba-stats-data repository (source: WNBA Stats)](https://github.com/sportsdataverse/wehoop-wnba-stats-data)
- [ncaa-wbb-hoops-raw repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-wbb-hoops-raw)
- [ncaa-wbb-hoops-data repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-wbb-hoops-data)
- [hoopR-nba-data repository (sibling league: NBA, source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-data)

## **Stage inventory**

Every numbered pipeline stage in `python/` (auto-listed; run subsets with the `scripts/*.sh` drivers by number or name):

- `python/espn_wnba_01_pbp_creation.py`
- `python/espn_wnba_02_team_box_creation.py`
- `python/espn_wnba_03_player_box_creation.py`
- `python/espn_wnba_04_rosters_creation.py`
- `python/espn_wnba_05_player_season_stats_creation.py`
- `python/espn_wnba_06_team_season_stats_creation.py`
- `python/espn_wnba_07_standings_creation.py`
- `python/espn_wnba_08_draft_creation.py`
- `python/espn_wnba_09_game_rosters_creation.py`
- `python/espn_wnba_10_officials_creation.py`
- `python/espn_wnba_11_team_crosswalk_creation.py`
- `python/espn_wnba_12_schedule_crosswalk_creation.py`
- `python/espn_wnba_13_player_crosswalk_creation.py`
- `python/espn_wnba_14_schedules_creation.py`
- `python/espn_wnba_15_shots_creation.py`
- `python/espn_wnba_16_player_core_creation.py`
- `python/espn_wnba_17_percentiles_creation.py`

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/):** `uv sync --frozen --dev`.
- **Checks to run before a pull request**, the same ones `tests.yml` runs:

  ```sh
  uv run --no-sync pytest -q
  uv run --no-sync ruff check python tests
  uv run --no-sync python -m wnba_data_build.docs --check --no-live
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` uploads to `sportsdataverse-data`; the built-in
  `GITHUB_TOKEN` commits to this repository. Outside Actions, `gh` reads `GH_TOKEN` and the R
  stages read `GITHUB_PAT`.
- **The dataset table above is generated** by `python -m wnba_data_build.docs`. Don't edit it by hand.
- Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md).

## **The SportsDataverse**

`wehoop-wnba-data` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It builds the WNBA data that `wehoop` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow [wehoop](https://x.com/wehoop) and the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/wehoop?color=blue&label=%40wehoop&logo=x&style=for-the-badge)](https://x.com/wehoop)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/wehoop-wnba-data.svg?color=eee&logo=github&style=for-the-badge&label=Star%20wehoop--wnba--data&maxAge=2592000)](https://github.com/sportsdataverse/wehoop-wnba-data)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

- [Geoffery Hutchinson](https://x.com/hutchngo)
  <a href="https://x.com/hutchngo" target="blank"><img src="https://img.shields.io/twitter/follow/hutchngo?color=blue&label=%40hutchngo&logo=x&style=for-the-badge" alt="@hutchngo" /></a>
  <a href="https://github.com/hutchngo" target="blank"><img src="https://img.shields.io/github/followers/hutchngo?color=eee&logo=Github&style=for-the-badge" alt="@hutchngo" /></a>

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{wehoop_wnba_data,
  author = {Gilani, Saiem and Hutchinson, Geoffery},
  title = {wehoop-wnba-data: ESPN WNBA data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/wehoop-wnba-data},
  year = {2023}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
