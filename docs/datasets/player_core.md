# `player_core`

In 2002 Dawn Staley (375) and Monique Ambers (56) have identity-only records from ESPN game summaries. The core archive has no Staley page and its page for 56 belongs to Yuko Oga. Missing biographical fields are left null. Jackie Stiles (378) retains her full bio name and uses the game display name.

| | |
|---|---|
| **Builder** | [`python/espn_wnba_16_player_core_creation.py`](../../python/espn_wnba_16_player_core_creation.py) |
| **Release tag** | [`espn_wnba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_core) |
| **File stem** | `player_core_{season}.{parquet,csv,rds}` |
| **Seasons built** | — |
| **Last published** | 2026-11-13 (newest release asset) |
| **Tag created** | 2026-07-17 |
| **Release assets** | 79 |

## Load it

| | |
|---|---|
| **R** | `wehoop::load_wnba_player_core()` |
| **Python** | `sportsdataverse.wnba.load_wnba_player_core()` |

## Join keys

| column | joins to |
|---|---|
| `athlete_id` | ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, `player_season_stats`, `game_rosters` and `draft` key on it. `player_crosswalk.espn_athlete_id` maps it to WNBA Stats / Fox / Yahoo player ids. |
| `current_team_id` | ESPN team id; the same id in every ESPN dataset here (joins `team_id`). |

## Automation

`.github/workflows/daily_wnba.yml` — cron 07:00 UTC in season, plus `repository_dispatch` from `wehoop-wnba-raw`. Runs `scripts/daily_wnba_data_processor.sh` (Python build, crosswalks included). Draft refreshes annually via `annual_wnba_draft.yml`; rosters additionally refresh weekly via `weekly_wnba.yml`.

## Columns

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year (the year the season ends in; WNBA seasons are single-year). |
| `athlete_id` | Int64 | ESPN athlete id for the row's player. |
| `guid` | String | ESPN GUID for the entity. |
| `uid` | String | ESPN universal id string (`s:40~l:59~...`). |
| `slug` | String | URL-safe ESPN slug for the entity. |
| `type` | String | Row type from the source feed (e.g. official assignment type). |
| `first_name` | String | First name. |
| `last_name` | String | Last name. |
| `full_name` | String | Player full name. |
| `display_name` | String | Display name for the row's entity. |
| `short_name` | String | Short name for the row's entity. |
| `height` | Float64 | Height in inches. |
| `display_height` | String | Height display string (`6' 2"`). |
| `weight` | Float64 | Weight in pounds. |
| `display_weight` | String | Weight display string (`190 lbs`). |
| `age` | Int64 | Age in years at capture time. |
| `date_of_birth` | String | Date of birth. |
| `birth_city` | String | Birth city. |
| `birth_state` | String | Birth state/province. |
| `birth_country` | String | Birth country. |
| `jersey` | String | Jersey number. |
| `position_id` | Int64 | ESPN position id. |
| `position_name` | String | Position name. |
| `position_abbreviation` | String | Position abbreviation. |
| `position_display_name` | String | Position display name. |
| `college_id` | Int64 | ESPN college/team id of the athlete's college (draft frame). |
| `current_team_id` | Int64 | ESPN team id of the athlete's current team (player_core snapshot). |
| `headshot_href` | String | Headshot URL. |
| `experience_years` | Int64 | Years of professional experience. |
| `status_id` | Int64 | ESPN game-status id. |
| `status_name` | String |  |
| `status_type` | String |  |
| `draft_year` | Int64 | Year the player was drafted. |
| `draft_round` | Int64 | Round the player was drafted in. |
| `draft_selection` | Int64 | Overall selection number of the player's draft pick. |
| `active` | Boolean | ESPN active flag. A false value can occur with positive minutes. For participation, check did_not_play and minutes in player_box. |

## Coverage

_No build manifest yet._
