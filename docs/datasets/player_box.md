# `player_box`

| | |
|---|---|
| **Builder** | [`python/espn_wnba_03_player_box_creation.py`](../../python/espn_wnba_03_player_box_creation.py) |
| **Release tag** | [`espn_wnba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_boxscores) |
| **File stem** | `player_box_{season}.{parquet,csv,rds}` |
| **Seasons built** | — |
| **Last published** | 2026-12-23 (newest release asset) |
| **Tag created** | 2023-03-30 |
| **Release assets** | 79 |

## Load it

| | |
|---|---|
| **R** | `wehoop::load_wnba_player_box()` |
| **Python** | `sportsdataverse.wnba.load_wnba_player_boxscore()` |

## Join keys

| column | joins to |
|---|---|
| `game_id` | ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, `player_box`, `game_rosters` and `officials` key on it. `schedule_crosswalk.espn_game_id` maps it to WNBA Stats / Fox / Yahoo game ids. |
| `athlete_id` | ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, `player_season_stats`, `game_rosters` and `draft` key on it. `player_crosswalk.espn_athlete_id` maps it to WNBA Stats / Fox / Yahoo player ids. |
| `team_id` | ESPN team id. Shared by every ESPN dataset here; `team_crosswalk.espn_team_id` maps it to WNBA Stats / Fox / Yahoo team ids. |
| `opponent_team_id` | ESPN team id; the same id in every ESPN dataset here (joins `team_id`). |

## Automation

`.github/workflows/daily_wnba.yml` — cron 07:00 UTC in season, plus `repository_dispatch` from `wehoop-wnba-raw`. Runs `scripts/daily_wnba_data_processor.sh` (Python build, crosswalks included). Draft refreshes annually via `annual_wnba_draft.yml`; rosters additionally refresh weekly via `weekly_wnba.yml`.

## Columns

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id (Int64 canonical join key across pbp, box, rosters, officials). |
| `season` | Int64 | Season year (the year the season ends in; WNBA seasons are single-year). |
| `season_type` | Int64 | ESPN season type (2 regular season, 3 postseason). |
| `game_date` | Date | Game date (America/New_York). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game tip-off datetime (America/New_York). |
| `athlete_id` | Int64 | ESPN athlete id for the row's player. |
| `athlete_display_name` | String | Player display name. |
| `team_id` | Int64 | ESPN team id for the row's team. |
| `team_name` | String | Team nickname. |
| `team_location` | String | Team market/location. |
| `team_short_display_name` | String | Team short display name. |
| `minutes` | Float64 | Minutes played. |
| `field_goals_made` | Int64 | Field goals made. |
| `field_goals_attempted` | Int64 | Field goals attempted. |
| `three_point_field_goals_made` | Int64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Int64 | Three-point field goals attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists. |
| `steals` | Int64 | Steals. |
| `blocks` | Int64 | Blocked shots. |
| `turnovers` | Int64 | Turnovers. |
| `fouls` | Int64 | Personal fouls. |
| `plus_minus` | String | Plus-minus while on the floor. |
| `points` | Int64 | Points scored. |
| `starter` | Boolean | True when the player started the game. |
| `ejected` | Boolean | True when the player was ejected. |
| `did_not_play` | Boolean | True when the player was on the roster but did not play. |
| `reason` | String | Reason string attached to the row (e.g. DNP reason). |
| `active` | Boolean | ESPN active flag. A false value can occur with positive minutes. For participation, check did_not_play and minutes in player_box. |
| `athlete_jersey` | String | Player jersey number. |
| `athlete_short_name` | String | Player short name (`F. Lastname`). |
| `athlete_headshot_href` | String | Player headshot URL. |
| `athlete_position_name` | String | Player position name. |
| `athlete_position_abbreviation` | String | Player position abbreviation. |
| `team_display_name` | String | Team full display name. |
| `team_uid` | String | ESPN universal id string for the team. |
| `team_slug` | String | URL-safe ESPN slug for the team. |
| `team_logo` | String | Team logo URL. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_color` | String | Team primary color (hex). |
| `team_alternate_color` | String | Team alternate color (hex). |
| `home_away` | String | Whether the row team was home or away. |
| `team_winner` | Boolean | True when the row team won the game. |
| `team_score` | Int64 | Row team's score after the play (or team total in box frames). |
| `opponent_team_id` | Int64 | ESPN team id of the opposing team. |
| `opponent_team_name` | String | Opponent team nickname. |
| `opponent_team_location` | String | Opponent team market/location. |
| `opponent_team_display_name` | String | Opponent team full display name. |
| `opponent_team_abbreviation` | String | Opponent team abbreviation. |
| `opponent_team_logo` | String | Opponent logo URL. |
| `opponent_team_color` | String | Opponent primary color (hex). |
| `opponent_team_alternate_color` | String | Opponent alternate color (hex). |
| `opponent_team_score` | Int64 | Opponent final score. |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). Null on a game without play-by-play. |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | Second-chance points. Team box: from the running score, the rise of the offense's highest score so far on each play after its first offensive rebound, to the end of the possession (the basketball game story's second_chance_points). Player box: sc_fg_pts + sc_ft_pts. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made. |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |

## Coverage

_No build manifest yet._
