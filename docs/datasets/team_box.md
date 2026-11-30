# `team_box`

| | |
|---|---|
| **Builder** | [`python/espn_wnba_02_team_box_creation.py`](../../python/espn_wnba_02_team_box_creation.py) |
| **Release tag** | [`espn_wnba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_boxscores) |
| **File stem** | `team_box_{season}.{parquet,csv,rds}` |
| **Seasons built** | — |
| **Last published** | 2026-11-30 (newest release asset) |
| **Tag created** | 2023-03-30 |
| **Release assets** | 76 |

## Load it

| | |
|---|---|
| **R** | `wehoop::load_wnba_team_box()` |
| **Python** | `sportsdataverse.wnba.load_wnba_team_boxscore()` |

## Join keys

| column | joins to |
|---|---|
| `game_id` | ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, `player_box`, `game_rosters` and `officials` key on it. `schedule_crosswalk.espn_game_id` maps it to WNBA Stats / Fox / Yahoo game ids. |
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
| `team_id` | Int64 | ESPN team id for the row's team. |
| `team_uid` | String | ESPN universal id string for the team. |
| `team_slug` | String | URL-safe ESPN slug for the team. |
| `team_location` | String | Team market/location. |
| `team_name` | String | Team nickname. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team full display name. |
| `team_short_display_name` | String | Team short display name. |
| `team_color` | String | Team primary color (hex). |
| `team_alternate_color` | String | Team alternate color (hex). |
| `team_logo` | String | Team logo URL. |
| `team_home_away` | String | Whether the row team was home or away. |
| `team_score` | Int64 | Row team's score after the play (or team total in box frames). |
| `team_winner` | Boolean | True when the row team won the game. |
| `assists` | Int64 | Assists. |
| `blocks` | Int64 | Blocked shots. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `fast_break_points` | String | Fast-break points. |
| `field_goal_pct` | Float64 | Field goal percentage. |
| `field_goals_made` | Int64 | Field goals made. |
| `field_goals_attempted` | Int64 | Field goals attempted. |
| `flagrant_fouls` | Int64 | Flagrant fouls. |
| `fouls` | Int64 | Personal fouls. |
| `free_throw_pct` | Float64 | Free throw percentage. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `largest_lead` | String | Largest lead held. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `points_in_paint` | String | Points in the paint. |
| `steals` | Int64 | Steals. |
| `team_turnovers` | Int64 | Team (non-individual) turnovers. |
| `technical_fouls` | Int64 | Technical fouls. |
| `three_point_field_goal_pct` | Float64 | Three-point field goal percentage. |
| `three_point_field_goals_made` | Int64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Int64 | Three-point field goals attempted. |
| `total_rebounds` | Int64 | Total rebounds. |
| `total_technical_fouls` | Int64 | Team plus individual technical fouls. |
| `total_turnovers` | Int64 | Team plus individual turnovers. |
| `turnover_points` | String | Points scored off opponent turnovers. |
| `turnovers` | Int64 | Turnovers. |
| `opponent_team_id` | Int64 | ESPN team id of the opposing team. |
| `opponent_team_uid` | String | Opponent ESPN universal id. |
| `opponent_team_slug` | String | Opponent URL-safe slug. |
| `opponent_team_location` | String | Opponent team market/location. |
| `opponent_team_name` | String | Opponent team nickname. |
| `opponent_team_abbreviation` | String | Opponent team abbreviation. |
| `opponent_team_display_name` | String | Opponent team full display name. |
| `opponent_team_short_display_name` | String | Opponent team short display name. |
| `opponent_team_color` | String | Opponent primary color (hex). |
| `opponent_team_alternate_color` | String | Opponent alternate color (hex). |
| `opponent_team_logo` | String | Opponent logo URL. |
| `opponent_team_score` | Int64 | Opponent final score. |
| `sc_poss` | Int64 | Possessions with an offensive rebound. Null on a game without play-by-play. |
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
| `sc_pts_unattributed` | Int64 | sc_pts - sc_fg_pts - sc_ft_pts: 0 unless the feed's running score and its plays disagree (a stale or corrected score row). |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |
| `sc_fg3_pct` | Float64 | sc_fg3m / sc_fg3a; null without an attempt. |
| `sc_ft_pct` | Float64 | sc_ftm / sc_fta; null without an attempt. |
| `sc_ppp` | Float64 | Second-chance points per second-chance possession, sc_pts / sc_poss; null without one. |
| `opp_sc_poss` | Int64 | The opponent's sc_poss. |
| `opp_sc_fga` | Int64 | The opponent's sc_fga. |
| `opp_sc_fgm` | Int64 | The opponent's sc_fgm. |
| `opp_sc_fg3a` | Int64 | The opponent's sc_fg3a. |
| `opp_sc_fg3m` | Int64 | The opponent's sc_fg3m. |
| `opp_sc_fta` | Int64 | The opponent's sc_fta. |
| `opp_sc_ftm` | Int64 | The opponent's sc_ftm. |
| `opp_sc_fg_pts` | Int64 | The opponent's sc_fg_pts. |
| `opp_sc_ft_pts` | Int64 | The opponent's sc_ft_pts. |
| `opp_sc_pts` | Int64 | The opponent's sc_pts. |
| `opp_sc_ast` | Int64 | The opponent's sc_ast. |
| `opp_sc_fg_pct` | Float64 | The opponent's sc_fg_pct. |
| `opp_sc_ppp` | Float64 | The opponent's sc_ppp. |

## Coverage

_No build manifest yet._
