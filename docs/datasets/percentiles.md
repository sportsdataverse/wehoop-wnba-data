# `percentiles`

The 1st to 99th percentile of team-game rates in a season, one row per percentile. Each column is ranked on its own, so a row is not one team's game. For turnover rate, low is good. Seasons from 2004. The All-Star games and the Commissioner's Cup final are left out.

| | |
|---|---|
| **Builder** | [`python/espn_wnba_17_percentiles_creation.py`](../../python/espn_wnba_17_percentiles_creation.py) |
| **Release tag** | [`espn_wnba_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_percentiles) |
| **File stem** | `percentiles_{season}.{parquet,csv,rds}` |
| **Seasons built** | — |
| **Last published** | 2026-12-22 (newest release asset) |
| **Tag created** | 2026-12-22 |
| **Release assets** | 73 |

## Load it

| | |
|---|---|
| **R** | `wehoop::load_wnba_percentiles()` |
| **Python** | `sportsdataverse.wnba.load_wnba_percentiles()` |

These loaders are in the GitHub versions of wehoop and sportsdataverse; they reach CRAN and PyPI with the next releases.

## Join keys

_No id columns._

## Automation

`.github/workflows/daily_wnba.yml` — the daily `-l python` run builds and publishes this dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. `scripts/daily_wnba_data_processor.sh -l derived` (the workflow's `derived_only` input) builds and publishes past seasons. There is no R version.

## Columns

| col_name | type | description |
|---|---|---|
| `pctile` | Float64 | Rung of the ladder, 0.01 to 0.99. Every other cell is the value at that quantile of the season's team-games. |
| `pts` | Float64 | Points scored by a team in a game. |
| `possessions` | Float64 | Estimated possessions in the game. |
| `pace` | Float64 | Possessions per 40 minutes. |
| `off_rtg` | Float64 | Points scored per 100 possessions. |
| `net_rtg` | Float64 | Points scored minus points allowed, per 100 possessions. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction, (FGM + 0.5 * 3PM) / FGA. |
| `ts_pct` | Float64 | True-shooting percentage as a fraction, points / (2 * (FGA + 0.44 * FTA)). |
| `fg_pct` | Float64 | Field-goal percentage as a fraction. |
| `fg2_pct` | Float64 | Two-point field-goal percentage as a fraction. |
| `fg3_pct` | Float64 | Three-point field-goal percentage as a fraction. |
| `ft_pct` | Float64 | Free-throw percentage as a fraction. |
| `fg3a_rate` | Float64 | Share of field-goal attempts that were threes. |
| `ft_rate` | Float64 | Free-throw attempts per field-goal attempt. |
| `tov_pct` | Float64 | Share of plays ending in a turnover. A high rung is a turnover-prone game, not a good one. |
| `orb_pct` | Float64 | Share of available offensive rebounds the team took. |
| `drb_pct` | Float64 | Share of available defensive rebounds the team took. |
| `ast_pct` | Float64 | Assists per made field goal. |
| `stl_pct` | Float64 | Steals per opponent possession. |
| `blk_pct` | Float64 | Blocks per opponent two-point attempt. |
| `reb` | Float64 | Offensive plus defensive rebounds by a team in a game. Team rebounds are left out: ESPN counts them in some seasons only. |
| `ast` | Float64 | Assists by a team in a game. |
| `stl` | Float64 | Steals by a team in a game. |
| `blk` | Float64 | Blocks by a team in a game. |
| `tov` | Float64 | Turnovers by a team in a game. |
| `season` | Int64 | Season year (the year the season ends in; WNBA seasons are single-year). |
| `team_games` | Int64 | Regular-season and playoff team-games the ladder ranks. ESPN has no box score for about one game in ten of 2004. |

## Coverage

_No build manifest yet._
