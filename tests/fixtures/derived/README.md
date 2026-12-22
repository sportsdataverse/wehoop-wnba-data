# Derived-dataset fixtures

Real released files, trimmed, for `tests/wnba_data_build/test_derived_datasets.py`.
Downloaded 2026-12-22 from `sportsdataverse/sportsdataverse-data`.

| File | Release | Rows | Selection |
|---|---|---|---|
| `team_box/parquet/team_box_2023` | `espn_wnba_team_boxscores` | 524 | the whole 2023 season, the columns `basketball_team_games()` reads |
| `schedules/parquet/wnba_schedule_2023` | `espn_wnba_schedules` | 263 | the whole 2023 season, the columns `basketball_team_games()` reads, plus `status_type_name` |

The percentiles of 2023 are the same from the trimmed columns as from the released files.
