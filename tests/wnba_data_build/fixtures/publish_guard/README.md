# publish_guard fixtures

Key columns of real files these pipelines committed, read with `git show <commit>:<path>` on
2026-12-22. Rows are untouched; only the columns the check reads are kept. The four ESPN
basketball data repos carry the same copies.

| file | repo, commit, path | what it is |
|---|---|---|
| `wnba_season_stats_{before,shrunk,after}` | wehoop-wnba-data `5934934`, `cb45475`, `e866578`, `player_season_stats_2026` | 2026-09-17: 10,045 rows, then 43, then 10,055 |
| `wnba_player_box` | wehoop-wnba-data `cb45475`, `player_box_2026` | the box scores of the same day |
| `mbb_team_box_{before,lost_games}` | hoopR-mbb-data `8b6d556`, `b5d5bc1`, `team_box_2027` | 2026-11-23: 1,226 games, then 1,046 |
| `mbb_schedule` | hoopR-mbb-data `b5d5bc1`, `mbb_schedule_2027` | the schedule of the same run |
| `mbb_team_box_{with,without}_sc` | hoopR-mbb-data `8684091`, `b604d12`, `team_box_2027` | 2026-12-03: the second-chance columns gone for one run (two of the 29 kept here) |
| `nba_rosters_2026-10-{17,18}` | hoopR-nba-data `a96c25f`, `b097608`, `rosters_2027` | camp cuts: 633 rows, then 539, correct |
| `wbb_schedule_{with,without}_flag` | wehoop-wbb-data `217459f`, `150c2db`, `wbb_schedule_2027` | a column with one value, there one day and gone the next |
