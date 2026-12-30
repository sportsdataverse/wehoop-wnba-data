# Test fixtures — provenance

Real captures only. Nothing here is synthetic.

## `raw/` — inputs (mirror of `wehoop-wnba-raw`)

Byte-for-byte copies of files from
<https://github.com/sportsdataverse/wehoop-wnba-raw>, retaining the upstream
`wnba/<dataset>/...` layout so `raw_root=tests/fixtures/raw` is a drop-in for a
real checkout. Captured 2026-07-12.

| Path | Contents |
|---|---|
| `wnba/json/final/{401820325,401736112,401736113}.json` | 2025 games |
| `wnba/json/final/{401856890,401856891,401856892}.json` | 2026 games |
| `wnba/game_rosters/json/*.json`, `wnba/officials/json/*.json` | sidecars for the three 2025 games |
| `wnba/team_rosters/json/2025/{3,5}.json`, `wnba/team_stats/json/2025/{3,5}.json` | two teams |
| `wnba/player_season_stats/json/2025/{924,2529047,2955898,3058893,3142055}.json` | five athletes of those teams |
| `wnba/standings/json/2025.json`, `wnba/draft/json/2026.json` | whole-season payloads |
| `wnba/schedules/parquet/wnba_schedule_{2025,2026}.parquet` | **trimmed** to the three fixture games of each season (the only edit to any raw file — a row filter, no column or value changes) |
| `wnba/schedules/parquet/wnba_schedule_{1997,2001}.parquet` | **trimmed** to 3 and 20 games (captured 2026-12-30): games ESPN never closed, one it left at a partway score, the 2001 All-Star game and a listing nobody played |
| `wnba/json/final/250603003.json` + `wnba/schedules/parquet/wnba_schedule_2005.parquet` | 2005 game NYL @ TUL (captured 2026-10-18); schedule **trimmed** to that one game. The 2005 raw schedule has no records/linescores columns (2002-2022 raw schedules predate them) |

The `json/final/*.json` payloads are the *processed* sdv-py vintage the raw repo
actually commits (flat dotted play keys, engineered features baked in), not the
untouched ESPN summary — that is what the R producer reads, so it is what we
read.

## `early_finals/` — WNBA Stats finals

`wnba_stats_schedule_{1997,2001}.parquet`: rows of the published `wnba_stats_schedules` release (read 2026-12-30) on the
dates of the trimmed 1997 and 2001 schedules above. A row filter only.

## `released/` — oracles (the R producer's published output)

The published `sportsdataverse-data` release assets, downloaded from the release
CDN on 2026-07-12 and **pre-filtered to the fixture games/teams/athletes above**
(a row filter only — no column, dtype, or value changes). These are the
golden masters the parity tests assert against: they are what the R pipeline
actually shipped, so matching them is the definition of a correct port.

| File | Tag | Rows × cols | Filter |
|---|---|---|---|
| `play_by_play_2025.parquet` | `espn_wnba_pbp` | 1235 × 64 | 3 games |
| `play_by_play_2026.parquet` | `espn_wnba_pbp` | 1350 × 64 | 3 games |
| `shots_2025.parquet` | `espn_wnba_shots` | 554 × 15 | 3 games |
| `team_box_2025.parquet` | `espn_wnba_team_boxscores` | 6 × 57 | 3 games |
| `player_box_2025.parquet` | `espn_wnba_player_boxscores` | 68 × 57 | 3 games |
| `wnba_schedule_2025.parquet` | `espn_wnba_schedules` | 3 × 77 | 3 games |
| `game_rosters_2025.parquet` | `espn_wnba_game_rosters` | 68 × 22 | 3 games |
| `officials_2025.parquet` | `espn_wnba_officials` | 10 × 11 | 3 games |
| `rosters_2025.parquet` | `espn_wnba_rosters` | 27 × 36 | teams 3, 5 |
| `team_season_stats_2025.parquet` | `espn_wnba_team_season_stats` | 90 × 16 | teams 3, 5 |
| `player_season_stats_2025.parquet` | `espn_wnba_player_season_stats` | 215 × 16 | 5 athletes |
| `standings_2025.parquet` | `espn_wnba_standings` | 299 × 24 | none (full asset) |
| `draft_2026.parquet` | R script output, see below | 45 × 35 | none |

`standings` and `draft` build from a single whole-season payload, so their
oracles need no filtering. The `draft` oracle is `R/espn_wnba_08_draft_creation.R`
run on `raw/wnba/draft/json/2026.json` with its publisher stubbed (2026-12-22), not
the published asset: that one was built with prospects joined by rank and has null
team and college columns.

Re-fetch an asset with:

```sh
curl -L -o <file> \
  https://github.com/sportsdataverse/sportsdataverse-data/releases/download/<tag>/<file>
```

(Use the release CDN, not the `gh` API — the API rate-limits on a full re-pull.)

## `second_chance/` — one released game, hand-counted

`second_chance_401620350_{pbp,team_box,player_box}.parquet`: game 401620350 (2024, team 9 vs team 19),
a row filter on the committed `wnba/{pbp,team_box,player_box}/parquet/*_2024.parquet` (no column or value
changes; sliced 2026-11-30). Its expected second-chance values are the hand counts in sportsdataverse-py
`tests/fixtures/second_chance/hand_counts.yaml` (`wnba_401620350`), counted play by play from the text
independently of the code. Read by `tests/wnba_data_build/test_second_chance.py`.

## `season_rosters/` — past-season rosters

Row filters on released files (no column or value changes), downloaded from the release CDN on 2026-12-21
(2005 on 2026-12-22) and written to the same `<dataset>/parquet/` layout as `wnba/`, so the directory works as `base`.
Read by `tests/wnba_data_build/test_season_rosters.py`.

| File | Tag | Rows × cols | Filter |
|---|---|---|---|
| `game_rosters_2005.parquet` | `espn_wnba_game_rosters` | 1647 × 22 | teams 3, 4, 5, 17 (games 250521017 and 250717003 carry 22 players of earlier squads; three games have no box score) |
| `player_box_2005.parquet` | `espn_wnba_player_boxscores` | 1592 × 67 | same teams |
| `player_core_2005.parquet` | `espn_wnba_player_core` | 65 × 36 | those teams' players |
| `game_rosters_2025.parquet` | `espn_wnba_game_rosters` | 1658 × 22 | teams 3, 5, 129689, 131246, 131247 (the last two are the All-Star sides) |
| `player_box_2025.parquet` | `espn_wnba_player_boxscores` | 1658 × 68 | same teams |
| `player_core_2025.parquet` | `espn_wnba_player_core` | 75 × 36 | those teams' players |
| `game_rosters_2026.parquet` | `espn_wnba_game_rosters` | 1141 × 22 | teams 3, 5 |
| `player_box_2026.parquet` | `espn_wnba_player_boxscores` | 1141 × 68 | teams 3, 5 |
| `player_core_2026.parquet` | `espn_wnba_player_core` | 36 × 36 | those teams' players |
| `rosters_2026.parquet` | `espn_wnba_rosters` | 30 × 36 | teams 3, 5 |

The raw captures under `raw/wnba/team_rosters/json/2025` and the released `rosters_2025.parquet` were taken in
May 2026: their players are the 2026 rosters (`season.year` in each payload says so). The parity test therefore
builds them as season 2026.
