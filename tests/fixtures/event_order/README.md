# Event-order fixture

A real game, built 2026-12-04 by `wnba_data_build.reshapers.pbp_reshaper` with
`SDV_PBP_EVENT_ORDER=1` (sportsdataverse-py `5c82945c242a1ac621611c54c7b9aa13e62a6c4a`,
`helper_wnba_play_by_play(final, v3_placement=True)`) from the wehoop-wnba-raw
`wnba/json/final/<game_id>.json` payload (raw checkout at `afc8ff3fad8`). The placement read the
WNBA stats v3 release (`load_wnba_stats_pbp`) and the schedule crosswalk
(`load_wnba_schedule_crosswalk`) as published on 2026-12-04. It is one game's pbp before the
season post-processing (the second-chance flags).

| File | Game | Why |
|---|---|---|
| `wnba_pbp_401856909_placed.parquet` | 401856909 (2026) | v3-placed (`order_source == "v3_placement"`, placed order differs from ESPN's array order); its second-chance points differ between ESPN's array order (17) and `order_index` order (15). |
