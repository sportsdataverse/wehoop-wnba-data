"""The declared schemas match the real released assets.

MODELS was generated from the release-parity fixtures (plus the published
player_core / wnba_crosswalk parquets) and is kept by hand; this is the test
that notices when a build adds, drops, or retypes a column without the model
moving with it.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from wnba_data_build.config import REGISTRY
from wnba_data_build.models import MODELS, check_frame, polars_schema
from wnba_data_build.reshapers import second_chance_columns

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "released"

#: dataset -> committed release-parity fixture. player_core and the three
#: crosswalks have no committed fixture; their models were generated from the
#: published assets and are exercised structurally below.
FIXTURE_OF = {
    "pbp": "play_by_play_2026.parquet",
    "schedules": "wnba_schedule_2025.parquet",
    "shots": "shots_2025.parquet",
    "team_box": "team_box_2025.parquet",
    "player_box": "player_box_2025.parquet",
    "rosters": "rosters_2025.parquet",
    "player_season_stats": "player_season_stats_2025.parquet",
    "team_season_stats": "team_season_stats_2025.parquet",
    "standings": "standings_2025.parquet",
    "game_rosters": "game_rosters_2025.parquet",
    "officials": "officials_2025.parquet",
    "draft": "draft_2026.parquet",
}


def test_every_registry_dataset_has_a_model():
    assert set(MODELS) == set(REGISTRY)


#: sportsdataverse-py #1412: the second-chance columns the pbp / team_box / player_box builds append.
#: The committed fixtures predate them (released before the republish), so exactly these may be
#: missing; test_second_chance.py checks a built frame carries them with the declared dtypes.
SC_PENDING = {
    f"{dataset}: missing column {c!r}"
    for dataset, cols in second_chance_columns().items()
    for c in cols
}
#: Added after the fixture; test_season_rosters.py checks a build has it.
SC_PENDING |= {"rosters: missing column 'roster_source'"}
#: Added after the fixture; test_parity_pbp.py checks a build has it.
SC_PENDING |= {"pbp: missing column 'score_source'"}


@pytest.mark.parametrize("dataset", sorted(FIXTURE_OF))
def test_model_matches_released_fixture(dataset):
    frame = pl.read_parquet(FIXTURES / FIXTURE_OF[dataset])
    assert [p for p in check_frame(dataset, frame) if p not in SC_PENDING] == []


@pytest.mark.parametrize("dataset", sorted(MODELS))
def test_polars_schema_is_nonempty_and_typed(dataset):
    schema = polars_schema(dataset)
    assert len(schema) > 0
    # The class-namespace shadowing bug this guards against: a column literally
    # named `date`/`datetime` silently turned every later date annotation into
    # NoneType, which polars_schema then rendered as Utf8.
    assert all(dtype is not None for dtype in schema.dtypes())


def test_schedules_date_columns_survive_name_shadowing():
    schema = polars_schema("schedules")
    assert schema["game_date"] == pl.Date
    assert schema["game_date_time"] == pl.Datetime(time_unit="us", time_zone="America/New_York")
    assert schema["date"] == pl.Utf8  # the column actually named `date` is a string


def test_flag_only_pbp_columns_are_documented_but_not_required():
    from wnba_data_build import docs
    from wnba_data_build.models import FLAG_ONLY_COLUMNS

    cols = set(FLAG_ONLY_COLUMNS["pbp"])
    assert cols == {"order_index", "order_repair", "order_source", "v3_game_id", "v3_action_number"}
    assert not cols & set(polars_schema("pbp"))  # a flag-off frame must not be asked for them
    table = docs.column_table("pbp")
    for c in cols:
        row = next(line for line in table.splitlines() if line.startswith(f"| `{c}` |"))
        assert "SDV_PBP_EVENT_ORDER=0" in row
    g = pl.DataFrame({"order_index": ["x"]})
    assert any("flag-only 'order_index'" in p for p in check_frame("pbp", g))


def test_a_correct_flag_on_pbp_frame_passes_and_int32_widens():
    from wnba_data_build.models import FLAG_ONLY_COLUMNS

    ok = pl.DataFrame(schema=polars_schema("pbp")).with_columns(
        [pl.lit(None, dtype=d).alias(n) for n, d in FLAG_ONLY_COLUMNS["pbp"].items()]
    )
    assert check_frame("pbp", ok) == []
    # Int32 where Int64 is declared widens, exactly as it does for a required column
    assert check_frame("pbp", ok.with_columns(pl.col("order_index").cast(pl.Int32))) == []
    # a wrong type and a narrowing the other way are still refused
    assert any(
        "flag-only 'order_index'" in p
        for p in check_frame("pbp", ok.with_columns(pl.col("order_index").cast(pl.Utf8)))
    )
    assert any(
        "flag-only 'v3_game_id'" in p
        for p in check_frame("pbp", ok.with_columns(pl.col("v3_game_id").cast(pl.Int64)))
    )
