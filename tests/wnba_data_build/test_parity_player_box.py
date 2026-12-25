"""Parity: Python player_box vs the R-released parquet oracle.

Port provenance: ``wehoop:::helper_espn_wnba_player_box``
(``wehoop/R/espn_wnba_data.R`` lines 2552-2851, wehoop 3.0.0). Oracle:
``tests/fixtures/released/player_box_2025.parquet`` — the published
``espn_wnba_player_boxscores`` asset pre-filtered to the three 2025 fixture
games (401820325/401736112/401736113, 68 rows incl. DNP athletes). The helper
ends in a canonical ``dplyr::select`` so column ORDER is asserted (unlike pbp).
"""

from pathlib import Path

import polars as pl
from wnba_data_build.build import build_season
from wnba_data_build.reshapers import second_chance_columns

from tests.wnba_data_build._parity_helpers import assert_parquet_parity

FX = Path(__file__).parent.parent / "fixtures"

#: sportsdataverse-py #1412: the second-chance columns the player_box build appends (test_second_chance.py
#: checks their values against a hand count); every oracle column keeps full parity.
SC_COLS = second_chance_columns()["player_box"]
KEYS = ["game_id", "athlete_id"]


def test_player_box_parity_2025(tmp_path):
    # Production path: build_season owns the R arrange(desc(game_date)) sort.
    py = build_season(
        "player_box", 2025, base=tmp_path, raw_root=FX / "raw", allow_blank_second_chance=True
    )
    oracle = FX / "released" / "player_box_2025.parquet"
    sample = [c for c in pl.read_parquet_schema(str(oracle)) if c not in KEYS]
    assert_parquet_parity(py, oracle, keys=KEYS, sample_cols=sample, py_only_additive=SC_COLS)
