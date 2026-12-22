"""Parity: rosters / player_season_stats / team_season_stats / standings vs
the R-released parquet oracles (2025).

Port provenance: the script-local parsers in
``wehoop-wnba-data/R/espn_wnba_0{4,5,6,7}_*_creation.R`` (no wehoop helpers).
Fixtures: team_ids 3 and 5 (rosters + team_season_stats) and five of their
athletes present in the released player_season_stats asset; those two oracles
are pre-filtered to match. ``standings`` is a single whole-season payload, so
its oracle is the full released asset (299 rows, unfiltered). Long-format
frames have no compact unique key, so ALL columns act as sort keys (total
order; duplicate rows compare as multisets).
"""

import shutil
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import reshapers

from tests.wnba_data_build._parity_helpers import assert_parquet_parity

FX = Path(__file__).parent.parent / "fixtures"


@pytest.mark.parametrize(
    ("dataset", "stem", "keys"),
    [
        # The R oracle reads ESPN's CAREER totals row (sportsdataverse/wehoop-wnba-data#29); sdv-py now
        # takes the season row, so parity with it is expected to fail until the oracle is refreshed.
        pytest.param(
            "player_season_stats", "player_season_stats_2025", None,
            marks=pytest.mark.xfail(strict=True, reason="R oracle carries career totals (wehoop-wnba-data#29)"),
        ),
        ("team_season_stats", "team_season_stats_2025", None),
        ("standings", "standings_2025", None),
    ],
)
def test_season_dataset_parity_2025(dataset, stem, keys, tmp_path):
    py = reshapers.SEASON_BUILDERS[dataset](2025, raw_root=FX / "raw", base=tmp_path)
    oracle = FX / "released" / f"{stem}.parquet"
    all_cols = list(pl.read_parquet_schema(str(oracle)))
    keys = keys if keys is not None else all_cols
    sample = [c for c in all_cols if c not in keys]
    assert_parquet_parity(py, oracle, keys=keys, sample_cols=sample)


def test_rosters_parity(tmp_path):
    """The R oracle filed ESPN's May 2026 rosters under 2025; build them under the season they describe."""
    shutil.copytree(
        FX / "raw/wnba/team_rosters/json/2025", tmp_path / "raw/wnba/team_rosters/json/2026"
    )
    py = reshapers.rosters_builder(2026, raw_root=tmp_path / "raw", base=tmp_path)
    assert set(py["roster_source"]) == {"espn_team_page"}
    py = py.drop("roster_source")  # newer than the oracle
    oracle = tmp_path / "rosters_2026.parquet"
    r = pl.read_parquet(FX / "released" / "rosters_2025.parquet")
    r.with_columns(pl.lit(2026, r.schema["season"]).alias("season")).write_parquet(oracle)
    keys = ["team_id", "athlete_id"]
    assert_parquet_parity(py, oracle, keys=keys, sample_cols=[c for c in r.columns if c not in keys])
