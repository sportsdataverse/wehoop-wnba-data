"""Parity: Python draft vs the R script's own output on the same capture.

Port provenance: ``parse_one_pick`` + the flat-``picks[]`` path in
``wehoop-wnba-data/R/espn_wnba_08_draft_creation.R`` (no wehoop helper exists).
Oracle: ``tests/fixtures/released/draft_2026.parquet`` -- that script run on
``tests/fixtures/raw/wnba/draft/json/2026.json`` with the publisher stubbed
(45x35, unfiltered). It is not the published asset: until 2026-12-22 both
builds joined prospects by rank, so the published team and college columns were
null.

Draft is the headline WNBA delta (WBB has no draft dataset), so it gets a
full-frame assertion: every column, in order, plus R's
``arrange(overall_pick, round, pick)`` row order.
"""

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import reshapers

from tests.wnba_data_build._parity_helpers import assert_parquet_parity

FX = Path(__file__).parent.parent / "fixtures"


def test_draft_parity_2026(tmp_path):
    py = reshapers.SEASON_BUILDERS["draft"](2026, raw_root=FX / "raw", base=tmp_path)
    oracle = FX / "released" / "draft_2026.parquet"
    keys = ["overall_pick", "round", "pick"]
    sample = [c for c in pl.read_parquet_schema(str(oracle)) if c not in keys]
    assert_parquet_parity(py, oracle, keys=keys, sample_cols=sample)


def test_draft_row_order_is_r_arrange_order(tmp_path):
    # assert_parquet_parity sorts both sides, so it cannot see row order. R ends
    # in arrange(overall_pick, round, pick) -- pin it unsorted.
    py = reshapers.SEASON_BUILDERS["draft"](2026, raw_root=FX / "raw", base=tmp_path)
    oracle = pl.read_parquet(FX / "released" / "draft_2026.parquet")
    assert py.get_column("overall_pick").to_list() == oracle.get_column("overall_pick").to_list()
    assert py.get_column("athlete_id").to_list() == oracle.get_column("athlete_id").to_list()


def test_team_and_college_belong_to_the_player_picked(tmp_path):
    raw = json.loads((FX / "raw/wnba/draft/json/2026.json").read_text(encoding="utf-8"))
    teams = {str(t["id"]): t for t in raw["teams"]}
    py = reshapers.SEASON_BUILDERS["draft"](2026, raw_root=FX / "raw", base=tmp_path)
    built = {row["overall_pick"]: row for row in py.iter_rows(named=True)}
    assert len(built) == len(raw["picks"]) == 45
    for pick in raw["picks"]:
        row, athlete = built[pick["overall"]], pick["athlete"]
        assert str(row["athlete_id"]) == athlete["id"]
        assert row["athlete_display_name"] == athlete["displayName"]
        # A player from abroad has a country, not a college, in ``athlete.team``.
        college = None if athlete.get("leagueAffiliation") else athlete["team"]["location"]
        assert row["college_name"] == college
        assert row["team_name"] == teams[str(row["team_id"])]["name"]


def test_a_capture_of_another_years_draft_is_refused(tmp_path):
    raw_root = tmp_path / "raw"
    target = raw_root / "wnba/draft/json/2025.json"
    target.parent.mkdir(parents=True)
    shutil.copy(FX / "raw/wnba/draft/json/2026.json", target)
    with pytest.raises(ValueError, match="2026"):
        reshapers.SEASON_BUILDERS["draft"](2025, raw_root=raw_root, base=tmp_path / "out")
