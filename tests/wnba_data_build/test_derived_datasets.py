"""percentiles, built from real files (fixtures/derived).

The definitions are sdv-py's and tested there. What this repo owns is tested here: which files the
builder reads, that a missing one stops the build, and what reaches the release files. Expected
numbers are counted from the raw rows in the test, not read off the builder.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from sportsdataverse.analytics import basketball_percentiles as pct
from wnba_data_build import publish, reshapers
from wnba_data_build.build import BuildError, build_season
from wnba_data_build.config import FIRST_SEASON, REGISTRY

FX = Path(__file__).parent.parent / "fixtures" / "derived"


@pytest.fixture
def tree(tmp_path):
    """A tree holding the 2023 team boxes and schedule as ESPN shipped them."""
    shutil.copytree(FX, tmp_path / "wnba")
    return tmp_path / "wnba"


def test_percentiles_from_team_box_and_schedules(tree):
    df = build_season("percentiles", 2023, base=tree)
    assert df.schema == pl.Schema(pct.PERCENTILES_SCHEMA)
    assert df["pctile"].to_list() == pytest.approx([i / 100 for i in range(1, 100)])
    # 263 schedule rows: the All-Star game, the Commissioner's Cup final and the postponed
    # original of a replayed game (no box) are not in the 240 regular-season + 20 playoff games
    schedule = pl.read_parquet(tree / "schedules/parquet/wnba_schedule_2023.parquet")
    counted = schedule.filter(
        (pl.col("type_abbreviation").is_in(["ALLSTAR", "CC"]) == False)
        & (pl.col("status_type_name") != "STATUS_POSTPONED")
    )["game_id"]
    assert (schedule.height, counted.len()) == (263, 260)
    box = pl.read_parquet(tree / "team_box/parquet/team_box_2023.parquet")
    rows = box.filter(pl.col("game_id").is_in(counted.implode()))
    assert box.height == 524 and df["team_games"].unique().to_list() == [rows.height] == [520]
    efg = pl.col("field_goals_made") + 0.5 * pl.col("three_point_field_goals_made")
    for col, raw in (
        ("pts", rows["team_score"]),
        ("efg_pct", rows.select(efg / pl.col("field_goals_attempted")).to_series()),
        ("reb", rows["offensive_rebounds"] + rows["defensive_rebounds"]),
        ("tov", rows["total_turnovers"]),
    ):
        expected = [raw.quantile(p, interpolation="linear") for p in (0.1, 0.5, 0.9)]
        assert df[col].gather([9, 49, 89]).to_list() == pytest.approx(expected), col
    # observed on these files 2026-12-22; the NBA's free-throw weight and 48 minutes give 82.25
    assert df["pace"][49] == pytest.approx(82.18, abs=0.02)
    assert sum(df.null_count().row(0)) == 0


@pytest.mark.parametrize("gone", ["team_box/parquet/team_box", "schedules/parquet/wnba_schedule"])
def test_a_missing_input_stops_the_build(tree, gone):
    (tree / f"{gone}_2023.parquet").unlink()
    with pytest.raises(BuildError, match=f"{gone.split('/')[0]} 2023"):
        build_season("percentiles", 2023, base=tree)
    assert not (tree / "percentiles").exists()


def test_the_release_files_say_the_same(tree):
    df = build_season("percentiles", 2023, base=tree)
    spec = REGISTRY["percentiles"]
    calls = []
    out = publish.publish_dataset(
        spec, 2023, base=tree, runner=calls.append, exists_check=lambda tag, repo: True
    )
    assert {Path(f).suffix for f in out["files"]} == {".parquet", ".rds", ".csv"}
    uploads = [c for c in calls if c[1] == "upload"]
    assert uploads and all(c[2] == "espn_wnba_percentiles" for c in uploads)
    files = {Path(f).suffix: Path(f) for f in out["files"]}
    assert_frame_equal(pl.read_parquet(files[".parquet"]), df)
    assert_frame_equal(pl.read_csv(files[".csv"], schema_overrides=df.schema), df)


def test_percentiles_never_opens_the_raw_repo_and_starts_in_2004():
    assert "percentiles" in reshapers.NO_RAW_INPUT
    assert "percentiles" not in reshapers.CROSSWALKS
    assert FIRST_SEASON["percentiles"] == 2004
    with pytest.raises(BuildError, match="floor"):
        build_season("percentiles", 2003, base="unused")
