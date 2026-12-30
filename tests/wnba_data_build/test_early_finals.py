"""The 1997 to 2001 schedules take their final scores from WNBA Stats (real rows of 1997 and 2001).

ESPN left most of these games "In Progress", and five of 2001 with a score from partway through.
Provenance: ``tests/fixtures/README.md``.
"""

from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import early_finals, reshapers

FX = Path(__file__).parent.parent / "fixtures"
ALL_STAR, NEVER_PLAYED = 210716098, 210902006


@pytest.fixture
def stats(monkeypatch):
    """WNBA Stats' schedule comes from the committed rows instead of the release."""
    monkeypatch.setattr(
        early_finals,
        "load_finals",
        lambda s: pl.read_parquet(FX / "early_finals" / f"wnba_stats_schedule_{s}.parquet"),
    )
    monkeypatch.setattr(
        early_finals, "MIN_MATCHED", 0.85
    )  # the trimmed 2001 file keeps both unlisted rows


def _raw(season: int) -> pl.DataFrame:
    return pl.read_parquet(
        FX / "raw" / "wnba" / "schedules" / "parquet" / f"wnba_schedule_{season}.parquet"
    )


def test_1997_gets_scores_and_winners(stats, tmp_path):
    raw = _raw(1997)
    assert (
        "home_score" not in raw.columns and not raw["status_type_completed"].any()
    )  # the gap this pins

    out = reshapers.schedules_builder(1997, raw_root=FX / "raw", base=tmp_path)

    assert out["status_type_completed"].all() and out["status_type_name"].unique().to_list() == [
        "STATUS_FINAL"
    ]
    comets = out.filter(pl.col("game_id") == 170707004).row(
        0, named=True
    )  # Houston 74, Charlotte 56
    assert (comets["home_score"], comets["away_score"], comets["home_winner"]) == (74, 56, True)
    assert out.schema["home_score"] == pl.Int32


def test_2001_replaces_a_score_espn_left_partway(stats, tmp_path):
    before = _raw(2001).filter(pl.col("game_id") == 210704012).row(0, named=True)
    assert (before["home_score"], before["away_score"]) == ("47", "52")
    assert before["status_period"] == 87

    out = reshapers.schedules_builder(2001, raw_root=FX / "raw", base=tmp_path)

    after = out.filter(pl.col("game_id") == 210704012).row(0, named=True)
    assert (after["home_score"], after["away_score"], after["away_winner"]) == (56, 61, True)
    assert after["status_type_completed"] is True
    assert after["status_period"] == 0


def test_games_wnba_stats_does_not_list_keep_what_espn_says(stats, tmp_path):
    raw = _raw(2001)
    out = reshapers.schedules_builder(2001, raw_root=FX / "raw", base=tmp_path)

    open_ids = set(out.filter(~pl.col("status_type_completed"))["game_id"])
    assert open_ids == {ALL_STAR, NEVER_PLAYED}
    assert out.height == raw.height
    status = [c for c in raw.columns if c.startswith("status_")]
    was = raw.filter(pl.col("game_id").is_in(open_ids)).sort("game_id").select(status)
    now = out.filter(pl.col("game_id").is_in(open_ids)).sort("game_id").select(status)
    assert now.cast(dict(was.schema)).rows() == was.rows()


def test_a_wrong_seasons_finals_stop_the_build():
    finals = pl.read_parquet(FX / "early_finals" / "wnba_stats_schedule_2001.parquet")
    with pytest.raises(ValueError, match="only 0 of 3 games match"):
        early_finals.with_finals(_raw(1997), finals)


def test_later_seasons_never_read_wnba_stats(monkeypatch, tmp_path):
    monkeypatch.setattr(
        early_finals, "load_finals", lambda s: pytest.fail("read for a season ESPN closed")
    )
    assert reshapers.schedules_builder(2005, raw_root=FX / "raw", base=tmp_path).height == 1
