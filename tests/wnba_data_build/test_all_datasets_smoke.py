"""Every implemented dataset builds end-to-end from the fixture raw tree.

All datasets build from the 2025 fixture season except ``draft``, whose raw
tree and release both start at 2026. The three crosswalks are excluded: they
read LIVE ESPN + WNBA Stats + Fox rather than the raw fixture tree, so there
is nothing offline to build them from. Their output contract is covered by
``test_crosswalk_io.py``.
"""

import shutil
from pathlib import Path

import pytest
from wnba_data_build import event_order
from wnba_data_build.build import build_season
from wnba_data_build.config import REGISTRY

FX = Path(__file__).parent.parent / "fixtures"

_SEASON = {
    "pbp": 2025,
    "schedules": 2025,
    "team_box": 2025,
    "player_box": 2025,
    "shots": 2025,
    "game_rosters": 2025,
    "officials": 2025,
    "rosters": 2025,
    "player_season_stats": 2025,
    "player_core": 2025,
    "team_season_stats": 2025,
    "standings": 2025,
    "draft": 2026,
    "percentiles": 2023,
}


@pytest.mark.parametrize("dataset", sorted(REGISTRY))
def test_each_dataset_builds(dataset, tmp_path, monkeypatch):
    # Offline: the event order is on by default and its v3 placement reads two releases over the
    # network, so the fixture build runs in ESPN's array order (test_event_order.py covers the order).
    monkeypatch.setenv(event_order.ENV, "0")
    if dataset.endswith("_crosswalk"):
        pytest.skip("live-source dataset; see test_crosswalk_io.py for its contract")
    season = _SEASON[dataset]
    if dataset == "shots":  # shots read the built pbp parquet
        build_season("pbp", season, base=tmp_path, raw_root=FX / "raw")
    if dataset == "player_core":  # player_core reads the built player_box parquet
        build_season(
            "player_box", season, base=tmp_path, raw_root=FX / "raw", allow_blank_second_chance=True
        )
    if (
        dataset == "rosters"
    ):  # the 2025 captures hold 2026 rosters, so 2025 comes from its game rosters
        shutil.copytree(FX / "season_rosters", tmp_path, dirs_exist_ok=True)
    if dataset == "percentiles":  # percentiles read the built team_box and schedules parquets
        shutil.copytree(FX / "derived", tmp_path, dirs_exist_ok=True)
    df = build_season(
        dataset,
        season,
        base=tmp_path,
        raw_root=FX / "raw",
        dry_run=True,
        allow_blank_second_chance=True,
    )
    assert df.height > 0
    spec = REGISTRY[dataset]
    assert (tmp_path / spec.dataset / "parquet" / f"{spec.stem}_{season}.parquet").exists()
    # pbp/team_box/player_box commit gzipped csv to the tree (spec.csv_suffix); percentiles' csv is
    # release-only.
    csv = tmp_path / spec.dataset / "csv" / f"{spec.stem}_{season}{spec.csv_suffix}"
    assert csv.exists() == spec.write_tree_csv == (dataset != "percentiles")
