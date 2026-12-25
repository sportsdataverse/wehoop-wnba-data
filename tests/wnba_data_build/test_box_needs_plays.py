"""A box build refuses when the season has plays but its pbp was not built under the same base.

The boxes count their second-chance columns from that file; without it they used to ship blank with a warning. A season
whose payloads hold no plays (a season like the NBA's 1994-2001) still builds.
"""

import json
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import cli, reshapers
from wnba_data_build.build import BuildError, build_season

FIXTURES = Path(__file__).parents[1] / "fixtures" / "second_chance"
GAME = 401620350
SEASON = 2024
BOXES = ["team_box", "player_box"]


@pytest.fixture
def raw(tmp_path, monkeypatch):
    """A one-game raw tree; ``raw(plays)`` writes it. The reshaper hands back the committed box of that game."""
    monkeypatch.setenv("SDV_PBP_EVENT_ORDER", "0")  # the committed plays are in ESPN's order
    for ds in BOXES:
        box = pl.read_parquet(FIXTURES / f"second_chance_{GAME}_{ds}.parquet")
        monkeypatch.setitem(reshapers.RESHAPERS, ds, lambda final, *, season, game_id, box=box: box)

    def write(plays: list) -> Path:
        root = tmp_path / "raw"
        sched = root / "wnba" / "schedules" / "parquet"
        final = root / "wnba" / "json" / "final"
        sched.mkdir(parents=True)
        final.mkdir(parents=True)
        pl.DataFrame({"game_id": [GAME], "game_json": [True]}).write_parquet(
            sched / f"wnba_schedule_{SEASON}.parquet"
        )
        (final / f"{GAME}.json").write_text(json.dumps({"plays": plays}), encoding="utf-8")
        return root

    return write


def _built(out: Path, dataset: str) -> Path:
    return out / dataset / "parquet" / f"{dataset}_{SEASON}.parquet"


@pytest.mark.parametrize("dataset", BOXES)
def test_plays_without_a_built_pbp_fail_and_write_nothing(raw, tmp_path, dataset):
    out = tmp_path / "out"
    with pytest.raises(BuildError, match=r"no built pbp at .*Build pbp"):
        build_season(dataset, SEASON, base=out, raw_root=raw([{"id": "1"}]))
    assert not out.exists()


@pytest.mark.parametrize("dataset", BOXES)
def test_with_the_pbp_built_the_box_counts(raw, tmp_path, dataset):
    out = tmp_path / "out"
    pbp = reshapers.pbp_with_second_chance(
        pl.read_parquet(FIXTURES / f"second_chance_{GAME}_pbp.parquet")
    )
    (out / "pbp" / "parquet").mkdir(parents=True)
    pbp.write_parquet(out / "pbp" / "parquet" / f"play_by_play_{SEASON}.parquet")
    build_season(dataset, SEASON, base=out, raw_root=raw([{"id": "1"}]))
    assert pl.read_parquet(_built(out, dataset))["sc_pts"].is_not_null().any()


@pytest.mark.parametrize("dataset", BOXES)
def test_a_season_that_never_had_plays_builds_blank(raw, tmp_path, dataset):
    out = tmp_path / "out"
    build_season(dataset, SEASON, base=out, raw_root=raw([]))
    assert pl.read_parquet(_built(out, dataset))["sc_pts"].is_null().all()


def test_the_flag_builds_blank_and_the_command_line_fails_without_it(raw, tmp_path):
    out = tmp_path / "out"
    args = ["--dataset", "team_box", "-s", str(SEASON), "-e", str(SEASON), "--base", str(out)]
    args += ["--raw-root", str(raw([{"id": "1"}]))]
    assert cli.main(args) == 1
    assert not out.exists()
    assert cli.main([*args, "--allow-blank-second-chance"]) == 0
    assert pl.read_parquet(_built(out, "team_box"))["sc_pts"].is_null().all()


def test_the_flag_cannot_publish():
    with pytest.raises(SystemExit):
        cli.main(
            ["--dataset", "team_box", "-s", str(SEASON), "--publish", "--allow-blank-second-chance"]
        )
