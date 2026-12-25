"""A box build refuses when the season has plays but its pbp was not built under the same base.

The boxes count their second-chance columns from that file; without it they used to ship blank with a warning. A season
whose payloads hold no plays (a season like the NBA's 1994-2001) still builds.
"""

import json
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import cli, reshapers
from wnba_data_build.build import BuildError, _check_plays_built, build_season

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
    with pytest.raises(BuildError, match="no built pbp at"):
        build_season(dataset, SEASON, base=out, raw_root=raw([{"id": "1"}]))
    assert not out.exists()


def _write_pbp(out: Path, pbp: pl.DataFrame) -> None:
    (out / "pbp" / "parquet").mkdir(parents=True)
    pbp.write_parquet(out / "pbp" / "parquet" / f"play_by_play_{SEASON}.parquet")


def _pbp() -> pl.DataFrame:
    return reshapers.pbp_with_second_chance(
        pl.read_parquet(FIXTURES / f"second_chance_{GAME}_pbp.parquet")
    )


def test_a_pbp_without_the_games_fails_too(raw, tmp_path):
    out = tmp_path / "out"
    pbp = _pbp()
    other = (pl.col("game_id") + 1).cast(pbp.schema["game_id"])
    _write_pbp(out, pbp.with_columns(other))  # another game's plays
    with pytest.raises(BuildError, match="1 of them are not in the built pbp"):
        build_season("team_box", SEASON, base=out, raw_root=raw([{"id": "1"}]))
    assert not (out / "team_box").exists()


@pytest.mark.parametrize("mixed", [True, False])
def test_a_payload_that_names_another_season_fails_too(raw, tmp_path, monkeypatch, mixed):
    out = tmp_path / "out"
    _write_pbp(out, _pbp())
    root = raw([{"id": "1"}])
    box = pl.read_parquet(FIXTURES / f"second_chance_{GAME}_team_box.parquet")
    later = box.with_columns((pl.col("season") + 1).cast(box.schema["season"]))
    named = pl.concat([box, later]) if mixed else later
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", lambda final, *, season, game_id: named)
    with pytest.raises(BuildError, match="the payloads name season"):
        build_season("team_box", SEASON, base=out, raw_root=root)
    assert not (out / "team_box").exists()


@pytest.mark.parametrize("dataset", BOXES)
def test_with_the_pbp_built_the_box_counts(raw, tmp_path, dataset):
    out = tmp_path / "out"
    _write_pbp(out, _pbp())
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


def test_the_flag_cannot_publish(tmp_path, capsys):
    args = ["--dataset", "team_box", "-s", str(SEASON), "-e", str(SEASON), "--publish"]
    with pytest.raises(SystemExit):
        cli.main([*args, "--allow-blank-second-chance"])
    assert "not to --publish" in capsys.readouterr().err
    with pytest.raises(ValueError, match="not to publish"):
        build_season(
            "team_box",
            SEASON,
            base=tmp_path,
            raw_root=tmp_path,
            publish_release=True,
            allow_blank_second_chance=True,
        )


def test_the_game_is_known_by_the_id_its_payload_names(raw, tmp_path):
    root = raw([{"id": "1"}])
    final = root / "wnba" / "json" / "final" / f"{GAME}.json"
    final.rename(final.with_name("1.json"))
    final.with_name("1.json").write_text(json.dumps({"header": {"id": str(GAME)}, "plays": [{}]}))
    sched = root / "wnba" / "schedules" / "parquet" / f"wnba_schedule_{SEASON}.parquet"
    pl.read_parquet(sched).with_columns(pl.lit(1).alias("game_id")).write_parquet(sched)
    with pytest.raises(BuildError, match="no built pbp at"):
        build_season("team_box", SEASON, base=tmp_path / "out", raw_root=root)


@pytest.mark.parametrize(("missing", "fails"), [(1, False), (2, False), (3, True)])
def test_up_to_half_of_the_games_may_be_missing_from_the_pbp(tmp_path, missing, fails):
    """And a game with plays but no box row (men's college 2003 has 18) doesn't count."""
    out = pl.DataFrame({"game_id": [1, 2, 3, 4], "season": [SEASON] * 4})
    _write_pbp(tmp_path, pl.DataFrame({"game_id": [1, 2, 3, 4][missing:]}))
    if fails:
        with pytest.raises(BuildError, match="3 of them"):
            _check_plays_built("team_box", SEASON, out, [1, 2, 3, 4, 9], tmp_path)
    else:
        _check_plays_built("team_box", SEASON, out, [1, 2, 3, 4, 9], tmp_path)
    _check_plays_built("team_box", SEASON, out, [8, 9], tmp_path / "no-pbp")
