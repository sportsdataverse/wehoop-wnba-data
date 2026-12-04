"""The SDV_PBP_EVENT_ORDER switch, and the fail-loudly guards of the per-game build.

The order checks run on real placed games (tests/fixtures/event_order/README.md); the guard checks
drive ``build_season`` through its control flow with a stand-in reshaper.
"""

from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS
from sportsdataverse.nba.nba_second_chance import second_chance_plays
from wnba_data_build import build, cli, event_order, reshapers
from wnba_data_build.build import BuildError, build_season

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "event_order"
#: The five columns v3 placement appends (sportsdataverse-py 5c82945c).
ORDER_COLS = ("order_index", "order_repair", "order_source", "v3_game_id", "v3_action_number")
SC_COLS = (
    "possession_number",
    "offense_team_id",
    "chance_number",
    "is_second_chance_play",
    "sc_play_pts",
)


@pytest.fixture
def order_on(monkeypatch):
    monkeypatch.setenv(event_order.ENV, "1")


@pytest.fixture
def order_off(monkeypatch):
    monkeypatch.delenv(event_order.ENV, raising=False)


def _fixture(game_id: int) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"wnba_pbp_{game_id}_placed.parquet")


# --- the switch ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "on"), [("1", True), (" 1 ", True), ("0", False), ("true", False), ("", False)]
)
def test_switch_is_on_only_for_1(monkeypatch, value, on):
    monkeypatch.setenv(event_order.ENV, value)
    assert event_order.enabled() is on


def test_placement_columns_are_the_documented_five():
    assert tuple(PLACEMENT_COLUMNS) == ORDER_COLS


@pytest.mark.parametrize(("flag", "kwargs"), [("1", {"v3_placement": True}), (None, {})])
def test_pbp_reshaper_passes_v3_placement_only_with_the_switch(monkeypatch, flag, kwargs):
    if flag is None:
        monkeypatch.delenv(event_order.ENV, raising=False)
    else:
        monkeypatch.setenv(event_order.ENV, flag)
    seen = []

    def spy(final, **kw):
        seen.append(kw)
        return pl.DataFrame()

    monkeypatch.setattr(reshapers, "helper_wnba_play_by_play", spy)
    reshapers.pbp_reshaper({}, season=2026, game_id=1)
    assert seen == [kwargs]


def test_fixtures_are_placed():
    for gid in (401856909,):
        g = _fixture(gid)
        assert set(ORDER_COLS) <= set(g.columns)
        assert g["order_source"].unique().to_list() == ["v3_placement"]
        assert g["order_index"].to_list() == list(range(g.height))  # file order is the placed order
        # placement moved rows: the placed order is not ESPN's array order
        assert g["game_play_number"].to_list() != sorted(g["game_play_number"].to_list())


# --- the second-chance flags ---------------------------------------------------------------------


def _flags_in_order_index_order(g: pl.DataFrame) -> pl.DataFrame:
    """The second-chance flags of ``g`` counted in ``order_index`` order, keyed by play id."""
    renumbered = g.with_columns(
        (pl.col("order_index") + 1).cast(g.schema["game_play_number"]).alias("game_play_number")
    )
    return second_chance_plays(renumbered, league="wnba").select("id", *SC_COLS)


def test_second_chance_counts_in_order_index_order(order_on):
    g = _fixture(401856909)
    out = reshapers.pbp_with_second_chance(g)
    # rows, their order and game_play_number are unchanged
    assert out["id"].to_list() == g["id"].to_list()
    assert out["game_play_number"].to_list() == g["game_play_number"].to_list()
    want = _flags_in_order_index_order(g)
    got = out.select("id", *SC_COLS).join(
        want, on="id", how="left", suffix="_want", maintain_order="left"
    )
    for c in SC_COLS:
        assert got[c].equals(got[f"{c}_want"], null_equal=True), c
    # ESPN's array order counts this game differently: the test would fail on array order
    assert out["sc_play_pts"].sum() == 15
    assert second_chance_plays(g, league="wnba")["sc_play_pts"].sum() == 17


def test_second_chance_box_counts_in_order_index_order(order_on):
    g = reshapers.pbp_with_second_chance(_fixture(401856909))
    box = g.select("game_id", "team_id").unique().drop_nulls()
    team = reshapers.team_box_with_second_chance(box, g)
    assert int(team["sc_pts"].sum()) == int(g["sc_play_pts"].sum()) == 15


def test_second_chance_without_order_columns_is_unchanged(order_on):
    # a pbp built without v3_placement (no order columns) counts in game_play_number order, switch or not
    g = _fixture(401856909).drop(*ORDER_COLS)
    out = reshapers.pbp_with_second_chance(g)
    want = second_chance_plays(g, league="wnba").with_columns(
        pl.col("offense_team_id").cast(g.schema["team_id"])
    )
    assert out.equals(want)
    assert out["sc_play_pts"].sum() == 17
    assert reshapers._in_play_order(g) is g


def test_second_chance_follows_the_pbp_data_not_the_switch(order_off):
    # the box is built in its own run: a placed pbp counts in order_index order with the switch unset
    g = reshapers.pbp_with_second_chance(_fixture(401856909))
    assert int(g["sc_play_pts"].sum()) == 15
    box = g.select("game_id", "team_id").unique().drop_nulls()
    assert int(reshapers.team_box_with_second_chance(box, g)["sc_pts"].sum()) == 15
    # a game whose order_source is null keeps ESPN's numbering
    unplaced = _fixture(401856909).with_columns(pl.lit(None, pl.String).alias("order_source"))
    assert reshapers._in_play_order(unplaced) is unplaced


# --- the v3 placement check ----------------------------------------------------------------------


def test_v3_check_passes_a_placed_season():
    build._check_v3_placement(_fixture(401856909), 2026, allow_fallback=False)


def test_v3_check_fails_a_v3_season_that_placed_nothing():
    g = _fixture(401856909).with_columns(pl.lit("espn_array").alias("order_source"))
    with pytest.raises(BuildError, match="no game placed"):
        build._check_v3_placement(g, 2026, allow_fallback=False)
    build._check_v3_placement(g, 2026, allow_fallback=True)
    build._check_v3_placement(g, 2012, allow_fallback=False)  # before v3: R1/R2 is the rule


def test_v3_check_fails_when_placement_did_not_run():
    g = _fixture(401856909).drop(*ORDER_COLS)
    with pytest.raises(BuildError, match="v3_placement did not run"):
        build._check_v3_placement(g, 2026, allow_fallback=True)


# --- the fail-loudly guards ----------------------------------------------------------------------


#: A start no test clock reaches: the season has not started.
FUTURE = "2099-05-20T23:30Z"


def _raw(
    tmp_path: Path,
    games: dict[int, bool],
    payloads: tuple[int, ...],
    starts: dict[int, str | None] | None = None,
) -> Path:
    sched = tmp_path / "raw" / "wnba" / "schedules" / "parquet"
    sched.mkdir(parents=True)
    starts = starts or {}
    pl.DataFrame(
        {
            "game_id": list(games),
            "game_json": list(games.values()),
            "date": [starts.get(g, FUTURE) for g in games],
        },
        schema_overrides={"date": pl.String},
    ).write_parquet(sched / "wnba_schedule_2026.parquet")
    final = tmp_path / "raw" / "wnba" / "json" / "final"
    final.mkdir(parents=True)
    for gid in payloads:
        (final / f"{gid}.json").write_text("{}", encoding="utf-8")
    return tmp_path / "raw"


def _one_row(final, *, season, game_id):
    return pl.DataFrame({"game_id": [game_id], "season": [season]})


@pytest.fixture
def no_postprocess(monkeypatch):
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "team_box", lambda out, base: out)


def test_a_failed_game_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1, 2))

    def reshape(final, *, season, game_id):
        if game_id == 2:
            raise TypeError("helper_wnba_team_box() got an unexpected keyword argument")
        return _one_row(final, season=season, game_id=game_id)

    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", reshape)
    with pytest.raises(BuildError, match=r"1 failed reshape\(s\) of 2.*2 \(TypeError"):
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw)
    assert not (tmp_path / "out").exists()  # nothing written


def test_a_missing_payload_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1,))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", _one_row)
    with pytest.raises(BuildError, match="1 game\\(s\\) with no readable payload"):
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw)
    assert not (tmp_path / "out").exists()


def test_zero_games_reshaped_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1, 2))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", lambda final, **kw: pl.DataFrame())
    with pytest.raises(BuildError, match="0 of 2 games reshaped"):
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw, allow_empty=True)


def test_all_games_ok_writes_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True, 3: False}, (1, 2))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", _one_row)
    out = build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw)
    assert sorted(out["game_id"].to_list()) == [1, 2]
    assert (tmp_path / "out").exists()


def test_a_season_without_games_needs_allow_empty(tmp_path):
    raw = _raw(tmp_path, {1: False, 2: False}, ())
    with pytest.raises(BuildError, match="--allow-empty"):
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw)
    assert (
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw, allow_empty=True).height
        == 0
    )


@pytest.mark.parametrize(
    "start", ["2026-05-16T19:00Z", None, "not a time"], ids=["started", "no-start", "unparseable"]
)
def test_allow_empty_refuses_a_season_whose_games_have_started(tmp_path, start):
    raw = _raw(tmp_path, {1: False, 2: False}, (), starts={2: start})
    with pytest.raises(BuildError, match=r"1 scheduled game\(s\) have started.*First: 2 "):
        build_season("team_box", 2026, base=tmp_path / "out", raw_root=raw, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_allow_empty_boundary_is_the_start_time():
    import datetime as dt

    sched = pl.DataFrame(
        {"game_id": [7], "game_json": [False], "start": ["2026-05-16T19:00Z"]}
    ).with_columns(pl.col("start").str.to_datetime(time_zone="UTC"))
    at = dt.datetime(2026, 5, 16, 19, 0, tzinfo=dt.timezone.utc)
    build._check_not_started("pbp", 2026, sched, now=at - dt.timedelta(seconds=1))
    with pytest.raises(BuildError, match="have started"):
        build._check_not_started("pbp", 2026, sched, now=at)


def test_a_missing_schedule_is_never_an_empty_season(tmp_path):
    (tmp_path / "raw" / "wnba").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        build_season(
            "team_box", 2026, base=tmp_path / "out", raw_root=tmp_path / "raw", allow_empty=True
        )


def test_cli_exits_non_zero_on_a_failed_season(monkeypatch, tmp_path):
    raw = _raw(tmp_path, {1: False}, ())
    rc = cli.main(
        [
            "--dataset",
            "team_box",
            "-s",
            "2026",
            "-e",
            "2026",
            "--base",
            str(tmp_path / "o"),
            "--raw-root",
            str(raw),
        ]
    )
    assert rc == 1
    rc = cli.main(
        [
            "--dataset",
            "team_box",
            "-s",
            "2026",
            "-e",
            "2026",
            "--base",
            str(tmp_path / "o"),
            "--raw-root",
            str(raw),
            "--allow-empty",
        ]
    )
    assert rc == 0
