"""The second-chance columns the pbp / team_box / player_box releases carry (sportsdataverse-py #1412).

Fixture: one real released game, 401620350 (2024, team 9 vs team 19), sliced from the committed
``wnba/{pbp,team_box,player_box}/parquet/*_2024.parquet`` (``tests/fixtures/second_chance/``). Its
expected values are the hand counts in sportsdataverse-py ``tests/fixtures/second_chance/hand_counts.yaml``
(counted play by play from the text, independently of the code), so these tests check the producer
wiring against a count, not against the function's own output.
"""

from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import event_order
from wnba_data_build.models import check_frame
from wnba_data_build.reshapers import (
    _SC_INPUT_SCHEMA,
    pbp_season_postprocess,
    pbp_with_second_chance,
    player_box_season_postprocess,
    player_box_with_second_chance,
    second_chance_columns,
    team_box_season_postprocess,
    team_box_with_second_chance,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "second_chance"
GAME = 401620350

PLAY_COLUMNS = {
    "possession_number": pl.Int64,
    "offense_team_id": pl.Int32,
    "chance_number": pl.Int64,
    "is_second_chance_possession": pl.Boolean,
    "is_second_chance_play": pl.Boolean,
    "sc_play_pts": pl.Int64,
}

#: sportsdataverse-py tests/fixtures/second_chance/hand_counts.yaml, wnba_401620350 teams
HAND_TEAMS = {
    9: {"sc_fga": 5, "sc_fgm": 1, "sc_fg3a": 0, "sc_fg3m": 0, "sc_fta": 0, "sc_ftm": 0, "sc_fg_pts": 2,
        "sc_ft_pts": 0, "sc_ast": 0, "sc_pts": 2, "sc_poss": 4},
    19: {"sc_fga": 12, "sc_fgm": 3, "sc_fg3a": 2, "sc_fg3m": 0, "sc_fta": 0, "sc_ftm": 0, "sc_fg_pts": 6,
         "sc_ft_pts": 0, "sc_ast": 0, "sc_pts": 6, "sc_poss": 10},
}  # fmt: skip
#: the same file's players (team, athlete); a stat it leaves out is 0
HAND_PLAYERS = {
    (9, 2529622): {"sc_fga": 1, "sc_fgm": 1, "sc_fg_pts": 2},
    (9, 2999101): {"sc_fga": 2},
    (19, 4280892): {"sc_fga": 4},
    (19, 4433402): {"sc_fga": 4, "sc_fgm": 1, "sc_fg_pts": 2},
    (19, 3058902): {"sc_fga": 1, "sc_fg3a": 1},
}
COUNTS = (
    "sc_fga",
    "sc_fgm",
    "sc_fg3a",
    "sc_fg3m",
    "sc_fta",
    "sc_ftm",
    "sc_fg_pts",
    "sc_ft_pts",
    "sc_ast",
)


def _sc_problems(dataset: str, frame: pl.DataFrame) -> list[str]:
    """check_frame's problems with the second-chance columns (the 2024 fixture's older columns are not
    what these tests are about)."""
    cols = second_chance_columns()[dataset]
    return [p for p in check_frame(dataset, frame) if any(repr(c) in p for c in cols)]


@pytest.fixture(autouse=True)
def _array_order(monkeypatch):
    """The fixture is a released array-order game with no order columns, so count it with the event
    order off (it is on by default; test_event_order.py covers the placed order)."""
    monkeypatch.setenv(event_order.ENV, "0")


def _fixture(ds: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"second_chance_{GAME}_{ds}.parquet")


@pytest.fixture
def base(tmp_path) -> Path:
    """A build tree holding the game's pbp the way the pbp build writes it (flags included)."""
    pbp = pbp_with_second_chance(_fixture("pbp"))
    (tmp_path / "pbp" / "parquet").mkdir(parents=True)
    pbp.write_parquet(tmp_path / "pbp" / "parquet" / "play_by_play_2024.parquet")
    return tmp_path


def test_pbp_gains_the_play_flags_after_every_column_and_keeps_its_rows():
    pbp = _fixture("pbp")
    out = pbp_season_postprocess(pbp, base="nonexistent-base")
    assert out.columns == [*pbp.columns, *PLAY_COLUMNS]
    assert {c: out.schema[c] for c in PLAY_COLUMNS} == PLAY_COLUMNS
    assert out.select(pbp.columns).equals(pbp)
    counted = (
        out.filter(pl.col("is_second_chance_play") == True)
        .group_by("offense_team_id")
        .agg(pl.col("sc_play_pts").sum())
    )
    assert dict(counted.iter_rows()) == {t: v["sc_pts"] for t, v in HAND_TEAMS.items()}
    assert _sc_problems("pbp", out) == []


def test_team_box_matches_the_hand_count(base):
    box = _fixture("team_box")
    out = team_box_season_postprocess(box, base=base)
    assert out.height == box.height
    assert out.select(box.columns).equals(box)
    assert out.columns == [*box.columns, *second_chance_columns()["team_box"]]
    for team, want in HAND_TEAMS.items():
        row = out.filter(pl.col("team_id") == team).row(0, named=True)
        assert {k: row[k] for k in want} == want, team
        other = HAND_TEAMS[next(t for t in HAND_TEAMS if t != team)]
        assert row["opp_sc_pts"] == other["sc_pts"]
        assert row["sc_pts_unattributed"] == 0
    assert _sc_problems("team_box", out) == []


def test_player_box_matches_the_hand_count(base):
    box = _fixture("player_box")
    out = player_box_season_postprocess(box, base=base)
    assert out.height == box.height
    assert out.select(box.columns).equals(box)
    assert out.columns == [*box.columns, *second_chance_columns()["player_box"]]
    for (team, athlete), want in HAND_PLAYERS.items():
        row = out.filter((pl.col("team_id") == team) & (pl.col("athlete_id") == athlete)).row(
            0, named=True
        )
        assert {k: row[k] for k in COUNTS} == {k: want.get(k, 0) for k in COUNTS}, (team, athlete)
    sums = out.group_by("team_id").agg(pl.col("sc_pts").sum())
    assert dict(sums.iter_rows()) == {t: v["sc_pts"] for t, v in HAND_TEAMS.items()}
    assert _sc_problems("player_box", out) == []


def test_a_season_without_built_plays_ships_the_columns_null():
    box = _fixture("team_box")
    out = team_box_season_postprocess(box, base="nonexistent-base")
    assert out.height == box.height
    assert out["sc_pts"].null_count() == box.height
    players = player_box_with_second_chance(_fixture("player_box"), None)
    assert players["sc_pts"].null_count() == players.height
    empty = pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    assert team_box_with_second_chance(box, empty)["sc_pts"].null_count() == box.height


def test_a_join_key_dtype_mismatch_raises_instead_of_casting(base):
    box = _fixture("team_box").with_columns(pl.col("team_id").cast(pl.Int64))
    with pytest.raises(TypeError, match="team_id"):
        team_box_season_postprocess(box, base=base)


def test_a_rebuilt_box_is_counted_afresh(base):
    once = team_box_season_postprocess(_fixture("team_box"), base=base)
    twice = team_box_season_postprocess(once, base=base)
    assert twice.columns == once.columns and twice.equals(once)


def test_a_game_the_plays_do_not_cover_is_null_and_a_covered_one_is_not(base):
    box = _fixture("team_box")
    other = box.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id"))  # a game with no plays
    out = team_box_season_postprocess(pl.concat([box, other]), base=base)
    assert out.height == 2 * box.height
    assert out.filter(pl.col("game_id") == GAME)["sc_pts"].null_count() == 0
    assert out.filter(pl.col("game_id") == 1)["sc_pts"].null_count() == box.height


def test_a_rebuilt_player_box_is_counted_afresh(base):
    once = player_box_season_postprocess(_fixture("player_box"), base=base)
    twice = player_box_season_postprocess(once, base=base)
    assert twice.columns == once.columns and twice.equals(once)


def test_plays_without_a_passer_column_ship_null_player_columns():
    pbp = _fixture("pbp").drop("athlete_id_2")
    out = player_box_with_second_chance(_fixture("player_box"), pbp)
    assert out.height == _fixture("player_box").height
    assert out["sc_ast"].null_count() == out.height and out["sc_pts"].null_count() == out.height
    # the team box still counts (an assist read from the text alone)
    team = team_box_with_second_chance(_fixture("team_box"), pbp)
    assert team["sc_pts"].to_list() == [HAND_TEAMS[t]["sc_pts"] for t in team["team_id"]]


def test_the_offense_id_follows_the_frame_team_id_dtype():
    pbp = _fixture("pbp").with_columns(pl.col("team_id").cast(pl.Int64))
    assert pbp_with_second_chance(pbp).schema["offense_team_id"] == pl.Int64
