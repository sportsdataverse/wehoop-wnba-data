"""Past-season rosters come from the season's game rosters, not from today's team pages.

ESPN's roster endpoint ignores the season, so the 2024 and 2025 captures (May 2026) list 2026 players.
Fixtures: slices of the published 2005, 2025 and 2026 files, and the two raw captures filed under 2025.
"""

import shutil
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import build, io, reshapers
from wnba_data_build.config import REGISTRY

FX = Path(__file__).parent.parent / "fixtures"
RAW = FX / "raw"
BASE = FX / "season_rosters"
KEYS = ["team_id", "athlete_id"]
#: What ESPN only knows as of today, so a past season has none.
TODAY_ONLY = ["age", "experience_years", "status_id", "status_name", "status_type"]


def _pairs(frame: pl.DataFrame) -> set[tuple[int, int]]:
    return set(frame.select(pl.col(KEYS).cast(pl.Int64)).unique().rows())


@pytest.fixture(scope="module")
def built_2025() -> pl.DataFrame:
    return reshapers.rosters_builder(2025, raw_root=RAW, base=BASE)


def test_captures_from_a_later_season_are_not_used(built_2025):
    """The 2025 captures say season.year 2026; the rosters are the 2025 games' players instead."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    franchises = games.filter(pl.col("team_id").is_in([3, 5, 129689]))
    assert _pairs(built_2025) == _pairs(franchises)
    assert built_2025.select(KEYS).is_duplicated().sum() == 0
    # Odyssey Sims is on the captured Dallas page (2026); in 2025 she played for Indiana
    captured = pl.read_parquet(FX / "released/rosters_2025.parquet")
    assert (3, 2529047) in _pairs(captured)
    assert (3, 2529047) not in _pairs(built_2025)


def test_all_star_sides_are_left_out(built_2025):
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    assert {131246, 131247} <= set(games["team_id"])
    assert set(built_2025["team_id"]) == {3, 5, 129689}


def test_a_traded_player_has_a_row_for_each_team(built_2025):
    """Kaila Charles played for Dallas and Golden State in 2025."""
    assert set(built_2025.filter(pl.col("athlete_id") == "4065780")["team_id"]) == {3, 129689}


@pytest.fixture(scope="module")
def built_2005() -> pl.DataFrame:
    return reshapers._rosters_from_games(2005, BASE)


def test_players_filed_under_a_team_for_one_game_are_left_out(built_2005):
    """Games 250521017 and 250717003 also list players of the four teams' earlier squads.

    Merlakia Jones and Margo Dydek, say, never appear for Detroit or San Antonio again that season.
    """
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2005.parquet")
    listed = _pairs(games.drop_nulls("athlete_id"))
    left_out = listed - _pairs(built_2005)
    names = {
        (r["team_abbreviation"], r["athlete_display_name"])
        for r in games.drop_nulls("athlete_id").iter_rows(named=True)
        if (int(r["team_id"]), int(r["athlete_id"])) in left_out
    }
    assert len(left_out) == 22
    assert {("TUL", "Merlakia Jones"), ("SAS", "Margo Dydek"), ("IND", "Niele Ivey")} <= names
    assert {t for t, _ in names} == {"HOU", "IND", "SAS", "TUL"}
    assert built_2005.group_by("team_id").len()["len"].max() <= 17


def test_one_or_two_players_listed_once_are_kept(tmp_path):
    """A team also dresses a short-term signing for a single game; only three or more are a wrong squad."""
    shutil.copytree(BASE, tmp_path / "wnba")
    path = tmp_path / "wnba/game_rosters/parquet/game_rosters_2005.parquet"
    games = pl.read_parquet(path)
    wrong = games.filter(
        pl.col("athlete_display_name").is_in(["Merlakia Jones", "Isabel Sanchez"]),
        pl.col("team_abbreviation") == "TUL",
    )
    assert wrong.height == 2
    others = games.filter(
        pl.col("athlete_display_name").is_in(["Iciss Tillis", "Amisha Carter"]),
        pl.col("team_abbreviation") == "TUL",
    )
    assert others.height == 2
    games.join(others, on=["game_id", "team_id", "athlete_id"], how="anti").write_parquet(path)
    built = _pairs(reshapers._rosters_from_games(2005, tmp_path / "wnba"))
    assert _pairs(wrong) <= built


def test_a_game_without_a_box_score_keeps_its_place_in_the_season(tmp_path):
    """The box scores stop on August 12, the game rosters don't: Berger's later number still wins."""
    shutil.copytree(BASE, tmp_path / "wnba")
    box = tmp_path / "wnba/player_box/parquet/player_box_2025.parquet"
    pl.read_parquet(box).filter(pl.col("game_date") <= pl.date(2025, 8, 12)).write_parquet(box)
    row = reshapers._rosters_from_games(2025, tmp_path / "wnba").filter(
        pl.col("display_name") == "Grace Berger", pl.col("team_id").cast(pl.Int64) == 3
    )
    assert row["jersey"].to_list() == ["9"]


def test_game_rosters_left_from_an_earlier_build_are_refused(tmp_path):
    shutil.copytree(BASE, tmp_path / "wnba")
    path = tmp_path / "wnba/game_rosters/parquet/game_rosters_2025.parquet"
    games = pl.read_parquet(path)
    ids = games["game_id"].unique().sort()
    games.filter(pl.col("game_id").is_in(ids.head(ids.len() // 2).implode())).write_parquet(path)
    with pytest.raises(reshapers.MissingInputError, match="rebuild game_rosters first"):
        reshapers._rosters_from_games(2025, tmp_path / "wnba")


def test_one_page_that_moved_on_early_does_not_discard_the_rest():
    """Both real captures describe 2026; one is read as if ESPN had already moved it to 2027."""
    pages = reshapers._read_rosters(2025, RAW)
    early = pages[5] | {"season": pages[5]["season"] | {"year": 2027}}
    assert set(reshapers._own_rosters({3: pages[3], 5: early}, 2026)) == {3, 5}
    assert reshapers._own_rosters(pages, 2025) == {}


def test_today_only_columns_are_null(built_2025):
    assert built_2025.select(TODAY_ONLY).null_count().row(0) == (built_2025.height,) * 5


def test_same_columns_and_values_as_the_captured_rosters():
    """2026 has both sources: the published captures and its game rosters agree on every shared column."""
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    built = reshapers._rosters_from_games(2026, BASE)
    assert built.schema == published.schema
    both = published.select(KEYS).join(built.select(KEYS), on=KEYS)
    assert both.height == published.height
    # ESPN's team pages leave these three out, so every published file has them null; the games have them.
    games_only = ["team_slug", "team_short_display_name", "team_alternate_color"]
    assert published.select(games_only).null_count().row(0) == (published.height,) * 3
    assert built.select(games_only).null_count().row(0) == (0, 0, 0)
    cols = [c for c in published.columns if c not in [*TODAY_ONLY, *games_only]]
    left = published.sort(KEYS).select(cols)
    right = built.join(both, on=KEYS, how="semi").sort(KEYS).select(cols)
    assert left.equals(right)


def test_captures_of_the_season_itself_are_still_used(tmp_path):
    """The same two captures, filed under the season they describe."""
    src = RAW / "wnba/team_rosters/json/2025"
    shutil.copytree(src, tmp_path / "raw/wnba/team_rosters/json/2026")
    built = reshapers.rosters_builder(2026, raw_root=tmp_path / "raw", base=BASE)
    assert built["status_id"].null_count() == 0
    assert built["team_id"].n_unique() == 2


def test_a_franchise_with_one_game_keeps_its_players():
    """The released fixture has one or two games a team, and no All-Star side."""
    games = pl.read_parquet(FX / "released/game_rosters_2025.parquet")
    per_team = games.group_by("team_id").agg(pl.col("game_id").n_unique())
    assert (per_team["game_id"] == 1).any()
    kept = games.filter(pl.col("team_display_name").str.contains(reshapers._ALL_STAR_SIDE) == False)
    assert kept.height == games.height


@pytest.mark.parametrize(
    ("name", "side"),
    [
        ("EAST", True),
        ("WEST", True),
        ("Team Stewart", True),
        ("TEAM USA", True),
        ("Golden State Valkyries", False),
        ("Seattle Storm", False),
    ],
)
def test_all_star_names(name, side):
    names = pl.DataFrame({"n": [name]})
    assert names["n"].str.contains(reshapers._ALL_STAR_SIDE).item() is side


def test_team_names_are_filled(built_2025):
    teams = built_2025.select("team_id", "team_slug", "team_short_display_name").unique()
    assert set(teams.rows()) == {
        (3, "dallas-wings", "Wings"),
        (5, "indiana-fever", "Fever"),
        (129689, "golden-state-valkyries", "Valkyries"),
    }


def test_later_captures_without_the_season_files_fail_the_build(tmp_path):
    """The season has rosters published; an empty build would leave the wrong ones up and exit 0."""
    with pytest.raises(reshapers.MissingInputError, match="rosters 2025"):
        reshapers.rosters_builder(2025, raw_root=RAW, base=tmp_path)
    with pytest.raises(build.BuildError, match="rosters 2025"):
        build.build_season("rosters", 2025, base=tmp_path, raw_root=RAW)


def test_no_captures_and_no_season_files_is_an_empty_season(tmp_path):
    """No raw rosters and nothing built: a season with no data yet, not a failure."""
    (tmp_path / "raw/wnba").mkdir(parents=True)
    built = reshapers.rosters_builder(2026, raw_root=tmp_path / "raw", base=tmp_path)
    assert built.is_empty()


def test_the_manifest_names_the_source_used(tmp_path):
    """2025 is built from the game rosters, 2026 from its captures."""
    base = tmp_path / "wnba"
    shutil.copytree(BASE, base)
    raw = tmp_path / "raw/wnba/team_rosters/json"
    shutil.copytree(RAW / "wnba/team_rosters/json/2025", raw / "2025")
    shutil.copytree(raw / "2025", raw / "2026")
    for season in (2025, 2026):
        build.build_season("rosters", season, base=base, raw_root=tmp_path / "raw")
    manifest = pl.read_csv(io.manifest_path(REGISTRY["rosters"], base))
    sources = dict(manifest.select("season", "source_endpoint").rows())
    assert sources[2025].endswith("/game_rosters/json/<game_id>.json")
    assert sources[2026].endswith("/team_rosters/json/2026/<team_id>.json")


def test_the_daily_run_builds_game_rosters_first():
    """A past season's rosters read them, so a rebuild in one run needs this order."""
    script = (Path(__file__).parents[2] / "scripts/daily_wnba_data_processor.sh").read_text()
    order = script.split('PY_DATASETS="')[1].split('"')[0].split()
    for needed in ("game_rosters", "player_core", "player_box"):
        assert order.index(needed) < order.index("rosters")


def test_season_stats_keep_the_season_team():
    """Odyssey Sims' 2025 stats say Indiana, her last 2025 team, not Dallas, her team in the 2026 captures."""
    stats = reshapers.player_season_stats_builder(2025, raw_root=RAW, base=BASE)
    sims = stats.filter(pl.col("athlete_id") == 2529047)
    released = pl.read_parquet(FX / "released/player_season_stats_2025.parquet")
    assert set(released.filter(pl.col("athlete_id") == 2529047)["team_id"]) == {3}
    assert set(sims["team_id"]) == {5}
