"""Past-season rosters come from the season's game rosters, not from today's team pages.

ESPN's roster endpoint ignores the season, so the 2024 and 2025 captures (May 2026) list 2026 players.
Fixtures: slices of the published 2005, 2025 and 2026 files, and the two raw captures filed under 2025.
"""

import gzip
import json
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


@pytest.mark.parametrize("source", ["json/final", "game_rosters/json"])
def test_2002_box_identities_survive_recapture(tmp_path, source):
    """Actual boxscore.players blocks from wehoop-wnba-raw 3d9c61899 and its parent."""
    from sportsdataverse.wnba import helper_wnba_game_rosters

    fixture = BASE / "espn_2002"
    schedule = tmp_path / "wnba/schedules/parquet"
    schedule.mkdir(parents=True)
    shutil.copy(fixture / "wnba_schedule_2002.parquet", schedule)
    target = tmp_path / "wnba" / source
    target.mkdir(parents=True)

    def capture(name):
        with gzip.open(fixture / f"{name}.json.gz") as stream:
            return {
                gid: {"boxscore": {"players": teams}} for gid, teams in json.load(stream).items()
            }

    def parse(games):
        return pl.concat(
            [
                helper_wnba_game_rosters(page, season=2002, game_id=gid)
                for gid, page in games.items()
            ]
        )

    raw = capture("raw")
    for gid, page in raw.items():
        (target / f"{gid}.json").write_text(json.dumps(page))
    prior, recaptured = parse(capture("oldraw")), parse(raw)
    assert recaptured.filter(pl.col("athlete_id") == 244).height == 2
    assert 132052 in recaptured["team_id"]
    rebuilt = reshapers.SEASON_BUILDERS["game_rosters"](2002, raw_root=tmp_path, base=tmp_path)
    keys = ["game_id", *KEYS]
    assert rebuilt.select(keys).sort(keys).equals(prior.select(keys).sort(keys))
    assert (
        rebuilt.filter(pl.col("athlete_id") == 375)
        .sort(keys)
        .equals(prior.filter(pl.col("athlete_id") == 375).sort(keys))
    )
    for athlete in (56, 378):
        cols = [*keys, "athlete_display_name", "athlete_short_name", "athlete_jersey"]
        assert (
            rebuilt.filter(pl.col("athlete_id") == athlete)
            .select(cols)
            .sort(keys)
            .equals(prior.filter(pl.col("athlete_id") == athlete).select(cols).sort(keys))
        )
    assert rebuilt.height == recaptured.height
    assert reshapers._roster_identities_2002(rebuilt).equals(rebuilt)
    # A source containing both identities for one game must not collapse silently.
    with pytest.raises(reshapers.StaleInputError, match="conflicting"):
        reshapers._roster_identities_2002(
            pl.concat([recaptured, prior.filter(pl.col("athlete_id") == 375)])
        )


def test_2002_game_and_play_identities():
    """Six 3d9c61899 summaries with their boxes and affected plays, plus boundary plays."""
    with gzip.open(BASE / "espn_2002/games.json.gz") as stream:
        pages = json.load(stream)

    def parse(reshape):
        return pl.concat(
            [reshape(page, season=2002, game_id=int(gid)) for gid, page in pages.items()],
            how="diagonal_relaxed",
        )

    plays = parse(reshapers.pbp_reshaper)
    boxes = parse(reshapers.player_box_reshaper)
    assert plays.filter(pl.col("id") == 22081700100001).select(
        "athlete_id_3", "jump_ball_recoverer_player_id", "jump_ball_recoverer_player_name"
    ).row(0) == (375, 375, "Dawn Staley")
    assert plays.filter(pl.col("id") == 22070900100299).select("text", "athlete_id_2").row(0) == (
        None,
        375,
    )
    assert plays.filter(pl.col("id") == 22063000300372).select(
        "athlete_name_1", "foul_player_name"
    ).row(0) == ("Monique Ambers", "Monique Ambers")
    assert plays.filter(pl.col("id") == 22080901400064).select(
        "away_team_id", "sub_in_player_name"
    ).row(0) == (12, "Jackie Stiles")
    assert boxes.filter(pl.col("athlete_id") == 56).select(
        "athlete_display_name", "athlete_jersey"
    ).row(0) == ("Monique Ambers", "13")
    assert (
        boxes.filter(pl.col("athlete_id") == 375)["athlete_display_name"].to_list()
        == ["Dawn Staley"] * 2
    )
    assert 132052 not in boxes["opponent_team_id"]
    assert reshapers._play_identities_2002(plays).equals(plays)
    assert reshapers._roster_identities_2002(boxes).equals(boxes)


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


#: ESPN listed these four under Detroit (its abbreviation is Tulsa's now) in game 250717003 only.
MISFILED = ["Merlakia Jones", "Isabel Sanchez", "Iciss Tillis", "Amisha Carter"]
DETROIT = pl.col("team_id").cast(pl.Int64) == 3
NAME = pl.col("athlete_display_name")


def _detroit_2005(tmp_path, *, games=lambda f: f, box=lambda f: f) -> set[str]:
    """The names on Detroit's 2005 roster after changing the season's real files."""
    base = tmp_path / "wnba"
    shutil.copytree(BASE, base)
    for dataset, change in (("game_rosters", games), ("player_box", box)):
        path = base / dataset / f"parquet/{dataset}_2005.parquet"
        change(pl.read_parquet(path)).write_parquet(path)
    return set(reshapers._rosters_from_games(2005, base).filter(DETROIT)["display_name"])


def test_one_or_two_players_listed_once_are_kept(tmp_path):
    """A team also dresses a short-term signing for a single game; only three or more are a wrong squad."""
    names = _detroit_2005(tmp_path, games=lambda f: f.filter(~(DETROIT & NAME.is_in(MISFILED[2:]))))
    assert set(MISFILED[:2]) <= names


def test_three_players_listed_once_are_a_wrong_squad(tmp_path):
    names = _detroit_2005(tmp_path, games=lambda f: f.filter(~(DETROIT & (NAME == MISFILED[3]))))
    assert not names & set(MISFILED)


def test_players_listed_once_in_different_games_are_kept(tmp_path):
    """The three are moved to a game of their own each, as three separate signings would be."""

    def spread(games):
        others = games.filter(DETROIT)["game_id"].unique().sort().head(3).to_list()
        moved = pl.when(DETROIT & (NAME == MISFILED[0])).then(pl.lit(others[0]))
        for name, game in zip(MISFILED[1:3], others[1:], strict=True):
            moved = moved.when(DETROIT & (NAME == name)).then(pl.lit(game))
        return games.filter(~(DETROIT & (NAME == MISFILED[3]))).with_columns(
            moved.otherwise("game_id").alias("game_id")
        )

    assert set(MISFILED[:3]) <= _detroit_2005(tmp_path, games=spread)


def test_a_wrong_squad_is_not_told_apart_in_a_short_season(tmp_path):
    """In a team's first six games, players it lists once are as likely its own."""

    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2005.parquet")
    others = games.filter(DETROIT, pl.col("game_id") != "250717003")["game_id"].unique().sort()
    later = pl.col("game_id").cast(pl.Int64).is_in(others.tail(-5).cast(pl.Int64).implode())

    def first_six(frame):
        return frame.filter(~(DETROIT & later))

    names = _detroit_2005(tmp_path, games=first_six, box=lambda f: f.filter(~later))
    assert set(MISFILED) <= names


def test_regulars_without_a_minute_are_kept(tmp_path):
    """Being on the bench all season is not a wrong squad: they are listed game after game."""
    bench = ["Barbara Farris", "Kara Braxton", "Ruth Riley"]
    names = _detroit_2005(
        tmp_path,
        box=lambda f: f.with_columns(
            pl.when(DETROIT & NAME.is_in(bench)).then(None).otherwise("minutes").alias("minutes")
        ),
    )
    assert set(bench) <= names


def test_players_listed_once_who_played_are_kept(tmp_path):
    """Three of Detroit's starters, cut down to the one game of May 21, 2005 that they played in."""
    starters = ["Cheryl Ford", "Deanna  Nolan", "Ruth Riley"]
    names = _detroit_2005(
        tmp_path,
        games=lambda f: f.filter(
            ~(DETROIT & NAME.is_in(starters) & (pl.col("game_id") != "250521003"))
        ),
    )
    assert set(starters) <= names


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
    """Refused with or without captures: the season would be published without its later signings."""
    base = tmp_path / "wnba"
    shutil.copytree(BASE, base)
    path = base / "game_rosters/parquet/game_rosters_2025.parquet"
    games = pl.read_parquet(path)
    ids = games["game_id"].unique().sort()
    games.filter(pl.col("game_id").is_in(ids.head(ids.len() // 2).implode())).write_parquet(path)
    (tmp_path / "no_captures/wnba").mkdir(parents=True)
    for raw_root in (RAW, tmp_path / "no_captures"):
        with pytest.raises(build.BuildError, match="rebuild game_rosters first"):
            build.build_season("rosters", 2025, base=base, raw_root=raw_root)


def _captures(tmp_path, season: int, years: dict[int, int]) -> Path:
    """The two real 2026 captures filed under ``season``, each saying the year given for its team."""
    folder = tmp_path / f"raw/wnba/team_rosters/json/{season}"
    folder.mkdir(parents=True)
    for team, page in reshapers._read_rosters(2025, RAW).items():
        moved = page | {"season": page["season"] | {"year": years[team]}}
        (folder / f"{team}.json").write_text(json.dumps(moved))
    return tmp_path / "raw"


def test_a_team_that_moved_on_early_comes_from_the_games(tmp_path):
    """Indiana's page is read as if ESPN had already moved it to 2027; Dallas' is still the season's."""
    raw = _captures(tmp_path, 2026, {3: 2026, 5: 2027})
    built = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    captured = reshapers.rosters_builder(
        2026, raw_root=_captures(tmp_path / "all", 2026, {3: 2026, 5: 2026}), base=BASE
    )
    games = reshapers._rosters_from_games(2026, BASE)
    dallas, indiana = pl.col("team_id") == 3, pl.col("team_id") == 5
    assert built.schema == captured.schema
    assert built.filter(dallas).equals(captured.filter(dallas))
    assert built.filter(indiana).equals(games.filter(indiana))
    assert built.height == captured.filter(dallas).height + games.filter(indiana).height


def test_a_team_without_a_page_comes_from_the_games(tmp_path):
    """Golden State (129689) played in 2025 and has no page; Indiana's page already says 2026."""
    raw = _captures(tmp_path, 2025, {3: 2025, 5: 2026})
    built = reshapers.rosters_builder(2025, raw_root=raw, base=BASE)
    games = reshapers._rosters_from_games(2025, BASE)
    assert built["team_id"].unique().sort().to_list() == [3, 5, 129689]
    # every row says which source it is from
    assert set(built.select("team_id", "roster_source").rows()) == {
        (3, "espn_team_page"),
        (5, "derived_from_box_scores"),
        (129689, "derived_from_box_scores"),
    }
    rest = pl.col("team_id") != 3
    assert built.filter(rest).equals(games.filter(rest))


def test_a_team_that_moved_on_early_fails_without_the_games(tmp_path):
    """Leaving its old roster published is better than publishing the season without the team."""
    raw = _captures(tmp_path, 2026, {3: 2026, 5: 2027})
    with pytest.raises(reshapers.MissingInputError, match="rosters 2026"):
        reshapers.rosters_builder(2026, raw_root=raw, base=tmp_path)


def test_no_page_is_used_when_most_moved_on():
    pages = reshapers._read_rosters(2025, RAW)
    assert reshapers._own_rosters(pages, 2025) == {}
    assert reshapers._own_rosters(pages, 2026) == pages
    kept = pages[3] | {"season": pages[3]["season"] | {"year": 2025}}
    assert reshapers._own_rosters({3: kept, 5: pages[5], 6: pages[5]}, 2025) == {}
    assert set(reshapers._own_rosters({3: kept, 5: pages[5]}, 2025)) == {3}


def test_today_only_columns_are_null(built_2025):
    assert built_2025.select(TODAY_ONLY).null_count().row(0) == (built_2025.height,) * 5


def test_same_columns_and_values_as_the_captured_rosters():
    """2026 has both sources: the published captures and its game rosters agree on every shared column."""
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    built = reshapers._rosters_from_games(2026, BASE)
    # the published file is older than the label
    assert set(built["roster_source"]) == {"derived_from_box_scores"}
    assert built.drop("roster_source").schema == published.schema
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
