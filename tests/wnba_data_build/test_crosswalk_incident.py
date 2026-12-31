"""Full offline replay with local Git objects and the downloaded December baseline."""

import hashlib
import io
import json
import os
import shutil
import subprocess
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import crosswalks as cw

ESPN = "4ca4bc8d5de579536f5578380585270441c5acd4"
STATS = "27eb3a73f1dab107e26055caa5d29cdac020c505"
HISTORY = "b4a6fe1b8bd0378e0d8b1f6ef152f82863f25a17"
RECAPTURE = "3d9c61899afc6c8814c4f4631f9c3157ec3c700d"
RAW_EXTRAS = "afd2aa42289e1220c8fddcb32699e9cc145ba1b7"
COMPILER = "ad47a84bbc4e78147f60034b514ceb72b740d4cf"
RELEASE = {
    "team_crosswalk": "88b1e45ac5f9affd1dea7e775d1c9510e1c8617c47578b149b4b1e99f7d6bb9a",
    "schedule_crosswalk": "de2976177f7f60f68cf372546ef210a8034b58f4afe9ebe7ca2b7429f5ea5433",
    "player_crosswalk": "58f026a9f3c7d2350c5fb95e0c9e7c9544701579f09bcf161e299a21081539bd",
}


def extract(repo, rev, target, *paths):
    data = subprocess.check_output(
        ["git", "-C", repo, "archive", "--format=zip", rev, "--", *paths]
    )
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        archive.extractall(target)


@pytest.mark.skipif(not os.getenv("WNBA_REPLAY_REPOS"), reason="needs local captured archives")
def test_2002_recapture_matches_original_keys(tmp_path, monkeypatch):
    repos = Path(os.environ["WNBA_REPLAY_REPOS"])
    espn, raw = repos / "wehoop-wnba-data", tmp_path / "raw"
    extract(
        repos / "wehoop-wnba-raw",
        RECAPTURE,
        raw,
        "wnba/schedules/parquet/wnba_schedule_2002.parquet",
        "wnba/json/final/22*.json",
    )
    path = "wnba/game_rosters/parquet/game_rosters_2002.parquet"
    extract(espn, "db7a598f7cf02ac63331eb9862a82351e0d73e4c", tmp_path / "prior", path)
    extract(espn, ESPN, tmp_path / "recaptured", path)
    extract(
        espn,
        HISTORY,
        tmp_path,
        "wnba/player_box/parquet/player_box_2002.parquet",
        "wnba/player_core/parquet/player_core_2002.parquet",
        "wnba/schedules/parquet/wnba_schedule_2002.parquet",
        "wnba/crosswalk/parquet/wnba_player_crosswalk_2002.parquet",
    )
    prior = pl.read_parquet(tmp_path / "prior" / path)
    bad = pl.read_parquet(tmp_path / "recaptured" / path)
    root = tmp_path / "wnba"
    games = cw.build_season("game_rosters", 2002, base=root, raw_root=raw)
    keys = ["game_id", "team_id", "athlete_id"]
    assert games.schema == bad.schema and games.height == 5959
    assert games.select(keys).sort(keys).equals(prior.select(keys).sort(keys))
    assert (
        games.select(*keys, "athlete_jersey")
        .sort(keys)
        .equals(prior.select(*keys, "athlete_jersey").sort(keys))
    )
    assert (
        games.filter(pl.col("athlete_id") == 375)
        .sort(keys)
        .equals(prior.filter(pl.col("athlete_id") == 375).sort(keys))
    )
    assert {
        col: games[col].ne_missing(bad[col]).sum()
        for col in games.columns
        if not games[col].equals(bad[col])
    } == {
        "team_id": 330,
        "athlete_id": 34,
        "athlete_uid": 34,
        "athlete_guid": 34,
        "athlete_display_name": 59,
        "athlete_short_name": 36,
        "athlete_jersey": 768,
    }
    season = cw.build_season("rosters", 2002, base=root, raw_root=raw)
    assert season.height == 226
    fire = season.filter(pl.col("team_id") == 12)
    assert fire.height == 13 and fire["team_logo"].null_count() == 0
    assert season.filter(pl.col("athlete_id") == "375").select("team_id", "full_name").rows() == [
        (1, "Dawn Staley")
    ]
    assert "244" not in season["athlete_id"] and 132052 not in season["team_id"]
    ambers = season.filter(pl.col("athlete_id") == "56").row(0, named=True)
    assert (ambers["full_name"], ambers["jersey"]) == ("Monique Ambers", "13")
    assert ambers["date_of_birth"] is None and ambers["link_web"] is None
    assert season.filter(pl.col("athlete_id") == "378")["display_name"].item() == "Jackie Stiles"

    # Equal ESPN keys alone missed the name regressions for Ambers and Stiles.
    monkeypatch.setenv("WEHOOP_WNBA_ALT_DATA_ROOT", str(tmp_path / "offline"))
    extract(
        repos / "wehoop-wnba-stats-raw",
        STATS,
        tmp_path,
        "wnba_stats/json/boxscoretraditionalv3/2002",
        "wnba_stats/json/boxscoresummaryv2/2002",
        "wnba_stats/json/leaguegamelog/2002",
    )
    stage = tmp_path / "stage"
    cw.rebuild(root, tmp_path / "wnba_stats/json", stage, 2002, "player_crosswalk", offline=True)
    players = pl.read_parquet(cw.parquet(stage, "player_crosswalk", 2002))
    assert players.height == 226
    matches = players.filter(pl.col("espn_athlete_id").is_in(["375", "56", "378"]))
    assert set(matches.select("espn_full_name", "wnba_player_id", "match_method").rows()) == {
        ("Dawn Staley", "100372", "exact_name"),
        ("Monique Ambers", "100036", "exact_name"),
        ("Jackie Stiles", "100676", "exact_name"),
    }


def _prior_plays(path):
    """Read participant slots directly, independently of the production parser."""
    rows = []
    for file in path.glob("*.json"):
        for play in json.loads(file.read_bytes())["plays"]:
            rows.append(
                {
                    "game_id": file.stem,
                    "id": play["id"],
                    "team_id": play.get("team.id"),
                    "home_team_id": play["homeTeamId"],
                    "away_team_id": play["awayTeamId"],
                    **{
                        f"athlete_id_{i + 1}": play.get(f"participants.{i}.athlete.id")
                        for i in range(3)
                    },
                }
            )
    return pl.DataFrame(rows, infer_schema_length=None).cast(pl.Int64).sort("game_id", "id")


@pytest.mark.skipif(not os.getenv("WNBA_REPLAY_REPOS"), reason="needs local captured archives")
def test_2002_archive_chain(tmp_path):
    repos = Path(os.environ["WNBA_REPLAY_REPOS"])
    raw, root, baseline = tmp_path / "raw", tmp_path / "wnba", tmp_path / "baseline"
    source = repos / "wehoop-wnba-raw"
    games = "wnba/json/final/22*.json"
    extract(source, RECAPTURE + "^", tmp_path / "prior", games)
    extract(source, RECAPTURE, raw, games, "wnba/schedules/parquet/wnba_schedule_2002.parquet")
    extract(
        source,
        RAW_EXTRAS,
        raw,
        "wnba/player_core/json",
        "wnba/player_season_stats/json/2002",
        "wnba/standings/json/2002.json",
    )
    extract(repos / "wehoop-wnba-data", COMPILER, baseline, "wnba/*/parquet/*_2002.parquet")
    old = baseline / "wnba"

    def before(ds):
        return pl.read_parquet(next((old / ds / "parquet").glob("*_2002.parquet")))

    def rebuild(ds):
        return cw.build_season(ds, 2002, base=root, raw_root=raw)

    pbp = rebuild("pbp")
    prior = _prior_plays(tmp_path / "prior/wnba/json/final")
    assert pbp.height == prior.height == 95117
    assert pbp.select(prior.columns).sort("game_id", "id").equals(prior)
    assert pbp.schema == before("pbp").schema
    assert 132052 not in pbp["offense_team_id"]
    pairs = [(f"athlete_id_{i}", f"athlete_name_{i}") for i in range(1, 4)]
    pairs.extend((c, c[:-3] + "_name") for c in pbp.columns if c.endswith("_player_id"))
    identities = {"team_id", "home_team_id", "away_team_id", "offense_team_id"}
    for key, name in pairs:
        identities.update([key, name])
        assert 244 not in pbp[key]
        for aid, label in [(375, "Dawn Staley"), (56, "Monique Ambers"), (378, "Jackie Stiles")]:
            assert pbp.filter(pl.col(key) == aid, pl.col(name).ne_missing(label)).is_empty()
    assert pbp.drop(identities).equals(before("pbp").drop(identities))
    assert (
        pbp.filter(pl.col("foul_player_id") == 56)["foul_player_name"].to_list()
        == ["Monique Ambers"] * 4
    )
    assert sum((pbp[c] == 375).sum() for c, _ in pairs[:3]) == 903

    box = rebuild("player_box")
    roster = rebuild("game_rosters")
    keys = ["game_id", "team_id", "athlete_id"]
    cols = [*keys, "athlete_display_name", "athlete_short_name", "athlete_jersey"]
    assert box.height == 5959
    assert (
        box.select(cols)
        .sort(keys)
        .equals(roster.select(cols).with_columns(pl.col("game_id").cast(pl.Int32)).sort(keys))
    )
    assert box.filter(pl.col("team_id") == 12)["team_uid"].unique().to_list() == ["s:40~l:59~t:12"]
    assert box.filter(pl.col("opponent_team_id") == 12).height == 322
    old_box = before("player_box")
    changed = {c: box[c].ne_missing(old_box[c]).sum() for c in box.columns}
    assert {c: n for c, n in changed.items() if n} == {
        "athlete_id": 34,
        "athlete_display_name": 59,
        "athlete_short_name": 36,
        "athlete_jersey": 768,
        "team_id": 330,
        "team_uid": 330,
        "opponent_team_id": 322,
    }
    shots = rebuild("shots")
    assert shots.height == 40441 and shots.equals(cw.reshapers.shots_from_pbp(pbp))
    assert shots.equals(cw.reshapers.shots_builder(2002, raw_root=raw, base=old))
    assert cw.reshapers.player_box_season_postprocess(box, base=old).equals(box)

    core = rebuild("player_core")
    assert core.height == 208 and 244 not in core["athlete_id"]
    assert core.filter(pl.col("athlete_id").is_in([56, 375, 378])).select(
        "display_name", "date_of_birth"
    ).head(2).rows() == [("Monique Ambers", None), ("Dawn Staley", None)]
    assert core.filter(pl.col("athlete_id") == 378)["display_name"].item() == "Jackie Stiles"
    assert core.equals(cw.reshapers.player_core_builder(2002, raw_root=raw, base=old))
    assert rebuild("rosters").height == 226
    stats = rebuild("player_season_stats")
    assert stats.equals(cw.reshapers.player_season_stats_builder(2002, raw_root=raw, base=old))
    assert stats.height == 8525 and set(stats["team_id"]) == set(range(1, 17))
    assert stats.filter(pl.col("athlete_id") == 378)["athlete_display_name"].unique().to_list() == [
        "Jackie Stiles"
    ]
    # The current helper expands the captured shooting splits. Every legacy stat survives.
    assert (
        stats.select("athlete_id", "athlete_jersey")
        .unique()
        .join(
            box.select("athlete_id", "athlete_jersey").unique(),
            on=["athlete_id", "athlete_jersey"],
            how="anti",
            nulls_equal=True,
        )
        .is_empty()
    )
    legacy = before("player_season_stats").drop("team_id", "athlete_display_name", "athlete_jersey")
    assert (
        stats.join(
            legacy, on=["athlete_id", "category", "stat_name"], how="semi", maintain_order="left"
        )
        .select(legacy.columns)
        .equals(legacy)
    )
    keys = ["athlete_id", "category", "stat_name"]
    expected = {
        (aid, category, key): (value, float(value))
        for aid, category, name, pair in legacy.select(*keys, "display_value").iter_rows()
        if "-" in name
        for key, value in zip(name.split("-"), pair.split("-"), strict=True)
    }
    extra = stats.join(legacy, on=keys, how="anti")
    assert extra.height == len(expected) == 1860
    assert {
        (aid, category, key): (label, value)
        for aid, category, key, label, value in extra.select(
            *keys, "display_value", "value"
        ).iter_rows()
    } == expected
    standings = rebuild("standings")
    assert standings.filter(pl.col("team_id") == 12).height == 21
    assert standings.drop("team_id", "team_uid").equals(
        before("standings").drop("team_id", "team_uid")
    )


@pytest.mark.skipif(not os.getenv("WNBA_REPLAY_REPOS"), reason="needs local captured archives")
@pytest.mark.parametrize(
    "year,listings,shared,lines",
    [
        (2003, 34, 34, 10),
        (2019, 34, 34, 18),
        (2022, 39, 39, 35),
        (2023, 24, 21, 8),
    ],
)
def test_historical_name_order(tmp_path, monkeypatch, year, listings, shared, lines):
    """Validate the only new season pair independently against same-game box scores."""
    repos = Path(os.environ["WNBA_REPLAY_REPOS"])
    ds = "player_crosswalk"
    root = tmp_path / "wnba"
    stats = tmp_path / "wnba_stats/json"
    stage = tmp_path / "stage"
    monkeypatch.setenv("WEHOOP_WNBA_ALT_DATA_ROOT", str(tmp_path / "offline"))
    extract(
        repos / "wehoop-wnba-data",
        ESPN,
        tmp_path,
        f"wnba/schedules/parquet/wnba_schedule_{year}.parquet",
        f"wnba/game_rosters/parquet/game_rosters_{year}.parquet",
        f"wnba/player_box/parquet/player_box_{year}.parquet",
        f"wnba/crosswalk/parquet/wnba_*_crosswalk_{year}.parquet",
    )
    extract(
        repos / "wehoop-wnba-stats-raw",
        STATS,
        tmp_path,
        *(
            f"wnba_stats/json/{source}/{year}"
            for source in ("boxscoretraditionalv3", "boxscoresummaryv2", "leaguegamelog")
        ),
    )
    keys = ["espn_team_id", "espn_athlete_id"]
    old = pl.read_parquet(cw.parquet(root, ds, year)).sort(keys)
    assert cw.rebuild(root, stats, stage, year, ds, offline=True)
    new = pl.read_parquet(cw.parquet(stage, ds, year)).sort(keys)
    assert old.schema == new.schema and old.height == new.height
    changed = {c: old[c].ne_missing(new[c]).sum() for c in old.columns if not old[c].equals(new[c])}
    assert changed == dict.fromkeys(
        ["wnba_player_id", "wnba_player_name", "match_method", "match_confidence", "match_keys"], 1
    )
    team, aid, pid, espn_name, stats_name = (
        (14, 483, 100876, "Jung Sun-Min", "Sun Min Jung")
        if year == 2003
        else (9, 4337216, 1629566, "Han Xu", "Xu Han")
    )
    pick = (pl.col("espn_team_id") == team) & (pl.col("espn_athlete_id") == str(aid))
    assert old.filter(pick)["wnba_player_id"].item() is None
    assert new.filter(pick).select(
        "espn_full_name", "wnba_player_id", "wnba_player_name", "match_method", "match_confidence"
    ).rows() == [(espn_name, str(pid), stats_name, "name_order", 1.0)]
    assert new.filter(pl.col("wnba_player_id") == str(pid)).height == 1
    games = pl.read_parquet(cw.parquet(root, "schedule_crosswalk", year))
    roster = pl.read_parquet(root / f"game_rosters/parquet/game_rosters_{year}.parquet")
    boxes = pl.read_parquet(root / f"player_box/parquet/player_box_{year}.parquet")
    member = (pl.col("team_id") == team) & (pl.col("athlete_id") == aid)
    listed = roster.filter(member).join(
        games, left_on="game_id", right_on="espn_game_id", validate="1:1"
    )
    assert listed.height == roster.filter(member).height == listings
    box = {str(r["game_id"]): r for r in boxes.filter(member).iter_rows(named=True)}
    count = compared = 0
    metrics = {
        "field_goals_made": "fieldGoalsMade",
        "field_goals_attempted": "fieldGoalsAttempted",
        "three_point_field_goals_made": "threePointersMade",
        "three_point_field_goals_attempted": "threePointersAttempted",
        "free_throws_made": "freeThrowsMade",
        "free_throws_attempted": "freeThrowsAttempted",
        "offensive_rebounds": "reboundsOffensive",
        "defensive_rebounds": "reboundsDefensive",
        "rebounds": "reboundsTotal",
        "assists": "assists",
        "steals": "steals",
        "blocks": "blocks",
        "turnovers": "turnovers",
        "fouls": "foulsPersonal",
        "points": "points",
    }
    for row in listed.iter_rows(named=True):
        assert row["athlete_display_name"] == espn_name
        line = box.get(row["game_id"], {})
        gid = row["wnba_game_id"]
        if gid is None:
            assert row["did_not_play"]
            continue
        game = json.loads((stats / f"boxscoretraditionalv3/{year}/{gid}.json").read_bytes())[
            "boxScoreTraditional"
        ]
        side = "home" if row["home_espn_team_id"] == team else "away"
        assert row[side + "_espn_team_id"] == team
        club = game[side + "Team"]
        assert str(club["teamId"]) == row["wnba_" + side + "_team_id"]
        players = [p for p in club["players"] if p["personId"] == pid]
        if not players:
            assert line.get("minutes") == 0 and line["points"] == 0
            continue
        (player,) = players
        assert player["firstName"] + " " + player["familyName"] == stats_name
        count += 1
        if line.get("points") is not None:
            assert all(line[k] == player["statistics"][v] for k, v in metrics.items())
            compared += 1
    assert (count, compared) == (shared, lines)


@pytest.mark.skipif(not os.getenv("WNBA_REPLAY_REPOS"), reason="needs local captured archives")
def test_december_corrections(tmp_path, monkeypatch):
    repos = Path(os.environ["WNBA_REPLAY_REPOS"])
    espn = repos / "wehoop-wnba-data"
    stats_repo = repos / "wehoop-wnba-stats-raw"
    baseline = Path(os.environ["WNBA_REPLAY_BASELINE"])
    monkeypatch.setenv("WEHOOP_WNBA_ALT_DATA_ROOT", str(tmp_path / "offline"))
    root = tmp_path / "wnba"
    stats = tmp_path / "wnba_stats/json"
    stage = tmp_path / "stage"
    schedule = "wnba/schedules/parquet/wnba_schedule_2026.parquet"
    roster = "wnba/game_rosters/parquet/game_rosters_2026.parquet"
    paths = [
        f"wnba_stats/json/{name}/2026"
        for name in ("boxscoretraditionalv3", "boxscoresummaryv2", "leaguegamelog")
    ]
    extract(espn, ESPN + "^", tmp_path, schedule, roster)
    extract(stats_repo, STATS + "^", tmp_path, *paths)
    before = cw.fingerprints(root, stats, 2026)
    old = pl.read_parquet(tmp_path / schedule).sort("game_id")
    extract(espn, ESPN, tmp_path, schedule)
    new = pl.read_parquet(tmp_path / schedule).sort("game_id")
    venues = new.filter(new["venue_indoor"].ne_missing(old["venue_indoor"]))
    assert venues["game_id"].to_list() == [401857062, 401857124, 401857158]
    assert new.filter(pl.col("game_id") == 401918311).select("home_score", "away_score").row(0) == (
        68,
        63,
    )
    # Neither the three venue-only edits nor status/score columns feed matching.
    assert cw.fingerprints(root, stats, 2026) == before
    count = pl.read_parquet(tmp_path / roster).height
    extract(espn, ESPN, tmp_path, roster)
    assert pl.read_parquet(tmp_path / roster).height == count + 27
    roster_change = cw.fingerprints(root, stats, 2026)
    assert all(before[k] != roster_change[k] for k in cw.DATASETS)
    extract(stats_repo, STATS, tmp_path, *paths)
    captured = cw.fingerprints(root, stats, 2026)
    assert all(captured[k] != roster_change[k] for k in cw.DATASETS)
    extract(
        espn,
        HISTORY,
        tmp_path,
        "wnba/schedules/wnba_schedule_master.parquet",
        *(schedule.replace("2026", str(y)) for y in range(1997, 2002)),
    )
    assert cw.fingerprints(root, stats, 2026) == captured
    assert cw.seasons(root, stats, 2027) == [2027, 2026]
    # Only the schedule has arrived. A completed game rules out preseason idle.
    isolated = tmp_path / "schedule-only"
    (isolated / schedule).parent.mkdir(parents=True)
    shutil.copyfile(tmp_path / schedule, isolated / schedule)
    with pytest.raises(FileNotFoundError):
        cw.reconcile(
            isolated / "wnba",
            isolated / "stats",
            2026,
            now=datetime(2026, 12, 30, tzinfo=timezone.utc),
            check=True,
        )

    for ds in cw.DATASETS:
        dest = cw.parquet(root, ds, 2026)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(baseline / dest.name, dest)
        assert hashlib.sha256(dest.read_bytes()).hexdigest() == RELEASE[ds]
    assert (
        cw.reconcile(
            root, stats, 2026, now=datetime(2027, 1, 1, tzinfo=timezone.utc), dry_run=stage
        )
        == 0
    )
    for ds, rows, keys in (
        ("team_crosswalk", 15, ["espn_team_id"]),
        ("schedule_crosswalk", 356, ["espn_game_id"]),
        ("player_crosswalk", 269, ["espn_team_id", "espn_athlete_id"]),
    ):
        a, b = (pl.read_parquet(cw.parquet(p, ds, 2026)).sort(keys) for p in (root, stage))
        assert a.height == b.height == rows and a.schema == b.schema
        assert a.select(keys).equals(b.select(keys))
        for col in a.columns:
            if col.endswith("_id"):
                assert not (a[col].is_not_null() & a[col].ne_missing(b[col])).any(), col
        if ds == "schedule_crosswalk":

            def game(frame):
                return (
                    frame.filter(pl.col("espn_game_id") == "401918311")
                    .select("wnba_game_id", "match_method", "fox_game_id", "yahoo_game_id")
                    .row(0)
                )

            assert game(a) == (None, "espn_only", "2593", "wnba.g.20261031019")
            assert game(b) == ("1042600307", "both", "2593", "wnba.g.20261031019")
        if ds == "team_crosswalk":
            assert a.equals(b)
    # The playoff log supplies the date without a summary, but not the game
    # code. Only the schedule should become pending on that change.
    (stats / "boxscoresummaryv2/2026/1042600307.json").unlink()
    fallback = cw.fingerprints(root, stats, 2026)
    assert [ds for ds in cw.DATASETS if captured[ds] != fallback[ds]] == ["schedule_crosswalk"]
    (stats / "leaguegamelog/2026/playoffs.json").unlink()
    with pytest.raises(ValueError, match="incomplete Stats"):
        cw.fingerprints(root, stats, 2026)
