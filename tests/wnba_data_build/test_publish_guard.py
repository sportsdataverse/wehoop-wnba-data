"""The pre-upload check, on trimmed copies of real files (see fixtures/publish_guard/README.md).

The module, this test and the fixtures are the same in the four ESPN basketball data repos.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import io, publish, publish_guard
from wnba_data_build.config import REGISTRY

FIX = Path(__file__).parent / "fixtures" / "publish_guard"


@pytest.fixture(autouse=True)
def _no_override(monkeypatch):
    monkeypatch.delenv(publish_guard.SKIP_ENV, raising=False)


def _problems(dataset, new, old, base, league="mbb", season=2027):
    old = FIX / old if old else None
    return publish_guard.problems(dataset, season, FIX / new, old, base=base, league=league)


def _tree(tmp_path, **files):
    """A season tree holding the named fixtures: ``player_box="wnba_..."`` etc."""
    names = {"schedules": "mbb_schedule_2027", "player_box": "player_box_2026"}
    for dataset, fixture in files.items():
        dest = tmp_path / dataset / "parquet" / f"{names[dataset]}.parquet"
        dest.parent.mkdir(parents=True)
        shutil.copy(FIX / fixture, dest)
    return tmp_path


# --- the real incidents ---


def test_2026_09_17_wnba_season_stats_shrink(tmp_path):
    before, after = "wnba_season_stats_before.parquet", "wnba_season_stats_shrunk.parquet"
    got = _problems("player_season_stats", after, before, tmp_path, "wnba", 2026)
    assert any("rows fell from 10,045 to 43" in p for p in got)
    # The next day's full file passes against the good one and against the broken one.
    good = "wnba_season_stats_after.parquet"
    assert _problems("player_season_stats", good, before, tmp_path, "wnba", 2026) == []
    assert _problems("player_season_stats", good, after, tmp_path, "wnba", 2026) == []


def test_season_stats_must_cover_the_players_with_minutes(tmp_path):
    base = _tree(tmp_path, player_box="wnba_player_box.parquet")
    full = _problems(
        "player_season_stats", "wnba_season_stats_after.parquet", None, base, "wnba", 2026
    )
    assert full == []
    # Caught with nothing published to compare with, as on the first build of a season.
    got = _problems(
        "player_season_stats", "wnba_season_stats_shrunk.parquet", None, base, "wnba", 2026
    )
    assert len(got) == 1 and "players with minutes have no season stats" in got[0]


def test_2026_11_23_mbb_games_lost(tmp_path):
    before, after = "mbb_team_box_before.parquet", "mbb_team_box_lost_games.parquet"
    got = "; ".join(_problems("team_box", after, before, tmp_path))
    assert "distinct game_id fell from 1,226 to 1,046" in got
    # The schedule alone shows it too.
    base = _tree(tmp_path, schedules="mbb_schedule.parquet")
    got = _problems("team_box", after, None, base)
    assert len(got) == 1 and "finals are missing" in got[0]
    assert _problems("team_box", before, None, base) == []


def test_2026_12_03_mbb_columns_lost(tmp_path):
    before, after = "mbb_team_box_with_sc.parquet", "mbb_team_box_without_sc.parquet"
    got = _problems("team_box", after, before, tmp_path)
    assert got == ["lost 2 published column(s): sc_poss, sc_pts"]
    assert _problems("team_box", before, after, tmp_path) == []


# --- real changes that must pass ---


def test_nba_camp_cuts_pass_but_the_same_drop_elsewhere_does_not(tmp_path):
    before, after = "nba_rosters_2026-10-17.parquet", "nba_rosters_2026-10-18.parquet"
    assert _problems("rosters", after, before, tmp_path, "nba") == []
    assert _problems("standings", after, before, tmp_path, "nba") != []


def test_a_nearly_empty_column_may_disappear(tmp_path):
    before, after = "wbb_schedule_with_flag.parquet", "wbb_schedule_without_flag.parquet"
    assert "away_non_div1_team" in pl.read_parquet_schema(FIX / before)
    assert _problems("schedules", after, before, tmp_path, "wbb") == []


def test_two_games_may_go_three_may_not(tmp_path):
    before = FIX / "mbb_team_box_before.parquet"
    games = pl.read_parquet(before)["game_id"].unique().sort()
    small = pl.read_parquet(before).filter(pl.col("game_id").is_in(games.head(50).to_list()))
    small.write_parquet(tmp_path / "old.parquet")
    for lost, ok in ((2, True), (3, False)):
        small.filter(~pl.col("game_id").is_in(games.head(lost).to_list())).write_parquet(
            tmp_path / "new.parquet"
        )
        got = publish_guard.problems(
            "team_box",
            2010,
            tmp_path / "new.parquet",
            tmp_path / "old.parquet",
            base=tmp_path,
            league="mbb",
        )
        assert (got == []) is ok, (lost, got)


def test_a_column_that_goes_all_null_is_lost(tmp_path):
    before = FIX / "mbb_team_box_with_sc.parquet"
    pl.read_parquet(before).with_columns(pl.lit(None).alias("sc_poss")).write_parquet(
        tmp_path / "new.parquet"
    )
    got = publish_guard.problems(
        "team_box", 2010, tmp_path / "new.parquet", before, base=tmp_path, league="mbb"
    )
    assert got == ["1 published column(s) are now all null: sc_poss"]


def test_a_schedule_may_lose_unplayed_games_not_finals(tmp_path):
    before = FIX / "mbb_schedule.parquet"
    df = pl.read_parquet(before).with_row_index("i")
    # The fixture is all finals: mark ten as not played, as a playoff series' spare games are.
    df = df.with_columns((pl.col("i") >= 10).alias("status_type_completed"))
    df.drop("i").write_parquet(tmp_path / "old.parquet")
    for gone, ok in ((pl.col("i") < 10, True), (pl.col("i") >= df.height - 100, False)):
        df.filter(~gone).drop("i").write_parquet(tmp_path / "new.parquet")
        got = publish_guard.problems(
            "schedules",
            2027,
            tmp_path / "new.parquet",
            tmp_path / "old.parquet",
            base=tmp_path,
            league="mbb",
        )
        assert (got == []) is ok, got


def test_a_crosswalk_is_judged_on_the_ids_it_carries(tmp_path):
    ids = pl.read_parquet(FIX / "mbb_team_box_before.parquet")["game_id"].unique().sort()
    old = pl.DataFrame({"espn_game_id": ids}).with_columns(torvik_game_id=pl.col("espn_game_id"))
    unmatched = old.head(100).with_columns(pl.lit(None, ids.dtype).alias("espn_game_id"))
    pl.concat([old, unmatched]).write_parquet(tmp_path / "old.parquet")
    kw = {"base": tmp_path, "league": "mbb"}
    old.write_parquet(tmp_path / "new.parquet")  # the 100 unmatched rows went, no id did
    args = ("schedule_crosswalk", 2027, tmp_path / "new.parquet", tmp_path / "old.parquet")
    assert publish_guard.problems(*args, **kw) == []
    old.head(ids.len() - 100).write_parquet(tmp_path / "new.parquet")
    assert any("distinct espn_game_id fell" in p for p in publish_guard.problems(*args, **kw))


def test_null_ids(tmp_path):
    before = FIX / "mbb_team_box_before.parquet"
    df = pl.read_parquet(before).with_row_index("i")
    df.with_columns(
        pl.when(pl.col("i") % 10 == 0).then(None).otherwise(pl.col("team_id")).alias("team_id")
    ).drop("i").write_parquet(tmp_path / "new.parquet")
    kw = {"base": tmp_path, "league": "mbb"}
    got = publish_guard.problems("team_box", 2010, tmp_path / "new.parquet", before, **kw)
    assert any(p.startswith("team_id is null on 10.0% of rows") for p in got)


def test_old_seasons_are_not_held_to_the_schedule(tmp_path):
    base = _tree(tmp_path, schedules="mbb_schedule.parquet")
    dest = base / "schedules" / "parquet"
    (dest / "mbb_schedule_2027.parquet").rename(dest / "mbb_schedule_2021.parquet")
    assert _problems("team_box", "mbb_team_box_lost_games.parquet", None, base, season=2021) == []


# --- the wiring in publish_dataset ---


def _publish(tmp_path, new, published, calls):
    """Run the real ``publish_dataset`` on team_box 2027 with ``new`` in the tree."""
    dest = tmp_path / "team_box" / "parquet" / "team_box_2027.parquet"
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(FIX / new, dest)
    return publish.publish_dataset(
        REGISTRY["team_box"],
        2027,
        base=tmp_path,
        runner=calls.append,
        exists_check=lambda tag, repo: True,
        published=published,
    )


def _released(team_box):
    """A release holding only this team box: no schedule, so no coverage check."""
    return lambda tag, name, *a: FIX / team_box if name.startswith("team_box") else None


def test_publish_dataset_refuses_before_any_upload(tmp_path):
    calls = []
    with pytest.raises(publish_guard.PublishGuardError, match="1,226 to 1,046.*Not published"):
        _publish(
            tmp_path,
            "mbb_team_box_lost_games.parquet",
            _released("mbb_team_box_before.parquet"),
            calls,
        )
    assert calls == []


def _git(repo, *args):
    who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
    subprocess.run(["git", "-C", str(repo), *who, *args], check=True, capture_output=True)


def test_a_refused_file_does_not_stay_in_the_tree(tmp_path, capsys):
    """Later steps of the run and the commit see the last good season, and only that one goes back."""
    spec = REGISTRY["team_box"]
    good, thin = (FIX / f"mbb_team_box_{n}.parquet" for n in ("before", "lost_games"))
    parquet = io.write_dataset(pl.read_parquet(good), spec, 2027, base=tmp_path)[0]
    manifest = io.manifest_path(spec, tmp_path)  # by hand: not every repo keeps one for team_box
    manifest.write_text("season,row_count\n2025,1\n2027,2452\n")
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", "team_box/parquet", str(manifest))
    _git(tmp_path, "commit", "-qm", "good")
    was = parquet.read_bytes()
    io.write_dataset(pl.read_parquet(good), spec, 2026, base=tmp_path)  # published this run
    built = io.write_dataset(pl.read_parquet(thin), spec, 2027, base=tmp_path)
    manifest.write_text("season,row_count\n2025,1\n2026,2452\n2027,2092\n")
    assert parquet.read_bytes() != was
    with pytest.raises(publish_guard.PublishGuardError, match="refused files are in") as exc:
        publish.publish_dataset(
            spec,
            2027,
            base=tmp_path,
            runner=[].append,
            exists_check=lambda tag, repo: True,
            published=_released("mbb_team_box_before.parquet"),
        )
    assert "::error ::team_box 2027: rows fell" in capsys.readouterr().out
    assert parquet.read_bytes() == was
    assert manifest.read_text() == "season,row_count\n2025,1\n2026,2452\n2027,2452\n"
    assert (parquet.parent / "team_box_2026.parquet").exists()
    # What was never committed (the gitignored .rds) is gone from the tree, and kept elsewhere.
    kept = Path(re.search(r"refused files are in (\S+?)\. Not published", str(exc.value))[1])
    assert {f.name for f in kept.iterdir()} == {f.name for f in built if "2027" in f.name}
    assert [f.name for f in tmp_path.glob("team_box/*/*_2027.*")] == [parquet.name]
    assert pl.read_parquet(kept / parquet.name).height == pl.read_parquet(thin).height
    shutil.rmtree(kept)


def test_an_append_log_loses_only_the_refused_rows():
    head = b"season,row_count\n2027,5\n2026,9\n2027,7\n"
    now = head + b"2026,9\n2027,2\n2027,3\n"
    assert publish_guard._season_rows_back(now, head, 2027) == head + b"2026,9\n"


def test_a_first_season_refused_leaves_nothing(tmp_path):
    f = tmp_path / "team_box_2027.parquet"
    shutil.copy(FIX / "mbb_team_box_before.parquet", f)
    assert publish_guard.put_back([f], 2027) is None  # not a git checkout: left alone
    assert f.exists()
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "empty")
    shutil.rmtree(publish_guard.put_back([f], 2027))
    assert not f.exists()


def test_a_new_manifest_keeps_the_seasons_that_were_published(tmp_path):
    """A range build into a fresh directory: git has no manifest yet to go back to."""
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "empty")
    manifest = tmp_path / "team_box_in_data_repo.csv"
    manifest.write_text("season,row_count\n2026,2452\n2027,2092\n")
    publish_guard.put_back([], 2027, manifest=manifest)
    assert manifest.read_text() == "season,row_count\n2026,2452\n"
    publish_guard.put_back([], 2026, manifest=manifest)
    assert not manifest.exists()


def test_a_file_that_cannot_be_copied_or_restored_does_not_stop_the_others(
    tmp_path, monkeypatch, capsys
):
    a, b = tmp_path / "a_2027.parquet", tmp_path / "b_2027.parquet"
    for f in (a, b):
        f.write_bytes(b"good")
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", a.name, b.name)
    _git(tmp_path, "commit", "-qm", "good")
    for f in (a, b):
        f.write_bytes(b"refused")

    def full(*_, **__):
        raise OSError(28, "No space left on device")

    with monkeypatch.context() as m:
        m.setattr(publish_guard.shutil, "copy2", full)
        shutil.rmtree(publish_guard.put_back([a, b], 2027))
    assert (a.read_bytes(), b.read_bytes()) == (b"good", b"good")
    assert "::warning ::no copy kept of the refused a_2027.parquet" in capsys.readouterr().out

    for f in (a, b):
        f.write_bytes(b"refused")
    swap = publish_guard.os.replace
    monkeypatch.setattr(publish_guard.os, "replace", lambda s, d: full() if d == a else swap(s, d))
    with pytest.raises(OSError, match=r"do not commit: .*a_2027\.parquet") as exc:
        publish_guard.put_back([a, b], 2027)
    assert b.read_bytes() == b"good" and b.name not in str(exc.value)
    assert not list(tmp_path.glob("*.tmp"))


def test_coverage_reads_the_release_when_the_tree_has_no_schedule(tmp_path, caplog):
    new, asked = FIX / "mbb_team_box_lost_games.parquet", []

    def run(schedule):
        def get(tag, name):
            asked.append((tag, name))
            return schedule

        kw = {"base": tmp_path, "league": "mbb", "get": get}
        return publish_guard.problems("team_box", 2027, new, None, **kw)

    assert any("finals are missing" in p for p in run(FIX / "mbb_schedule.parquet"))
    assert asked == [("espn_mens_college_basketball_schedules", "mbb_schedule_2027.parquet")]
    assert run(None) == []  # a season nobody has published a schedule for
    assert "coverage not checked" in caplog.text


def test_the_reference_tags_are_the_ones_this_repo_publishes():
    for dataset in ("schedules", "player_box"):
        suffix = {"player_box": "player_boxscores"}.get(dataset, dataset)
        assert REGISTRY[dataset].tag == publish_guard._TAG_ROOT["wnba"] + suffix


def test_publish_dataset_uploads_a_good_file_and_honours_the_override(tmp_path, monkeypatch):
    calls = []
    _publish(
        tmp_path,
        "mbb_team_box_before.parquet",
        _released("mbb_team_box_lost_games.parquet"),
        calls,
    )
    assert any(c[:2] == ["release", "upload"] for c in calls)
    calls.clear()
    monkeypatch.setenv(publish_guard.SKIP_ENV, "true")  # what the workflow input renders to
    _publish(
        tmp_path,
        "mbb_team_box_lost_games.parquet",
        _released("mbb_team_box_before.parquet"),
        calls,
    )
    assert any(c[:2] == ["release", "upload"] for c in calls)


class _Proc:
    def __init__(self, returncode, stderr=""):
        self.returncode, self.stderr = returncode, stderr


@pytest.mark.parametrize(
    "stderr",
    ["no assets match the file pattern", "no assets to download", "release not found"],
    ids=["asset", "empty_release", "tag"],
)
def test_nothing_published_yet_is_not_an_error(tmp_path, monkeypatch, stderr):
    answers = [_Proc(1, stderr), _Proc(1, "gh: Not Found (HTTP 404)")]
    monkeypatch.setattr(publish_guard.subprocess, "run", lambda *a, **k: answers.pop(0))
    assert publish_guard.download_published("t", "a.parquet", "o/r", tmp_path) is None


@pytest.mark.parametrize(
    "reason", ["gh: API rate limit exceeded for user ID 1. (HTTP 403)", "gh: HTTP 502", ""]
)
def test_not_found_is_not_believed_when_github_did_not_answer(tmp_path, monkeypatch, reason):
    """At the request limit gh says "release not found" of a release that exists."""
    asked = []

    def run(args, **kwargs):
        asked.append(args)
        return _Proc(1, reason if args[1] == "api" else "release not found")

    monkeypatch.setattr(publish_guard.time, "sleep", lambda s: None)
    monkeypatch.setattr(publish_guard.subprocess, "run", run)
    with pytest.raises(publish_guard.PublishGuardError, match="could not read the published") as e:
        publish_guard.download_published("t", "a.parquet", "o/r", tmp_path)
    assert reason in str(e.value) and "not found" not in str(e.value)
    assert asked[1] == ["gh", "api", "repos/o/r/releases/tags/t", "--silent"] and len(asked) == 6


def test_a_download_that_missed_a_live_release_is_tried_again(tmp_path, monkeypatch):
    answers = [_Proc(1, "release not found"), _Proc(0), _Proc(0)]
    monkeypatch.setattr(publish_guard.time, "sleep", lambda s: None)
    monkeypatch.setattr(publish_guard.subprocess, "run", lambda *a, **k: answers.pop(0))
    got = publish_guard.download_published("t", "a.parquet", "o/r", tmp_path)
    assert got == tmp_path / "a.parquet" and answers == []


def test_an_unreadable_release_blocks_the_upload(tmp_path, monkeypatch):
    tries = []
    monkeypatch.setattr(publish_guard.time, "sleep", lambda s: None)
    monkeypatch.setattr(
        publish_guard.subprocess, "run", lambda *a, **k: tries.append(a) or _Proc(1, "HTTP 502")
    )
    with pytest.raises(publish_guard.PublishGuardError, match="HTTP 502"):
        publish_guard.check(
            "team_box",
            2027,
            FIX / "mbb_team_box_before.parquet",
            tag="t",
            repo="o/r",
            base=tmp_path,
            league="mbb",
        )
    assert len(tries) == 3


@pytest.mark.parametrize("skip", [False, True])
def test_a_check_that_cannot_run_blocks_unless_overridden(tmp_path, monkeypatch, skip):
    def timed_out(*a, **k):
        raise publish_guard.subprocess.TimeoutExpired("gh", 600)

    monkeypatch.setattr(publish_guard.time, "sleep", lambda s: None)
    monkeypatch.setattr(publish_guard.subprocess, "run", timed_out)
    (tmp_path / "bad.parquet").write_bytes(b"not a parquet")
    kw = {"tag": "t", "repo": "o/r", "base": tmp_path, "league": "mbb"}
    new = FIX / "mbb_team_box_before.parquet"
    if skip:
        monkeypatch.setenv(publish_guard.SKIP_ENV, "1")
    for fetch in (None, lambda *a: tmp_path / "bad.parquet"):
        if skip:
            publish_guard.check("team_box", 2027, new, fetch=fetch, **kw)
            continue
        with pytest.raises(publish_guard.PublishGuardError, match="timed out|could not compare"):
            publish_guard.check("team_box", 2027, new, fetch=fetch, **kw)


def test_publish_files_checks_the_schedule_master(tmp_path, monkeypatch):
    """The season-less extras go through the guard too, and nothing is sent when it refuses."""
    new = tmp_path / "wnba_schedule_master.parquet"
    pl.read_parquet(FIX / "mbb_schedule.parquet").head(50).write_parquet(new)
    calls = []
    monkeypatch.setattr(publish, "_gh", calls.append)
    monkeypatch.setattr(publish, "_release_digests", lambda tag, repo: {})
    monkeypatch.setattr(
        publish.publish_guard, "download_published", lambda *a: FIX / "mbb_schedule.parquet"
    )
    with pytest.raises(publish_guard.PublishGuardError, match="rows fell"):
        publish.publish_files("t", [new])
    assert calls == []
    monkeypatch.setattr(publish.publish_guard, "download_published", lambda *a: new)
    publish.publish_files("t", [new])
    assert calls[0][:4] == ["release", "upload", "t", str(new)]


def test_a_rate_limit_whose_ids_hold_404_is_not_a_missing_release(monkeypatch):
    import subprocess

    import pytest
    from wnba_data_build import publish as mod

    err = "gh: API rate limit exceeded for user ID 14043. (HTTP 403)"

    def run(args, **kwargs):
        if kwargs.get("check"):
            raise subprocess.CalledProcessError(1, args, "", err)
        return subprocess.CompletedProcess(args, 1, "", err)

    monkeypatch.setattr(mod.subprocess, "run", run)
    with pytest.raises((RuntimeError, subprocess.CalledProcessError)):
        mod._release_digests("t", "o/r")
