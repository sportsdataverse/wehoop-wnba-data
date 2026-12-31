"""Offline Finals replay. No fabricated games or player mappings.

Fixtures are selected columns of ESPN 4ca4bc8d5 (game 401918311, all 27 roster
rows), the two complete Stats responses at 27eb3a73f (1042600307, gzipped)
and the corresponding row downloaded from wnba_crosswalk on December 31.
"""

import json
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest
from wnba_data_build import crosswalks as cw
from wnba_data_build import reshapers

JAN = datetime(2027, 1, 1, tzinfo=timezone.utc)
FIXTURE = Path(__file__).parent / "fixtures/wnba_finals"


@pytest.fixture
def capture(tmp_path, monkeypatch):
    root, stats = tmp_path / "wnba", tmp_path / "stats"
    monkeypatch.setenv("WEHOOP_WNBA_ALT_DATA_ROOT", str(tmp_path / "alt"))
    for ds, name in (
        ("schedules", "wnba_schedule"),
        ("game_rosters", "game_rosters"),
        ("crosswalk", "wnba_schedule_crosswalk"),
    ):
        target = root / ds / "parquet"
        target.mkdir(parents=True)
        shutil.copy(FIXTURE / f"{name}_2026.parquet", target)
    for name in ("boxscoretraditionalv3", "boxscoresummaryv2"):
        target = stats / name / "2026"
        target.mkdir(parents=True)
        shutil.copy(FIXTURE / f"{name}.json.gz", target / "1042600307.json")
    monkeypatch.setattr(cw.publish, "_gh", lambda *a: pytest.fail("unexpected gh call"))
    monkeypatch.setattr(cw.publish, "_release_digests", lambda *a: pytest.fail("release lookup"))
    monkeypatch.setattr(cw.publish, "check_release_contiguous", lambda spec: None)
    return root, stats


def test_rollover_and_isolated_dry_run(capture, tmp_path, capsys):
    root, stats = capture
    assert cw.seasons(root, stats, JAN.year) == [2027, 2026]
    stage = tmp_path / "scratch"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    for year in cw.seasons(root, stats, JAN.year):
        assert cw.reconcile(root, stats, year, now=JAN, dry_run=stage) == 0
    assert "idle 2027" in capsys.readouterr().out
    assert before == {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    games = pl.read_parquet(cw.parquet(stage, "schedule_crosswalk", 2026))
    assert games.select(
        "espn_game_id", "wnba_game_id", "match_method", "fox_game_id", "yahoo_game_id"
    ).rows() == [("401918311", "1042600307", "both", "2593", "wnba.g.20261031019")]
    with pytest.raises(FileNotFoundError):
        cw.reconcile(root, stats, 2027, now=JAN, explicit=True, dry_run=stage)


def test_partial_publish_retry_and_unchanged_ack(capture, monkeypatch):
    root, stats = capture
    calls = []

    def upload(spec, *args, **kwargs):
        calls.append(spec.dataset)
        if calls == ["team_crosswalk", "schedule_crosswalk"]:
            raise RuntimeError("interrupted upload")

    monkeypatch.setattr(cw.publish, "publish_dataset", upload)

    def run():
        return cw.reconcile(root, stats, 2026, now=JAN)

    receipt = root / "crosswalk/processed/2026.json"
    assert run() == 1
    assert set(json.loads(receipt.read_text())) == {"team_crosswalk", "player_crosswalk"}
    assert pl.read_parquet(cw.parquet(root, "schedule_crosswalk", 2026))["wnba_game_id"][0] is None
    assert run() == 0
    assert calls == [*cw.DATASETS, "schedule_crosswalk"]
    stamps = {p: p.read_bytes() for p in (root / "crosswalk").glob("*.csv")}
    # Reconciliation without a checkpoint must actually build, but not upload
    # or stamp the publication manifests for identical results.
    receipt.unlink()
    calls.clear()
    assert run() == 0
    assert set(json.loads(receipt.read_text())) == set(cw.DATASETS)
    assert stamps and all(p.read_bytes() == data for p, data in stamps.items())
    monkeypatch.setattr(cw, "rebuild", lambda *a, **kw: pytest.fail("already processed"))
    assert run() == 0
    assert not calls


def test_checker_ages_pending_inputs_independently_of_coverage(capture, capsys):
    root, stats = capture
    start = JAN - timedelta(days=8)

    def check(now):
        return cw.reconcile(root, stats, 2026, now=now, check=True)

    assert check(start) == 0
    assert check(start + cw.TOLERANCE) == 0
    # The existing schedule still has both provider ids. Restamping it doesn't
    # acknowledge the new roster and Stats game or restart the pending clock.
    cw.parquet(root, "schedule_crosswalk", 2026).touch()
    assert check(JAN) == 1
    assert "STALE wnba 2026 schedule_crosswalk 8.0d" in capsys.readouterr().out
    (root / "game_rosters/parquet/game_rosters_2026.parquet").unlink()
    assert 2026 in cw.seasons(root, stats, 2027)
    with pytest.raises(FileNotFoundError):
        check(JAN)


def test_missing_stats_and_provider_loss_fail_closed(capture):
    root, stats = capture
    (stats / "boxscoresummaryv2/2026/1042600307.json").unlink()
    with pytest.raises(ValueError, match="incomplete Stats"):
        cw.fingerprints(root, stats, 2026)
    old = pl.read_parquet(cw.parquet(root, "schedule_crosswalk", 2026))
    with pytest.raises(ValueError, match="lost crosswalk rows"):
        reshapers.retain_provider_ids("schedule", old.clear(), old)


def test_failed_forced_refresh_and_rollback_are_pending(capture, monkeypatch, capsys):
    root, stats = capture
    monkeypatch.setattr(cw.publish, "publish_dataset", lambda *a, **kw: None)
    assert cw.reconcile(root, stats, 2026, now=JAN) == 0
    real = cw.rebuild
    attempts = []

    def rebuild(*args, **kwargs):
        attempts.append(args[4])
        if len(attempts) == 2:
            raise OSError("interrupted forced schedule build")
        return real(*args, **kwargs)

    monkeypatch.setattr(cw, "rebuild", rebuild)
    assert cw.reconcile(root, stats, 2026, now=JAN, explicit=True) == 1
    later = JAN + timedelta(days=4)
    assert cw.reconcile(root, stats, 2026, now=later, check=True) == 1
    assert "STALE wnba 2026 schedule_crosswalk" in capsys.readouterr().out
    assert cw.reconcile(root, stats, 2026, now=later) == 0
    assert attempts == [*cw.DATASETS, "schedule_crosswalk"]
    # Restore the actual pre-correction output without changing the inputs.
    path = cw.parquet(root, "schedule_crosswalk", 2026)
    shutil.copyfile(FIXTURE / path.name, path)
    assert cw.reconcile(root, stats, 2026, now=later) == 0
    assert attempts[4:] == ["schedule_crosswalk"]
    assert pl.read_parquet(path)["wnba_game_id"][0] == "1042600307"


def test_default_cli_keeps_prior_season_pending(capture, tmp_path, monkeypatch, capsys):
    root, stats = capture

    class January(datetime):
        @classmethod
        def now(cls, tz=None):
            return JAN

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cw, "datetime", January)
    monkeypatch.setenv("WEHOOP_WNBA_STATS_RAW_ROOT", str(stats))
    monkeypatch.setattr(cw.publish, "publish_dataset", lambda *a, **kw: None)
    assert cw.main(["--publish"]) == 0
    assert "idle 2027" in capsys.readouterr().out
    assert cw.main(["--check"]) == 0
    assert "ok wnba 2026 schedule_crosswalk" in capsys.readouterr().out
    assert cw.main(["--check", "-s", "2027"]) == 1
    assert "ERROR 2027 pending" in capsys.readouterr().out
    assert cw.main(["--check"]) == 1  # explicit pending work is no longer idle
    assert cw.main(["--check", "-s", "2026"]) == 0
    (root / "game_rosters/parquet/game_rosters_2026.parquet").unlink()
    assert cw.main(["--check", "-s", "2026"]) == 1


@pytest.mark.skipif(not shutil.which("bash"), reason="needs bash")
def test_archived_fox_labels_preserve_live_capitalization():
    # Captured 2026 release and parsed Fox archive (76ab46c2f).
    names = pl.DataFrame(
        [
            (5, "5105731", "951", "Grace VanSlooten", "Grace Vanslooten"),
            (14, "4698736", "917", "Flau'jae Johnson", "Flau'Jae Johnson"),
            (16, "5208985", "992", "Alicia Flo´rez", "Alicia Flo´Rez"),
            (16, "4583144", "914", "Cotie McMahon", "Cotie Mcmahon"),
        ],
        schema=["espn_team_id", "espn_athlete_id", "fox_athlete_id", "fox_player", "archived"],
        orient="row",
    )
    live = names.drop("archived")
    archived = names.drop("fox_player").rename({"archived": "fox_player"})
    assert reshapers.retain_provider_ids("player", archived, live, offline=True).equals(live)
    assert reshapers.retain_provider_ids("player", live, archived).equals(live)


def test_wrapper_branches_before_shared_operations(tmp_path):
    # Put the lock itself in the sandbox so a regression can't truncate a real lock.
    script = Path(__file__).parents[2] / "scripts/cron_crosswalks.sh"
    copy = tmp_path / "scripts/cron_crosswalks.sh"
    copy.parent.mkdir()
    copy.write_text(
        script.read_text().replace("/tmp/git_pull_sdv.lock", "shared.lock"), newline="\n"
    )
    run = subprocess.run(
        [
            shutil.which("bash"),
            "-c",
            """
        git() { exit 91; }
        gh() { exit 92; }
        flock() { exit 93; }
        mktemp() { mkdir scratch && echo scratch; }
        uv() { echo "$*"; }
        source scripts/cron_crosswalks.sh -n -s 2026
        """,
            "scripts/cron_crosswalks.sh",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert not (tmp_path / "shared.lock").exists()
    assert (
        "run --no-sync python -m wnba_data_build crosswalks -s 2026 --dry-run scratch" in run.stdout
    )
    assert "--publish" not in run.stdout
