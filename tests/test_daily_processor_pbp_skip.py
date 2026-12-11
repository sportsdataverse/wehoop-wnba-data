"""Smoke test of ``run_py`` in ``scripts/daily_wnba_data_processor.sh`` (Git Bash / bash): a failed pbp build skips the
datasets that read its output and puts the working tree's pbp files back to the last commit.

The test extracts ``discard_local_pbp`` and ``run_py`` from the script, runs them in a throw-away git repo
and puts a fake ``uv`` first on PATH (it records each ``--dataset`` and fails the pbp one after writing a
pbp file). Nothing here touches the network or the real data tree.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "daily_wnba_data_processor.sh"
BASH = shutil.which("bash")
wnba = "wnba"

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


def _function(text: str, name: str) -> str:
    """The text of shell function ``name`` (from its ``name() {`` line to the closing brace at its indent)."""
    m = re.search(rf"^([ \t]*){name}\(\) \{{\n.*?^\1\}}\n", text, flags=re.S | re.M)
    assert m, f"{name} not found in {SCRIPT.name}"
    return m.group(0)


FAKE_UV = """#!/usr/bin/env bash
# fake `uv run python -m wnba_data_build --dataset <ds> ...`: log it; the pbp build writes files, then fails
echo "$*" >> "$FAKE_UV_LOG.argv"
ds=""
while [ $# -gt 0 ]; do [ "$1" = "--dataset" ] && ds="$2"; shift; done
echo "$ds" >> "$FAKE_UV_LOG"
if [ "$ds" = "pbp" ] && [ "${FAKE_PBP_FAILS:-1}" = "1" ]; then
  mkdir -p ../wnba/pbp/parquet
  echo new > ../wnba/pbp/parquet/play_by_play_2026.parquet
  echo new > ../wnba/pbp/parquet/play_by_play_2027.parquet
  exit "${FAKE_PBP_RC:-7}"
fi
exit 0
"""


def _run(tmp_path: Path, pbp_fails: bool, pbp_rc: int = 7) -> tuple[list[str], int, Path]:
    text = SCRIPT.read_text(encoding="utf-8")
    functions = _function(text, "discard_local_pbp") + _function(text, "run_py")
    repo = tmp_path / "repo"
    (repo / "wnba" / "pbp" / "parquet").mkdir(parents=True)
    (repo / "python").mkdir()
    old = repo / "wnba" / "pbp" / "parquet" / "play_by_play_2026.parquet"
    old.write_text("old\n")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    (bindir / "uv").write_text(FAKE_UV, encoding="utf-8", newline="\n")
    (bindir / "uv").chmod(0o755)  # bash runs it through PATH; Linux needs the executable bit
    log = tmp_path / "uv.log"
    log.write_text("")
    driver = tmp_path / "driver.sh"
    driver.write_text(
        'set -u\ncd "$REPO"\n'
        "git init -q . && git config user.email t@t && git config user.name t\n"
        "git add -A && git commit -qm base\n"
        "i=2026; RAW_ROOT=x; SEASON_RC=0; PBP_FAILED=0\n"
        + functions
        + 'for ds in pbp team_box player_box shots schedules; do run_py "$ds"; done\n'
        'echo "SEASON_RC=$SEASON_RC"\n',
        encoding="utf-8",
        newline="\n",
    )
    env = {
        **os.environ,
        "REPO": repo.as_posix(),
        "FAKE_UV_LOG": log.as_posix(),
        "FAKE_PBP_FAILS": "1" if pbp_fails else "0",
        "FAKE_PBP_RC": str(pbp_rc),
        "PATH": bindir.as_posix() + os.pathsep + os.environ["PATH"],
    }
    res = subprocess.run(
        [BASH, driver.as_posix()], capture_output=True, text=True, env=env, timeout=120
    )
    assert res.returncode == 0, res.stdout + res.stderr
    rc = int(re.search(r"SEASON_RC=(\d+)", res.stdout).group(1))
    return log.read_text().split(), rc, repo


def test_a_failed_pbp_skips_the_datasets_that_read_it_and_discards_its_local_files(tmp_path):
    ran, rc, repo = _run(tmp_path, pbp_fails=True)
    assert ran == ["pbp"]  # team_box / player_box / shots / schedules never started
    assert rc == 7
    parquet = repo / "wnba" / "pbp" / "parquet"
    assert (parquet / "play_by_play_2026.parquet").read_text().strip() == "old"  # restored
    assert not (parquet / "play_by_play_2027.parquet").exists()  # untracked output removed


def test_a_good_pbp_runs_every_dataset_and_keeps_its_files(tmp_path):
    ran, rc, repo = _run(tmp_path, pbp_fails=False)
    assert ran == ["pbp", "team_box", "player_box", "shots", "schedules"]
    assert rc == 0


def test_only_the_pbp_build_passes_allow_v3_fallback(tmp_path):
    # owner 2026-12-11 (NM-0127): the nightly places by v3 and lets a game fall back with a log line
    _run(tmp_path, pbp_fails=False)
    argv = (tmp_path / "uv.log.argv").read_text().splitlines()
    by_ds = {a.split("--dataset ")[1].split()[0]: a.split() for a in argv}
    assert "--allow-v3-fallback" in by_ds["pbp"]
    assert all("--allow-v3-fallback" not in a for ds, a in by_ds.items() if ds != "pbp")


def test_a_published_pbp_with_a_release_gap_keeps_its_files_and_runs_the_rest(tmp_path):
    ran, rc, repo = _run(
        tmp_path, pbp_fails=True, pbp_rc=3
    )  # exit 3: built and published, then the gap check
    assert ran == ["pbp", "team_box", "player_box", "shots", "schedules"]
    assert rc == 3  # the failure stays visible in the season status
    parquet = repo / "wnba" / "pbp" / "parquet"
    assert (parquet / "play_by_play_2026.parquet").read_text().strip() == "new"  # not discarded
