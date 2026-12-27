"""``run_r`` in the daily processor script (``-l R``): a failed 01 or 02 stops the stages that read its schedule.

01, 02 and 03 hand the season's schedule on through the working tree, each adding its flag (``PBP``,
``team_box``, ``player_box``), and 03 publishes it. The test takes ``run_r`` out of the script and runs it in
a throw-away git repo with a fake ``Rscript`` that rewrites the schedule and fails the stage it is told to.
Same file in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and wehoop-wnba-data.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = next((Path(__file__).resolve().parents[1] / "scripts").glob("daily_*_data_processor.sh"))
LEAGUE = SCRIPT.name.split("_")[1]
BASH = shutil.which("bash")
STAGES = ["01_pbp", "02_team_box", "03_player_box", "04_rosters"]

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")

RSCRIPT = f"""#!/usr/bin/env bash
stage=$(basename "$1" _creation.R); stage=${{stage#espn_{LEAGUE}_}}
echo "$stage" >> "$RAN"
sleep 0.05
if [ "$stage" != "$FAILS" ] || [ -z "${{BEFORE_WRITE:-}}" ]; then
    case "$stage" in
        01*|02*|03*) for f in rds parquet; do echo "$stage" > "{LEAGUE}/schedules/$f/{LEAGUE}_schedule_$3.$f"; done ;;
    esac
fi
[ "$stage" != "$FAILS" ]
"""

BROKEN = {
    "cp": 'cp() { case "$*" in *.parquet) : > "${@: -1}"; return 1 ;; esac; command cp "$@"; }\n',
    "mktemp": "mktemp() { return 1; }\n",
}


def _function(name):
    m = re.search(
        rf"^([ \t]*){name}\(\) \{{\n.*?^\1\}}\n",
        SCRIPT.read_text(encoding="utf-8"),
        flags=re.S | re.M,
    )
    assert m, f"{name} not found in {SCRIPT.name}"
    return m.group(0)


def _keep_block():
    """The lines that copy the schedule aside before the first stage."""
    m = re.search(
        r'^([ \t]*)if \[ "\$LANG_MODE" = "R" \]; then\n[^\n]*SCHEDULE_KEPT=.*?^\1fi\n',
        SCRIPT.read_text(encoding="utf-8"),
        flags=re.S | re.M,
    )
    assert m, f"no schedule copy in {SCRIPT.name}"
    return m.group(0)


def _run(tmp_path, fails, *, before_write=True, breaks="", breaks_later=""):
    """Run the stages for 2027 and return what ran, whether the season passed and the schedule files.

    The failing stage stops before it writes the schedule, or after it with ``before_write=False``. The rds copy
    is ignored by git, as in the repo. 2028 stands for another season: it has an uncommitted change and an
    untracked file that the run must leave alone. ``breaks`` names a command (cp, mktemp) that fails while the
    schedule is copied aside; cp fails on the first of the two files and leaves it empty, as on a full disk.
    ``breaks_later`` names a command that always fails once the stages run.
    """
    folder = tmp_path / "repo" / LEAGUE / "schedules" / "parquet"
    folder.mkdir(parents=True)
    for year in (2027, 2028):
        (folder / f"{LEAGUE}_schedule_{year}.parquet").write_text("before\n")
    rds = folder.parent / "rds" / f"{LEAGUE}_schedule_2027.rds"
    rds.parent.mkdir()
    rds.write_text("before\n")
    (tmp_path / "repo" / ".gitignore").write_text(f"{LEAGUE}/*/rds/\n")
    rscript = tmp_path / "bin" / "Rscript"
    rscript.parent.mkdir()
    rscript.write_text(RSCRIPT, encoding="utf-8", newline="\n")
    rscript.chmod(0o755)
    driver = (
        "set -u\ngit init -q . && git add -A && git -c user.name=t -c user.email=t@t commit -qm base\n"
        f"echo edited > {LEAGUE}/schedules/parquet/{LEAGUE}_schedule_2028.parquet\n"
        f"echo mine > {LEAGUE}/schedules/parquet/notes.txt\n"
        "i=2027; SEASON_RC=0; R_CHAIN_FAILED=0; WP_INPUT_RC=0\n"
        + _function("keep_schedule")
        + _function("put_schedule_back")
        + (BROKEN[breaks] if breaks else "")
        + "LANG_MODE=R\n"
        + _keep_block()
        + (f"unset -f {breaks}\n" if breaks else "")
        + _function("run_r")
        + (f"{breaks_later}() {{ return 1; }}\n" if breaks_later else "")
        + "".join(f"run_r R/espn_{LEAGUE}_{s}_creation.R\n" for s in STAGES)
        + 'echo "SEASON_RC=$SEASON_RC WP_INPUT_RC=$WP_INPUT_RC"\n'
    )
    env = os.environ | {
        "RAN": str(tmp_path / "ran"),
        "FAILS": fails,
        "BEFORE_WRITE": "1" if before_write else "",
        "PATH": f"{rscript.parent}{os.pathsep}{os.environ['PATH']}",
    }
    r = subprocess.run(
        [BASH, "-c", driver],
        cwd=tmp_path / "repo",
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    files = {p.name: p.read_text().strip() for p in folder.iterdir()}
    assert files.pop(f"{LEAGUE}_schedule_2028.parquet") == "edited"
    assert files.pop("notes.txt") == "mine"
    schedule = files.pop(f"{LEAGUE}_schedule_2027.parquet")
    assert files == {}
    assert rds.read_text().strip() == schedule
    # win probabilities are never built on a schedule that was put back (college; the pro scripts have no such step)
    assert ("WP_INPUT_RC=0" in r.stdout) == (schedule != "before" or LEAGUE in ("nba", "wnba"))
    return (tmp_path / "ran").read_text().split(), "SEASON_RC=0" in r.stdout, schedule


@pytest.mark.parametrize("before_write", [True, False])
@pytest.mark.parametrize(
    ("fails", "ran"),
    [
        ("01_pbp", ["01_pbp", "04_rosters"]),
        ("02_team_box", ["01_pbp", "02_team_box", "04_rosters"]),
    ],
)
def test_a_failed_stage_stops_the_ones_that_read_its_schedule_and_puts_the_schedule_back(
    tmp_path, fails, ran, before_write
):
    assert _run(tmp_path, fails, before_write=before_write) == (ran, False, "before")


def test_a_failed_03_puts_the_schedule_back_unless_it_was_complete(tmp_path):
    assert _run(tmp_path / "a", "03_player_box") == (STAGES, False, "before")
    # the season's schedule is published and written, then an all-season file fails
    done = _run(tmp_path / "b", "03_player_box", before_write=False)
    assert done == (STAGES, False, "03_player_box")


def test_every_stage_runs_and_the_schedule_stays_when_none_fails(tmp_path):
    assert _run(tmp_path, "none") == (STAGES, True, "03_player_box")


@pytest.mark.parametrize("breaks", sorted(BROKEN))
def test_no_stage_touches_the_schedule_when_it_could_not_be_copied_aside(tmp_path, breaks):
    assert _run(tmp_path, "none", breaks=breaks) == (["04_rosters"], False, "before")


@pytest.mark.parametrize("breaks", ["cp", "mktemp"])
def test_the_schedule_is_put_back_on_a_full_disk(tmp_path, breaks):
    assert _run(tmp_path, "03_player_box", breaks_later=breaks) == (STAGES, False, "before")
