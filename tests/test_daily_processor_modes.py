"""``-l derived`` and ``-l schedules`` of ``scripts/daily_wnba_data_processor.sh``, and the daily percentiles step.

Runs the processor's own code (cut out of the script) under bash with ``uv`` stubbed. Nothing here
touches the network or the real data tree.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SH = Path(__file__).resolve().parents[1] / "scripts" / "daily_wnba_data_processor.sh"
TEXT = SH.read_text(encoding="utf-8")
BASH = shutil.which("bash")

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


def _cut(start: str, end: str) -> str:
    """The script from the line starting ``start`` through the next line that is exactly ``end``."""
    lines = TEXT.splitlines()
    i = next(n for n, line in enumerate(lines) if line.strip().startswith(start))
    indent = lines[i][: len(lines[i]) - len(lines[i].lstrip())]
    j = next(n for n in range(i, len(lines)) if lines[n] == indent + end)
    return "\n".join(line[len(indent) :] for line in lines[i : j + 1])


SETUP = "\n".join(
    [
        *(
            line
            for line in TEXT.splitlines()
            if re.match(r"PY_(DATASETS|CROSSWALKS|DERIVED)=", line)
        ),
        _cut("declare -A DERIVED_DEPENDS_ON=(", ")"),
        _cut("declare -A DERIVED_FIRST_SEASON=(", ")"),
        *(
            next(line for line in TEXT.splitlines() if line.startswith(f'[ "$LANG_MODE" = "{m}" ]'))
            for m in ("derived", "schedules")
        ),
    ]
)
#: The build part of the season loop: the variables it resets through the derived step.
SEASON = "\n".join(
    [
        "SEASON_RC=0; PBP_FAILED=0; DS_FAILED=''; BUILD_MARK=mark",
        _cut("run_py() {", "}"),
        _cut("run_py_derived() {", "}"),
        'if [ "$LANG_MODE" != "R" ]; then for ds in $PY_DATASETS; do run_py "$ds"; done; fi',
        _cut('if [ "${SDV_PUBLISH_DERIVED:-}" = "1" ] && [ "$LANG_MODE" != "R" ]; then', "fi"),
    ]
)


def _run(
    tmp_path: Path,
    mode: str = "python",
    *,
    publish: str = "",
    fail: str = "",
    no_rows: str = "",
    rc: int = 1,
    i=2026,
):
    """``fail``'s builder exits ``rc``; ``no_rows``'s exits 0 and leaves the last file in place."""
    # yesterday's files, then the season's start mark: only a file this run writes is newer
    for ds in ("team_box", "schedules"):
        old = tmp_path / "wnba" / ds / "parquet" / f"{ds}_{i}.parquet"
        old.parent.mkdir(parents=True, exist_ok=True)
        old.write_text("old")
        os.utime(old, (1_000, 1_000))
    (tmp_path / "mark").write_text("")
    os.utime(tmp_path / "mark", (2_000, 2_000))
    script = "\n".join([
        "set -u",
        "discard_local_pbp() { :; }",
        f"i={i}; LANG_MODE={mode}; SDV_PUBLISH_DERIVED='{publish}'",
        _cut('case "$LANG_MODE" in', "esac"),
        SETUP,
        'uv() { echo "$*" >> "$ARGS"; local out=0',
        f'[ "$6" = "{fail}" ] && out={rc}',
        # exit 3 has written and published its file
        f'case "$out$6" in 1*|?{no_rows or "-"}) return $out;; esac',
        '[ "$5" = "--dataset" ] && [ -d "../wnba/$6/parquet" ] && echo new > "../wnba/$6/parquet/$6_$i.parquet"',
        "return $out; }",
        SEASON,
        'echo "SEASON_RC=$SEASON_RC"; echo "CROSSWALKS=$(set -- $PY_CROSSWALKS; echo $#)"',
    ])  # fmt: skip
    (tmp_path / "python").mkdir(exist_ok=True)
    args = tmp_path / "args.txt"
    args.write_text("")
    proc = subprocess.run(
        [BASH, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={"ARGS": args.as_posix(), "PATH": ""},
    )
    assert proc.returncode == 0, proc.stderr
    calls = [a.split() for a in args.read_text().splitlines()]
    out = dict(re.findall(r"^(\w+)=(.*)$", proc.stdout, flags=re.M))
    return {
        "built": [c[c.index("--dataset") + 1] for c in calls if "--dataset" in c],
        "calls": calls,
        "rc": int(out["SEASON_RC"]),
        "crosswalks": int(out["CROSSWALKS"]),
        "stdout": proc.stdout,
    }


def test_the_derived_mode_builds_only_percentiles(tmp_path):
    r = _run(tmp_path, "derived", i=2004)
    assert r["built"] == ["percentiles"] and r["crosswalks"] == 0 and r["rc"] == 0
    assert {"--publish", "--allow-gaps"} <= set(r["calls"][0])
    assert _run(tmp_path, "derived", fail="percentiles")["rc"] == 1


def test_the_schedules_mode_builds_only_schedules(tmp_path):
    r = _run(
        tmp_path, "schedules", publish="1", i=2004
    )  # the workflow's switch does not bring percentiles back
    assert r["built"] == ["schedules"] and r["crosswalks"] == 0 and r["rc"] == 0
    assert "--publish" in r["calls"][0]
    assert _run(tmp_path, "schedules", fail="schedules")["rc"] == 1


def test_the_daily_run_builds_percentiles_last_and_only_when_switched_on(tmp_path):
    off = _run(tmp_path)["built"]
    assert "pbp" in off and "team_box" in off and "percentiles" not in off
    r = _run(tmp_path, publish="1")
    assert r["built"] == [*off, "percentiles"] and r["crosswalks"] == 3
    assert "--allow-gaps" not in r["calls"][-1]  # a hole a backfill left behind is reported
    failed = _run(tmp_path, publish="1", fail="percentiles")
    assert failed["rc"] == 0 and "non-fatal" in failed["stdout"]


@pytest.mark.parametrize("fail", ["pbp", "team_box", "schedules"])
def test_percentiles_waits_for_the_tree_files_it_reads(tmp_path, fail):
    r = _run(tmp_path, publish="1", fail=fail)
    assert "percentiles" not in r["built"] and r["rc"] == 1
    assert "was not rebuilt this run" in r["stdout"]


@pytest.mark.parametrize("dep", ["team_box", "schedules"])
def test_percentiles_is_not_built_from_a_file_an_empty_build_left_behind(tmp_path, dep):
    r = _run(tmp_path, publish="1", no_rows=dep)
    assert "percentiles" not in r["built"] and r["rc"] == 0
    assert f"{dep} was not rebuilt this run" in r["stdout"]


def test_percentiles_runs_after_a_failure_it_does_not_read_or_a_published_gap(tmp_path):
    assert _run(tmp_path, publish="1", fail="standings")["built"][-1] == "percentiles"
    gap = _run(tmp_path, publish="1", fail="team_box", rc=3)  # exit 3: published, then the check
    assert gap["built"][-1] == "percentiles" and gap["rc"] == 3


def test_a_season_before_the_first_is_skipped_not_failed(tmp_path):
    from wnba_data_build.config import FIRST_SEASON

    r = _run(tmp_path, "derived", i=2003)
    assert r["built"] == [] and r["rc"] == 0
    block = _cut("declare -A DERIVED_FIRST_SEASON=(", ")")
    assert {k: int(v) for k, v in re.findall(r"\[(\w+)\]=(\d+)", block)} == FIRST_SEASON


def test_an_unknown_mode_is_refused(tmp_path):
    proc = subprocess.run(
        [BASH, str(SH), "-s", "2023", "-l", "teambox"], capture_output=True, text=True, cwd=tmp_path
    )
    assert proc.returncode == 2 and "unknown -l 'teambox'" in proc.stderr


def test_the_workflow_offers_the_mode():
    yml = (SH.parents[1] / ".github/workflows/daily_wnba.yml").read_text(encoding="utf-8")
    assert 'if [ "${{ inputs.derived_only }}" = "true" ]; then' in yml and "-l derived" in yml
    assert 'elif [ "${{ inputs.schedules_only }}" = "true" ]; then' in yml and "-l schedules" in yml
    assert (
        "SDV_PUBLISH_DERIVED: ${{ (vars.SDV_PUBLISH_DERIVED || '1') != '0' && '1' || '0' }}" in yml
    )
