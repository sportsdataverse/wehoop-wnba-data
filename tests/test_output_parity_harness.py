"""``ops/output_parity.sh`` gets an R file to compare, without being able to publish one.

Stages 01-03 write (and upload) only with ``SDV_R_UPLOAD_PBP=1`` (#48). The harness did not set
it, so every weekly run from 2026-12-07 on built the Python side, ran the R chain and then stopped
at "expected artifact missing". This runs the real script with a stand-in for ``Rscript`` and
``uv`` that applies the stages' own gate, read from the stage source.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
BASH = shutil.which("bash")

pytestmark = pytest.mark.skipif(BASH is None or os.name == "nt", reason="needs a POSIX bash")

#: ``Rscript <wrapper> -s Y -e Y``: log the call, then write the stage's parquet if its gate is on.
RSCRIPT = """#!/bin/sh
stage=$(basename "$SDV_PARITY_STAGE" _creation.R)
echo "$stage wrapper=$1 gate=${SDV_R_UPLOAD_PBP:-unset} cwd=$PWD" >> "$CALLS"
[ -f R/raw_download_helper.R ] || exit 1  # every stage sources it from the working directory
[ "${SDV_R_UPLOAD_PBP:-}" = 1 ] || exit 0
key=${stage#espn_wnba_??_}; stem=$key; [ "$key" = pbp ] && stem=play_by_play
mkdir -p "wnba/$key/parquet" && : > "wnba/$key/parquet/${stem}_$3.parquet"
"""

#: ``uv run python -m wnba_data_build --dataset D --base B ...`` / ``... tools.validation.cli compare``.
UV = """#!/bin/sh
echo "uv gate=${SDV_R_UPLOAD_PBP:-unset}" >> "$CALLS"
case "$*" in
  *tools.validation.cli*) echo '[]' ;;
  *) stem=$6; [ "$6" = pbp ] && stem=play_by_play
     mkdir -p "$8/$6/parquet" && : > "$8/$6/parquet/${stem}_${10}.parquet" ;;
esac
"""


@pytest.mark.parametrize(
    ("dataset", "stages"),
    [("pbp", ["01_pbp"]), ("team_box", ["01_pbp", "02_team_box"])],
)
def test_the_r_chain_writes_the_file_the_harness_compares(tmp_path, dataset, stages):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (("Rscript", RSCRIPT), ("uv", UV)):
        (bin_dir / name).write_text(body, encoding="utf-8")
        (bin_dir / name).chmod(0o755)
    (tmp_path / "sdv-py" / "tools" / "validation").mkdir(parents=True)
    calls = tmp_path / "calls"
    env = {k: v for k, v in os.environ.items() if k not in ("SDV_R_UPLOAD_PBP", "RSCRIPT")}
    env |= {
        "PATH": f"{bin_dir}{os.pathsep}{env['PATH']}",
        "CALLS": str(calls),
        "SDV_PY_DIR": str(tmp_path / "sdv-py"),
    }
    r = subprocess.run(
        [BASH, str(REPO / "ops" / "output_parity.sh"), "-d", dataset, "-s", "2025"],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"R and Python agree on {dataset} 2025." in r.stdout

    logged = calls.read_text(encoding="utf-8").splitlines()
    ran = [line for line in logged if line.startswith("espn_wnba_")]
    assert [line.split()[0] for line in ran] == [f"espn_wnba_{s}" for s in stages]
    for line in ran:
        # The gate also turns uploads on, so every stage must go through the wrapper that
        # replaces the publisher, and must run outside the repo tree.
        assert f"wrapper={REPO}/ops/_r_no_publish.R" in line, line
        assert f"cwd={REPO}" not in line, line
    # The gate is set for the R stages alone.
    assert {line for line in logged if line.startswith("uv ")} == {"uv gate=unset"}


def test_the_stand_in_gate_is_the_one_the_stages_use():
    for script in sorted((REPO / "R").glob("espn_wnba_0[123]_*_creation.R")):
        text = script.read_text(encoding="utf-8")
        assert 'r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")' in text, script


def test_the_wrapper_replaces_the_publisher_before_it_sources_the_stage():
    code = "\n".join(
        line
        for line in (REPO / "ops" / "_r_no_publish.R").read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("#")
    )
    swap = re.search(r'assignInNamespace\(\s*"sportsdataverse_save",\s*\.parity_blocked_save', code)
    check = code.index('stop("failed to suppress sportsdataverse_save')
    assert swap and swap.start() < check < code.index("source(stage")
