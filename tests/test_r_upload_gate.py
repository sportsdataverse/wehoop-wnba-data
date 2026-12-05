"""The R rollback scripts publish nothing, and write no pbp / shots / box file into the tree, unless
``SDV_R_UPLOAD_PBP=1``. The Python build is the publisher of those datasets, and ``sdv_commit_push wnba .`` commits the
whole ``wnba/`` tree, so an R array-order file written by a manual run would land in the repo over the Python one.

A static check: every ``sportsdataverse_save`` call, and every ``saveRDS`` / ``write_parquet`` into the pbp, shots,
team_box or player_box directories (and the shots manifest), must sit directly inside an ``if`` on the gate.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

R_DIR = Path(__file__).resolve().parents[1] / "R"
SCRIPTS = [
    "espn_wnba_01_pbp_creation.R",
    "espn_wnba_02_team_box_creation.R",
    "espn_wnba_03_player_box_creation.R",
]
GATE = re.compile(r"^\s*if \((?:r_write|r_upload_pbp|!opt\$no_upload && r_upload_pbp)\) \{")
WRITE = re.compile(r"(?:saveRDS|write_parquet|fwrite)\(")
DIRS = re.compile(r"wnba/(?:pbp|shots|team_box|player_box)/|shots_manifest_path")


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _enclosing(lines: list[str], i: int) -> int:
    """Index of the nearest earlier line indented less than line ``i`` (its enclosing block opener), or -1."""
    for j in range(i - 1, -1, -1):
        if (
            lines[j].strip()
            and not lines[j].lstrip().startswith("#")
            and _indent(lines[j]) < _indent(lines[i])
        ):
            return j
    return -1


def _targets(lines: list[str]) -> list[int]:
    hits = []
    for i, line in enumerate(lines):
        if line.lstrip().startswith("#"):
            continue
        if "sportsdataverse_save," in line:
            hits.append(i)
        elif WRITE.search(line) or (i and WRITE.search(lines[i - 1]) and DIRS.search(line)):
            window = " ".join(lines[i : i + 3])
            if DIRS.search(window):
                hits.append(i)
    return hits


@pytest.mark.parametrize("script", SCRIPTS)
def test_every_upload_and_tree_write_sits_inside_the_gate(script):
    lines = (R_DIR / script).read_text(encoding="utf-8").splitlines()
    assert 'r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")' in "\n".join(lines)
    hits = _targets(lines)
    assert hits, script
    # `purrr::insistently(sportsdataverse_save, ...)(...)` sits inside call parentheses, so climb every enclosing block
    for i in hits:
        j = _enclosing(lines, i)
        while j >= 0 and not GATE.match(lines[j]):
            j = _enclosing(lines, j)
        assert j >= 0, f"{script}:{i + 1} is not inside the SDV_R_UPLOAD_PBP gate: {lines[i].strip()}"
