"""The R rollback scripts publish nothing, and write no pbp / shots / box / final-schedule file into the tree, unless
``SDV_R_UPLOAD_PBP=1``. The Python build is the publisher of those datasets, and ``sdv_commit_push wnba .`` commits the
whole ``wnba/`` tree, so an R array-order file written by a manual run would land in the repo over the Python one.

A static check over the three scripts:

* every upload (``sportsdataverse_save``, the manifest helper) sits inside an ``if`` on ``r_upload_pbp``;
* every ``saveRDS`` / ``write_parquet`` / ``fwrite`` sits inside an ``if`` on ``r_upload_pbp`` (or ``r_write``, which
  adds the ``--no_upload`` dry run), unless it writes the initial upstream ``sched`` that the later steps read;
* the gate is assigned once per script, so nothing can reassign it further down.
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
UPLOAD_GATE = re.compile(r"^\s*if \((?:!opt\$no_upload && )?r_upload_pbp\) \{")
WRITE_GATE = re.compile(r"^\s*if \((?:r_write|r_upload_pbp)\) \{")
UPLOAD = re.compile(r"\bsportsdataverse_save\b|\bupload_(?:w?nba)_manifest\(")
WRITE = re.compile(r"\b(?:saveRDS|write_parquet|fwrite|write_csv|write\.csv|write_rds)\(")
# the initial schedule the later steps read: the only write allowed outside the gate
UPSTREAM = {"sched"}


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _code(lines: list[str]) -> list[str]:
    return ["" if line.lstrip().startswith("#") else line for line in lines]


def _enclosing(lines: list[str], i: int) -> int:
    """Index of the nearest earlier line indented less than line ``i`` (its enclosing block opener), or -1."""
    for j in range(i - 1, -1, -1):
        if lines[j].strip() and _indent(lines[j]) < _indent(lines[i]):
            return j
    return -1


def _inside(lines: list[str], i: int, gate: re.Pattern[str]) -> bool:
    j = _enclosing(lines, i)
    while j >= 0:
        if gate.match(lines[j]):
            return True
        j = _enclosing(lines, j)
    return False


def _first_arg(lines: list[str], i: int) -> str:
    text = " ".join(lines[i : i + 4])
    m = WRITE.search(text)
    return re.match(r"\s*([\w.$]+)", text[m.end() :]).group(1)


def _violations(lines: list[str]) -> list[str]:
    code = _code(lines)
    bad = []
    for i, line in enumerate(code):
        if UPLOAD.search(line) and not _inside(code, i, UPLOAD_GATE):
            bad.append(f"{i + 1}: upload outside the gate: {lines[i].strip()}")
        if (
            WRITE.search(line)
            and _first_arg(code, i) not in UPSTREAM
            and not _inside(code, i, WRITE_GATE)
        ):
            bad.append(f"{i + 1}: write outside the gate: {lines[i].strip()}")
    return bad


@pytest.mark.parametrize("script", SCRIPTS)
def test_every_upload_and_tree_write_sits_inside_the_gate(script):
    lines = (R_DIR / script).read_text(encoding="utf-8").splitlines()
    text = "\n".join(_code(lines))
    assert text.count('r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")') == 1
    # no second assignment (<-, =, <<-, assign()) that could reopen the gate further down
    assert (
        len(re.findall(r"\br_upload_pbp\s*(?:<<-|<-|=(?!=))|assign\(\s*[\"']r_upload_pbp", text))
        == 1
    )
    assert not _violations(lines), "\n".join(_violations(lines))
    # something is gated at all: the scan is not vacuous
    assert UPLOAD.search(text) or WRITE.search(text)


@pytest.mark.parametrize("script", SCRIPTS)
def test_the_final_schedule_write_is_gated(script):
    lines = (R_DIR / script).read_text(encoding="utf-8").splitlines()
    code = _code(lines)
    hits = [
        i
        for i, line in enumerate(code)
        if WRITE.search(line) and _first_arg(code, i) == "final_sched"
    ]
    assert len(hits) == 2, hits  # saveRDS + write_parquet
    assert all(_inside(code, i, WRITE_GATE) for i in hits)


def test_the_scan_catches_the_leaks_it_exists_for():
    leak = [
        "if (r_upload_pbp) {",
        "  x",
        "}",
        'saveRDS(final_sched, glue::glue("wnba/schedules/rds/s_{y}.rds"))',
        "p <- glue::glue('wnba/pbp/rds/play_by_play_{y}.rds')",
        "saveRDS(espn_df, p)",
        "purrr::insistently(sportsdataverse_save, rate = r)(data_frame = d)",
        "sportsdataversedata::sportsdataverse_save(data_frame = d)",
        "upload_wnba_manifest(manifest_path = m)",
        "if (r_write) {",
        "  sportsdataverse_save(data_frame = d)",
        "}",
    ]
    bad = _violations(leak)
    assert len(bad) == 6, bad
    assert (
        _violations(["saveRDS(sched, p)", "if (r_upload_pbp) {", "  saveRDS(final_sched, p)", "}"])
        == []
    )
