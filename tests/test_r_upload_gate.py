"""The R rollback scripts publish nothing, and write no pbp / shots / box / final-schedule file into the tree, unless
``SDV_R_UPLOAD_PBP=1``. The Python build is the publisher of those datasets, and ``sdv_commit_push wnba .`` commits the
whole ``wnba/`` tree, so an R array-order file written by a manual run would land in the repo over the Python one.

A static check over the three scripts:

* every upload (``sportsdataverse_save``, the manifest helper) sits inside an ``if`` on ``r_upload_pbp``;
* every ``saveRDS`` / ``write_parquet`` / ``fwrite`` sits inside an ``if`` on a gate variable, unless its PATH is
  rooted at ``sched_dir``, the initial upstream schedule, which is defined once as the tree path with the gate on and a
  path outside the tree with it off;
* each gate variable is assigned once per script, so nothing can reassign it further down.

A gate variable is ``r_upload_pbp``, plus ``r_write`` in a script that defines it (hoopR's pbp script, for the
``--no_upload`` dry run).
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
UPLOAD = re.compile(r"\bsportsdataverse_save\b|\bupload_(?:w?nba)_manifest\(")
WRITE = re.compile(r"\b(?:saveRDS|write_parquet|fwrite|write_csv|write\.csv|write_rds)\(")
GATE_DEF = 'r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")'
SCHED_DIR_DEF = re.compile(
    r'^sched_dir <- if \(r_upload_pbp\) "wnba/schedules" else file\.path\(dirname\(tempdir\(\)\), [^\n]*\)$',
    re.M,
)


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _code(lines: list[str]) -> list[str]:
    return ["" if line.lstrip().startswith("#") else line for line in lines]


def _gates(text: str) -> list[str]:
    """The gate variables a script defines."""
    return ["r_upload_pbp"] + (
        ["r_write"] if re.search(r"^r_write <- r_upload_pbp \|\| ", text, re.M) else []
    )


def _gate_re(names: list[str], *, upload: bool) -> re.Pattern[str]:
    use = ["r_upload_pbp"] if upload else names
    return re.compile(r"^\s*if \((?:!opt\$no_upload && )?(?:" + "|".join(use) + r")\) \{")


def _assignments(text: str, name: str) -> list[str]:
    """Every (re)assignment of ``name``: ``<-``, ``<<-``, ``=`` (not ``==``) and ``assign()``."""
    pat = rf"(?m)^[ \t]*{name}\s*(?:<<-|<-|=(?!=))|assign\(\s*[\"']{name}[\"']"
    return re.findall(pat, text)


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


def _call(lines: list[str], i: int) -> str:
    """The text of the write call that starts on line ``i``, up to its balanced closing parenthesis."""
    text = "\n".join(lines[i:])
    start = WRITE.search(text).end()
    depth = 1
    for k in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[k], 0)
        if depth == 0:
            return text[start:k]
    return text[start:]


def _violations(lines: list[str]) -> list[tuple[int, str]]:
    """(1-based line, kind) of every upload or write that escapes its gate."""
    code = _code(lines)
    names = _gates("\n".join(code))
    up, wr = _gate_re(names, upload=True), _gate_re(names, upload=False)
    bad = []
    for i, line in enumerate(code):
        if UPLOAD.search(line) and not _inside(code, i, up):
            bad.append((i + 1, "upload"))
        if WRITE.search(line) and "sched_dir" not in _call(code, i) and not _inside(code, i, wr):
            bad.append((i + 1, "write"))
    return bad


@pytest.mark.parametrize("script", SCRIPTS)
def test_every_upload_and_tree_write_sits_inside_the_gate(script):
    lines = (R_DIR / script).read_text(encoding="utf-8").splitlines()
    text = "\n".join(_code(lines))
    assert text.count(GATE_DEF) == 1
    for name in _gates(text):
        assert len(_assignments(text, name)) == 1, (name, _assignments(text, name))
    assert len(SCHED_DIR_DEF.findall(text)) == 1 and len(_assignments(text, "sched_dir")) == 1
    assert not _violations(lines), _violations(lines)
    assert UPLOAD.search(text) or WRITE.search(text)  # the scan is not vacuous


@pytest.mark.parametrize("script", SCRIPTS)
def test_the_final_schedule_write_is_gated(script):
    code = _code((R_DIR / script).read_text(encoding="utf-8").splitlines())
    names = _gates("\n".join(code))
    hits = [
        i
        for i, line in enumerate(code)
        if WRITE.search(line) and _call(code, i).lstrip().startswith("final_sched")
    ]
    assert len(hits) == 2, hits  # saveRDS + write_parquet
    assert all(_inside(code, i, _gate_re(names, upload=False)) for i in hits)


def test_the_scan_catches_the_leaks_it_exists_for():
    leak = [
        "r_write <- r_upload_pbp || isTRUE(opt$no_upload)",  # 1
        "if (r_upload_pbp) {",  # 2
        "  x",  # 3
        "}",  # 4
        'saveRDS(final_sched, glue::glue("wnba/schedules/rds/s_{y}.rds"))',  # 5: ungated final schedule
        "p <- glue::glue('wnba/pbp/rds/play_by_play_{y}.rds')",  # 6
        "saveRDS(espn_df, p)",  # 7: variable path, no gate
        "purrr::insistently(sportsdataverse_save, rate = r)(data_frame = d)",  # 8
        "sportsdataversedata::sportsdataverse_save(data_frame = d)",  # 9
        "upload_wnba_manifest(manifest_path = m)",  # 10
        "if (r_write) {",  # 11
        "  sportsdataverse_save(data_frame = d)",  # 12: r_write does not gate an upload
        "}",  # 13
        "saveRDS(sched, p)",  # 14: the name `sched` is not an exemption any more
        "saveRDS(sched, file.path(sched_dir, 'rds', 'a.rds'))",  # 15: rooted at sched_dir, allowed
    ]
    assert _violations(leak) == [
        (5, "write"),
        (7, "write"),
        (8, "upload"),
        (9, "upload"),
        (10, "upload"),
        (12, "upload"),
        (14, "write"),
    ]
    # r_write counts as a gate only where the script defines it
    no_def = ["if (r_write) {", "  saveRDS(x, p)", "}"]
    assert _violations(no_def) == [(2, "write")]
    assert _violations(["r_write <- r_upload_pbp || x", *no_def]) == []


def test_the_reassignment_scan_flags_reassignments_and_nothing_else():
    flagged = [
        'r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")',
        "  r_upload_pbp <- TRUE",
        "r_upload_pbp = TRUE",
        "r_upload_pbp <<- TRUE",
        'assign("r_upload_pbp", TRUE)',
    ]
    for line in flagged:
        assert len(_assignments(line, "r_upload_pbp")) == 1, line
    quiet = [
        'if (r_upload_pbp == "x") {',
        "if (r_upload_pbp) {",
        "r_upload_pbp2 <- 1",
        "my_r_upload_pbp <- 1",
        "x <- r_upload_pbp",
        "isTRUE(r_upload_pbp)",
    ]
    for line in quiet:
        assert _assignments(line, "r_upload_pbp") == [], line
