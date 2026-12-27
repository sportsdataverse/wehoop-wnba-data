"""The R stages retry a failed raw download, name it, and stop the season.

``R/raw_download_helper.R`` is the only way an ``espn_*_creation.R`` stage reads the raw
repo. These tests run it with Rscript against a local HTTP server that answers with the
failures GitHub's raw host has shown (429, 503, a body cut short) and check that no stage
goes around it. Same file in the four basketball data repos, like the helper.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
HELPER = REPO / "R" / "raw_download_helper.R"
STAGES = sorted((REPO / "R").glob("espn_*_creation.R"))
GAME = b'{"plays": [1, 2]}'


def _listing(key: str, files: int) -> bytes:
    """GitHub's answer for a folder of ``files`` files, one of them not an id."""
    names = ["README.md", *(f"{i}.json" for i in range(1, files))]
    return json.dumps([{key: name} for name in names]).encode()


class _Raw(BaseHTTPRequestHandler):
    """``/<name>`` answers with the steps of ``PLAN[name]`` in turn, the last one for ever."""

    PLAN = {
        "ok.json": ["200"],
        "limited_twice.json": ["429", "429", "200"],
        "limited.json": ["429"],
        "down_twice.json": ["503", "503", "200"],
        "down.json": ["503"],
        "cut_once.json": ["cut", "200"],
        "cut.json": ["cut"],
        "refused.json": ["403"],
        "not_json.json": ["not json"],
        "contents": ["contents"],
        "contents_full": ["contents_full"],
        "tree": ["tree"],
        "tree_cut": ["tree_cut"],
        "list_broken": ["not json"],
        "list_plain": ["plain"],
        "list_down": ["503"],
    }
    BODY = {
        "200": GAME,
        "cut": GAME,
        "not json": b"<html>",
        "plain": b'["1.json"]',
        "contents": _listing("name", 2),
        "contents_full": _listing("name", 1000),
        "tree": b'{"tree": %s, "truncated": false}' % _listing("path", 1001),
        "tree_cut": b'{"tree": %s, "truncated": true}' % _listing("path", 2),
    }
    seen: dict[str, int] = {}

    def do_GET(self):
        name = self.path.lstrip("/")
        count = self.seen[name] = self.seen.get(name, 0) + 1
        plan = self.PLAN.get(name, ["404"])
        step = plan[min(count, len(plan)) - 1]
        body = self.BODY.get(step, b"no")
        self.send_response(int(step) if step.isdigit() else 200)
        self.send_header("Content-Length", str(len(body) + (50 if step == "cut" else 0)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


_R = r"""
args <- commandArgs(trailingOnly = TRUE)
source(args[[1]])
raw_sleep <- function(seconds) NULL
read <- function(id) raw_read(id, paste0(args[[2]], "/", id), function(path) {
  if (id == "ok.json") warning("odd clock")
  data.frame(id = id, n = length(jsonlite::fromJSON(path)$plays))
})
bind <- function(ids, absent, reads = lapply(ids, read)) {
  said <- character()
  rows <- tryCatch(
    withCallingHandlers(raw_bind(reads, "pbp 2027", absent), message = function(m) {
      said <<- c(said, conditionMessage(m))
      invokeRestart("muffleMessage")
    }),
    raw_download_error = function(e) conditionMessage(e)
  )
  list(rows = rows, said = paste(said, collapse = "\n"))
}
good <- c("ok.json", "limited_twice.json", "down_twice.json", "cut_once.json")
raw_give_up_after <- 3L
lost <- bind(c("ok.json", "limited.json", "down.json", "cut.json", "never_asked.json"), "report")
out <- list(
  good = bind(good, "fail"),
  lost = lost,
  refused = bind("refused.json", "count"),
  absent_fail = bind(c("ok.json", "absent.json"), "fail"),
  absent_report = bind(c("ok.json", "absent.json"), "report"),
  not_json_fail = bind(c("ok.json", "not_json.json"), "fail"),
  not_json_report = bind(c("ok.json", "not_json.json"), "report"),
  many_absent = bind(sprintf("gone_%d.json", 1:12), "report"),
  many_fail = bind(sprintf("gone_%d.json", 1:12), "fail")
)
# two seasons in a row on the same kind of workers the stages use
season <- function(ids) {
  future::plan("multisession", workers = 2)
  bind(ids, "report", furrr::future_map(ids, read))
}
out$workers_lost <- season(rep("refused.json", 12))
out$workers_next <- season(rep("down_twice.json", 4))
folders <- c("contents", "contents_full", "tree", "tree_cut", "list_broken", "list_plain", "list_down", "list_absent")
out$folder <- lapply(stats::setNames(nm = folders), function(name) {
  tryCatch(I(raw_folder_ids(paste0(args[[2]], "/", name))), raw_download_error = conditionMessage)
})
out$schedule <- tryCatch(raw_schedule(paste0(args[[2]], "/list_down")), raw_download_error = conditionMessage)
tryCatch(raw_stop("x"), error = function(e) raw_note_season(2027, e))
out$season <- tryCatch(raw_stop_if_failed("draft"), error = conditionMessage)
writeLines(jsonlite::toJSON(out, auto_unbox = TRUE), args[[3]])
"""


@pytest.fixture(scope="module")
def result(tmp_path_factory):
    rscript = shutil.which("Rscript")
    if rscript is None:
        pytest.skip("Rscript is not on PATH; the R stages' downloads are unchecked")
    needs = "for (p in c('httr', 'jsonlite', 'dplyr', 'cli', 'furrr')) loadNamespace(p)"
    if subprocess.run(
        [rscript, "--vanilla", "-e", needs], capture_output=True, timeout=300
    ).returncode:
        pytest.skip("an R package the helper needs is not installed")
    tmp = tmp_path_factory.mktemp("raw_helper")
    script, out = tmp / "run.R", tmp / "out.json"
    script.write_text(_R, encoding="utf-8")
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Raw)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    _Raw.seen.clear()
    try:
        url = f"http://127.0.0.1:{server.server_port}"
        subprocess.run(
            [rscript, "--vanilla", str(script), str(HELPER), url, str(out)], check=True, timeout=300
        )
    finally:
        server.shutdown()
        server.server_close()
    return json.loads(out.read_text(encoding="utf-8")) | {"seen": dict(_Raw.seen)}


def test_a_passing_failure_is_retried_and_a_parse_warning_keeps_the_game(result):
    rows = result["good"]["rows"]
    assert [r["id"] for r in rows] == [
        "ok.json",
        "limited_twice.json",
        "down_twice.json",
        "cut_once.json",
    ]
    assert {r["n"] for r in rows} == {2}
    assert (
        "1 of 4 files parsed with a warning, their rows are kept: ok.json" in result["good"]["said"]
    )
    assert "odd clock" in result["good"]["said"]


def test_a_lasting_failure_stops_the_season_and_names_every_game(result):
    assert result["lost"]["rows"].startswith("pbp 2027: 4 of 5 files could not be read")
    for name in ("limited.json (HTTP 429 after 10", "down.json (HTTP 503 after 5", "cut.json ("):
        assert name in result["lost"]["rows"]
    assert "never_asked.json (not tried, 3 downloads had already failed)" in result["lost"]["rows"]
    assert {
        k: result["seen"].get(k)
        for k in ("limited.json", "down.json", "cut.json", "never_asked.json")
    } == {
        "limited.json": 10,
        "down.json": 5,
        "cut.json": 5,
        "never_asked.json": None,
    }


def test_a_refusal_is_not_retried_but_still_stops_the_season(result):
    assert "refused.json (HTTP 403 after 1 attempt)" in result["refused"]["rows"]
    assert (
        result["seen"]["refused.json"] == 1 + 2 * 3
    )  # and three by each of the two workers below, which then give up


@pytest.mark.parametrize("kind", ["absent", "not_json"])
def test_a_missing_or_broken_file_stops_only_the_stages_that_need_every_game(result, kind):
    assert (
        f"1 of 2 files could not be read, so the season is not built: {kind}.json"
        in result[f"{kind}_fail"]["rows"]
    )
    assert [r["id"] for r in result[f"{kind}_report"]["rows"]] == ["ok.json"]
    assert f"{kind}.json" in result[f"{kind}_report"]["said"]


@pytest.mark.parametrize("kind", ["many_absent", "many_fail"])
def test_the_log_names_every_file_when_the_message_cuts_the_list(result, kind):
    said = result[kind]["said"]
    assert "and 2 more" in (said if kind == "many_absent" else result[kind]["rows"])
    assert "all ids: " + " ".join(f"gone_{i}.json" for i in range(1, 13)) in said


def test_workers_that_gave_up_read_again_for_the_next_season(result):
    assert "12 of 12 files could not be read" in result["workers_lost"]["rows"]
    assert "not tried" in result["workers_lost"]["rows"]
    assert re.search(
        r"all ids: (refused\.json ?)+\(and \d+ not tried\)", result["workers_lost"]["said"]
    )
    assert len(result["workers_next"]["rows"]) == 4


def test_a_folder_listing_is_whole_or_an_error_that_names_the_folder(result):
    folder = result["folder"]
    assert folder["contents"] == [1]
    assert folder["tree"] == list(range(1, 1001))
    assert folder["list_absent"] == []
    # GitHub ends a contents listing at 1,000 files without saying so
    for name in ("contents_full", "tree_cut"):
        assert re.fullmatch(
            rf"GitHub cut the folder listing short at http://\S+/{name}", folder[name]
        )
    for name in ("list_broken", "list_plain"):
        assert folder[name].startswith("unexpected folder listing at http")
    for said in (folder["list_down"], result["schedule"]):
        assert re.fullmatch(
            r"could not download http://\S+/list_down: HTTP 503 after 5 attempts", said
        )


def test_a_failed_season_ends_the_script_with_an_error(result):
    assert result["season"] == "draft was not rebuilt for 2027: raw files could not be read"


@pytest.mark.parametrize("stage", STAGES, ids=lambda p: p.name)
def test_every_stage_reads_the_raw_repo_through_the_helper(stage):
    code = "\n".join(
        line.split("#", 1)[0] for line in stage.read_text(encoding="utf-8").splitlines()
    )
    assert 'source(file.path("R", "raw_download_helper.R"))' in code
    assert re.search(r"\braw_(bind|collect)\(", code)
    assert not re.search(r"rds_from_url|download\.file|httr::", code)
    # fromJSON() only ever gets the path of a file the helper downloaded
    assert set(re.findall(r"fromJSON\(\s*([^,)]*)", code)) <= {"path"}
    # future does not see a global that is named only inside a glue string
    for start in (m.start() for m in re.finditer(r"furrr::future_map\(", code)):
        worker = code[start : code.index(".options", start)]
        assert not re.search(r'glue\(\s*"\{raw_base\}', worker)
    # a stage that carries on after a failed season must still end with an error
    assert ("raw_note_season(y, e)" in code) == bool(
        re.search(r"^raw_stop_if_failed\(", code, flags=re.M)
    )
    assert ("season {y} failed" in code) == ("raw_note_season(y, e)" in code)
