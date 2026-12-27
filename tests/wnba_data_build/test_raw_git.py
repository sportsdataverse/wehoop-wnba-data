"""When raw.githubusercontent.com refuses, files are read with git: from real repositories on disk, never the network."""

import subprocess
import time

import polars as pl
import pytest
import requests
from wnba_data_build import ingest, raw_git

ROOT = "https://raw.githubusercontent.com/sdv/raw/main"
FINAL = f"{ROOT}/wnba/json/final"
ATTEMPTS = 5


def _git(cwd, *args):
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t"]
    # raw_git._env: a test run from a git hook must not touch the hook's repository
    return subprocess.run([*git, *args], cwd=cwd, env=raw_git._env(), check=True, capture_output=True).stdout.decode()


@pytest.fixture
def origin(tmp_path, monkeypatch):
    """A repository of 40 games that ``raw_git`` clones as if it were github.com, and a host that refuses."""
    repo = tmp_path / "origin"
    games = repo / "wnba/json/final"
    games.mkdir(parents=True)
    (games / "1.json").write_bytes(b'{"id": 1, "name": "Jos\xc3\xa9"}\r\n')
    for i in range(2, 41):
        (games / f"{i}.json").write_text(f'{{"id": {i}}}')
    _git(repo, "init", "--quiet", "-b", "main")
    _git(repo, "config", "uploadpack.allowFilter", "true")
    _git(repo, "config", "uploadpack.allowAnySHA1InWant", "true")
    _git(repo, "config", "core.autocrlf", "false")
    _git(repo, "add", ".")
    _git(repo, "commit", "--quiet", "-m", "games")

    asked = []

    class Refusal:
        content, headers, text, status_code = b"", {}, "", 503

    def get(url, **kw):
        asked.append(url)
        return Refusal

    clone = raw_git._Clone("sdv", "raw", "main")
    clone.url = repo.as_uri()
    monkeypatch.setattr(raw_git, "_clones", {("sdv", "raw", "main"): clone})
    monkeypatch.setattr(raw_git, "_refusals", 0)
    monkeypatch.setattr(raw_git, "_expected", (0, ()))
    monkeypatch.setattr(raw_git, "_sleep", lambda s: None)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.delenv("WEHOOP_WNBA_HTTP_RETRIES", raising=False)
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")  # git downloads a missing file over https only, by default
    monkeypatch.setenv("WEHOOP_WNBA_CACHE", str(tmp_path / "cache"))
    return repo, clone, asked, Refusal


@pytest.fixture
def commands(monkeypatch):
    """The git commands ``raw_git`` runs."""
    seen, real = [], raw_git._git

    def spy(args, cwd=None, stdin=b""):
        seen.append(args)
        return real(args, cwd, stdin)

    monkeypatch.setattr(raw_git, "_git", spy)
    return seen


@pytest.mark.parametrize("status", [503, 429])
def test_a_refused_file_is_read_with_git_byte_for_byte(origin, monkeypatch, status):
    _, _, asked, refusal = origin
    monkeypatch.setattr(refusal, "status_code", status)
    assert ingest._http_get_bytes(f"{FINAL}/1.json") == b'{"id": 1, "name": "Jos\xc3\xa9"}\r\n'
    assert len(asked) == ATTEMPTS


def test_the_host_is_asked_again_until_it_refused_a_few_files(origin):
    _, _, asked, _ = origin
    for i in range(1, raw_git._REFUSALS + 1):
        asked.clear()
        assert ingest.read_final(i, raw_root=ROOT)["id"] == i
        assert len(asked) == ATTEMPTS
    asked.clear()
    assert ingest.read_final(9, raw_root=ROOT) == {"id": 9}
    assert asked == []


def test_the_files_of_a_map_are_downloaded_together(origin, commands, monkeypatch):
    monkeypatch.setattr(raw_git, "_refusals", raw_git._REFUSALS)
    monkeypatch.setattr(raw_git, "_BATCH", 15)
    ids = [*range(1, 36), 77]  # 77 is on no branch
    got = ingest.parallel_map(lambda i: ingest.read_final(i, raw_root=ROOT), ids)
    assert [g and g["id"] for g in got] == [*range(1, 36), None]
    assert sum("--stdin" in args for args in commands) == 3
    # the five games nobody asked for were not downloaded
    _, clone, *_ = origin
    held = _git(clone._tmp.name, "rev-list", "--objects", "--all", "--missing=print")
    assert sum(line.startswith("?") for line in held.splitlines()) == 5


def test_a_file_the_branch_does_not_hold_is_absent(origin):
    assert ingest._http_get_bytes(f"{FINAL}/77.json") is None
    assert ingest._http_get_bytes(f"{ROOT}/wnba/no_such_folder/1.json") is None


def test_a_file_pushed_before_the_map_is_not_absent(origin, monkeypatch):
    """The API lists the moving branch, so a map's files are looked up in a commit no older than its listing."""
    repo, _, *_ = origin
    monkeypatch.setattr(raw_git, "_refusals", raw_git._REFUSALS)
    assert ingest.read_final(77, raw_root=ROOT) is None
    (repo / "wnba/json/final/77.json").write_text('{"id": 77}')
    _git(repo, "add", ".")
    _git(repo, "commit", "--quiet", "-m", "one more")
    got = ingest.parallel_map(lambda i: ingest.read_final(i, raw_root=ROOT), [1, 77])
    assert [g["id"] for g in got] == [1, 77]


def test_no_room_for_the_clone_is_a_failed_read(origin, monkeypatch):
    def full(**kw):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(raw_git.tempfile, "TemporaryDirectory", full)
    with pytest.raises(ingest.RawFetchError, match="No space left"):
        ingest._http_get_bytes(f"{FINAL}/1.json")


def test_a_repository_git_cannot_clone_is_a_failed_read_once(origin, commands, tmp_path):
    _, clone, *_ = origin
    clone.url = (tmp_path / "nowhere").as_uri()
    with pytest.raises(ingest.RawFetchError, match=r"HTTP 503.* after 5 attempt\(s\), and git failed 4 times \(fetch\): fatal"):
        ingest._http_get_bytes(f"{FINAL}/1.json")
    commands.clear()
    with pytest.raises(ingest.RawFetchError, match="git failed 4 times"):
        ingest.read_final(2, raw_root=ROOT)
    assert commands == []


@pytest.mark.parametrize("together", [False, True])
def test_a_download_that_fails_is_a_failed_read_and_ends_the_rest(origin, commands, monkeypatch, together):
    repo, clone, *_ = origin
    clone._open(0)  # the clone lists the games and holds none
    monkeypatch.setattr(raw_git, "_refusals", raw_git._REFUSALS)
    monkeypatch.setattr(raw_git, "expect", lambda items: setattr(raw_git, "_expected", (0, tuple(map(str, items)))))
    repo.rename(repo.with_name("gone"))

    def one(i):
        with pytest.raises(ingest.RawFetchError, match="git failed 4 times"):
            ingest.read_final(i, raw_root=ROOT)
        return True

    assert all(ingest.parallel_map(one, range(1, 41)) if together else [one(i) for i in range(1, 41)])
    downloads = [a for a in commands if "--stdin" in a or a[0] == "cat-file"]
    assert len(downloads) == 1
    assert not list(ingest._cache_root().rglob("*.json"))


def test_a_build_stops_when_the_host_and_git_both_fail(origin, tmp_path):
    from wnba_data_build.build import BuildError, build_season

    _, clone, *_ = origin
    clone.url = (tmp_path / "nowhere").as_uri()
    with pytest.raises(BuildError, match="the read failed. Nothing built"):
        build_season("pbp", 2027, base=tmp_path / "out", raw_root=ROOT)
    assert not list((tmp_path / "out").rglob("*.parquet"))


def test_a_build_stops_when_its_games_are_refused_by_both(origin, tmp_path, monkeypatch):
    """The schedule arrives, the games do not: no season file is written."""
    from wnba_data_build.build import BuildError, build_season

    _, clone, *_ = origin
    clone.url = (tmp_path / "nowhere").as_uri()
    schedule = pl.DataFrame({"game_id": range(1, 41), "game_json": True})
    monkeypatch.setattr(ingest, "_read_season_schedule", lambda season, root: schedule)
    with pytest.raises(BuildError, match=r"40.*git failed 4 times"):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=ROOT)
    assert not list((tmp_path / "out").rglob("*.parquet"))


@pytest.mark.parametrize("name, path", [("GIT_DIR", ""), ("GIT_CONFIG", "config"), ("GIT_SHALLOW_FILE", "shallow")])
def test_the_callers_own_repository_is_left_alone(origin, tmp_path, monkeypatch, name, path):
    own = tmp_path / "own"
    own.mkdir()
    _git(own, "init", "--quiet")
    (own / ".git/shallow").write_text("1" * 40 + "\n")
    before = (own / ".git/config").read_bytes()
    monkeypatch.setenv(name, str(own / ".git" / path))
    assert ingest._http_get_bytes(f"{FINAL}/2.json") == b'{"id": 2}'
    assert (own / ".git/config").read_bytes() == before


def test_other_addresses_are_never_read_with_git(origin):
    with pytest.raises(ingest.RawFetchError, match=r"failed after 5 attempt\(s\): .*HTTP 503"):
        ingest._http_get_bytes("https://api.github.com/repos/sdv/raw/contents/wnba/json")
    for url in (ROOT, f"{FINAL}/", f"{FINAL}/%34.json", f"{FINAL}/4.json?x=1"):
        assert not raw_git.handles(url)
