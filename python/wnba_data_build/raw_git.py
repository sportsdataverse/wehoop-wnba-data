"""Read the raw repository with git when raw.githubusercontent.com refuses.

On 2026-12-26 and 12-27 raw.githubusercontent.com answered HTTP 503 to every one of the 2,757 games of a daily
run, for longer than any sensible retry, while github.com served the same files. ``ingest._http_get_bytes`` turns
here for a file that used up its attempts. After ``_REFUSALS`` such files the process reads the rest here directly.

The repository is cloned without file contents (about 12 MB, seconds) into a temporary folder. The files a
``parallel_map`` is about to ask for are then downloaded together: 2,757 games take about a minute that way, and
one download per file had not finished after nine on the Windows runner.

The contract is the HTTP reader's: ``None`` only when the commit does not hold the file, :class:`GitReadError`
for any failure, so a refused read never looks like an absent one. The first failure that outlasts its retries
ends all reads of that repository in this process, because one failed read already fails the build.

The same file lives in hoopR-mbb-data, wehoop-wbb-data, hoopR-nba-data and wehoop-wnba-data. Change all four.
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import tempfile
import threading
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor

log = logging.getLogger(__name__)

_RAW_URL = re.compile(r"https://raw\.githubusercontent\.com/([\w.-]+)/([\w.-]+)/([\w.-]+)/((?:[\w.-]+/)*)([\w-]+\.\w+)")
#: Files that must use up their attempts before the process stops asking raw.githubusercontent.com: it also
#: throttles one or two single files while the rest pass (2026-12-24), and those alone do not need a switch.
_REFUSALS = 3
_ATTEMPTS = 4
_TIMEOUT = 180  # seconds for one git command
#: Files per download, and downloads at a time. GitHub packs each request itself, so several small ones finish
#: sooner than one large one (800 games: 14 s at 100 x 8, about 80 s in two requests).
_BATCH, _DOWNLOADS = 100, 8
_BRANCH = "refs/heads/raw"
_sleep = time.sleep  # tests replace it


class GitReadError(RuntimeError):
    """git could not answer: whether the file exists is unknown."""


def _env() -> dict[str, str]:
    # a hook or `git rebase --exec` names the caller's own repository in these: never write to that one
    own = {"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_COMMON_DIR", "GIT_NAMESPACE"}
    env = {k: v for k, v in os.environ.items() if k.upper() not in own}
    # never prompt: github.com asks for a login when a repository is missing or private
    env |= {"GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never", "GIT_ASKPASS": "", "LC_ALL": "C"}
    # git ends a stalled transfer itself: on Windows, killing git leaves its network process and our pipes open
    return env | {"GIT_HTTP_LOW_SPEED_LIMIT": "1000", "GIT_HTTP_LOW_SPEED_TIME": "60"}


def _git(args: list[str], cwd: str | None = None, stdin: bytes = b"") -> bytes:
    """Run git, up to ``_ATTEMPTS`` times; stdout, or :class:`GitReadError` with git's own error."""
    said = ""
    for attempt in range(_ATTEMPTS):
        if attempt:
            _sleep(5.0 * 2 ** (attempt - 1))
        try:
            done = subprocess.run(["git", *args], cwd=cwd, env=_env(), input=stdin, capture_output=True, timeout=_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired) as e:
            said = f"{type(e).__name__}: {e}"
            continue
        if done.returncode == 0:
            return done.stdout
        lines = done.stderr.decode("utf-8", "replace").splitlines()
        said = " / ".join([x for x in lines if x.startswith(("fatal:", "error:"))][:2]) or f"exit {done.returncode}"
    raise GitReadError(f"git failed {_ATTEMPTS} times ({args[0]}): {said}")


class _Clone:
    """One repository at one branch, cloned on first use and removed when the process ends."""

    def __init__(self, owner: str, repo: str, ref: str) -> None:
        self.url, self.ref = f"https://github.com/{owner}/{repo}", ref
        self._lock = threading.Lock()
        self._tmp: tempfile.TemporaryDirectory | None = None
        self._error: str | None = None
        self._folders: dict[str, dict[str, str]] = {}  # folder -> file name -> object id
        self._fetched: set[tuple[str, int]] = set()

    def _open(self) -> str:
        if self._tmp is None:
            tmp = tempfile.TemporaryDirectory(prefix="raw_git_", ignore_cleanup_errors=True)
            _git(["init", "--quiet", "--bare", tmp.name])
            for key, value in (
                ("remote.origin.url", self.url),
                ("remote.origin.promisor", "true"),
                ("remote.origin.partialclonefilter", "blob:none"),
                ("gc.auto", "0"),
                ("maintenance.auto", "false"),
            ):
                _git(["config", key, value], cwd=tmp.name)
            _git(["fetch", "--quiet", "--depth=1", "--filter=blob:none", "origin", f"{self.ref}:{_BRANCH}"], cwd=tmp.name)
            self._tmp = tmp
            log.warning("raw.githubusercontent.com refused a file; reading %s with git", self.url)
        return self._tmp.name

    def _files(self, folder: str, where: str) -> dict[str, str]:
        if folder not in self._folders:
            # the clone holds every folder listing, so a name that is not here is surely absent
            listed = _git(["ls-tree", "-z", _BRANCH, "--", *([folder] if folder else [])], cwd=where)
            rows = (row.split("\t", 1) for row in listed.decode("utf-8").split("\0") if row)
            self._folders[folder] = {
                path[len(folder) :]: meta.split()[2] for meta, path in rows if meta.split()[1] == "blob"
            }
        return self._folders[folder]

    def _download(self, oids: list[str], where: str) -> None:
        # the command git itself runs for a missing file, with more than one of them
        fetch = ["-c", "fetch.negotiationAlgorithm=noop", "fetch", "--quiet", "origin", "--no-tags"]
        fetch += ["--no-write-fetch-head", "--recurse-submodules=no", "--filter=blob:none", "--stdin"]
        batches = [oids[i : i + _BATCH] for i in range(0, len(oids), _BATCH)]
        with ThreadPoolExecutor(_DOWNLOADS) as pool:
            list(pool.map(lambda b: _git(fetch, cwd=where, stdin="\n".join(b).encode() + b"\n"), batches))

    def read(self, folder: str, name: str, ahead: tuple[int, tuple[str, ...]] | None) -> bytes | None:
        """One file. ``ahead`` numbers and names the files about to be read, downloaded together the first time."""
        with self._lock:  # the other workers wait here for the clone and the download, which they need too
            if self._error is not None:
                raise GitReadError(self._error)
            try:
                where = self._open()
                files = self._files(folder, where)
                if ahead is not None and name in files and (folder, ahead[0]) not in self._fetched:
                    suffix = name[name.rindex(".") :]
                    names = {f"{stem}{suffix}" for stem in ahead[1]}
                    if name in names:
                        self._download(sorted(files[n] for n in names if n in files), where)
                        self._fetched.add((folder, ahead[0]))
            except GitReadError as e:
                self._error = str(e)
                raise
        oid = files.get(name)
        if oid is None:
            return None
        try:
            return _git(["cat-file", "blob", oid], cwd=where)
        except GitReadError as e:
            self._error = str(e)
            raise


_clones: dict[tuple[str, str, str], _Clone] = {}
_state_lock = threading.Lock()
_refusals = 0
_expected: tuple[int, tuple[str, ...]] = (0, ())


def expect(items: Iterable[object]) -> None:
    """Name the files (by stem: the ids) the coming reads ask for, so that git can download them together."""
    global _expected
    _expected = (_expected[0] + 1, tuple(str(x) for x in items))


def handles(url: str) -> bool:
    """Whether ``url`` is a raw.githubusercontent.com file, the only kind read here."""
    return _RAW_URL.fullmatch(url) is not None


def refused(url: str) -> bool:
    """Whether ``url`` should not be tried at raw.githubusercontent.com, which refused ``_REFUSALS`` files."""
    return _refusals >= _REFUSALS and handles(url)


def note_refusal() -> None:
    """Count a file that used up its attempts at raw.githubusercontent.com."""
    global _refusals
    with _state_lock:
        _refusals += 1


def read(url: str) -> bytes | None:
    """The file at a raw.githubusercontent.com ``url`` through git; ``None`` only if the branch does not hold it."""
    m = _RAW_URL.fullmatch(url)
    if m is None:
        raise GitReadError(f"not a raw.githubusercontent.com file: {url}")
    owner, repo, ref, folder, name = m.groups()
    with _state_lock:
        clone = _clones.setdefault((owner, repo, ref), _Clone(owner, repo, ref))
    return clone.read(folder, name, _expected if refused(url) else None)
