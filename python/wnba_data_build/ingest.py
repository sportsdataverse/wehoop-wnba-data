"""Read the wehoop-wnba-raw tree — from a sibling checkout OR over HTTP.

The Python producer prefers the sibling checkout on disk (sdv-build-data
convention), but the raw repo is ~58GB — far beyond any CI runner — so
``raw_root`` may instead be the ``raw.githubusercontent.com`` base URL
(exactly what the R pipeline always read). Game payloads live at
``{raw_root}/wnba/json/final/{game_id}.json``; the per-season schedule at
``{raw_root}/wnba/schedules/parquet/wnba_schedule_{season}.parquet``.

HTTP mode details: per-game/per-entity JSON is cached under
``$WEHOOP_WNBA_CACHE`` (default ``.wnba_raw_cache``, gitignored) so the 11
dataset builds don't re-fetch the same payloads; the season schedule is
fetched fresh every call (its ``game_json``/status flags change daily);
directory listings use the GitHub contents API (PAT-aware via
``GITHUB_PAT``/``GH_TOKEN``), mirroring the R scripts' ``list_*_ids`` —
including their 1000-entries-per-directory API cap (no pagination).
"""

from __future__ import annotations

import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl

from wnba_data_build import raw_git
from wnba_data_build.config import RAW_ROOT_ENV

_RAW_REPO_API = "https://api.github.com/repos/sportsdataverse/wehoop-wnba-raw/contents"


def build_workers() -> int:
    """Thread-pool size for the per-game/per-entity read+reshape fan-out.

    The reads are I/O-bound (HTTP over raw.githubusercontent, or disk), so a
    thread pool overlaps them -- the dominant cost of an HTTP-mode CI build.
    Tunable via ``WEHOOP_WNBA_BUILD_WORKERS`` (default 16).
    """
    try:
        return max(1, int(os.environ.get("WEHOOP_WNBA_BUILD_WORKERS", "16")))
    except ValueError:
        return 16


def parallel_map(fn, items):
    """Map ``fn`` over ``items`` with a thread pool; results in INPUT order.

    Input-order results keep the downstream ``concat`` (+ its stable sort)
    byte-identical to the sequential build -- parallelism is a pure speedup.
    """
    items = list(items)
    raw_git.expect(items)
    if len(items) <= 1:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(max_workers=min(build_workers(), len(items))) as ex:
        return list(ex.map(fn, items))


def _resolve_root(explicit: str | Path | None) -> Path | str:
    """Resolve the wehoop-wnba-raw root (arg > env): a local Path or a base URL."""
    val = explicit or os.environ.get(RAW_ROOT_ENV)
    if not val:
        raise RuntimeError(
            f"set {RAW_ROOT_ENV} to the wehoop-wnba-raw checkout root or its "
            f"raw.githubusercontent base URL, or pass raw_root="
        )
    if isinstance(val, str) and val.startswith(("http://", "https://")):
        return val.rstrip("/")
    return Path(val)


def raw_root(explicit: str | Path | None = None) -> Path | str:
    """Resolve the wehoop-wnba-raw root (arg > env): a local Path or a base URL."""
    return _resolve_root(explicit)


class RawFetchError(RuntimeError):
    """A raw read that failed (not a 404): a non-retryable status, or retries exhausted."""


#: Statuses retried with backoff; every other non-200 except 404 raises at once.
_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


def _http_retries() -> tuple[int, float]:
    """(retries, base backoff seconds) from ``WEHOOP_WNBA_HTTP_RETRIES`` / ``WEHOOP_WNBA_HTTP_BACKOFF``."""
    try:
        retries = max(0, int(os.environ.get("WEHOOP_WNBA_HTTP_RETRIES", "4")))
    except ValueError:
        retries = 4
    try:
        backoff = max(0.0, float(os.environ.get("WEHOOP_WNBA_HTTP_BACKOFF", "2")))
    except ValueError:
        backoff = 2.0
    return retries, backoff


#: Longest single wait between attempts (a server's ``Retry-After`` / rate-limit reset is capped to this).
_MAX_RETRY_WAIT = 120.0


def _is_rate_limited(resp) -> bool:
    """A GitHub API 403 caused by the rate limit (not an entitlement 403)."""
    headers = resp.headers or {}
    if str(headers.get("X-RateLimit-Remaining", "")).strip() == "0":
        return True
    body = getattr(resp, "content", b"") or b""
    return b"rate limit" in body[:4096].lower()


def _rate_limit_wait(resp, floor: float) -> float:
    """Seconds to wait for a rate-limited 403: a numeric ``Retry-After`` (GitHub's secondary limit) or until
    ``X-RateLimit-Reset``, whichever is longer, capped, never below ``floor``."""
    headers = resp.headers or {}
    waits = [floor]
    after = str(headers.get("Retry-After", ""))
    if after.isdigit():
        waits.append(float(after))
    reset = str(headers.get("X-RateLimit-Reset", ""))
    if reset.isdigit():
        waits.append(float(reset) - time.time())
    return min(_MAX_RETRY_WAIT, max(waits))


def _http_get_bytes(url: str) -> bytes | None:
    """GET ``url`` -> bytes; ``None`` only for a 404 (the resource is missing).

    A 429, a 5xx, a rate-limited 403, a timeout or any transport failure (a dropped connection, a
    truncated chunked body, an undecodable body) is retried with exponential backoff
    (``WEHOOP_WNBA_HTTP_RETRIES`` retries, default 4, from ``WEHOOP_WNBA_HTTP_BACKOFF`` seconds, default 2;
    a numeric ``Retry-After`` or the rate-limit reset is honoured when longer, capped at
    ``_MAX_RETRY_WAIT``). Any other status (including a 403 that is not the rate limit), or the last
    retry failing, raises :class:`RawFetchError`: a failed read is never reported as a missing one.

    A raw.githubusercontent.com file whose retries run out is read with git instead
    (:mod:`wnba_data_build.raw_git`), and after a few such files so is every later one in this process; it raises only
    when git fails too.
    """
    import requests

    if raw_git.refused(url):
        return _read_with_git(url, "raw.githubusercontent.com refused earlier files")
    headers: dict[str, str] = {}
    pat = os.environ.get("GITHUB_PAT") or os.environ.get("GH_TOKEN")
    if pat and url.startswith("https://api.github.com/"):
        headers["Authorization"] = f"token {pat}"
    retries, backoff = _http_retries()
    last: Exception | None = None
    for attempt in range(retries + 1):
        wait = min(_MAX_RETRY_WAIT, backoff * 2**attempt)
        try:
            resp = requests.get(url, headers=headers, timeout=60)
        except (
            requests.exceptions.InvalidURL,
            requests.exceptions.MissingSchema,
            requests.exceptions.InvalidSchema,
        ):
            raise  # a malformed request cannot succeed on retry
        except requests.RequestException as e:
            # Timeout, ConnectionError, ChunkedEncoding, ContentDecoding
            last = e
        else:
            if resp.status_code == 200:
                return resp.content
            if resp.status_code == 404:
                return None
            last = RawFetchError(f"GET {url}: HTTP {resp.status_code}")
            if resp.status_code == 403 and _is_rate_limited(resp):
                wait = _rate_limit_wait(resp, wait)
            elif resp.status_code not in _RETRY_STATUS:
                raise last
            else:
                after = resp.headers.get("Retry-After", "")
                if after.isdigit():
                    wait = min(_MAX_RETRY_WAIT, max(wait, float(after)))
        if attempt < retries:
            time.sleep(wait)
    if raw_git.handles(url):
        raw_git.note_refusal()
        return _read_with_git(url, f"{last!r} after {retries + 1} attempt(s)")
    raise RawFetchError(f"GET {url}: failed after {retries + 1} attempt(s): {last!r}") from last


def _read_with_git(url: str, why: str) -> bytes | None:
    """``url`` through git, ``None`` only for an absent file; :class:`RawFetchError` when git fails too."""
    try:
        return raw_git.read(url)
    except raw_git.GitReadError as e:
        raise RawFetchError(f"{url}: {why}, and {e}") from e


def _cache_root() -> Path:
    return Path(os.environ.get("WEHOOP_WNBA_CACHE", ".wnba_raw_cache"))


def _read_season_schedule(season: int, root: Path | str) -> pl.DataFrame | None:
    """The raw season schedule frame, from disk or fetched fresh over HTTP."""
    rel = f"wnba/schedules/parquet/wnba_schedule_{season}.parquet"
    if isinstance(root, Path):
        f = root / rel
        return pl.read_parquet(f) if f.exists() else None
    body = _http_get_bytes(f"{root}/{rel}")
    if body is None:
        return None
    return pl.read_parquet(io.BytesIO(body))


def season_game_ids(
    season: int, *, raw_root: str | Path | None = None, require_schedule: bool = False
) -> list[int]:
    """Game ids for ``season`` that have a final.json (R: ``game_json == TRUE``).

    An unreadable season schedule is ``[]``, or with ``require_schedule`` a
    ``FileNotFoundError`` (a schedule the build cannot read is a failed read,
    not a season without games).
    """
    root = _resolve_root(raw_root)
    df = _read_season_schedule(season, root)
    if df is None:
        if require_schedule:
            raise FileNotFoundError(f"no readable raw season schedule for {season} under {root}")
        return []
    df = df.filter(pl.col("game_json") == True)  # noqa: E712
    return df.get_column("game_id").cast(pl.Int64).to_list()


def season_schedule_starts(season: int, *, raw_root: str | Path | None = None) -> pl.DataFrame:
    """Every scheduled game's id and start: ``game_id`` (Int64), ``game_json`` (Boolean), ``start``
    (UTC Datetime parsed from the schedule's ISO ``date``, null when absent or unparseable).

    Raises:
        FileNotFoundError: The raw season schedule cannot be read.
    """
    root = _resolve_root(raw_root)
    df = _read_season_schedule(season, root)
    if df is None:
        raise FileNotFoundError(f"no readable raw season schedule for {season} under {root}")
    start = (
        pl.col("date").cast(pl.String).str.to_datetime(time_zone="UTC", strict=False)
        if "date" in df.columns
        else pl.lit(None, pl.Datetime("us", "UTC"))
    )
    json_col = pl.col("game_json") if "game_json" in df.columns else pl.lit(False)
    return df.select(
        pl.col("game_id").cast(pl.Int64),
        json_col.cast(pl.Boolean).fill_null(False).alias("game_json"),
        start.cast(pl.Datetime("us", "UTC")).alias("start"),
    )


def season_completed_game_ids(season: int, *, raw_root: str | Path | None = None) -> list[str]:
    """Completed-game ids for ``season`` (R ``list_game_ids`` in scripts 08/09).

    Unlike :func:`season_game_ids` this does NOT require ``game_json`` -- it
    filters to completed games (``status_type_completed`` truthy, with the
    ``status_type_name`` regex fallback) and returns ids as strings, matching
    the R producer's ``as.character(unique(game_id))``.
    """
    df = _read_season_schedule(season, _resolve_root(raw_root))
    if df is None or "game_id" not in df.columns:
        return []
    if "status_type_completed" in df.columns:
        df = df.filter(pl.col("status_type_completed") == True)  # noqa: E712
    elif "status_type_name" in df.columns:
        df = df.filter(
            pl.col("status_type_name")
            .str.to_uppercase()
            .str.contains("POSTPONED|CANCEL|SUSPENDED|FORFEIT")
            .fill_null(False)
            == False  # noqa: E712
        )
    ids = df.get_column("game_id").cast(pl.Int64).cast(pl.Utf8).unique(maintain_order=True)
    return [i for i in ids.to_list() if i]


def season_dir_ids(subdir: str, season: int, *, raw_root: str | Path | None = None) -> list[int]:
    """Numeric ids of the per-entity JSONs under ``wnba/{subdir}/json/{season}``.

    Mirrors the R scripts' GitHub-contents listing (alphabetical by file NAME,
    numeric names only). HTTP mode uses the contents API directly.
    """
    root = _resolve_root(raw_root)
    if isinstance(root, Path):
        d = root / "wnba" / subdir / "json" / str(season)
        if not d.is_dir():
            return []
        names = sorted(f.stem for f in d.glob("*.json"))
        return [int(n) for n in names if n.isdigit()]
    body = _http_get_bytes(f"{_RAW_REPO_API}/wnba/{subdir}/json/{season}")
    if body is None:
        return []
    try:
        listing = json.loads(body)
    except json.JSONDecodeError:
        return []
    if not isinstance(listing, list):
        return []
    stems = sorted(
        str(entry.get("name", "")).removesuffix(".json")
        for entry in listing
        if str(entry.get("name", "")).endswith(".json")
    )
    return [int(s) for s in stems if s.isdigit()]


def read_final(
    game_id: int | str,
    *,
    raw_root: str | Path | None = None,
    subdir: str = "json/final",
) -> dict | None:
    """Read one game's raw JSON; ``None`` if absent (a 404) or malformed (R tryCatch parity).

    Over HTTP a failed read is not an absent one: a non-404 error status, or a 429 / 5xx / timeout
    that outlasts the retries, raises :class:`RawFetchError`.

    ``subdir`` selects the raw subtree under ``wnba/`` -- ``"json/final"``
    (default), ``"game_rosters/json"``, ``"officials/json"``, or the
    season-scoped ``"team_rosters/json/{season}"`` / ``"standings/json"``
    forms. HTTP mode caches each payload under ``$WEHOOP_WNBA_CACHE``.
    """
    root = _resolve_root(raw_root)
    rel = f"wnba/{subdir}/{game_id}.json"
    if isinstance(root, Path):
        f = root / rel
        if not f.exists():
            return None
        try:
            return json.loads(f.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None
    cached = _cache_root() / rel
    if cached.exists():
        try:
            return json.loads(cached.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None
    body = _http_get_bytes(f"{root}/{rel}")
    if body is None:
        return None
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None
    try:
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_bytes(body)
    except OSError:
        pass  # cache is best-effort; the payload is already in hand
    return payload
