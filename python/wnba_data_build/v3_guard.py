"""Fail-loud guard for the v3 event order (``SDV_PBP_EVENT_ORDER``, on by default).

sdv-py's ``helper_wnba_play_by_play(..., v3_placement=True)`` builds a game without v3 placement when the
game has no schedule-crosswalk match or no rows in the ``wnba_stats_pbp`` release, and says so only with a
``V3PlacementWarning``. With the event order on, the build treats that warning as an error, so a game that
falls back fails the season (``build.BuildError`` names it) instead of publishing in ESPN's array order:

* :func:`fail_on_fallback` turns the warning into an error (``cli.main``, unless ``--allow-v3-fallback``).
* :func:`prefetch` reads the season's crosswalk and v3 release once, serially, before the thread pool, and
  pins both in sdv-py's per-process caches, so the per-game reads share one read (the caches are not locked,
  and a missing release is not cached, so the pool would otherwise read it once per game).
* :func:`exempt_games` names the one fallback that is not an error: a game with no rows in the v3 release,
  dated on or after the latest game date the release holds and at most ``SDV_PBP_V3_EXEMPT_MAX_LAG_DAYS``
  (default 3) days after it (the release is a day behind ESPN, and may hold only part of its last day).
  :func:`allow_fallback_for` lets those warn instead of raise; the daily rebuilds the whole current season,
  so they are placed on the next day's run. A game further behind the release, or dated before its latest
  date, that has no v3 rows is a real gap and fails the season.
"""

from __future__ import annotations

import datetime as dt
import os
import re
import warnings
from collections import OrderedDict
from collections.abc import Iterable

import polars as pl

from wnba_data_build._logging import get_logger

log = get_logger()

#: Days after the v3 release's latest game date that a game without v3 rows may still be exempt (env override).
MAX_LAG_ENV = "SDV_PBP_V3_EXEMPT_MAX_LAG_DAYS"
DEFAULT_MAX_LAG_DAYS = 3

#: The sdv-py league key and the crosswalk's v3 game id column.
LEAGUE = "wnba"
V3_ID = f"{LEAGUE}_game_id"


def fail_on_fallback() -> None:
    """Make every ``V3PlacementWarning`` an error for the rest of the process (all threads)."""
    # The warning filters are process-global on CPython 3.11-3.13, so the build's worker threads see this
    # filter. A free-threaded build (3.14t) makes them context-local: out of scope, the build runs on 3.12.
    from sportsdataverse.errors import V3PlacementWarning

    warnings.simplefilter("error", V3PlacementWarning)


def _caches() -> tuple:
    from sportsdataverse.basketball import espn_v3_placement as vp

    caches = (vp._crosswalk_season, vp._v3_season)
    for cache in caches:
        if not isinstance(getattr(cache, "_found", None), OrderedDict):
            raise RuntimeError(
                "sportsdataverse.basketball.espn_v3_placement's release caches changed shape; "
                "update wnba_data_build.v3_guard.prefetch for the new sdv-py lock"
            )
    return caches


def prefetch(season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Read ``season``'s schedule crosswalk and v3 release once and pin both, found or empty.

    Returns:
        tuple[pl.DataFrame, pl.DataFrame]: The crosswalk and the v3 release as sdv-py reads them. A
            missing release is a zero-row frame and stays pinned for this season's games (each then
            falls back, which the error filter turns into a failed game); a failed fetch raises.
    """
    frames = []
    for cache in _caches():
        key = (LEAGUE, season)
        cache._found.pop(key, None)  # always a fresh read, never an earlier run's pin
        frame = cache(LEAGUE, season)
        cache._found[key] = frame
        cache._found.move_to_end(key)
        frames.append(frame)
    return frames[0], frames[1]


def _as_date(s: pl.Series) -> pl.Series:
    return s.str.to_date(strict=False) if s.dtype == pl.String else s.cast(pl.Date)


def latest_v3_date(xw: pl.DataFrame, v3: pl.DataFrame) -> dt.date | None:
    """The crosswalk ``game_date`` of the latest game that has rows in the v3 release (None: no such game)."""
    if not xw.height or not v3.height or V3_ID not in xw.columns or "game_date" not in xw.columns:
        return None
    have = v3.select(pl.col("game_id").alias(V3_ID)).unique()
    if have.schema[V3_ID] != xw.schema[V3_ID]:
        raise ValueError(
            f"v3 game_id is {have.schema[V3_ID]} but the crosswalk {V3_ID} is {xw.schema[V3_ID]}"
        )
    hit = xw.join(have, on=V3_ID, how="semi")
    return _as_date(hit["game_date"]).max() if hit.height else None


def game_dates(
    game_ids: Iterable[int], xw: pl.DataFrame, schedule: pl.DataFrame
) -> dict[int, dt.date]:
    """Each ESPN game's date: the crosswalk ``game_date``, else the raw schedule start as a US/Eastern date."""
    out: dict[int, dt.date] = {}
    if schedule.height:
        et = schedule.drop_nulls("start").with_columns(
            pl.col("start").dt.convert_time_zone("America/New_York").dt.date().alias("d")
        )
        out.update(zip(et["game_id"].to_list(), et["d"].to_list()))
    if xw.height and {"espn_game_id", "game_date"} <= set(xw.columns):
        xd = xw.select(pl.col("espn_game_id").cast(pl.Int64), _as_date(xw["game_date"]).alias("d"))
        out.update((g, d) for g, d in xd.drop_nulls().iter_rows())
    wanted = set(game_ids)
    return {g: d for g, d in out.items() if g in wanted}


def max_lag_days() -> int:
    """The exemption's maximum lag in days (``SDV_PBP_V3_EXEMPT_MAX_LAG_DAYS``, default 3; bad value: default)."""
    try:
        return max(0, int(os.environ.get(MAX_LAG_ENV, DEFAULT_MAX_LAG_DAYS)))
    except ValueError:
        return DEFAULT_MAX_LAG_DAYS


def _espn_ids_with_v3_rows(xw: pl.DataFrame, v3: pl.DataFrame) -> set[int]:
    """The ESPN ids of the games that have rows in the v3 release."""
    if not xw.height or not v3.height or not {V3_ID, "espn_game_id"} <= set(xw.columns):
        return set()
    have = v3.select(pl.col("game_id").alias(V3_ID)).unique()
    hit = xw.join(have, on=V3_ID, how="semi")
    return set(hit.select(pl.col("espn_game_id").cast(pl.Int64)).drop_nulls().to_series().to_list())


def exempt_games(
    game_ids: Iterable[int],
    xw: pl.DataFrame,
    v3: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    max_lag: int | None = None,
) -> tuple[dt.date | None, list[int]]:
    """The games the v3 release has not caught up with: no v3 rows, dated within ``max_lag`` days of it.

    A game is exempt when it has no rows in the v3 release and its date is on or after the release's latest
    game date (the release may hold only some of that day's games) and at most ``max_lag`` days after it
    (default :func:`max_lag_days`). A game dated before the latest date, a game further behind, and a game
    with no known date are not exempt. None when the release holds no game.
    """
    latest = latest_v3_date(xw, v3)
    if latest is None:
        return None, []
    lag = dt.timedelta(days=max_lag_days() if max_lag is None else max_lag)
    held = _espn_ids_with_v3_rows(xw, v3)
    dates = game_dates(game_ids, xw, schedule)
    return latest, sorted(
        g for g, d in dates.items() if latest <= d <= latest + lag and g not in held
    )


def fallback_reasons(season: int, game_ids: Iterable[int]) -> dict[int, str]:
    """Why each named game built without v3 placement, read from the season's crosswalk and v3 release.

    The same two reads sdv-py placed the season from (its release caches), so no new fetch for a built season.
    """
    xw, v3 = (cache(LEAGUE, season) for cache in _caches())
    mapped: set[int] = set()
    if xw.height and {V3_ID, "espn_game_id"} <= set(xw.columns):
        ids = xw.filter(pl.col(V3_ID).is_not_null())["espn_game_id"].cast(pl.Int64, strict=False)
        mapped = set(ids.drop_nulls().to_list())
    with_rows = _espn_ids_with_v3_rows(xw, v3)
    out = {}
    for g in map(int, game_ids):
        if not xw.height:
            out[g] = "no schedule crosswalk for the season"
        elif g not in mapped:
            out[g] = f"no {V3_ID} in the crosswalk"
        elif g not in with_rows:
            out[g] = "no rows in the v3 release"
        else:
            out[g] = "under 95% of its rows aligned with the v3 rows"
    return out


def allow_fallback_for(season: int, game_ids: Iterable[int]) -> None:
    """Let the named games' ``V3PlacementWarning`` warn instead of raise (ahead of the error filter)."""
    from sportsdataverse.errors import V3PlacementWarning

    ids = "|".join(str(int(g)) for g in game_ids)
    if not ids:
        return
    # sdv-py's two messages: "... {season} ESPN game {id} has ..." and "... v3 game {v3} (ESPN {id}) has ..."
    pattern = rf"v3 placement: {LEAGUE} {season} (ESPN game ({ids}) |v3 game \S+ \(ESPN ({ids})\) )"
    re.compile(pattern)
    warnings.filterwarnings("default", category=V3PlacementWarning, message=pattern)


def prepare(season: int, game_ids: list[int], schedule: pl.DataFrame) -> list[int]:
    """Prefetch the season's v3 inputs and exempt the games the release has not caught up with; returns them."""
    from sportsdataverse.basketball.espn_v3_placement import FIRST_V3_SEASON

    if season < FIRST_V3_SEASON:
        return []
    xw, v3 = prefetch(season)
    latest, exempt = exempt_games(game_ids, xw, v3, schedule)
    log.info(
        "pbp %s: v3 inputs read once -- crosswalk %d rows, %s_stats_pbp %d rows, latest v3 game date %s",
        season,
        xw.height,
        LEAGUE,
        v3.height,
        latest,
    )
    if exempt:
        log.warning(
            "pbp %s: %d game(s) with no v3 rows, dated %s or up to %d day(s) later (the v3 release's latest "
            "game date; %s), may build without v3 placement (R1 / R2) and are placed on the next daily "
            "rebuild: %s",
            season,
            len(exempt),
            latest,
            max_lag_days(),
            MAX_LAG_ENV,
            ", ".join(map(str, exempt)),
        )
        allow_fallback_for(season, exempt)
    return exempt
