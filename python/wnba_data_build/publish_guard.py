"""Pre-upload check: refuse a release file that lost data the published one has.

Why this exists (ACC-2026-0291): on 2026-09-17 a WNBA build wrote 43 player season
stat rows where the release had 10,045, and in July 2026 three NBA builds dropped
1-5% of the season's games. Each run was green. A build that fails loudly is caught in
``build.py``; this catches the one that succeeds with less in it.

``publish.publish_dataset`` calls :func:`check` after a changed parquet is found and
before anything is uploaded, so the daily build, the crosswalk fills and
``wp_enrich`` all go through it. It refuses (``PublishGuardError``) when:

- **shrink**: the new file has fewer rows, or fewer distinct ids, than the published one,
  past the tolerance in ``SHRINK`` (1%, and never fewer than two; a per-game dataset may always
  lose two games, since ESPN deletes a canceled game now and then). Schedules are counted on their
  finals only (ESPN removes unplayed "if necessary" games), and a crosswalk on its distinct ids only
  (dropping a duplicate, or a row no provider matched, loses nothing);
- **columns**: a published column is gone or now entirely null (one that was empty on 99% of rows does
  not count: ESPN adds and drops ``away_non_div1_team`` with a handful of values);
- **null ids**: a key id is null on more than 5% of rows and was not on the release;
- **coverage** (seasons from ``COVERAGE_FROM``): more than 1% (and more than five) of the schedule's
  finals are missing from a box score dataset, or under 95% of the players with minutes have season stats.

Replayed over every committed version of the 2026 and 2027 files in these four repos up to 2026-12-21,
the comparison stops green runs such as 2026-10-21 (NBA player crosswalk, 610 to 84 players), 2026-10-30
(13 men's college teams gone from the rosters for a day), 2026-11-23 (180 of 1,226 men's college games
gone from the box scores) and 2026-12-03 (29 second-chance columns gone for six hours). It also stops
three deliberate corrections, which is what the override below is for.

The numbers behind the coverage limits, measured 2026-12-22 on the releases, 2022 to 2027, all four
leagues: box scores hold 99.6-100% of the finals, season stats 98.6-100% of the players with
minutes, and no key id is null on more than 0.09% of rows. Earlier seasons are thinner at
ESPN, so they are only compared with what is published.

A correction that is meant to remove data: set ``SDV_SKIP_PUBLISH_GUARD=1`` for that run (the
workflow's ``skip_publish_guard`` input does it). The problems are then logged, not raised.

This file is the same in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and
wehoop-wnba-data; change all four together.
"""

from __future__ import annotations

import logging
import os
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Callable

import polars as pl

SKIP_ENV = "SDV_SKIP_PUBLISH_GUARD"

#: Share of rows / distinct ids a new file may lose. Row counts only grow within a season; the largest
#: harmless daily drop in the build manifests to 2026-12-22 was 0.5% (MBB season stats, 2026-11-23).
DEFAULT_SHRINK = 0.01
#: Rosters shrink for real: NBA camp cuts took 15% off on 2026-10-18.
SHRINK = {"rosters": 0.20}

#: One row (or more) per game: judged against the schedule, and allowed to lose two games.
PER_GAME = frozenset({"pbp", "shots", "team_box", "player_box", "game_rosters", "officials"})
#: Per-game datasets ESPN fills for every final. Not officials (93-98% in college), pbp or shots.
#: The college builds read the schedule of the previous run, so a refusal here also holds the schedule back.
FULL_COVERAGE = frozenset({"team_box", "player_box", "game_rosters"})
COVERAGE_FROM = 2022
MIN_GAME_COVERAGE = 0.99
MIN_STATS_COVERAGE = 0.95
MAX_NULL_ID = 0.05
MIN_COLUMN_USE = 0.01
_FREE_GAMES = 2
#: Finals that may lack a box score whatever the share: ESPN never published 3 of the 198 men's college
#: games of 2024-11-04, and the season's first build has little else to divide by.
_FREE_FINALS = 5

_KEY_IDS = ("game_id", "team_id", "athlete_id", "espn_game_id", "espn_team_id", "espn_athlete_id")


class PublishGuardError(RuntimeError):
    """The file about to be uploaded lost data the published one has; nothing was uploaded."""


def download_published(tag: str, name: str, repo: str, into: Path) -> Path | None:
    """The published asset, downloaded to ``into``; ``None`` when the tag has no such asset."""
    args = ["gh", "release", "download", tag, "--repo", repo, "--pattern", name]
    args += ["--dir", str(into), "--clobber"]
    err = ""
    for wait in (0, 5, 20):
        time.sleep(wait)
        try:
            proc = subprocess.run(args, capture_output=True, text=True, timeout=600)
        except subprocess.TimeoutExpired:
            err = "gh timed out"
            continue
        if proc.returncode == 0:
            return into / name
        err = proc.stderr.strip()
        if "no assets match" in err or "release not found" in err:
            return None
    # Unknown is not "nothing published": an unchecked upload is what this module prevents.
    raise PublishGuardError(f"could not read the published {tag}/{name} to compare with: {err}")


def _id_cols(dataset: str, schema: pl.Schema) -> list[str]:
    if dataset.endswith("crosswalk"):  # every provider's id is the product here
        return [c for c in schema if c.endswith("_id")]
    return [c for c in _KEY_IDS if c in schema]


def _ids(path: Path, col: str) -> set[int]:
    s = pl.read_parquet(path, columns=[col])[col].cast(pl.Int64, strict=False)
    return set(s.drop_nulls().to_list())


def _completed() -> pl.Expr:
    return pl.col("status_type_completed").cast(pl.String).str.to_lowercase() == "true"


def _compare(dataset: str, new: Path, old: Path) -> list[str]:
    """Problems of ``new`` against the published ``old``: lost columns, rows, ids; new null ids."""
    a, b = pl.scan_parquet(old), pl.scan_parquet(new)
    crosswalk = dataset.endswith("crosswalk")
    sa, sb = a.collect_schema(), b.collect_schema()
    out = []
    gone = [c for c in sa if c not in sb]
    if gone:
        used = a.select(pl.col(gone).is_not_null().mean()).collect().row(0, named=True)
        gone = [c for c in gone if (used[c] or 0) > MIN_COLUMN_USE]
    if gone:
        out.append(f"lost {len(gone)} published column(s): {', '.join(gone[:10])}")
    # A column at a time: a season of play-by-play is 100 MB on disk, 3 GB when read at once.
    emptied = [c for c in sa if c in sb and b.select(pl.col(c).is_null().all()).collect().item()]
    if emptied:
        used = a.select(pl.col(emptied).is_not_null().mean()).collect().row(0, named=True)
        emptied = [c for c in emptied if (used[c] or 0) > MIN_COLUMN_USE]
    if emptied:
        out.append(
            f"{len(emptied)} published column(s) are now all null: {', '.join(emptied[:10])}"
        )
    if dataset == "schedules" and "status_type_completed" in sa and "status_type_completed" in sb:
        a, b = a.filter(_completed()), b.filter(_completed())
    ids = [c for c in _id_cols(dataset, sa) if c in sb]
    exprs = [pl.len().alias("_n")]
    exprs += [pl.col(c).drop_nulls().n_unique().alias(c) for c in ids]
    exprs += [pl.col(c).null_count().alias(f"{c}__null") for c in ids]
    was, now = (
        a.select(exprs).collect().row(0, named=True),
        b.select(exprs).collect().row(0, named=True),
    )
    shrink = SHRINK.get(dataset, DEFAULT_SHRINK)
    # A per-game file may lose two games' worth of anything.
    games = was.get("game_id") if dataset in PER_GAME else None
    for key in ids if crosswalk else ["_n", *ids]:
        lost = was[key] - now[key]
        free = _FREE_GAMES * max(1.0, was[key] / games) if games else _FREE_GAMES
        # Cuts take players off a roster, never teams out of the league.
        limit = DEFAULT_SHRINK if key == "team_id" else shrink
        if lost > max(limit * was[key], free):
            what = "rows" if key == "_n" else f"distinct {key}"
            out.append(f"{what} fell from {was[key]:,} to {now[key]:,}")
    for c in [] if crosswalk else ids:  # an unmatched row of a crosswalk is a null, not a fault
        rate, before = (r[f"{c}__null"] / max(1, r["_n"]) for r in (now, was))
        if rate > MAX_NULL_ID and before <= MAX_NULL_ID:
            out.append(f"{c} is null on {rate:.1%} of rows (published {before:.1%})")
    return out


def _finals(schedule: Path) -> set[int]:
    s = pl.read_parquet(schedule)
    return set(
        s.filter(_completed())["game_id"].cast(pl.Int64, strict=False).drop_nulls().to_list()
    )


def _game_coverage(new: Path, base: Path, league: str, season: int) -> list[str]:
    schedule = base / "schedules" / "parquet" / f"{league}_schedule_{season}.parquet"
    if not schedule.exists():
        return []
    finals = _finals(schedule)
    missing = sorted(finals - _ids(new, "game_id"))
    if len(missing) <= max(_FREE_FINALS, (1 - MIN_GAME_COVERAGE) * len(finals)):
        return []
    return [
        f"{len(missing)} of the schedule's {len(finals):,} finals are missing (e.g. {missing[:5]})"
    ]


def _stats_coverage(new: Path, base: Path, season: int) -> list[str]:
    box = base / "player_box" / "parquet" / f"player_box_{season}.parquet"
    if not box.exists():
        return []
    played = pl.read_parquet(box, columns=["athlete_id", "game_date", "minutes"]).select(
        pl.col("athlete_id").cast(pl.Int64, strict=False),
        pl.col("game_date").cast(pl.String).str.slice(0, 10).str.to_date(strict=False),
        pl.col("minutes").cast(pl.Float64, strict=False),
    )
    # ESPN adds a game to the season stats up to a day later, so a debut on the last two dates
    # may not be there yet.
    played = played.filter(
        (pl.col("minutes") > 0)
        & pl.col("athlete_id").is_not_null()
        & (pl.col("game_date") <= pl.col("game_date").max() - pl.duration(days=2))
    )
    want = set(played["athlete_id"].to_list())
    missing = want - _ids(new, "athlete_id")
    if len(missing) <= (1 - MIN_STATS_COVERAGE) * len(want):
        return []
    return [f"{len(missing):,} of {len(want):,} players with minutes have no season stats"]


def problems(
    dataset: str, season: int, new: Path, old: Path | None, *, base: Path, league: str
) -> list[str]:
    """Every reason not to replace ``old`` (``None`` = nothing published yet) with ``new``."""
    out = _compare(dataset, new, old) if old is not None else []
    if season >= COVERAGE_FROM:
        if dataset in FULL_COVERAGE:
            out += _game_coverage(new, base, league, season)
        if dataset == "player_season_stats":
            out += _stats_coverage(new, base, season)
    return out


def check(
    dataset: str,
    season: int,
    new: Path,
    *,
    tag: str,
    repo: str,
    base: Path,
    league: str,
    fetch: Callable[[str, str, str, Path], Path | None] | None = None,
) -> None:
    """Raise :class:`PublishGuardError` when uploading ``new`` would lose published data."""
    log = logging.getLogger(f"{league}_data_build")
    skip = os.environ.get(SKIP_ENV, "").strip().lower() in {"1", "true", "yes"}
    with tempfile.TemporaryDirectory(prefix="published_", ignore_cleanup_errors=True) as tmp:
        try:
            old = (fetch or download_published)(tag, new.name, repo, Path(tmp))
            found = problems(dataset, season, new, old, base=base, league=league)
        except PublishGuardError as exc:
            found = [str(exc)]
        except Exception as exc:  # noqa: BLE001 - a file it cannot read is one it cannot vouch for
            found = [f"could not compare with the published file: {exc!r}"]
    if not found:
        log.info("%s %s: publish guard ok", dataset, season)
        return
    text = f"{dataset} {season}: {'; '.join(found)}"
    if skip:
        log.warning("%s -- publishing anyway (%s is set)", text, SKIP_ENV)
        return
    raise PublishGuardError(
        f"{text}. Not published; the release keeps its current file. "
        f"If the loss is intended, rerun with {SKIP_ENV}=1."
    )
