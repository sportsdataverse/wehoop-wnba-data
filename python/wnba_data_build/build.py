"""Per-season build driver -- polars port of the R ``wnba_<dataset>_games(y)`` loop.

Enumerate season game-ids -> read each final.json -> reshape (delegating to
the sdv-py producer) -> drift-safe union -> write -> (opt) publish.

A season is written whole or not at all: a game whose payload cannot be read
or whose reshape raises (a ``TypeError`` from a keyword the locked sdv-py does
not take, an ``AssetFetchError`` from a failed release read, a parser bug)
fails the season with :class:`BuildError` before anything is written or
published, and so does a season that reshapes 0 games. A season whose raw
schedule has no ``game_json`` games yet (pre-season) is an error too, unless
the caller passes ``allow_empty`` and no scheduled game has started. (Before 2026-12 failed games were logged
and dropped, R ``tryCatch`` parity, so a broken run published a short season
and still exited 0.)
"""

from __future__ import annotations

import datetime as dt
import os
import time
from collections.abc import Iterable
from pathlib import Path

import polars as pl

from wnba_data_build import event_order, ingest, io, publish, reshapers, v3_guard
from wnba_data_build._logging import get_logger
from wnba_data_build.config import FIRST_SEASON, REGISTRY

log = get_logger()

# Non-TTY runs (CI) get a heartbeat line every N games instead of a progress bar.
_PROGRESS_EVERY = 250
# How many failed game ids a BuildError names.
_SHOW_FAILED = 10
#: Hours after a game's scheduled start before an empty season (no game_json yet) counts as a broken
#: scrape: the daily runs ~07:00 UTC, and a late game's final.json may not be scraped by then.
START_GRACE_ENV = "WEHOOP_WNBA_START_GRACE_HOURS"
DEFAULT_START_GRACE_HOURS = 12.0


class BuildError(RuntimeError):
    """A season build that must not be written or published (failed games, 0 games reshaped)."""


def build_season(
    dataset: str,
    season: int,
    *,
    base: str | Path = "wnba",
    raw_root: str | Path | None = None,
    publish_release: bool = False,
    dry_run: bool = False,
    from_archive: bool = False,
    offline: bool = False,
    archive_root: str | Path | None = None,
    stats_root: str | Path | None = None,
    fill_alt: bool = False,
    allow_empty: bool = False,
    allow_blank_second_chance: bool = False,
    allow_v3_fallback: bool = False,
    allow_failed_games: Iterable[int] = (),
) -> pl.DataFrame:
    """Build one dataset/season from the raw checkout: reshape, union, write, (opt) publish.

    Args:
        dataset: Key into ``config.REGISTRY`` (e.g. ``"team_box"``).
        season: Season year to build.
        base: Output root directory for ``io.write_dataset``.
        raw_root: Sibling ``wehoop-wnba-raw`` checkout root (arg > ``WEHOOP_WNBA_RAW_ROOT`` env).
        publish_release: If True, upload the written files via ``publish.publish_dataset``.
        dry_run: If True, run the publish step in dry-run mode (no ``gh`` calls).
        from_archive: Crosswalks only -- build a past season offline from the
            ESPN schedule / game-roster parquet under ``archive_root`` (default
            ``base``) and the stats box-score archive at ``stats_root``, instead
            of the live sources. Writes a ``crosswalk/unmatched/`` triage csv.
        offline: Suppress live Fox and Yahoo enrichment for an archive replay.
        archive_root: ESPN parquet tree for ``from_archive`` (default ``base``).
        stats_root: Stats JSON archive root for ``from_archive``.
        fill_alt: Player or schedule crosswalk -- fill the committed season's null
            Fox / Yahoo player or game ids from wehoop-wnba-alt-data
            (``reshapers.crosswalk_fill_alt``), offline, leaving every other column as committed.
        allow_empty: Per-game datasets -- a season whose raw schedule has no
            ``game_json`` games returns an empty frame instead of raising, but
            only while no scheduled game has started (pre-season): a game whose
            start is at or before now, or that has no parseable start, without
            a payload still fails the season. Never allows a missing schedule, a
            failed game or a season whose games all reshape to 0 rows.
        allow_blank_second_chance: team_box / player_box -- build without the season's built pbp under
            ``base``, second-chance columns blank, instead of failing (a comparison, never a release).
        allow_v3_fallback: pbp with the event order on (the default) only -- accept a
            v3-era season (2013+) in which no game was placed by the v3 order
            (the v3 release or the crosswalk is missing for the season). The
            per-game check (a game that builds without v3 placement fails the
            season, unless ``v3_guard.exempt_games`` exempts it: no v3 rows, within the lag) is
            ``cli.main``'s error filter, which this flag also turns off.
        allow_failed_games: Per-game datasets -- ESPN game ids that may fail to read (no readable
            payload) or reshape without failing the season: each is logged and left out of the output.
            Off by default (empty): a bad game fails the season, which keeps the previous release up.
            Any other failing game still fails it.

    Returns:
        pl.DataFrame: The built season frame, or an empty frame for an allowed empty season.

    Raises:
        BuildError: A box whose games have plays was built without their pbp
            (:func:`_check_plays_built`). A game failed (no readable payload, or its reshape raised) and is not in
            ``allow_failed_games``, the raw season schedule cannot be read,
            no game reshaped, the season has no games and ``allow_empty`` is
            False or a scheduled game has already started, (event order on)
            a v3-era season placed no game, or a season built from other datasets
            lacks one of them. Also a derived dataset's season before its
            ``config.FIRST_SEASON``.

    Example:
        Quick start::

            from wnba_data_build.build import build_season
            df = build_season("team_box", 2025)
            print(df.shape)
    """
    if allow_blank_second_chance and publish_release:
        raise ValueError("allow_blank_second_chance builds boxes to compare, not to publish")
    spec = REGISTRY[dataset]
    if dataset not in reshapers.SEASON_BUILDERS and spec.reshaper not in reshapers.RESHAPERS:
        raise NotImplementedError(f"{dataset}: no builder registered")
    floor = FIRST_SEASON.get(dataset)
    if floor is not None and season < floor:
        raise BuildError(
            f"{dataset} {season}: {dataset} starts in {floor}, the floor in config.FIRST_SEASON; "
            "nothing built"
        )
    # The crosswalks read LIVE ESPN/Stats/Fox, never the raw repo -- resolving
    # the raw root for them would make a crosswalk build fail on a machine
    # with no wehoop-wnba-raw checkout, for an input it never opens.
    root = None if dataset in reshapers.NO_RAW_INPUT else ingest.raw_root(raw_root)
    started = time.monotonic()
    mode = "http" if isinstance(root, str) else "disk"
    if dataset in reshapers.SEASON_BUILDERS:
        # Season-level datasets (schedules/shots/...) build from the raw season
        # tree and/or already-built parquets -- no per-game loop.
        log.info("%s %s: season-level build starting (raw=%s via %s)", dataset, season, root, mode)
        if fill_alt:
            if dataset not in reshapers.CROSSWALKS:
                raise ValueError(f"--fill-alt applies to the crosswalks only, not {dataset}")
            out = reshapers.crosswalk_fill_alt(
                dataset.removesuffix("_crosswalk"),
                season,
                base=Path(base),
                archive_root=Path(archive_root or base),
            )
        elif from_archive:
            if dataset not in reshapers.CROSSWALKS:
                raise ValueError(f"--from-archive applies to the crosswalks only, not {dataset}")
            out = reshapers.crosswalk_from_archive(
                dataset.removesuffix("_crosswalk"),
                season,
                archive_root=Path(archive_root or base),
                stats_root=Path(stats_root) if stats_root else None,
                offline=offline or dry_run,
            )
            io.write_unmatched(out, spec, season, base=base)
        else:
            try:
                out = reshapers.SEASON_BUILDERS[dataset](season, raw_root=root, base=Path(base))
            except reshapers.MissingInputError as exc:
                raise BuildError(str(exc)) from exc
        if out.height == 0:
            log.warning(
                "%s %s: season-level build produced 0 rows; nothing written", dataset, season
            )
            return out
        source = reshapers.rosters_source(out) if dataset == "rosters" else None
        io.write_dataset(out, spec, season, base=base, source_endpoint=source)
        if publish_release or dry_run:
            publish.publish_dataset(spec, season, base=base, dry_run=dry_run)
        if dataset == "schedules":
            # espn_wnba_03 tail: rebuild the full-history master + PBP==TRUE
            # extras from the committed per-season parquets and publish them
            # to the schedules tag (WNBA actively ships these; WBB doesn't).
            master, games = reshapers.build_schedule_extras(base=Path(base))
            if master.height and not games.height:
                # games = the PBP==TRUE filter. Master rows but zero PBP games
                # means the pbp parquets are missing (a failed/skipped pbp
                # build), not that no game has pbp -- publishing here would
                # overwrite wnba_games_in_data_repo with an empty asset.
                log.error(
                    "schedules %s: master has %d rows but ZERO games flagged PBP -- "
                    "refusing to publish the schedule extras. Build pbp first.",
                    season,
                    master.height,
                )
            elif master.height:
                extra_files = io.write_schedule_extras(master, games, base=base)
                if publish_release or dry_run:
                    publish.publish_files(spec.tag, extra_files, dry_run=dry_run)
        log.info(
            "%s %s: done -- %d rows in %.1fs",
            dataset,
            season,
            out.height,
            time.monotonic() - started,
        )
        return out
    try:
        game_ids = ingest.season_game_ids(season, raw_root=root, require_schedule=True)
    except (FileNotFoundError, ingest.RawFetchError) as exc:
        raise BuildError(
            f"{dataset} {season}: cannot read the raw season schedule ({exc}); it does not exist yet or "
            "the read failed. Nothing built"
        ) from exc
    if not game_ids:
        if not allow_empty:
            raise BuildError(
                f"{dataset} {season}: no game_json games in the season schedule "
                "(pass --allow-empty for a season that has not started)"
            )
        _check_not_started(dataset, season, ingest.season_schedule_starts(season, raw_root=root))
        log.warning(
            "%s %s: no game_json games in the season schedule; nothing built", dataset, season
        )
        return pl.DataFrame()
    log.info(
        "%s %s: per-game build starting -- %d games (raw=%s via %s)",
        dataset,
        season,
        len(game_ids),
        root,
        mode,
    )
    exempt_v3: list[int] = []
    if spec.reshaper == "pbp" and event_order.enabled():
        # read the season's v3 inputs once, before the pool; name the games the release cannot place yet
        exempt_v3 = v3_guard.prepare(
            season, game_ids, ingest.season_schedule_starts(season, raw_root=root)
        )
    reshape = reshapers.RESHAPERS[spec.reshaper]
    frames: list[pl.DataFrame] = []
    missing: list[int] = []
    failed: list[tuple[int, str]] = []
    with_plays: list[int] = []  # games whose payload holds plays
    empty: list[int] = []  # readable payload, reshaped to no rows

    def _read_reshape(gid: int):
        try:
            final = ingest.read_final(gid, raw_root=root)
        except Exception as e:  # a failed read (not a 404): collected, then the season fails below
            log.error("%s %s: read failed for game %s: %r", dataset, season, gid, e)
            return ("failed", repr(e))
        if final is None:
            return ("missing", None)
        if isinstance(final, dict) and final.get("plays"):
            # by the id the box rows carry, the payload's own
            with_plays.append(int((final.get("header") or {}).get("id") or gid))
        try:
            frame = reshape(final, season=season, game_id=gid)
        except Exception as e:  # collected, then the season fails below
            log.error("%s %s: reshape failed for game %s: %r", dataset, season, gid, e)
            return ("failed", repr(e))
        return ("ok", frame if (frame is not None and frame.height) else None)

    # Fan the per-game reads+reshapes out over a thread pool -- the reads are
    # I/O-bound (HTTP in CI), so this is the difference between a minutes-long
    # and a tens-of-minutes-long season. Results come back in game_ids order,
    # so the concat + stable sort below stay byte-identical to the serial build.
    for n, (gid, (status, frame)) in enumerate(
        zip(game_ids, ingest.parallel_map(_read_reshape, game_ids)), start=1
    ):
        if status == "missing":
            missing.append(gid)
        elif status == "failed":
            failed.append((gid, frame))
        elif frame is not None:
            frames.append(frame)
        else:
            empty.append(gid)
        if n % _PROGRESS_EVERY == 0:
            log.info("%s %s: %d/%d games collected", dataset, season, n, len(game_ids))
    allowed = {int(g) for g in allow_failed_games}
    if allowed:
        for g in [g for g in missing if g in allowed] + [g for g, _ in failed if g in allowed]:
            log.warning(
                "%s %s: game %s failed to build and is left out of the season (--allow-failed-games)",
                dataset,
                season,
                g,
            )
        missing = [g for g in missing if g not in allowed]
        failed = [(g, e) for g, e in failed if g not in allowed]
    if empty:
        # a readable payload that yields no rows (a game with no plays / box) is not a failure, but it is named
        log.warning(
            "%s %s: %d game(s) reshaped to no rows and are left out of the season: %s",
            dataset,
            season,
            len(empty),
            ", ".join(map(str, empty[:_SHOW_FAILED]))
            + (f" (+{len(empty) - _SHOW_FAILED} more)" if len(empty) > _SHOW_FAILED else ""),
        )
    if missing or failed:
        detail = [f"{g} (no readable payload)" for g in missing] + [f"{g} ({e})" for g, e in failed]
        raise BuildError(
            f"{dataset} {season}: {len(missing)} game(s) with no readable payload and "
            f"{len(failed)} failed reshape(s) of {len(game_ids)}; nothing written. "
            f"First: {'; '.join(detail[:_SHOW_FAILED])}"
        )
    if not frames:
        raise BuildError(
            f"{dataset} {season}: 0 of {len(game_ids)} games reshaped to any rows; nothing written"
        )
    out = pl.concat(frames, how="diagonal_relaxed")
    # R: every per-game season compile is arrange(desc(game_date)) before
    # write/publish (stable, NA last).
    if "game_date" in out.columns:
        out = out.sort("game_date", descending=True, nulls_last=True, maintain_order=True)
    if spec.reshaper in ("team_box", "player_box") and not allow_blank_second_chance:
        _check_plays_built(dataset, season, out, with_plays, base)
    # WNBA season-level fixups (e.g. espn_wnba_01's type_abbreviation backfill, and the
    # second-chance columns team_box / player_box count from the pbp built under base).
    if spec.reshaper in reshapers.SEASON_POSTPROCESS:
        out = reshapers.SEASON_POSTPROCESS[spec.reshaper](out, base=base)
    if spec.reshaper == "pbp" and event_order.enabled():
        _check_v3_placement(out, season, allow_fallback=allow_v3_fallback, exempt=exempt_v3)
    io.write_dataset(out, spec, season, base=base)
    if publish_release or dry_run:
        publish.publish_dataset(spec, season, base=base, dry_run=dry_run)
    log.info(
        "%s %s: done -- %d rows from %d/%d games in %.1fs",
        dataset,
        season,
        out.height,
        len(frames),
        len(game_ids),
        time.monotonic() - started,
    )
    return out


def _check_not_started(
    dataset: str,
    season: int,
    schedule: pl.DataFrame,
    *,
    now: dt.datetime | None = None,
    grace_hours: float | None = None,
) -> None:
    """Fail an empty season (no ``game_json`` game) in which a scheduled game has already started.

    ``--allow-empty`` is for a season that has not started. A game whose start is more than ``grace_hours``
    before ``now`` (UTC; default ``WEHOOP_WNBA_START_GRACE_HOURS``, 12: the daily runs ~07:00 UTC, before a late
    game's final.json is scraped), or that has no parseable start, and has no payload means the raw scrape
    is behind or broken, which must not publish as an empty season.
    """
    now = now or dt.datetime.now(dt.timezone.utc)
    if grace_hours is None:
        try:
            grace_hours = max(
                0.0, float(os.environ.get(START_GRACE_ENV, DEFAULT_START_GRACE_HOURS))
            )
        except ValueError:
            grace_hours = DEFAULT_START_GRACE_HOURS
    cutoff = now - dt.timedelta(hours=grace_hours)
    started = schedule.filter(
        pl.col("start").is_null() | (pl.col("start") <= pl.lit(cutoff, pl.Datetime("us", "UTC")))
    )
    if started.height:
        first = started.sort("start", nulls_last=True).head(_SHOW_FAILED)
        raise BuildError(
            f"{dataset} {season}: no game_json games, but {started.height} scheduled game(s) started "
            f"more than {grace_hours:g} h before {now:%Y-%m-%d %H:%MZ} or have no start time; "
            "--allow-empty covers only a season that has not started. First: "
            + "; ".join(f"{g} ({s})" for g, s in first.select("game_id", "start").iter_rows())
        )


def _check_v3_placement(
    out: pl.DataFrame, season: int, *, allow_fallback: bool, exempt: Iterable[int] = ()
) -> None:
    """Log how many games the v3 order placed, and fail a v3-era season with a rebuilt game it did not place.

    Only a game whose score is rebuilt can be placed (a game that keeps ESPN's
    posted scores stays in array order). Each game that falls back for want of
    v3 rows or a crosswalk row raises sdv-py's ``V3PlacementWarning`` as an error
    under ``cli.main`` (``v3_guard.fail_on_fallback``), which fails the season
    before this check, unless ``v3_guard.exempt_games`` exempts it (no v3 rows, within
    the lag of the v3 release's latest game date); ``exempt`` carries those ids, which this check skips.
    A rebuilt game that fell back without a warning (sdv-py falls back silently when under 95% of its rows
    align with the v3 rows) is not placed either, so every non-exempt rebuilt-score game must be placed.
    """
    from sportsdataverse.basketball.espn_order_repairs import SOURCE_V3
    from sportsdataverse.basketball.espn_v3_placement import FIRST_V3_SEASON

    if "order_source" not in out.columns or "score_source" not in out.columns:
        raise BuildError(
            f"pbp {season}: SDV_PBP_EVENT_ORDER is on but the built frame has no order_source / score_source "
            "(v3_placement did not run)"
        )
    games = out.group_by("game_id").agg(
        (pl.col("score_source").first() == "rebuilt").alias("rebuilt"),
        (pl.col("order_source").first() == SOURCE_V3).alias("placed"),
    )
    n_rebuilt = int(games["rebuilt"].sum())
    n_placed = int(games["placed"].sum())
    log.info(
        "pbp %s: v3 placement -- %d of %d games placed (%d rebuilt-score games; %d keep ESPN scores)",
        season,
        n_placed,
        games.height,
        n_rebuilt,
        games.height - n_rebuilt,
    )
    if season < FIRST_V3_SEASON:
        return
    skip = {int(g) for g in exempt}
    unplaced = [
        int(g)
        for g, rebuilt, placed in games.select("game_id", "rebuilt", "placed").iter_rows()
        if rebuilt and not placed and int(g) not in skip
    ]
    if not unplaced:
        return
    if allow_fallback:
        log.warning(
            "pbp %s: %d rebuilt-score game(s) fell back to R1/R2 (see the V3PlacementWarning lines)",
            season,
            len(unplaced),
        )
        try:
            reasons = v3_guard.fallback_reasons(season, unplaced)
        except Exception as e:  # the audit line must not fail a build the flag accepts
            reasons = dict.fromkeys(unplaced, f"reason unreadable ({type(e).__name__}: {e})")
        for g in unplaced:
            # one line per game (owner 2026-12-11): game_id, season, reason
            log.warning(
                "pbp %s: v3 fallback game_id=%s season=%s reason=%s", season, g, season, reasons[g]
            )
        return
    if not n_placed:
        raise BuildError(
            f"pbp {season}: no game placed by the v3 order although the season is {FIRST_V3_SEASON}+ "
            "(is the nba_stats_pbp release or the nba_crosswalk schedule crosswalk missing?); "
            "pass --allow-v3-fallback to accept"
        )
    raise BuildError(
        f"pbp {season}: {len(unplaced)} of {n_rebuilt} rebuilt-score game(s) were not placed by the v3 order "
        "and are not exempt (a fallback that raised no V3PlacementWarning, e.g. under 95% of the game's rows "
        f"align with the v3 rows): {', '.join(map(str, unplaced[:_SHOW_FAILED]))}; "
        "pass --allow-v3-fallback to accept"
    )


def _check_plays_built(
    dataset: str, season: int, out: pl.DataFrame, with_plays: list[int], base: str | Path
) -> None:
    """Fail a box whose second-chance columns would come out blank for want of the season's built pbp.

    The columns are counted from ``base``'s pbp. A box none of whose games have plays (NBA 1994-2001, men's
    college 2004 and 2005) passes. So does one with up to half of its games with plays missing from the built
    pbp (NBA 2003 has five with a handful of plays, which the pbp leaves out): the count warns about those.
    """
    ids = pl.col("game_id").cast(pl.Int64)
    games = set(out.select(ids).to_series()) & set(with_plays)
    if not games:
        return
    path = Path(base) / "pbp" / "parquet" / f"play_by_play_{season}.parquet"
    seasons = (
        out["season"].drop_nulls().unique().sort().to_list() if "season" in out.columns else []
    )
    if [int(s) for s in seasons] != [season]:
        why = f"the payloads name season(s) {seasons}"
    elif not path.is_file():
        why = f"no built pbp at {path}"
    else:
        built = set(pl.read_parquet(path, columns=["game_id"]).select(ids).to_series())
        if 2 * len(games - built) <= len(games):
            return
        why = f"{len(games - built)} of them are not in the built pbp at {path}"
    raise BuildError(
        f"{dataset} {season}: {len(games)} game(s) have plays, but {why}: the second-chance columns would be "
        "blank. Build pbp into the same --base first; nothing written"
    )
