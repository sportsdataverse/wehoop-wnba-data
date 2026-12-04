"""CLI -- mirrors the R processor's per-dataset invocation."""

from __future__ import annotations

import argparse

from wnba_data_build import event_order, publish, v3_guard
from wnba_data_build._logging import get_logger
from wnba_data_build.build import BuildError, build_season
from wnba_data_build.config import REGISTRY

log = get_logger()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="wnba_data_build")
    p.add_argument("--dataset", required=True, choices=sorted(REGISTRY))
    p.add_argument("-s", "--start", type=int, required=True)
    p.add_argument("-e", "--end", type=int, required=True)
    p.add_argument("--base", default="wnba")
    p.add_argument("--raw-root", default=None)
    p.add_argument(
        "--from-archive",
        action="store_true",
        help="crosswalks only: build past seasons offline from ESPN parquet + stats box scores",
    )
    p.add_argument(
        "--archive-root", default=None, help="ESPN parquet tree for --from-archive (default --base)"
    )
    p.add_argument("--stats-root", default=None, help="stats JSON archive root for --from-archive")
    p.add_argument(
        "--fill-alt",
        action="store_true",
        help="player/schedule crosswalk only: fill the committed seasons' Fox / Yahoo ids from wehoop-wnba-alt-data",
    )
    g = p.add_mutually_exclusive_group()
    g.add_argument("--publish", action="store_true")
    g.add_argument("--dry-run", action="store_true")
    p.add_argument(
        "--allow-gaps",
        action="store_true",
        help="skip the release season-contiguity check after --publish (a backfill filling a hole season by season)",
    )
    p.add_argument(
        "--allow-empty",
        action="store_true",
        help="per-game datasets: a season whose raw schedule has no game_json games yet (pre-season) "
        "builds nothing and exits 0 instead of failing",
    )
    p.add_argument(
        "--allow-v3-fallback",
        action="store_true",
        help="pbp with SDV_PBP_EVENT_ORDER=1: accept games built without v3 placement -- any game, and "
        "a 2013+ season in which no game was placed (its wnba_stats_pbp release or crosswalk is missing)",
    )
    a = p.parse_args(argv)
    if a.dataset == "pbp" and event_order.enabled() and not a.allow_v3_fallback:
        # before the thread pool: a game that falls back raises inside its reshape and fails the season
        # (BuildError names it); a game dated after the v3 release's latest game is exempted per season
        v3_guard.fail_on_fallback()
    for season in range(a.start, a.end + 1):
        try:
            df = build_season(
                a.dataset,
                season,
                base=a.base,
                raw_root=a.raw_root,
                publish_release=a.publish,
                dry_run=a.dry_run,
                from_archive=a.from_archive,
                archive_root=a.archive_root,
                stats_root=a.stats_root,
                fill_alt=a.fill_alt,
                allow_empty=a.allow_empty,
                allow_v3_fallback=a.allow_v3_fallback,
            )
        except BuildError as exc:
            # stop here: later seasons are not built, and this one was not written
            log.error("%s", exc)
            return 1
        log.info("%s %s: season complete -- %d rows", a.dataset, season, df.height)
    if a.publish and not a.allow_gaps:
        try:
            publish.check_release_contiguous(REGISTRY[a.dataset])
        except publish.SeasonGapError as exc:
            log.error("%s", exc)
            return 1
    return 0
