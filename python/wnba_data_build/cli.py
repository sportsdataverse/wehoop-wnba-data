"""CLI -- mirrors the R processor's per-dataset invocation."""

from __future__ import annotations

import argparse
import os
import warnings

from wnba_data_build import event_order, publish, v3_guard
from wnba_data_build._logging import get_logger
from wnba_data_build.build import BuildError, build_season
from wnba_data_build.config import REGISTRY

log = get_logger()

# exit status of a run whose seasons were built and published but whose release then has a season gap: the
# data is out, so the daily script must keep the local files that match it (any other failure is exit 1)
EXIT_PUBLISHED_GAP = 3


ALLOW_FAILED_ENV = "WEHOOP_WNBA_ALLOW_FAILED_GAMES"


def parse_game_ids(text: str | None) -> list[int]:
    """Game ids from a comma / whitespace separated string; a non-integer token is a ``ValueError``."""
    return [int(t) for t in (text or "").replace(",", " ").split()]


def main(argv: list[str] | None = None) -> int:
    """Run one invocation; the warning filters it installs (``v3_guard.fail_on_fallback``) end with it."""
    with warnings.catch_warnings():
        return _run(argv)


def _run(argv: list[str] | None) -> int:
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
        "--allow-blank-second-chance",
        action="store_true",
        help="team_box / player_box: build without the season's built pbp under --base, second-chance columns "
        "blank, instead of failing. For a comparison: not with --publish",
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
        help="pbp with the event order on (the default; SDV_PBP_EVENT_ORDER=0 turns it off): accept games built without v3 placement -- any game, and "
        "a 2013+ season in which no game was placed (its wnba_stats_pbp release or crosswalk is missing)",
    )
    p.add_argument(
        "--allow-failed-games",
        default=None,
        metavar="ID[,ID]",
        help="per-game datasets: ESPN game ids that may fail to read or reshape without failing the season "
        f"(logged, left out of the output; a permanently bad payload otherwise blocks the season). Also read "
        f"from {ALLOW_FAILED_ENV}. Off by default; any other failing game still fails the season.",
    )
    a = p.parse_args(argv)
    if a.allow_blank_second_chance and a.publish:
        p.error("--allow-blank-second-chance builds boxes to compare, not to --publish")
    try:
        failed_ok = parse_game_ids(a.allow_failed_games) + parse_game_ids(
            os.environ.get(ALLOW_FAILED_ENV)
        )
    except ValueError as exc:
        p.error(f"--allow-failed-games / {ALLOW_FAILED_ENV} must be game ids: {exc}")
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
                allow_blank_second_chance=a.allow_blank_second_chance,
                allow_v3_fallback=a.allow_v3_fallback,
                allow_failed_games=failed_ok,
            )
        except (BuildError, publish.publish_guard.PublishGuardError) as exc:
            # stop here: later seasons are not built, and this one was not written (or, when the
            # publish guard refused it, not uploaded)
            log.error("%s", exc)
            return 1
        log.info("%s %s: season complete -- %d rows", a.dataset, season, df.height)
    if a.publish and not a.allow_gaps:
        try:
            publish.check_release_contiguous(REGISTRY[a.dataset])
        except publish.SeasonGapError as exc:
            log.error("%s", exc)
            return EXIT_PUBLISHED_GAP
    return 0
