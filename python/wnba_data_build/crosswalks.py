"""Year-round WNBA archive reconciliation and the WNBA leg of the freshness check."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
from sportsdataverse._crosswalk_alt import season_path
from sportsdataverse._crosswalk_basketball_archive import read_stats_archive

from wnba_data_build import io, publish, reshapers
from wnba_data_build.build import build_season
from wnba_data_build.config import REGISTRY

DATASETS = ("team_crosswalk", "schedule_crosswalk", "player_crosswalk")
TOLERANCE = timedelta(days=3)
FIRST = 2002  # First ESPN game rosters. Schedules and Stats alone go back to 1997.


def seasons(root: Path, stats: Path, year: int) -> list[int]:
    """Include lost inputs, previously materialized seasons and unfinished work."""
    if not root.is_dir() or not (stats / "boxscoretraditionalv3").is_dir():
        raise FileNotFoundError("missing ESPN tree or Stats boxscoretraditionalv3 archive")
    years = {year}
    for pattern in (
        "schedules/parquet/wnba_schedule_????.parquet",
        "game_rosters/parquet/game_rosters_????.parquet",
        "crosswalk/parquet/wnba_*_crosswalk_????.parquet",
        "crosswalk/processed/????.json",
        ".crosswalk-pending/*_????",
    ):
        for path in root.glob(pattern):
            suffix = path.stem.split("_")[-1]
            if suffix.isdecimal():
                years.add(int(suffix))
    for source in ("boxscoretraditionalv3", "boxscoresummaryv2", "leaguegamelog"):
        years.update(int(p.name) for p in (stats / source).glob("[0-9]" * 4))
    return sorted((y for y in years if y >= FIRST), reverse=True)


def digest(*frames: pl.DataFrame) -> str:
    # Ignore encoding, timestamps and unused columns. Preserve row order: matching
    # breaks ties in input order and uses the last appearance for player details.
    h = hashlib.sha256()
    for frame in frames:
        h.update(frame.write_json().encode())
    return h.hexdigest()


def fingerprints(root: Path, stats: Path, year: int) -> dict[str, str]:
    """Mirror the pinned sdv-py archive builder, including its date fallback."""
    schedule = pl.read_parquet(root / f"schedules/parquet/wnba_schedule_{year}.parquet")
    roster = pl.read_parquet(root / f"game_rosters/parquet/game_rosters_{year}.parquet")
    # Reads boxscoretraditionalv3/*.json, boxscoresummaryv2/*.json and just
    # leaguegamelog/{regular-season,playoffs}.json. Hash parsed fields, not raw stats.
    archive = read_stats_archive(stats, "wnba", year)
    games, players = archive["games"], archive["players"]
    boxes = list((stats / "boxscoretraditionalv3" / str(year)).glob("*.json"))
    if not all(f.height for f in (schedule, roster, games, players, archive["teams"])):
        raise ValueError(f"missing or empty ESPN/Stats archive for {year}")
    # The archive reader tolerates partial captures. A real game needs both
    # teams' traditional boxes before we can checkpoint player matches.
    sides = set(players.select("wnba_game_id", "wnba_team_id").iter_rows())
    if (
        games["wnba_game_id"].n_unique() != len(boxes)
        or games["game_date"].null_count()
        or set(games["wnba_game_id"]) != {path.stem for path in boxes}
        or any(
            not team or (game, team) not in sides
            for game, home, away in games.select(
                "wnba_game_id", "wnba_home_team_id", "wnba_away_team_id"
            ).iter_rows()
            for team in (home, away)
        )
    ):
        raise ValueError(f"incomplete Stats boxes or dates for {year}")

    game_keys = schedule.select("game_id", "game_date", "home_id", "away_id")
    team_names = schedule.select(
        f"{side}_{field}"
        for side in ("home", "away")
        for field in ("abbreviation", "display_name", "short_display_name", "location", "name")
    )
    # Exhibition team resolution uses names on both rosters for every dataset.
    pairs = [
        game_keys,
        roster.select("game_id", "team_id", "athlete_display_name"),
        games.drop("season_type", "wnba_game_code"),
        players.select("wnba_game_id", "wnba_team_id", "wnba_player_name"),
    ]
    alt_games, alt_players = [], []
    alt = Path(os.environ.get("WEHOOP_WNBA_ALT_DATA_ROOT") or reshapers.ALT_DATA_ROOT)
    for provider in ("fox", "yahoo"):
        paths = [season_path(alt, provider, "wnba", ds, year) for ds in ("games", "game_rosters")]
        if not any(path.exists() for path in paths):
            continue
        # A half-written pair is pending, never an absent optional source.
        g, r = (pl.read_parquet(path) for path in paths)
        alt_games.append(
            g.select("game_date", "game_id", "home_team_id", "away_team_id").with_columns(
                provider=pl.lit(provider)
            )
        )
        alt_players.append(r.select("game_id", "team_id", "player_id", "player_name", "jersey"))
    return {
        "team_crosswalk": digest(*pairs, team_names, archive["teams"]),
        "schedule_crosswalk": digest(
            *pairs,
            # Live Fox games resolve the ESPN display name. Yahoo also
            # disambiguates teams by location and mascot.
            team_names.select(
                f"{side}_{field}"
                for side in ("home", "away")
                for field in ("display_name", "location", "name")
            ),
            games.select("season_type", "wnba_game_code"),
            schedule.filter(pl.col("season_type") == 3).select("game_id"),
            *alt_games,
        ),
        "player_crosswalk": digest(
            game_keys,
            # The Fox roster lookup maps team IDs by display name.
            team_names.select("home_display_name", "away_display_name"),
            roster.select(
                "game_id",
                "team_id",
                "team_abbreviation",
                "athlete_id",
                "athlete_display_name",
                "athlete_jersey",
                "athlete_position",
            ),
            games.drop("season_type", "wnba_game_code"),
            players,
            *alt_games,
            *alt_players,
        ),
    }


def write_atomic(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(content)
    os.replace(tmp.name, path)


def pending_since(marker: Path, now: datetime, dry: bool) -> datetime:
    # First observation survives retries and further changes. No publication clock
    # or file mtime: a fresh clone or an unrelated historical backfill says nothing.
    if not dry:
        marker.parent.mkdir(exist_ok=True)
        try:
            with marker.open("x") as out:
                out.write(now.isoformat())
        except FileExistsError:
            pass
    return datetime.fromisoformat(marker.read_text()) if marker.exists() else now


def parquet(root: Path, dataset: str, year: int) -> Path:
    return root / f"crosswalk/parquet/wnba_{dataset}_{year}.parquet"


def rebuild(root: Path, stats: Path, stage: Path, year: int, ds: str, *, offline: bool) -> bool:
    spec = REGISTRY[ds]
    manifest = io.manifest_path(spec, root)
    if manifest.exists():
        target = io.manifest_path(spec, stage)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(manifest, target)
    frame = build_season(
        ds,
        year,
        base=stage,
        from_archive=True,
        archive_root=root,
        stats_root=stats,
        offline=offline,
    )
    if frame.is_empty():
        raise ValueError(f"empty {ds}")
    if ds == "schedule_crosswalk":
        # The archive legitimately lacks some exhibitions and Cup finals. A
        # rostered playoff game, however, must have its Stats counterpart.
        schedule = pl.read_parquet(root / f"schedules/parquet/wnba_schedule_{year}.parquet")
        roster = pl.read_parquet(root / f"game_rosters/parquet/game_rosters_{year}.parquet")
        playoffs = schedule.filter(pl.col("season_type") == 3)["game_id"].cast(pl.String)
        played = set(playoffs) & set(roster["game_id"].cast(pl.String))
        missing = played - set(frame.filter(pl.col("match_method") == "both")["espn_game_id"])
        if missing:
            raise ValueError(f"waiting for playoff Stats matches {sorted(missing)}")
    old = parquet(root, ds, year)
    return not old.exists() or not frame.equals(pl.read_parquet(old))


def reconcile(
    root: Path,
    stats: Path,
    year: int,
    *,
    now: datetime,
    check: bool = False,
    dry_run: Path | None = None,
    explicit: bool = False,
) -> int:
    receipt = root / f"crosswalk/processed/{year}.json"
    done = json.loads(receipt.read_text()) if receipt.exists() else {}
    roster = root / f"game_rosters/parquet/game_rosters_{year}.parquet"
    markers = {ds: root / f".crosswalk-pending/{ds}_{year}" for ds in DATASETS}
    if (
        not explicit
        and year >= now.year
        and not roster.exists()
        and not done
        and not any(m.exists() for m in markers.values())
        and not any(parquet(root, ds, year).exists() for ds in DATASETS)
        and not any(
            any((stats / name / str(year)).glob("*.json"))
            for name in ("boxscoretraditionalv3", "boxscoresummaryv2")
        )
    ):
        # A preseason schedule alone is normal. Once a game is final, absence
        # of both archives is a data gap. Status is not a matching input.
        schedule = root / f"schedules/parquet/wnba_schedule_{year}.parquet"
        if (
            not schedule.exists()
            or not pl.read_parquet(schedule, columns=["status_type_completed"])[
                "status_type_completed"
            ].any()
        ):
            print(f"idle {year}: no ESPN game rosters yet")
            return 0

    dry = dry_run is not None
    try:
        inputs = fingerprints(root, stats, year)
    except Exception:
        for marker in markers.values():
            pending_since(marker, now, dry)
        raise
    work = []
    rc = 0
    for ds, signature in inputs.items():
        marker = markers[ds]
        output = parquet(root, ds, year)
        record = done.get(ds, {})
        # A forced rebuild can fail with identical inputs. Only a successful
        # producer may clear its marker. Also detect a restored older parquet.
        current = (
            not marker.exists()
            and record.get("inputs") == signature
            and output.is_file()
            and record.get("output") == hashlib.sha256(output.read_bytes()).hexdigest()
        )
        if current and (check or not explicit):
            if check:
                print(f"ok wnba {year} {ds}")
            continue
        age = now - pending_since(marker, now, dry)
        stale = age > TOLERANCE
        print(
            f"{'STALE' if stale else 'pending'} wnba {year} {ds} "
            f"{age.total_seconds() / 86400:.1f}d (tol 3d)"
        )
        if check:
            rc |= int(stale)
        else:
            work.append(ds)
    if not work:
        return rc

    with tempfile.TemporaryDirectory(prefix="wnba-xwalk-") as tmp:
        stage = dry_run or Path(tmp)
        changes = {}
        for ds in work:
            try:
                changes[ds] = rebuild(root, stats, stage, year, ds, offline=dry or year < now.year)
            except Exception as exc:
                print(f"ERROR {year} {ds} pending: {exc}")
                rc = 1
        # The Stats and alt writers may finish during a build. Never acknowledge
        # a different generation of inputs than the one we started with.
        if fingerprints(root, stats, year) != inputs:
            raise RuntimeError("archives changed during build; retry")
        for ds, changed in changes.items():
            print(f"{year} {ds}: {'changed' if changed else 'unchanged'}")
            if dry:
                continue
            try:
                if changed:
                    spec = REGISTRY[ds]
                    publish.publish_dataset(spec, year, base=stage)
                    publish.check_release_contiguous(spec)
                    # Promote the parquet last. A failed manifest replacement
                    # must leave the next retry able to recognize a change.
                    for path in (io.manifest_path(spec, stage), parquet(stage, ds, year)):
                        write_atomic(root / path.relative_to(stage), path.read_bytes())
                record = {
                    "inputs": inputs[ds],
                    "output": hashlib.sha256(parquet(root, ds, year).read_bytes()).hexdigest(),
                    "processed_at": datetime.now(timezone.utc).isoformat(),
                }
                updated = {**done, ds: record}
                write_atomic(
                    receipt, (json.dumps(updated, indent=2, sort_keys=True) + "\n").encode()
                )
                done = updated
                markers[ds].unlink(missing_ok=True)
            except Exception as exc:
                print(f"ERROR {year} {ds} pending: {exc}")
                rc = 1
    return rc


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="wnba_data_build crosswalks")
    parser.add_argument("-s", type=int)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--publish", action="store_true")
    mode.add_argument("--dry-run", type=Path, metavar="STAGING_DIR")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    root = Path("wnba")
    stats = Path(os.environ.get("WEHOOP_WNBA_STATS_RAW_ROOT") or reshapers.STATS_ARCHIVE_ROOT)
    now = datetime.now(timezone.utc)
    if args.dry_run and (not args.dry_run.is_dir() or any(args.dry_run.iterdir())):
        parser.error("--dry-run requires an empty staging directory")
    rc = 0
    try:
        targets = [args.s] if args.s is not None else seasons(root, stats, now.year)
    except OSError as exc:
        print(f"ERROR {exc}")
        return 1
    for year in targets:
        try:
            rc |= reconcile(
                root,
                stats,
                year,
                now=now,
                check=args.check,
                dry_run=args.dry_run,
                explicit=args.s is not None,
            )
        except Exception as exc:
            print(f"ERROR {year} pending: {exc}")
            rc = 1
    return rc
