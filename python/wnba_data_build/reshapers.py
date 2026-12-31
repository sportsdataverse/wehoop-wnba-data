"""Per-dataset reshapers -- each takes one game's final.json + returns a frame.

Every reshaper delegates the actual reshape to a ``sportsdataverse.wnba``
producer (thin league shims over the shared basketball implementations);
this module is just the registry + per-game glue. Signature contract:
``(final, *, season, game_id) -> pl.DataFrame``.
"""

from __future__ import annotations

import os
from pathlib import Path

import polars as pl
from sportsdataverse._espn_basketball_pbp import enrich_release_pbp
from sportsdataverse.nba.nba_second_chance import (
    player_second_chance_box,
    second_chance_plays,
    team_second_chance_box,
)
from sportsdataverse.wnba import (
    helper_wnba_play_by_play,
    helper_wnba_player_box,
    helper_wnba_schedule,
    helper_wnba_team_box,
)

from wnba_data_build import early_finals, event_order
from wnba_data_build._logging import get_logger

log = get_logger()


def team_box_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    return helper_wnba_team_box(final)


def pbp_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    """One game's pbp plus the release's added columns (sdv-py ``enrich_release_pbp``: names, roles, flags).

    With the event order on (the default, :mod:`wnba_data_build.event_order`) the rows come in the v3-placed
    order (``v3_placement=True``; sdv-py reads the v3 release and the schedule crosswalk itself, and a
    failed fetch raises ``AssetFetchError``) with the five order columns, and the name join keeps that
    order. With ``SDV_PBP_EVENT_ORDER=0`` the build is exactly the pre-switch one.
    """
    ordered = event_order.enabled()
    pbp = (
        helper_wnba_play_by_play(final, v3_placement=True)
        if ordered
        else helper_wnba_play_by_play(final)
    )
    if pbp.is_empty():
        return pbp
    # names, labeled actor roles, shot_distance and the play-text descriptor flags (sdv-py #1524)
    enriched = enrich_release_pbp(pbp, final)
    return _play_identities_2002(enriched) if season == 2002 else enriched


def player_box_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    box = helper_wnba_player_box(final)
    return _roster_identities_2002(box) if season == 2002 and not box.is_empty() else box


RESHAPERS: dict = {
    "team_box": team_box_reshaper,
    "pbp": pbp_reshaper,
    "player_box": player_box_reshaper,
}

# --- season-level builders (no per-game loop) --------------------------------
# Signature contract: (season, *, raw_root, base) -> pl.DataFrame. Each reads
# the raw season tree and/or the already-built parquets under ``base``.

_SHOTS_COLS = (
    "game_id",
    "season",
    "period_number",
    "clock_display_value",
    "team_id",
    "athlete_id_1",
    "athlete_id_2",
    "type_id",
    "type_text",
    "scoring_play",
    "score_value",
    "coordinate_x",
    "coordinate_y",
    "coordinate_x_raw",
    "coordinate_y_raw",
    # additive name/team columns (2026-07: usable without a second lookup)
    "athlete_name_1",
    "athlete_name_2",
    "team_name",
    "team_mascot",
    "team_abbrev",
)


def shots_from_pbp(pbp: pl.DataFrame) -> pl.DataFrame:
    """R espn_wnba_01 shots block: filter shooting plays, project the shot cols."""
    if pbp.is_empty():
        return pl.DataFrame()
    out = pbp.filter(pl.col("shooting_play") == True)  # noqa: E712
    # shooter's team name/mascot/abbrev from the play's own home/away columns
    team_cols = {
        "team_name": ("home_team_name", "away_team_name"),
        "team_mascot": ("home_team_mascot", "away_team_mascot"),
        "team_abbrev": ("home_team_abbrev", "away_team_abbrev"),
    }
    if "home_team_id" in out.columns:
        out = out.with_columns(
            pl.when(pl.col("team_id") == pl.col("home_team_id"))
            .then(pl.col(home))
            .otherwise(pl.col(away))
            .alias(name)
            for name, (home, away) in team_cols.items()
            if home in out.columns and away in out.columns
        )
    return out.select([c for c in _SHOTS_COLS if c in out.columns])


def _built_game_ids(base: Path, dataset: str, stem: str, season: int) -> list[int]:
    p = base / dataset / "parquet" / f"{stem}_{season}.parquet"
    if not p.exists():
        # Fails open (every flag -> False), like R's empty-espn_df branch. Say so
        # loudly: if this is a pipeline-order violation (or a failed upstream
        # build) rather than a genuinely unbuilt season, the schedule would ship
        # PBP=FALSE for every game. build.py additionally refuses to publish the
        # schedule extras when that leaves zero PBP games.
        log.warning(
            "%s %s: no built parquet at %s -- schedule flags for it will all be False",
            dataset,
            season,
            p,
        )
        return []
    return (
        pl.read_parquet(p, columns=["game_id"])
        .get_column("game_id")
        .cast(pl.Int64)
        .unique()
        .to_list()
    )


# Scoreboard-shaped dtypes (the current raw scraper's) so helper_wnba_schedule
# renders the filled columns with the same released repr as 2023+ rows.
_RECORDS_DTYPE = pl.List(
    pl.Struct({"name": pl.Utf8, "abbreviation": pl.Utf8, "type": pl.Utf8, "summary": pl.Utf8})
)
_LINESCORES_DTYPE = pl.List(
    pl.Struct({"value": pl.Float64, "displayValue": pl.Utf8, "period": pl.Float64})
)
# ESPN scoreboard record names by record type.
_RECORD_NAMES = {"total": "overall", "home": "Home", "road": "Road"}


def _float_or_none(v: object) -> float | None:
    try:
        return float(v)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _final_competitor_cols(final: dict | None) -> dict[str, list | None]:
    """``{home,away}_{records,linescores}`` from a final's header competitors."""
    out: dict[str, list | None] = {}
    comps = (
        ((((final or {}).get("header") or {}).get("competitions") or [{}])[0]).get("competitors")
        or []
    )
    for side in ("home", "away"):
        c = next((c for c in comps if c.get("homeAway") == side), None)
        if c is None:
            out[f"{side}_records"] = out[f"{side}_linescores"] = None
            continue
        out[f"{side}_records"] = [
            {
                "name": _RECORD_NAMES.get(r.get("type")),
                "abbreviation": None,
                "type": r.get("type"),
                "summary": r.get("summary"),
            }
            for r in c.get("record") or []
        ]
        out[f"{side}_linescores"] = [
            {
                "value": _float_or_none(ls.get("displayValue")),
                "displayValue": ls.get("displayValue"),
                "period": float(i),
            }
            for i, ls in enumerate(c.get("linescores") or [], start=1)
        ]
    return out


def _fill_records_linescores(raw: pl.DataFrame, raw_root: Path | str) -> pl.DataFrame:
    """Add record/linescore columns the raw schedule lacks, from each game's final.

    wehoop-wnba-raw's 2002-2022 schedule parquets were last scraped 2023-04-08 by
    a scoreboard parser that emitted no ``{home,away}_{records,linescores}``, so
    those seasons shipped without them. The final summary carries both under
    ``header.competitions[0].competitors[]``. Seasons whose raw schedule has the
    columns (1997-2001, 2023+) pass through untouched.
    """
    from wnba_data_build import ingest

    cols = {
        "home_linescores": _LINESCORES_DTYPE,
        "home_records": _RECORDS_DTYPE,
        "away_linescores": _LINESCORES_DTYPE,
        "away_records": _RECORDS_DTYPE,
    }
    # ponytail: fills wholly-absent columns only; per-row nulls in a present
    # column are left alone (none observed -- coalesce there if that changes).
    missing = [c for c in cols if c not in raw.columns]
    if not missing:
        return raw
    gids = raw.get_column("game_id").cast(pl.Int64).to_list()
    has_json = (
        raw.get_column("game_json").fill_null(False).to_list()
        if "game_json" in raw.columns
        else [True] * raw.height
    )

    def _one(i: int) -> dict[str, list | None]:
        if gids[i] is None or not has_json[i]:
            return {}
        return _final_competitor_cols(ingest.read_final(gids[i], raw_root=raw_root))

    per_row = ingest.parallel_map(_one, range(raw.height))
    log.info(
        "schedules: raw lacks %s -- filled from %d final summaries",
        missing,
        sum(1 for r in per_row if r.get("home_records") is not None),
    )
    return raw.with_columns(
        [pl.Series(c, [r.get(c) for r in per_row], dtype=cols[c]) for c in missing]
    )


def schedules_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Released schedule = raw schedule + casts/dates + PBP/team_box/player_box flags."""
    from wnba_data_build import ingest

    # raw_root may be a Path (local clone) OR the raw.githubusercontent base URL
    # (CI default). `/`-division only works on Path, so route through the ingest
    # reader that handles both — the same parquet, fetched over HTTP for a URL root.
    raw = ingest._read_season_schedule(season, raw_root)
    if raw is None:
        raise FileNotFoundError(
            f"raw wnba schedule parquet for {season} not found under {raw_root}"
        )
    raw = _fill_records_linescores(raw, raw_root)
    if season in early_finals.SEASONS:  # ESPN never closed most of these games
        raw = early_finals.with_finals(raw, early_finals.load_finals(season))
    return helper_wnba_schedule(
        raw,
        pbp_game_ids=_built_game_ids(base, "pbp", "play_by_play", season),
        team_box_game_ids=_built_game_ids(base, "team_box", "team_box", season),
        player_box_game_ids=_built_game_ids(base, "player_box", "player_box", season),
    )


def shots_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Shots derive from the already-built play_by_play parquet (no extra I/O in R)."""
    p = base / "pbp" / "parquet" / f"play_by_play_{season}.parquet"
    if not p.exists():
        return pl.DataFrame()
    return shots_from_pbp(_read_plays(p, season))


def _sidecar_builder(subdir: str, helper, *, fallback_subdir: str | None = None) -> object:
    """Per-game sidecar loop (R scripts 08/09): completed games, tryCatch skips.

    ``fallback_subdir`` recovers a game from a second raw location when the
    primary sidecar is absent. Purely additive -- for a game whose primary
    sidecar exists the fallback never fires, so current-season output is
    unchanged.
    """

    def _build(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
        from wnba_data_build import ingest

        def _one(gid: int) -> pl.DataFrame | None:
            payload = ingest.read_final(gid, raw_root=raw_root, subdir=subdir)
            if payload is None and fallback_subdir is not None:
                payload = ingest.read_final(gid, raw_root=raw_root, subdir=fallback_subdir)
            if payload is None:
                return None
            try:
                frame = helper(payload, season=season, game_id=gid)
            except Exception as e:  # R tryCatch(...) -> NULL parity
                log.warning("%s: parse failed for game %s: %s", subdir, gid, e)
                return None
            return frame if frame.height else None

        # Thread-pooled reads (I/O-bound HTTP in CI); input-order results keep
        # the concat byte-identical to the serial build.
        gids = ingest.season_completed_game_ids(season, raw_root=raw_root)
        frames = [f for f in ingest.parallel_map(_one, gids) if f is not None]
        if not frames:
            return pl.DataFrame()
        return pl.concat(frames, how="diagonal_relaxed")

    return _build


# ESPN 3d9c61899^ has 768 populated jerseys, constant within each of
# these (team, athlete) pairs. The recapture erased the entire column.
# Include the two All-Star sides explicitly. Never borrow a current jersey.
_JERSEYS_2002 = {
    "1:292": "2",
    "1:384": "8",
    "2:388": "13",
    "3:121": "3",
    "3:122": "32",
    "4:260": "25",
    "4:372": "22",
    "4:394": "7",
    "5:125": "24",
    "6:2": "14",
    "6:9": "1",
    "7:341": "00",
    "8:34": "25",
    "8:40": "30",
    "9:14": "25",
    "10:156": "23",
    "12:89": "41",
    "13:56": "13",
    "13:321": "21",
    "13:369": "50",
    "14:91": "10",
    "14:222": "15",
    "16:235": "15",
    "16:291": "23",
    "98:125": "24",
    "98:384": "8",
    "98:388": "13",
    "99:40": "30",
    "99:91": "10",
    "99:222": "15",
    "99:321": "21",
    "99:394": "7",
}
_STALEY = {
    "uid": "s:40~l:59~a:375",
    "guid": "eb6d912c947a6ccbcafb9d01b2dba9bd",
    "displayName": "Dawn Staley",
    "shortName": "D. Staley",
}
_AMBERS = {
    "uid": "s:40~l:59~a:56",
    "guid": "6a9b76d1-7061-ffb6-91a9-e4a49591a42b",
    "displayName": "Monique Ambers",
    "shortName": "M. Ambers",
}


def _play_identities_2002(frame: pl.DataFrame) -> pl.DataFrame:
    """Repair participant slots and their derived roles before counting second chances.

    The slot and role IDs come from the same capture. Two Staley plays lack text,
    and two Ambers technicals have text and an ID but no box entry for her.
    """
    # Games without a third participant can omit the entire ID column.
    pairs = [
        (f"athlete_id_{i}", f"athlete_name_{i}") for i in (1, 2, 3) if f"athlete_id_{i}" in frame
    ]
    pairs.extend((c, c[:-3] + "_name") for c in frame.columns if c.endswith("_player_id"))
    updates = []
    for key, label in pairs:
        aid, name = pl.col(key), pl.col(label)
        staley = (aid == 244) & (name == "Tanya Kostic")
        ambers = (aid == 56) & (pl.col("text").str.contains("Monique Ambers", literal=True))
        stiles = (aid == 378) & (name == "Jackie Marie Stiles")
        updates.extend(
            [
                pl.when(staley).then(375).otherwise(aid).alias(key),
                pl.when(staley)
                .then(pl.lit(_STALEY["displayName"]))
                .when(ambers)
                .then(pl.lit(_AMBERS["displayName"]))
                .when(stiles)
                .then(pl.lit("Jackie Stiles"))
                .otherwise(name)
                .alias(label),
            ]
        )
    # Enrichment has also assigned a possession team.
    return frame.with_columns(
        pl.col("team_id", "home_team_id", "away_team_id", "offense_team_id").replace(132052, 12),
        *updates,
    )


def _read_plays(path: Path, season: int) -> pl.DataFrame:
    """Standalone shots and box builds can still see the old season file."""
    frame = pl.read_parquet(path)
    if season == 2002 and not frame.is_empty():
        return _play_identities_2002(frame)
    return frame


def _portland_2002(frame: pl.DataFrame) -> pl.DataFrame:
    """Keep the schedule's original Fire ID, including on the box metadata join."""
    fire = (pl.col("team_id") == 132052) & (pl.col("team_display_name") == "Portland Fire")
    updates = [pl.when(fire).then(12).otherwise(pl.col("team_id")).alias("team_id")]
    if "team_uid" in frame:
        updates.append(
            pl.when(fire)
            .then(pl.lit("s:40~l:59~t:12"))
            .otherwise(pl.col("team_uid"))
            .alias("team_uid")
        )
    if "opponent_team_id" in frame:
        updates.append(pl.col("opponent_team_id").replace(132052, 12))
    return frame.with_columns(updates)


def _roster_identities_2002(frame: pl.DataFrame) -> pl.DataFrame:
    """Restore 2002 game roster and player box identities from the pre-November 13 capture.

    wehoop-wnba-raw 3d9c61899^ has the original identities. In 3d9c61899,
    Charlotte's 33 Staley listings and her East All-Star appearance became
    Kostic. Stats player 100372 corroborates all 33 Charlotte appearances.
    Stats also identifies Sacramento's Ambers (100036) and Portland's
    Stiles (100676). Keep the newer game flags and unrelated corrections.
    """
    keys = ["game_id", "team_id", "athlete_id"]
    original_keys = frame.select(keys).n_unique()
    frame = _portland_2002(frame)
    game = pl.col("game_id").cast(pl.String)
    substituted = (
        (pl.col("athlete_id") == 244)
        & (pl.col("athlete_display_name") == "Tanya Kostic")
        & (
            ((pl.col("team_id") == 1) & (pl.col("team_abbreviation") == "CHA"))
            | ((pl.col("team_id") == 98) & (game == "220715098"))
        )
    )
    ambers = (
        (pl.col("team_id") == 13)
        & game.is_in(["220609004", "220611008"])
        & (pl.col("athlete_id") == 56)
        & (pl.col("athlete_display_name") == "Yuko Oga")
    )
    stiles = (
        (pl.col("team_id") == 12)
        & (pl.col("athlete_id") == 378)
        & (pl.col("athlete_display_name") == "Jackie Marie Stiles")
    )
    # The archived Staley GUID differs from Kostic's. Ambers retained her
    # original ID and GUID but the later capture attached another player's name.
    corrections = [
        (
            substituted,
            {
                "athlete_id": 375,
                "athlete_uid": _STALEY["uid"],
                "athlete_guid": _STALEY["guid"],
                "athlete_display_name": _STALEY["displayName"],
                "athlete_short_name": _STALEY["shortName"],
            },
        ),
        (
            ambers,
            {
                "athlete_display_name": _AMBERS["displayName"],
                "athlete_short_name": _AMBERS["shortName"],
            },
        ),
        (stiles, {"athlete_display_name": "Jackie Stiles"}),
    ]
    fixed = frame
    for predicate, fields in corrections:
        fixed = fixed.with_columns(
            pl.when(predicate)
            .then(pl.lit(value, dtype=frame.schema[col]))
            .otherwise(pl.col(col))
            .alias(col)
            for col, value in fields.items()
            if col in frame
        )
    if fixed.select(keys).n_unique() < original_keys:
        raise StaleInputError("2002 box: conflicting ESPN identities after correction")
    pair = pl.concat_str("team_id", "athlete_id", separator=":")
    return fixed.with_columns(
        pl.col("athlete_jersey")
        .cast(pl.String)
        .fill_null(pair.replace_strict(_JERSEYS_2002, default=None, return_dtype=pl.String))
    )


def _game_rosters_builder() -> object:
    from sportsdataverse.wnba import helper_wnba_game_rosters

    # game_rosters/json is a recent-only scrape (747 games); the same roster
    # is byte-identical in the processed json/final summary (5838 games --
    # verified across all 747 overlapping games, zero divergence), so fall
    # back there to recover historical seasons with zero extra HTTP.
    read = _sidecar_builder(
        "game_rosters/json", helper_wnba_game_rosters, fallback_subdir="json/final"
    )

    def build(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
        frame = read(season, raw_root=raw_root, base=base)
        if season == 2002 and not frame.is_empty():
            return _roster_identities_2002(frame)
        return frame

    return build


def _officials_builder() -> object:
    from sportsdataverse.wnba import helper_wnba_officials

    # WNBA has its own wnba/officials/ raw dir (unlike MBB/NBA) -- no
    # json/final fallback here.
    return _sidecar_builder("officials/json", helper_wnba_officials)


def _per_entity_frames(
    subdir: str,
    season: int,
    raw_root: Path,
    helper,
    id_kw: str,
    payloads: dict[int, dict] | None = None,
) -> list[pl.DataFrame]:
    """R scripts 04/05/06: loop the season's per-entity JSONs, tryCatch skips.

    ``payloads`` (entity id -> JSON) reshapes payloads already read instead of reading them again.
    """
    from wnba_data_build import ingest

    def _one(eid: int) -> pl.DataFrame | None:
        payload = (
            ingest.read_final(eid, raw_root=raw_root, subdir=f"{subdir}/json/{season}")
            if payloads is None
            else payloads[eid]
        )
        if payload is None:
            return None
        try:
            frame = helper(payload, **{"season": season, id_kw: eid})
        except Exception as e:  # R tryCatch(...) -> NULL parity
            log.warning("%s: parse failed for entity %s: %s", subdir, eid, e)
            return None
        return frame if frame.height else None

    # Thread-pooled reads; input-order results keep _season_concat deterministic.
    eids = (
        ingest.season_dir_ids(subdir, season, raw_root=raw_root)
        if payloads is None
        else list(payloads)
    )
    return [f for f in ingest.parallel_map(_one, eids) if f is not None]


def _season_concat(frames: list[pl.DataFrame]) -> pl.DataFrame:
    if not frames:
        return pl.DataFrame()
    # R: season-level distinct().
    return pl.concat(frames, how="diagonal_relaxed").unique(maintain_order=True, keep="first")


def _captured_after(payload: dict | None, season: int) -> bool:
    """Whether a team-roster payload describes a later season than the one it is filed under.

    ESPN's roster endpoint takes no season: it answers with today's roster, and only the payload's own
    ``season.year`` says which one that is. The 2024 and 2025 captures were taken in May 2026.
    """
    year = ((payload or {}).get("season") or {}).get("year")
    return year is not None and int(year) > season


class MissingInputError(RuntimeError):
    """A season cannot be built because a dataset it is built from is not under ``base``."""


class StaleInputError(MissingInputError):
    """That dataset is under ``base``, but from an earlier build that lacks games the season has now."""


#: The All-Star sides as ESPN names them: "EAST" and "WEST", or "Team Stewart", "Team USA", ...
#: Matched by name because their ids run through the franchises' range.
_ALL_STAR_SIDE = r"(?i)^(east|west|team .+)$"


def _read_rosters(season: int, raw_root: Path) -> dict[int, dict]:
    """team_id -> the roster payload filed under the season, whichever season it describes."""
    from wnba_data_build import ingest

    subdir = f"team_rosters/json/{season}"
    team_ids = ingest.season_dir_ids("team_rosters", season, raw_root=raw_root)
    payloads = ingest.parallel_map(
        lambda tid: ingest.read_final(tid, raw_root=raw_root, subdir=subdir), team_ids
    )
    return {tid: p for tid, p in zip(team_ids, payloads, strict=True) if p}


def _own_rosters(rosters: dict[int, dict], season: int) -> dict[int, dict]:
    """The payloads that describe the season itself, or none when most were captured in a later one.

    ESPN does not move every team on at once (17 of the 699 men's college pages filed under 2025 still
    say 2025, the rest 2026). A page that moved early is left out: its players are next season's.
    """
    late = sorted(tid for tid, page in rosters.items() if _captured_after(page, season))
    if len(late) * 2 > len(rosters):
        log.info("team_rosters %s: captured in a later season, not used", season)
        return {}
    if late:
        log.warning("team_rosters %s: teams %s show a later season, left out", season, late)
    return {tid: page for tid, page in rosters.items() if tid not in late}


def _season_parquet(base: Path, dataset: str, stem: str, season: int) -> pl.DataFrame:
    """A season file already built under ``base``; empty when absent."""
    path = base / dataset / "parquet" / f"{stem}_{season}.parquet"
    return pl.read_parquet(path) if path.exists() else pl.DataFrame()


#: Players a team lists in one game only, without a minute for it, before that listing counts as wrong.
_MISFILED_PLAYERS = 3
#: A team with fewer games than this (an All-Star side) lists real players once too.
_MISFILED_TEAM_GAMES = 7


def _drop_misfiled(games: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    """``games`` without the players ESPN filed under the wrong team, or the wrong year, for one game.

    In games 250521017 and 250717003 (2005) it also lists 22 players of the four teams' earlier squads.
    Such a group shows up for the team in that game only and never plays for it. One or two such players
    are kept: real bench players look the same (38 of them from 2002 to 2026).
    """
    keys = [pl.col(c).cast(pl.Int64) for c in ("team_id", "athlete_id")]
    played = box.filter(pl.col("minutes").cast(pl.Float64, strict=False) > 0).select(keys).unique()
    big = games.group_by("team_id").agg(pl.col("game_id").n_unique().alias("n"))
    once = (
        games.group_by("team_id", "athlete_id")
        .agg(pl.col("game_id").n_unique().alias("listed"), pl.col("game_id").first())
        .filter(pl.col("listed") == 1)
        .join(big.filter(pl.col("n") >= _MISFILED_TEAM_GAMES), on="team_id", how="semi")
        .join(played, on=["team_id", "athlete_id"], how="anti")
        .filter(pl.len().over("team_id", "game_id") >= _MISFILED_PLAYERS)
    )
    return games.join(once, on=["team_id", "athlete_id"], how="anti", maintain_order="left")


def _dated_games(games: pl.DataFrame, box: pl.DataFrame, season: int) -> pl.DataFrame:
    """One row per ``game_rosters`` game with its date from the box scores, ordered by id.

    A game without a box score takes the date of the id before it: they are nearly all from before 2014,
    when ESPN's ids mostly ran in date order. Every box score published from 2002 to 2026 has a roster
    page, so a file that lacks more than a stray one is left from an earlier build.
    """
    dates = box.select(pl.col("game_id").cast(pl.Int64), "game_date").unique("game_id")
    ids = games.select(pl.col("game_id").cast(pl.Int64)).unique()
    absent = dates.join(ids, on="game_id", how="anti").height
    if absent > max(1, 0.01 * dates.height):
        raise StaleInputError(
            f"rosters {season}: game_rosters lacks {absent} of the {dates.height} games in player_box; "
            "rebuild game_rosters first"
        )
    return (
        ids.join(dates, on="game_id", how="left")
        .sort("game_id")
        .with_columns(pl.col("game_date").forward_fill().backward_fill())
    )


#: ``roster_source`` of a row: ESPN's own team page, or worked out here from the season's box scores.
TEAM_PAGE, FROM_BOX_SCORES = "espn_team_page", "derived_from_box_scores"


def _rosters_from_games(season: int, base: Path) -> pl.DataFrame:
    """A past season's rosters: every player listed on a team's game rosters that season.

    One row per team and player, so a traded player has a row for each team. Jersey, position and
    headshot come from the player's latest game for that team, bio from ``player_core`` and the team's
    colors and logo from ``player_box``. ``age``, ``experience_years`` and the ``status_*`` columns stay
    null: ESPN only knows today's values. The All-Star sides are left out.
    """
    from wnba_data_build.models import polars_schema

    games = _season_parquet(base, "game_rosters", "game_rosters", season)
    core = _season_parquet(base, "player_core", "player_core", season)
    box = _season_parquet(base, "player_box", "player_box", season)
    if games.is_empty() or core.is_empty() or box.is_empty():
        raise MissingInputError(
            f"rosters {season}: no team_rosters captures of that season, and its game_rosters, "
            f"player_core and player_box are not all built under {base}"
        )

    if season == 2002:
        # Also support a rolling rebuild with a pre-correction box or core file.
        box = _portland_2002(box)
        # The unseasoned core lookup for 56 now returns Oga's biography.
        core = core.remove((pl.col("athlete_id") == 56) & (pl.col("full_name") == "Yuko Oga"))
    dates = _dated_games(games, box, season)
    listed = games.filter(
        pl.col("athlete_id").is_not_null(),
        pl.col("team_display_name").str.contains(_ALL_STAR_SIDE).fill_null(False) == False,
    )
    latest = (
        _drop_misfiled(listed, box)
        .with_columns(pl.col("game_id", "athlete_id").cast(pl.Int64))
        .join(dates, on="game_id", how="left")
        .sort("game_date", "game_id", maintain_order=True)
        .unique(["team_id", "athlete_id"], keep="last", maintain_order=True)
    )
    team = (
        box.sort("game_date", maintain_order=True)
        .unique("team_id", keep="last")
        .select(
            pl.col("team_id").cast(pl.Int64),
            "team_short_display_name",
            "team_color",
            "team_alternate_color",
            "team_logo",
        )
    )
    positions = (
        core.select("position_abbreviation", "position_name", "position_id")
        .drop_nulls()
        .unique("position_abbreviation", keep="first", maintain_order=True)
    )
    bio = core.select(
        pl.col("athlete_id").cast(pl.Int64),
        "slug",
        "full_name",
        "first_name",
        "last_name",
        pl.col("display_height").alias("height"),
        pl.col("display_weight").alias("weight"),
        "date_of_birth",
        pl.col("birth_city").alias("birth_place_city"),
        pl.col("birth_state").alias("birth_place_state"),
        pl.col("birth_country").alias("birth_place_country"),
    ).unique("athlete_id", keep="first")
    out = (
        latest.select(
            pl.lit(season).alias("season"),
            pl.col("team_id").cast(pl.Int64),
            "team_slug",
            "team_abbreviation",
            "team_display_name",
            "athlete_id",
            pl.col("athlete_uid").alias("uid"),
            pl.col("athlete_guid").alias("guid"),
            pl.col("athlete_display_name").alias("display_name"),
            pl.col("athlete_short_name").alias("short_name"),
            pl.col("athlete_jersey").alias("jersey"),
            pl.col("athlete_position").alias("position_abbreviation"),
            pl.col("athlete_headshot").alias("headshot_href"),
        )
        .join(team, on="team_id", how="left")
        .join(positions, on="position_abbreviation", how="left")
        .join(bio, on="athlete_id", how="left")
        .with_columns(
            pl.col("full_name").fill_null(pl.col("display_name")),
            pl.when(pl.col("headshot_href").is_not_null())
            .then(pl.col("display_name"))
            .alias("headshot_alt"),
            pl.format("https://www.espn.com/wnba/player/_/id/{}/{}", "athlete_id", "slug").alias(
                "link_web"
            ),
            pl.lit(FROM_BOX_SCORES).alias("roster_source"),
        )
        .sort("team_id", "display_name", "athlete_id")
    )
    # season and team_id are Int32 in the captured rosters' files, so the seasons still concatenate
    schema = {**polars_schema("rosters"), "season": pl.Int32, "team_id": pl.Int32}
    return out.select(
        (pl.col(c) if c in out.columns else pl.lit(None)).cast(t).alias(c)
        for c, t in schema.items()
    )


def rosters_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """The season's rosters: the captured team pages, and the game rosters for what those lack.

    The game rosters stand in for a whole season captured later, or for the few teams ESPN had already
    moved on to the next season when the rest were captured.
    """
    from sportsdataverse.wnba import helper_wnba_rosters

    captured = _read_rosters(season, raw_root)
    own = _own_rosters(captured, season)
    frame = pl.DataFrame()
    if own:
        frame = _season_concat(
            _per_entity_frames(
                "team_rosters", season, raw_root, helper_wnba_rosters, "team_id", own
            )
        )
        frame = frame.with_columns(pl.lit(TEAM_PAGE).alias("roster_source"))
        if len(own) == len(captured):
            return frame
    try:
        games = _rosters_from_games(season, base)
    except MissingInputError as exc:
        if captured or isinstance(exc, StaleInputError):
            raise  # the season has rosters to publish, and they would be another season's or cut short
        log.warning("%s", exc)
        return pl.DataFrame()
    if frame.is_empty():
        return games
    lacking = games.filter(~pl.col("team_id").is_in(frame["team_id"].unique().to_list()))
    return pl.concat([frame, lacking], how="diagonal_relaxed")


def rosters_source(rosters: pl.DataFrame) -> str | None:
    """The manifest's ``source_endpoint`` for a built rosters season; None = the registry's own.

    A captured roster always carries ESPN's status of the player; one built from the games never does.
    """
    from wnba_data_build.config import REGISTRY

    from_games = rosters.height > 0 and rosters["status_id"].null_count() == rosters.height
    return REGISTRY["game_rosters"].manifest_endpoint if from_games else None


def team_season_stats_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    from sportsdataverse.wnba import helper_wnba_team_season_stats

    return _season_concat(
        _per_entity_frames("team_stats", season, raw_root, helper_wnba_team_season_stats, "team_id")
    )


def _player_box_identity(base: Path, season: int) -> dict:
    """athlete_id -> identity from the season's built player_box (empty when absent)."""
    from sportsdataverse.nba import build_nba_player_identity_lookup

    pb = base / "player_box" / "parquet" / f"player_box_{season}.parquet"
    if not pb.exists():
        return {}
    frame = pl.read_parquet(pb)
    if season == 2002 and not frame.is_empty():
        frame = _roster_identities_2002(frame)
    # The helper keeps each athlete's LAST row; player_box is written newest game
    # first, so sort oldest first to keep the latest team / jersey of the season.
    if "game_date" in frame.columns:
        frame = frame.sort("game_date", nulls_last=False, maintain_order=True)
    return build_nba_player_identity_lookup(frame)


def _byathlete_identity(raw_root: Path, season: int) -> dict:
    """athlete_id -> names from ``player_season_stats/byathlete/{season}.json`` (pre-2002).

    The payload has no position, jersey or team; the season's team comes from
    the stats row itself.
    """
    from wnba_data_build import ingest

    body = (
        ingest.read_final(season, raw_root=raw_root, subdir="player_season_stats/byathlete") or {}
    )
    out = {}
    for row in body.get("athletes") or []:
        ath = row.get("athlete") or {}
        if str(ath.get("id", "")).isdigit():
            out[str(int(ath["id"]))] = {
                "display_name": ath.get("displayName"),
                "first_name": ath.get("firstName"),
                "last_name": ath.get("lastName"),
            }
    return out


def player_season_stats_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    from sportsdataverse.wnba import build_athlete_identity_lookup, helper_wnba_player_season_stats

    # Team rosters are current-only (ESPN ignores the season), so before them the
    # season's own player_box names the athlete, with their team and jersey that
    # season; before 2002 (no player_box) the statistics/byathlete payload the raw
    # scraper keeps names them. A roster entry still wins where both exist, unless the
    # rosters were captured in a later season (then they carry that season's team).
    lookup = _player_box_identity(base, season) or _byathlete_identity(raw_root, season)
    rosters = _own_rosters(_read_rosters(season, raw_root), season)
    lookup.update(build_athlete_identity_lookup(rosters))

    def _helper(payload: dict, *, season: int, athlete_id: int) -> pl.DataFrame:
        return helper_wnba_player_season_stats(
            payload, season=season, athlete_id=athlete_id, identity_lookup=lookup
        )

    out = _season_concat(
        _per_entity_frames("player_season_stats", season, raw_root, _helper, "athlete_id")
    )
    if season == 2002 and not out.is_empty():
        # Season stats carry ESPN's newer franchise IDs independently of the box lookup.
        return _portland_2002(out).with_columns(
            pl.when(
                (pl.col("team_id") == 2793) & (pl.col("team_display_name") == "Sacramento Monarchs")
            )
            .then(13)
            .otherwise(pl.col("team_id"))
            .alias("team_id")
        )
    return out


def player_core_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Athlete identity + bio for the athletes who appeared in ``season``.

    The raw tree is flat (``player_core/json/<athlete_id>.json``, one record per
    athlete -- the core-v2 athlete resource takes no season param), so "who
    played in season Y" comes from the season's already-built player_box.
    Requires player_box to have been built first under ``base``.

    What the season partition MEANS here: "the athletes who appeared in season
    Y, with their CURRENT bio". The season dimension is participation -- it is
    NOT the bio's vintage. ESPN overwrites height/weight/jersey in place, so
    era-correct bio is not obtainable from any ESPN endpoint, and
    ``current_team_id`` is the athlete's team TODAY, not their season team
    (that lives in player_box / player_season_stats). See
    ``sportsdataverse.nba.nba_player_core``.
    """
    from sportsdataverse.wnba import helper_wnba_player_core

    from wnba_data_build import ingest

    pb_path = base / "player_box" / "parquet" / f"player_box_{season}.parquet"
    if not pb_path.exists():
        log.warning(
            "player_core %s: no built player_box parquet at %s -- cannot resolve "
            "which athletes played this season (build player_box first)",
            season,
            pb_path,
        )
        return pl.DataFrame()
    # Only a standalone rebuild from the old 2002 box needs identity columns.
    box = pl.read_parquet(pb_path, columns=None if season == 2002 else ["athlete_id"])
    if season == 2002 and not box.is_empty():
        box = _roster_identities_2002(box)
    athlete_ids = sorted({int(a) for a in box["athlete_id"].drop_nulls().unique()})

    def _one(aid: int) -> pl.DataFrame | None:
        # The flat archive has no Staley record and resolves 56 to Oga. Project
        # the captured game identities alone, never the other players' bios.
        if season == 2002 and aid in (375, 56):
            identity = _STALEY if aid == 375 else _AMBERS
            payload = {**identity, "fullName": identity["displayName"]}
        else:
            payload = ingest.read_final(aid, raw_root=raw_root, subdir="player_core/json")
        if payload is None:
            return None
        if season == 2002 and aid == 378 and payload.get("displayName") == "Jackie Marie Stiles":
            payload = {**payload, "displayName": "Jackie Stiles"}
        try:
            frame = helper_wnba_player_core(payload, athlete_id=aid)
        except Exception as e:  # tryCatch(...) -> NULL parity with the sibling builders
            log.warning("player_core: parse failed for athlete %s: %s", aid, e)
            return None
        return frame if frame.height else None

    # Thread-pooled athlete reads (tens of thousands per season over HTTP in CI);
    # input-order results keep _season_concat deterministic.
    frames = [f for f in ingest.parallel_map(_one, athlete_ids) if f is not None]
    out = _season_concat(frames)
    if out.is_empty():
        return out
    # The helper is a pure athlete projection (it deliberately takes no season --
    # a core record is not season data). The season column belongs to the
    # PARTITION, so the builder stamps it, keeping the released frame
    # self-describing when seasons are concatenated.
    return out.select(pl.lit(season, dtype=pl.Int32).alias("season"), pl.all())


def standings_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    from sportsdataverse.wnba import helper_wnba_standings

    from wnba_data_build import ingest

    payload = ingest.read_final(season, raw_root=raw_root, subdir="standings/json")
    if payload is None:
        return pl.DataFrame()
    out = helper_wnba_standings(payload, season=season)
    if season == 2002 and not out.is_empty():
        out = _portland_2002(out)
    # espn_wnba_07:190 ends in dplyr::distinct(). No dupes in today's payloads
    # (2025 is 299 rows either way), but a team nested under both a conference
    # and a league group would double up without this.
    return out.unique(maintain_order=True)


def draft_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """WNBA-only: the annual draft compiles from the single wnba/draft/json/{year}.json."""
    from sportsdataverse.wnba import helper_wnba_draft

    from wnba_data_build import ingest

    payload = ingest.read_final(season, raw_root=raw_root, subdir="draft/json")
    if payload is None:
        return pl.DataFrame()
    return helper_wnba_draft(payload, season=season)


def _crosswalk_builder(kind: str):
    """Season builder for one crosswalk -- ``sportsdataverse.wnba.wnba_<kind>_crosswalk``.

    The crosswalks read LIVE ESPN + WNBA Stats + Fox, not the raw repo, so
    ``raw_root``/``base`` are accepted and ignored (the SEASON_BUILDERS
    signature). The sdv-py functions raise when a source returns nothing, so
    a silently-empty crosswalk cannot reach the tree; the error propagates
    and the stage fails loudly.
    """

    def build(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
        from sportsdataverse.wnba import wnba_crosswalk

        fn = getattr(wnba_crosswalk, f"wnba_{kind}_crosswalk")
        return fn(season=season)

    build.__name__ = f"{kind}_crosswalk_builder"
    return build


#: Default stats archive for ``--from-archive``: the sibling ``wehoop-wnba-stats-raw`` checkout.
STATS_ARCHIVE_ROOT = Path(__file__).resolve().parents[3] / "wehoop-wnba-stats-raw/wnba_stats/json"


def crosswalk_from_archive(
    kind: str,
    season: int,
    *,
    archive_root: Path,
    stats_root: Path | None = None,
    offline: bool = False,
) -> pl.DataFrame:
    """One crosswalk from the archived ESPN and WNBA Stats inputs.

    Reads the committed ESPN schedule and game-roster parquet under
    ``archive_root`` (the repo's ``wnba/`` tree) and the local stats box-score
    archive, then calls ``sportsdataverse.wnba.wnba_crosswalks_from_archive``.
    No live ESPN / stats.wnba.com call is made. Offline builds retain the
    committed Fox/Yahoo legs and can fill them from the local alt history.
    Otherwise the current provider lookups also run. ``stats_root`` defaults to
    ``$WEHOOP_WNBA_STATS_RAW_ROOT`` or the sibling checkout.
    """
    from sportsdataverse.wnba import most_recent_wnba_season, wnba_crosswalks_from_archive

    stats = Path(stats_root or os.environ.get("WEHOOP_WNBA_STATS_RAW_ROOT") or STATS_ARCHIVE_ROOT)
    root = Path(archive_root)
    schedule = pl.read_parquet(root / "schedules" / "parquet" / f"wnba_schedule_{season}.parquet")
    rosters = pl.read_parquet(root / "game_rosters" / "parquet" / f"game_rosters_{season}.parquet")
    fox = not offline and kind != "schedule"
    # Fox game ids cost one Fox call per game date, so only the current season fetches them.
    fox_games = not offline and kind == "schedule" and season == most_recent_wnba_season()
    # The parsed Fox / Yahoo history fills the player legs offline. Passed only when the season
    # has it, so an sdv-py without alt_root= fails loudly here instead of dropping those legs.
    alt_root = _alt_root(season)
    alt = {"alt_root": alt_root} if kind == "player" and alt_root else {}
    out = wnba_crosswalks_from_archive(
        season,
        schedule,
        rosters,
        stats,
        fox=fox,
        fox_games=fox_games,
        yahoo=not offline and kind != "player",
        **alt,
    )[kind]
    # The parsed Fox / Yahoo games fill the past seasons' game legs.
    if kind == "schedule" and alt_root:
        from sportsdataverse._crosswalk_alt import with_alt_game_legs

        out = with_alt_game_legs("wnba", season, out, schedule, rosters, alt_root)
    previous = root / "crosswalk" / "parquet" / f"wnba_{kind}_crosswalk_{season}.parquet"
    if previous.exists():
        out = retain_provider_ids(kind, out, pl.read_parquet(previous), offline=offline)
    return out


def retain_provider_ids(
    kind: str, new: pl.DataFrame, old: pl.DataFrame, *, offline: bool = False
) -> pl.DataFrame:
    """Keep established provider legs on the same entity. Never hide a lost Stats match."""
    keys = {
        "team": ["espn_team_id"],
        "player": ["espn_team_id", "espn_athlete_id"],
        "schedule": ["espn_game_id"],
    }[kind]
    if kind == "schedule":
        # Early archives include Stats-only games. Null ESPN ids are not a join key.
        identity = pl.coalesce("espn_game_id", pl.lit("stats:") + pl.col("wnba_game_id"))
        new, old = (frame.with_columns(identity.alias("_game")) for frame in (new, old))
        keys = ["_game"]
    if new.columns != old.columns or old.join(new, on=keys, how="anti").height:
        raise ValueError(f"{kind}: lost crosswalk rows or changed schema")
    legs = [c for c in old.columns if c.startswith(("fox_", "yahoo_"))]
    ids = [c for c in old.columns if c.endswith("_id") and c not in keys]
    keep = list(dict.fromkeys(legs + ids))
    joined = new.join(
        old.select(keys + keep),
        on=keys,
        how="left",
        suffix="_old",
        maintain_order="left",
        validate="1:1",
    ).with_columns(pl.coalesce(c, c + "_old").alias(c) for c in legs)
    if offline and kind == "player" and "fox_player" in legs:
        # The archived Fox parser title-cases some uppercase labels. Keep the
        # spelling from the live feed for the same athlete (e.g. McMahon).
        old_name, name = pl.col("fox_player_old"), pl.col("fox_player")
        joined = joined.with_columns(
            pl.when(
                (pl.col("fox_athlete_id") == pl.col("fox_athlete_id_old"))
                & (old_name.str.to_lowercase() == name.str.to_lowercase())
            )
            .then(old_name)
            .otherwise(name)
            .alias("fox_player")
        )
    for c in ids:
        if joined.filter(
            pl.col(c + "_old").is_not_null() & pl.col(c).ne_missing(pl.col(c + "_old"))
        ).height:
            raise ValueError(f"{kind}: lost or conflicting {c}")
    return joined.select(new.columns).drop("_game", strict=False)


#: The private wehoop-wnba-alt-data checkout (parsed Fox / Yahoo history), a sibling by default.
ALT_DATA_ROOT = Path(__file__).resolve().parents[3] / "wehoop-wnba-alt-data"


def _alt_root(season: int) -> Path | None:
    """``$WEHOOP_WNBA_ALT_DATA_ROOT`` or the sibling checkout, when it holds a parsed ``season``."""
    root = Path(os.environ.get("WEHOOP_WNBA_ALT_DATA_ROOT") or ALT_DATA_ROOT)
    parsed = (
        root / p / "game_rosters" / "parquet" / f"wnba_{p}_game_rosters_{season}.parquet"
        for p in ("fox", "yahoo")
    )
    return root if any(f.exists() for f in parsed) else None


def crosswalk_fill_alt(kind: str, season: int, *, base: Path, archive_root: Path) -> pl.DataFrame:
    """Fill the committed player or schedule crosswalk's Fox / Yahoo legs from wehoop-wnba-alt-data (``--fill-alt``).

    Offline and narrow: reads ``crosswalk/parquet/wnba_{kind}_crosswalk_{season}.parquet``, the
    season's ESPN schedule + game rosters under ``archive_root``, and the parsed provider
    seasons, then fills only null provider ids: the player legs ``fox_athlete_id`` /
    ``fox_player`` / ``yahoo_player_id`` / ``yahoo_player_name``
    (``sportsdataverse._crosswalk_alt.with_alt_player_legs``) or the game legs ``fox_game_id`` /
    ``fox_home_team_id`` / ``fox_away_team_id`` / ``yahoo_game_id`` (``with_alt_game_legs``).
    Every other column is the committed file's. Raises if any column would lose non-null values.
    """
    from sportsdataverse._crosswalk_alt import with_alt_game_legs, with_alt_player_legs

    if kind not in ("player", "schedule"):
        raise ValueError(f"--fill-alt applies to the player and schedule crosswalks, not {kind}")
    alt_root = _alt_root(season)
    current = pl.read_parquet(
        Path(base) / "crosswalk" / "parquet" / f"wnba_{kind}_crosswalk_{season}.parquet"
    )
    if alt_root is None:
        log.info("%s_crosswalk %s: no parsed Fox / Yahoo season; unchanged", kind, season)
        return current
    root = Path(archive_root)
    schedule = pl.read_parquet(root / "schedules" / "parquet" / f"wnba_schedule_{season}.parquet")
    rosters = pl.read_parquet(root / "game_rosters" / "parquet" / f"game_rosters_{season}.parquet")
    fill = with_alt_player_legs if kind == "player" else with_alt_game_legs
    out = fill("wnba", season, current, schedule, rosters, alt_root)
    before = current.select(pl.all().is_not_null().sum()).row(0, named=True)
    after = out.select(pl.all().is_not_null().sum()).row(0, named=True)
    lost = {c: (before[c], after[c]) for c in before if after[c] < before[c]}
    if out.columns != current.columns or out.height != current.height or lost:
        raise RuntimeError(
            f"{kind}_crosswalk {season}: fill would drop data {lost or 'rows/columns'}"
        )
    gained = {c: f"{before[c]}->{after[c]}" for c in before if after[c] != before[c]}
    log.info(
        "%s_crosswalk %s: %d rows, non-null %s", kind, season, out.height, gained or "unchanged"
    )
    return out


def _tree_season(base: Path, dataset: str, season: int) -> pl.DataFrame:
    """One built season out of the tree; a missing file raises."""
    from wnba_data_build.config import REGISTRY

    path = Path(base) / dataset / "parquet" / f"{REGISTRY[dataset].stem}_{season}.parquet"
    if not path.exists():
        raise MissingInputError(f"{dataset} {season}: {path} is not built")
    return pl.read_parquet(path)


def percentiles_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """The season's 99-rung ladder of team-game rates, from the tree's team_box + schedules."""
    from sportsdataverse.analytics.basketball_percentiles import (
        basketball_percentiles,
        basketball_team_games,
    )

    games = basketball_team_games(
        _tree_season(base, "team_box", season), _tree_season(base, "schedules", season), "wnba"
    )
    return basketball_percentiles(games)


SEASON_BUILDERS: dict = {
    "schedules": schedules_builder,
    "shots": shots_builder,
    "game_rosters": _game_rosters_builder(),
    "officials": _officials_builder(),
    "rosters": rosters_builder,
    "team_season_stats": team_season_stats_builder,
    "player_season_stats": player_season_stats_builder,
    "player_core": player_core_builder,
    "standings": standings_builder,
    "draft": draft_builder,
    "team_crosswalk": _crosswalk_builder("team"),
    "schedule_crosswalk": _crosswalk_builder("schedule"),
    "player_crosswalk": _crosswalk_builder("player"),
    "percentiles": percentiles_builder,
}

#: The datasets ``--fill-alt`` and ``--from-archive`` apply to.
CROSSWALKS: frozenset = frozenset({"team_crosswalk", "schedule_crosswalk", "player_crosswalk"})

#: Datasets whose builder never opens the raw repo (live-source crosswalks, and percentiles,
#: which reads this tree). ``build_season`` skips the raw-root resolution for these.
NO_RAW_INPUT: frozenset = CROSSWALKS | {"percentiles"}


# --- season-level post-processing (after the per-game concat) -----------------


#: The league the second-chance count reads the plays as (``sportsdataverse.nba.nba_second_chance``).
SC_LEAGUE = "wnba"

#: The play columns ``sportsdataverse.nba.nba_second_chance`` documents as its input. Used only to read
#: each second-chance function's output schema from a zero-row frame, so a season with no plays still
#: ships the columns (typed, all null).
_SC_INPUT_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "game_play_number": pl.Int32,
    "period_number": pl.Int32,
    "start_quarter_seconds_remaining": pl.Float64,
    "team_id": pl.Int32,
    "type_text": pl.Utf8,
    "text": pl.Utf8,
    "shooting_play": pl.Boolean,
    "scoring_play": pl.Boolean,
    "home_score": pl.Int32,
    "away_score": pl.Int32,
    "home_team_id": pl.Int32,
    "away_team_id": pl.Int32,
    "athlete_id_1": pl.Int32,
    "athlete_id_2": pl.Int32,
}
_SC_BOX_KEYS = ("game_id", "team_id")
_SC_PLAYER_KEYS = ("game_id", "team_id", "athlete_id")


def _season_pbp(out: pl.DataFrame, base: str | Path) -> pl.DataFrame | None:
    """The already-built season pbp parquet under ``base`` for ``out``'s season, or None.

    The daily build runs pbp before team_box / player_box, so the plays the box
    columns count are the released plays of the same run.
    """
    if "season" not in out.columns:
        return None
    seasons = out.get_column("season").drop_nulls().unique().to_list()
    if len(seasons) != 1:
        return None
    path = Path(base) / "pbp" / "parquet" / f"play_by_play_{int(seasons[0])}.parquet"
    if not path.is_file():
        # a standalone box build into a fresh base: say so, rather than ship silent nulls
        log.warning(
            "no built pbp at %s: the second-chance columns ship null (build pbp first)", path
        )
        return None
    return _read_plays(path, int(seasons[0]))


def _warn_uncovered(out: pl.DataFrame, pbp: pl.DataFrame | None, dataset: str) -> None:
    """Log the box games the built pbp does not carry (their second-chance columns are null).

    A game ESPN logged without plays is expected; a large count means the pbp parquet is stale
    for this build (rebuild pbp first).
    """
    if pbp is None or "game_id" not in pbp.columns or "game_id" not in out.columns:
        return
    have = pbp.get_column("game_id").unique().implode()
    missing = out.filter(pl.col("game_id").is_in(have) == False)["game_id"].n_unique()
    if missing:
        log.warning(
            "%s: %d game(s) not in the built pbp; their second-chance columns are null",
            dataset,
            missing,
        )


def _join_second_chance(out: pl.DataFrame, sc: pl.DataFrame, keys: tuple[str, ...]) -> pl.DataFrame:
    """``out`` with ``sc``'s columns left-joined on ``keys`` (null where a game has no plays)."""
    new = [c for c in sc.columns if c not in keys]
    out = out.drop(new, strict=False)  # a rebuilt frame is counted afresh
    for k in keys:
        if out.schema[k] != sc.schema[k]:
            raise TypeError(
                f"second-chance join key {k}: box {out.schema[k]} != count {sc.schema[k]}"
            )
    # m:1 -- one count row per key, so the box keeps its rows
    return out.join(sc, on=list(keys), how="left", validate="m:1", maintain_order="left")


def pbp_with_second_chance(out: pl.DataFrame) -> pl.DataFrame:
    """The season pbp plus sdv-py's second-chance play flags (sportsdataverse-py #1412).

    ``possession_number``, ``offense_team_id``, ``chance_number``, ``is_second_chance_possession``,
    ``is_second_chance_play`` and ``sc_play_pts``, appended after every existing column; rows and their
    order are unchanged.
    """
    if out.width <= 1:
        return out
    ordered = _in_play_order(out)
    if ordered is out:
        flagged = second_chance_plays(_hide_order_index(out), league=SC_LEAGUE)
    else:
        # count in order_index order, then give every row back its own game_play_number
        flagged = second_chance_plays(
            _hide_order_index(
                ordered.with_columns(out["game_play_number"].alias(_SC_ARRAY_NUMBER))
            ),
            league=SC_LEAGUE,
        )
        flagged = flagged.with_columns(pl.col(_SC_ARRAY_NUMBER).alias("game_play_number")).drop(
            _SC_ARRAY_NUMBER
        )
    if _SC_HIDDEN_ORDER in flagged.columns:
        flagged = flagged.rename({_SC_HIDDEN_ORDER: "order_index"})
    # one dtype per id within the file: the offense id follows the frame's team_id (lossless)
    return flagged.with_columns(pl.col("offense_team_id").cast(out.schema["team_id"]))


#: The temporary column that carries ESPN's ``game_play_number`` through the second-chance count.
_SC_ARRAY_NUMBER = "__wnba_array_play_number"
#: Where ``order_index`` waits while sdv-py counts (see :func:`_hide_order_index`).
_SC_HIDDEN_ORDER = "__wnba_hidden_order_index"


def _hide_order_index(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` with ``order_index`` renamed out of sdv-py's sight, in place.

    sdv-py's second-chance functions follow a complete, distinct ``order_index`` on their own
    (sportsdataverse-py #1553) without looking at ``order_source``. :func:`_in_play_order` has already
    numbered every usable game, so hiding the index keeps its rule the only one: a game with a null
    ``order_source`` keeps ESPN's numbering. ``pbp_with_second_chance`` renames it back.
    """
    return pbp.rename({"order_index": _SC_HIDDEN_ORDER}) if "order_index" in pbp.columns else pbp


def _in_play_order(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` as the second-chance count must read it: plays numbered in ``order_index`` order, per game.

    sportsdataverse-py's ``nba_second_chance`` reads each game in ``game_play_number`` order (5c82945c,
    ``nba_second_chance._games``), which is ESPN's array position, not the placed order. The pbp data
    decides, not the ``SDV_PBP_EVENT_ORDER`` switch, so a box built in a separate run reads the same order
    the pbp was built in. Like sdv-py's ``_sort_in_play_order`` the decision is per game: a game whose every
    row has an ``order_source`` (a pbp built with ``v3_placement=True``: ``v3_placement`` and its
    ``+resequenced`` form, and the R1 / R2 and scores-kept fallbacks, whose ``order_index`` is also the play
    order) and a distinct, non-null ``order_index`` has ``game_play_number`` replaced by ``order_index + 1``.
    Any other game (a partial or duplicated index, a null ``order_source``) keeps ESPN's numbering. A frame
    without ``order_index`` / ``order_source`` is returned itself (the same object) with the switch off; with
    the switch on (the default) a non-empty one raises ``ValueError``, so a box built with the switch on never
    silently counts a stale array-order pbp. A frame with no usable game is returned itself.
    """
    if "order_index" not in pbp.columns or "order_source" not in pbp.columns:
        if pbp.height and event_order.enabled():
            raise ValueError(
                "SDV_PBP_EVENT_ORDER is on but the pbp has no order_index / order_source (a pbp built with the "
                "switch off): rebuild the pbp with the switch on before counting second chances from it"
            )
        return pbp
    game = pl.col("game_id") if "game_id" in pbp.columns else pl.lit(0)
    idx = pl.col("order_index").cast(pl.Int64, strict=False)
    usable = (pl.col("order_source").is_not_null() & idx.is_not_null()).all().over(game) & (
        idx.n_unique().over(game) == pl.len().over(game)
    )
    if not pbp.select(usable.any()).item():
        return pbp
    dtype = pbp.schema["game_play_number"]
    return pbp.with_columns(
        pl.when(usable)
        .then(idx + 1)
        .otherwise(pl.col("game_play_number").cast(pl.Int64))
        .cast(dtype)
        .alias("game_play_number")
    )


def team_box_with_second_chance(out: pl.DataFrame, pbp: pl.DataFrame | None) -> pl.DataFrame:
    """The season team box plus sdv-py's second-chance team columns, counted from ``pbp``.

    ``sc_poss`` ... ``sc_ppp`` and the ``opp_sc_*`` columns of ``team_second_chance_box``
    (its ``opp_team_id`` is left out: the box carries the opponent already). Null on a game the plays
    do not cover; rows and their order are unchanged.
    """
    if out.width <= 1 or not set(_SC_BOX_KEYS) <= set(out.columns):
        return out
    src = (
        _hide_order_index(_in_play_order(pbp))
        if pbp is not None
        else pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    )
    sc = team_second_chance_box(src, league=SC_LEAGUE).drop("opp_team_id")
    return _join_second_chance(out, sc, _SC_BOX_KEYS)


def player_box_with_second_chance(out: pl.DataFrame, pbp: pl.DataFrame | None) -> pl.DataFrame:
    """The season player box plus sdv-py's second-chance player columns, counted from ``pbp``.

    ``sc_fga`` ... ``sc_fg_pct`` of ``player_second_chance_box`` (the shooter gets the field goals and
    free throws, the passer the assist). Zero for a boxed player with none in a counted game; null on a
    game the plays do not cover and on a box row without an athlete id. Rows and their order are unchanged.
    """
    if out.width <= 1 or not set(_SC_PLAYER_KEYS) <= set(out.columns):
        return out
    if pbp is not None and not {"athlete_id_1", "athlete_id_2"} <= set(pbp.columns):
        # a season whose plays name no shooter / passer: no player counts (null, not zero)
        log.warning(
            "the built pbp has no athlete_id_1 / athlete_id_2: player second-chance columns ship null"
        )
        pbp = None
    src = (
        _hide_order_index(_in_play_order(pbp))
        if pbp is not None
        else pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    )
    sc = player_second_chance_box(src, out, league=SC_LEAGUE)
    return _join_second_chance(out, sc, _SC_PLAYER_KEYS)


def second_chance_columns() -> dict[str, tuple[str, ...]]:
    """The columns each release gains, read from the sdv-py functions' own (empty) output.

    ``{"pbp": ..., "team_box": ..., "player_box": ...}``, in the order they are appended.
    """
    empty = pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    plays = [
        c for c in second_chance_plays(empty, league=SC_LEAGUE).columns if c not in _SC_INPUT_SCHEMA
    ]
    team = team_second_chance_box(empty, league=SC_LEAGUE).drop("opp_team_id").columns
    player = player_second_chance_box(empty, league=SC_LEAGUE).columns
    return {
        "pbp": tuple(plays),
        "team_box": tuple(c for c in team if c not in _SC_BOX_KEYS),
        "player_box": tuple(c for c in player if c not in _SC_PLAYER_KEYS),
    }


def pbp_season_postprocess(out: pl.DataFrame, *, base: str | Path = "wnba") -> pl.DataFrame:
    """espn_wnba_01: a season whose payload union lacks ``type_abbreviation``
    ships it as an all-null String column appended at the end. Then the
    second-chance play flags (``base`` is unused; every postprocess takes it)."""
    if "type_abbreviation" not in out.columns and out.width > 1:
        out = out.with_columns(pl.lit(None, dtype=pl.Utf8).alias("type_abbreviation"))
    return pbp_with_second_chance(out)


def team_box_season_postprocess(out: pl.DataFrame, *, base: str | Path = "wnba") -> pl.DataFrame:
    """espn_wnba_02:78-82 -- a season whose payload union lacks ``largest_lead``
    still ships it, as an all-null String column appended last. Then the
    second-chance team columns, counted from the season's pbp built under ``base``.

    Not dead code: the released team_box assets for 2003-2011, 2013 and 2015
    carry ``largest_lead`` as an all-null column that exists *only* because of
    that R line. The Python helper's stat spread is payload-driven, so without
    this those 11 seasons would rebuild one column short and
    ``load_wnba_team_box(2003:2026)`` would bind divergent schemas.
    """
    if "largest_lead" not in out.columns and out.width > 1:
        out = out.with_columns(pl.lit(None, dtype=pl.Utf8).alias("largest_lead"))
    pbp = _season_pbp(out, base)
    _warn_uncovered(out, pbp, "team_box")
    return team_box_with_second_chance(out, pbp)


def player_box_season_postprocess(out: pl.DataFrame, *, base: str | Path = "wnba") -> pl.DataFrame:
    """The second-chance player columns, counted from the season's pbp built under ``base``."""
    pbp = _season_pbp(out, base)
    _warn_uncovered(out, pbp, "player_box")
    return player_box_with_second_chance(out, pbp)


SEASON_POSTPROCESS: dict = {
    "pbp": pbp_season_postprocess,
    "team_box": team_box_season_postprocess,
    "player_box": player_box_season_postprocess,
}
# --- schedule extras (master + games_in_data_repo) ----------------------------

# espn_wnba_03's master block re-casts every season file before binding
# (historical rds/parquet dtypes drift across seasons).
_MASTER_INT32_COLS = (
    "id",
    "game_id",
    "type_id",
    "status_type_id",
    "home_id",
    "home_venue_id",
    "home_conference_id",
    "home_score",
    "away_id",
    "away_venue_id",
    "away_conference_id",
    "away_score",
    "season",
    "season_type",
    "groups_id",
    "tournament_id",
    "venue_id",
)


def build_schedule_extras(*, base: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Port of espn_wnba_03's master-schedule block.

    Reads every committed per-season schedule parquet under
    ``{base}/schedules/parquet/``, homogenizes dtypes (the R block's
    ``as.integer`` casts + NY-tz ``game_date_time``/``game_date`` recompute),
    binds, dedupes, and sorts by ``date`` descending. Returns
    ``(wnba_schedule_master, wnba_games_in_data_repo)`` where the second is
    the ``PBP == TRUE`` filter of the first.
    """
    import re

    pq_dir = base / "schedules" / "parquet"
    files = [
        p
        for p in sorted(pq_dir.glob("wnba_schedule_*.parquet"))
        if re.fullmatch(r"wnba_schedule_\d{4}\.parquet", p.name)
    ]
    if not files:
        return pl.DataFrame(), pl.DataFrame()
    frames = []
    for f in files:
        df = pl.read_parquet(f)
        # Float64 intermediate keeps R as.integer semantics ("59.0" -> 59).
        df = df.with_columns(
            [
                pl.col(c).cast(pl.Float64, strict=False).cast(pl.Int32)
                for c in _MASTER_INT32_COLS
                if c in df.columns
            ]
        )
        if "status_display_clock" in df.columns:
            df = df.with_columns(pl.col("status_display_clock").cast(pl.Utf8))
        df = df.with_columns(
            pl.col("date")
            .str.replace(r"Z$", "")
            .str.strptime(pl.Datetime("us"), "%Y-%m-%dT%H:%M", strict=False)
            .dt.replace_time_zone("UTC")
            .dt.convert_time_zone("America/New_York")
            .alias("game_date_time")
        )
        df = df.with_columns(pl.col("game_date_time").dt.date().alias("game_date"))
        frames.append(df)
    master = (
        pl.concat(frames, how="diagonal_relaxed")
        .unique(maintain_order=True, keep="first")
        .sort("date", descending=True, nulls_last=True, maintain_order=True)
    )
    games = master.filter(pl.col("PBP") == True)  # noqa: E712
    return master, games
