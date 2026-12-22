"""Dataset registry -- one row per released WNBA dataset.

Mirrors each ``espn_wnba_NN_*_creation.R`` script: ``(dataset, stem, tag,
reshaper)`` where ``reshaper`` keys into ``wnba_data_build.reshapers.RESHAPERS``.
Tags are verbatim from ``wehoop::load_wnba_*`` URL builders -- do not rename.
"""

from __future__ import annotations

from dataclasses import dataclass

RAW_ROOT_ENV = "WEHOOP_WNBA_RAW_ROOT"  # sibling wehoop-wnba-raw checkout root
_T = "espn_wnba_"

# The manifest's source_endpoint records the PUBLIC raw URL the dataset was
# compiled from -- verbatim what the R scripts glue -- regardless of whether
# this run actually read from a local checkout or over HTTP.
_RAW = "https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw/main/wnba"

# --- rds contract -------------------------------------------------------------
# wehoop::load_wnba_* reads .rds EXCLUSIVELY, so the rds is not a courtesy
# format -- it is the R package's entire read path. Python writes it natively
# via sportsdataverse._rds.write_rds (byte-validated against R's saveRDS);
# there is no R serialize step.
#
# These reproduce wehoop:::make_wehoop_data() + sportsdataversedata::
# sportsdataverse_save() exactly, in the attribute order every published asset
# already carries: class, wehoop_timestamp, wehoop_type,
# sportsdataverse_type, sportsdataverse_timestamp. The class is load-bearing --
# wehoop registers print.wehoop_data on it.
RDS_CLASS: tuple[str, ...] = ("wehoop_data", "tbl_df", "tbl", "data.table", "data.frame")
RDS_ATTR_PREFIX = "wehoop"
RDS_TYPE_TEMPLATE = "ESPN WNBA {dataset} from wehoop data repository"


@dataclass(frozen=True)
class DatasetSpec:
    """How to build one released dataset.

    Attributes:
        dataset: directory name under ``wnba/`` and the manifest key.
        stem: output file stem (``{stem}_{season}.parquet`` / ``.csv``).
        tag: the ``sportsdataverse-data`` release tag (load-bearing).
        reshaper: key into ``reshapers.RESHAPERS``.
        csv_suffix: tree csv extension. The WNBA repo commits the big-three
            csvs gzipped (``play_by_play_2025.csv.gz`` -- R ``fwrite`` to
            ``.csv.gz``); release assets stay plain ``.csv`` (publish
            decompresses to a temp file, matching ``sportsdataverse_save``).
        manifest_endpoint: ``source_endpoint`` template for the dataset's
            manifest row (``{season}`` is substituted), or None for the
            datasets R does NOT manifest. Exactly the 8 datasets with a
            template here have a ``load_wnba_*_manifest()`` loader in wehoop;
            writing a manifest for the others would publish an asset nothing
            reads.
        write_tree_csv: whether a local csv copy is committed at all. The
            three crosswalks write none -- the ``wnba/crosswalk/*.csv``
            files are the MANIFESTS, not a tree copy of the data -- but the
            release asset csv is still built from the parquet at publish
            time (R ``file_types = c("rds", "csv", "parquet")``).
        out_dir: directory under ``wnba/`` when it is NOT the dataset name.
            The three crosswalks share one ``wnba/crosswalk/`` dir (their R
            scripts hard-code it); the manifest FILE name still carries the
            dataset (``wnba_team_crosswalk_in_data_repo.csv``).
        manifest_upsert: replace the season's row instead of appending. The
            per-game datasets' manifests are append LOGS (one row per run)
            and ``publish`` collapses them for the release asset. One row
            per season IS the crosswalk manifest's contract, so a daily
            re-run must replace, not grow a duplicate.
        rds_type: ``wehoop_type`` attribute override. Defaults to
            ``RDS_TYPE_TEMPLATE``; the crosswalks carry the bespoke string
            ``wehoop::wnba_*_crosswalk()`` stamps on the frame.
        sdv_type: ``sportsdataverse_type`` attribute override. Defaults to
            ``"{dataset} data"``; R passes the spaced form for crosswalks.
    """

    dataset: str
    stem: str
    tag: str
    reshaper: str
    csv_suffix: str = ".csv"
    manifest_endpoint: str | None = None
    write_tree_csv: bool = True
    out_dir: str | None = None
    manifest_upsert: bool = False
    rds_type: str | None = None
    sdv_type: str | None = None


REGISTRY: dict[str, DatasetSpec] = {
    "pbp": DatasetSpec("pbp", "play_by_play", _T + "pbp", "pbp", csv_suffix=".csv.gz"),
    "schedules": DatasetSpec("schedules", "wnba_schedule", _T + "schedules", "schedules"),
    "shots": DatasetSpec(
        "shots",
        "shots",
        _T + "shots",
        "shots",
        manifest_endpoint="derived from espn_wnba pbp",
    ),
    "team_box": DatasetSpec(
        "team_box", "team_box", _T + "team_boxscores", "team_box", csv_suffix=".csv.gz"
    ),
    "player_box": DatasetSpec(
        "player_box", "player_box", _T + "player_boxscores", "player_box", csv_suffix=".csv.gz"
    ),
    "rosters": DatasetSpec(
        "rosters",
        "rosters",
        _T + "rosters",
        "rosters",
        manifest_endpoint=_RAW + "/team_rosters/json/{season}/<team_id>.json",
    ),
    "player_season_stats": DatasetSpec(
        "player_season_stats",
        "player_season_stats",
        _T + "player_season_stats",
        "player_season_stats",
        manifest_endpoint=_RAW + "/player_season_stats/json/{season}/<athlete_id>.json",
    ),
    # Athlete identity + bio. NEW dataset -- no R creation script exists, and
    # nothing published this before: the player_season_stats payload carries no
    # identity at all (not even the athlete id -- only the filename does).
    # NB: unlike this league's player_season_stats, the raw tree is FLAT (no
    # {season} segment) -- a core record is per-athlete and the core-v2 athlete
    # resource takes no season param. "Who played in season Y" comes from the
    # built player_box.
    "player_core": DatasetSpec(
        "player_core",
        "player_core",
        _T + "player_core",
        "player_core",
        # NO manifest_endpoint: a manifest is the contract for an R
        # load_wnba_<ds>_manifest() loader, and player_core has no loader yet --
        # manifesting it would publish an asset nothing reads.
    ),
    "team_season_stats": DatasetSpec(
        "team_season_stats",
        "team_season_stats",
        _T + "team_season_stats",
        "team_season_stats",
        # NB: the raw dir is team_stats, not team_season_stats.
        manifest_endpoint=_RAW + "/team_stats/json/{season}/<team_id>.json",
    ),
    "standings": DatasetSpec(
        "standings",
        "standings",
        _T + "standings",
        "standings",
        manifest_endpoint=_RAW + "/standings/json/{season}.json",
    ),
    "game_rosters": DatasetSpec(
        "game_rosters",
        "game_rosters",
        _T + "game_rosters",
        "game_rosters",
        manifest_endpoint=_RAW + "/game_rosters/json/<game_id>.json",
    ),
    "officials": DatasetSpec(
        "officials",
        "officials",
        _T + "officials",
        "officials",
        manifest_endpoint=_RAW + "/officials/json/<game_id>.json",
    ),
    # WNBA-only: annual draft compiled from the single wnba/draft/json/{year}.json
    # (espn_wnba_08_draft_creation.R); runs on annual_wnba_draft.yml, not daily.
    "draft": DatasetSpec(
        "draft",
        "draft",
        _T + "draft",
        "draft",
        manifest_endpoint=_RAW + "/draft/json/{season}.json",
    ),
    # crosswalks -- tag/stem confirmed via Task 0 discovery grep against
    # R/wnba_1{1,2,3}_*_creation.R: all three publish to the SAME shared
    # release tag "wnba_crosswalk" (not the per-dataset espn_wnba_* prefix
    # used by the per-game datasets above); stems match each script's
    # `file_name = glue::glue("wnba_{...}_crosswalk_{y}")`.
    # They also share one output dir (wnba/crosswalk/), write no tree csv
    # (the wnba/crosswalk/*.csv files are the MANIFESTS), and upsert their
    # manifest row -- all verbatim from wnba_1{1,2,3}_*_crosswalk_creation.R.
    "team_crosswalk": DatasetSpec(
        "team_crosswalk",
        "wnba_team_crosswalk",
        "wnba_crosswalk",
        "team_crosswalk",
        manifest_endpoint="wehoop::wnba_team_crosswalk()",
        write_tree_csv=False,
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="WNBA team crosswalk (ESPN / WNBA Stats / Fox)",
        sdv_type="team crosswalk data",
    ),
    "schedule_crosswalk": DatasetSpec(
        "schedule_crosswalk",
        "wnba_schedule_crosswalk",
        "wnba_crosswalk",
        "schedule_crosswalk",
        manifest_endpoint="wehoop::wnba_schedule_crosswalk()",
        write_tree_csv=False,
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="WNBA schedule crosswalk (ESPN / WNBA Stats)",
        sdv_type="schedule crosswalk data",
    ),
    "player_crosswalk": DatasetSpec(
        "player_crosswalk",
        "wnba_player_crosswalk",
        "wnba_crosswalk",
        "player_crosswalk",
        manifest_endpoint="wehoop::wnba_player_crosswalk()",
        write_tree_csv=False,
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="WNBA player crosswalk (ESPN / WNBA Stats / Fox)",
        sdv_type="player crosswalk data",
    ),
    # Derived dataset (ACC-2026-0365), sdv-py's contract shared by the four basketball leagues
    # (`sportsdataverse.analytics.basketball_percentiles`), built from this repo's own tree.
    "percentiles": DatasetSpec(
        "percentiles",
        "percentiles",
        _T + "percentiles",
        "percentiles",
        write_tree_csv=False,
    ),
}

#: First season each derived dataset is built for; ``build_season`` refuses an earlier one.
#: ESPN has box scores for 197 of the 255 games of 2003 and at least nine in ten from 2004 on.
FIRST_SEASON: dict[str, int] = {"percentiles": 2004}


# --- release sidecar metadata -------------------------------------------------
# Every published tag carries package_function.txt/.json naming the loader a
# consumer reaches the data through -- the half of R's sportsdataverse_save()
# the Python publisher used to drop. Each value names the exported loader that
# reads the tag: several strings copied from the R producer named the pbp
# loader (shots, game_rosters, officials) or a builder or *_manifest() function
# that is not the tag's loader. Python-only tags name the sdv-py loader.
#
# Keyed by tag, not dataset -- several datasets can share one tag.
# The publish tests assert every REGISTRY tag has an entry, so a new dataset
# cannot ship an unnamed tag.
PKG_FUNCTION: dict[str, str] = {
    "espn_wnba_draft": "wehoop::load_wnba_draft()",
    "espn_wnba_game_rosters": "wehoop::load_wnba_game_rosters()",
    "espn_wnba_officials": "wehoop::load_wnba_officials()",
    "espn_wnba_pbp": "wehoop::load_wnba_pbp()",
    "espn_wnba_percentiles": "sportsdataverse.wnba.load_wnba_percentiles()",
    "espn_wnba_player_boxscores": "wehoop::load_wnba_player_box()",
    "espn_wnba_player_core": "sportsdataverse.wnba.load_wnba_player_core()",
    "espn_wnba_player_season_stats": "wehoop::load_wnba_player_stats()",
    "espn_wnba_rosters": "wehoop::load_wnba_rosters()",
    "espn_wnba_schedules": "wehoop::load_wnba_schedule()",
    "espn_wnba_shots": "wehoop::load_wnba_shots()",
    "espn_wnba_standings": "wehoop::load_wnba_standings()",
    "espn_wnba_team_boxscores": "wehoop::load_wnba_team_box()",
    "espn_wnba_team_season_stats": "wehoop::load_wnba_team_stats()",
    "wnba_crosswalk": "wehoop::load_wnba_player_crosswalk()",
}
