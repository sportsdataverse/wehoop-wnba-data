"""Generate the per-dataset documentation (spec D40/D43).

Answers, for every dataset: **what builds it, where it is published, what is in
it, and when it last ran.** Hand-written docs go stale the first time a column
is added, so these are generated and drift-gated -- adding a dataset or a column
without regenerating is a red build.

Sources, all of them existing:

* ``wnba_data_build.config.REGISTRY``  -- dataset, output stem, release tag
* ``wnba_data_build.models``           -- column names and types
* ``column_descriptions.yaml`` (this package) -- authored for this league
* ``wnba/<ds>/wnba_<ds>_in_data_repo.csv``    -- per-season row counts + build times
* ``gh release view``                  -- last published, asset count (opt-in)

Descriptions are authored for THIS league and live in this package, not
borrowed from another repo. The WBB pilot's borrowed store produced confidently
wrong text -- `assists` came back as "Assisted tackles" (NFL), `half` as
"Half-inning" (baseball). A borrowed description is an invented one.

A column with no entry gets an empty cell, because an empty cell is an honest
TODO and an invented sentence is worse than nothing.

Example:
    Regenerate everything::

        uv run python -m wnba_data_build.docs

    Fail if anything is stale (CI)::

        uv run python -m wnba_data_build.docs --check
"""

from __future__ import annotations

import argparse
import json
import subprocess
from functools import lru_cache
from pathlib import Path

import polars as pl

from wnba_data_build.config import FIRST_SEASON, REGISTRY
from wnba_data_build.models import FLAG_ONLY_COLUMNS, MODELS, polars_schema

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = REPO_ROOT / "docs" / "datasets"
LEAGUE = "wnba"
RELEASE_REPO = "sportsdataverse/sportsdataverse-data"
RELEASE_URL = f"https://github.com/{RELEASE_REPO}/releases/tag"

BEGIN = "<!-- BEGIN GENERATED: datasets -->"
END = "<!-- END GENERATED: datasets -->"

#: dataset -> the numbered script that carries its stage identity. The daily
#: driver iterates registry keys through `python -m wnba_data_build`; the
#: numbered shims are the per-dataset entry points. Every dataset -- the three
#: crosswalks included -- is Python-built in production; the R twins are the
#: `-l R` rollback path (see scripts/daily_wnba_data_processor.sh).
BUILDER = {
    "pbp": "python/espn_wnba_01_pbp_creation.py",
    "team_box": "python/espn_wnba_02_team_box_creation.py",
    "player_box": "python/espn_wnba_03_player_box_creation.py",
    "rosters": "python/espn_wnba_04_rosters_creation.py",
    "player_season_stats": "python/espn_wnba_05_player_season_stats_creation.py",
    "team_season_stats": "python/espn_wnba_06_team_season_stats_creation.py",
    "standings": "python/espn_wnba_07_standings_creation.py",
    "draft": "python/espn_wnba_08_draft_creation.py",
    "game_rosters": "python/espn_wnba_09_game_rosters_creation.py",
    "officials": "python/espn_wnba_10_officials_creation.py",
    "team_crosswalk": "python/espn_wnba_11_team_crosswalk_creation.py",
    "schedule_crosswalk": "python/espn_wnba_12_schedule_crosswalk_creation.py",
    "player_crosswalk": "python/espn_wnba_13_player_crosswalk_creation.py",
    "schedules": "python/espn_wnba_14_schedules_creation.py",
    "shots": "python/espn_wnba_15_shots_creation.py",
    "player_core": "python/espn_wnba_16_player_core_creation.py",
    "percentiles": "python/espn_wnba_17_percentiles_creation.py",
}

AUTOMATION = (
    "`.github/workflows/daily_wnba.yml` — cron 07:00 UTC in season, plus "
    "`repository_dispatch` from `wehoop-wnba-raw`. Runs "
    "`scripts/daily_wnba_data_processor.sh` (Python build, crosswalks "
    "included). Draft refreshes annually via `annual_wnba_draft.yml`; rosters "
    "additionally refresh weekly via `weekly_wnba.yml`."
)
AUTOMATION_DERIVED = (
    "`.github/workflows/daily_wnba.yml` — the daily `-l python` run builds and publishes this "
    "dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. "
    "`scripts/daily_wnba_data_processor.sh -l derived` (the workflow's `derived_only` input) "
    "builds and publishes past seasons. There is no R version."
)

#: dataset -> what a reader has to know before using it, shown at the top of its page.
NOTES: dict[str, str] = {
    "player_core": (
        "In 2002 Dawn Staley (375) and Monique Ambers (56) have identity-only records from "
        "ESPN game summaries. The core archive has no Staley page and its page for 56 belongs "
        "to Yuko Oga. Missing biographical fields are left null. Jackie Stiles (378) retains "
        "her full bio name and uses the game display name."
    ),
    "game_rosters": (
        "The 2002 roster uses the original ESPN capture for the Portland Fire team ID (12), "
        "Dawn Staley (375), Monique Ambers (56) and Jackie Stiles (378). A later ESPN capture "
        "reassigned Portland's ID, listed Tanya Kostic in Staley's games, attached Yuko Oga's "
        "name to Ambers and added Stiles's middle name."
    ),
    "schedules": (
        "ESPN never closed most games of 1997 to 2001, so their final score, winner and status come "
        "from WNBA Stats (the `wnba_stats_schedules` release). A listing of those seasons that WNBA "
        "Stats doesn't have, such as the 2001 All-Star game, keeps ESPN's status."
    ),
    "percentiles": (
        "The 1st to 99th percentile of team-game rates in a season, one row per percentile. Each "
        "column is ranked on its own, so a row is not one team's game. For turnover rate, low is "
        "good. Seasons from 2004. The All-Star games and the Commissioner's Cup final are left "
        "out."
    ),
    "rosters": (
        "ESPN's roster endpoint only answers with today's roster. A season captured while it was "
        "current holds that roster. An earlier season is built from its game rosters: one row per "
        "team and player listed for at least one game, so a traded player has a row per team, and "
        "the All-Star sides are left out. There `age`, `experience_years` and the `status_*` columns "
        "are null, because ESPN only knows today's values. `roster_source` says which one a row is: "
        "`espn_team_page`, or `derived_from_box_scores` for a season built this way (the 2024 to 2026 "
        "files were published before the column existed; 2024 and 2025 are derived, 2026 is ESPN's). "
        "From 2002 to 2023 the derived rosters hold 3,583 of the 3,585 player-seasons with minutes in "
        "the WNBA's own game logs. The missing players are Sherill Baker and Britany Miller in 2009. "
        "A player who was on a team all "
        "season without being listed for a game is missing too."
    ),
}

#: dataset -> (R loader, Python loader) that reads its release. R names are
#: wehoop's exported `load_wnba_*()`; Python names are sportsdataverse-py's
#: generated loaders (`tools/codegen/endpoints/releases.yaml`, matched on tag
#: + file stem). Unlike `config.PKG_FUNCTION` (the per-TAG sidecar string,
#: frozen to what R once published), this names the loader per DATASET.
LOADERS: dict[str, tuple[str, str]] = {
    "pbp": ("wehoop::load_wnba_pbp()", "sportsdataverse.wnba.load_wnba_pbp()"),
    "schedules": ("wehoop::load_wnba_schedule()", "sportsdataverse.wnba.load_wnba_schedule()"),
    "shots": ("wehoop::load_wnba_shots()", "sportsdataverse.wnba.load_wnba_shots()"),
    "team_box": ("wehoop::load_wnba_team_box()", "sportsdataverse.wnba.load_wnba_team_boxscore()"),
    "player_box": (
        "wehoop::load_wnba_player_box()",
        "sportsdataverse.wnba.load_wnba_player_boxscore()",
    ),
    "rosters": ("wehoop::load_wnba_rosters()", "sportsdataverse.wnba.load_wnba_rosters()"),
    "player_season_stats": (
        "wehoop::load_wnba_player_stats()",
        "sportsdataverse.wnba.load_wnba_player_season_stats()",
    ),
    "player_core": (
        "wehoop::load_wnba_player_core()",
        "sportsdataverse.wnba.load_wnba_player_core()",
    ),
    "team_season_stats": (
        "wehoop::load_wnba_team_stats()",
        "sportsdataverse.wnba.load_wnba_team_season_stats()",
    ),
    "standings": ("wehoop::load_wnba_standings()", "sportsdataverse.wnba.load_wnba_standings()"),
    "game_rosters": (
        "wehoop::load_wnba_game_rosters()",
        "sportsdataverse.wnba.load_wnba_game_rosters()",
    ),
    "officials": ("wehoop::load_wnba_officials()", "sportsdataverse.wnba.load_wnba_officials()"),
    "draft": ("wehoop::load_wnba_draft()", "sportsdataverse.wnba.load_wnba_draft()"),
    "team_crosswalk": (
        "wehoop::load_wnba_team_crosswalk()",
        "sportsdataverse.wnba.load_wnba_team_crosswalk()",
    ),
    "schedule_crosswalk": (
        "wehoop::load_wnba_schedule_crosswalk()",
        "sportsdataverse.wnba.load_wnba_schedule_crosswalk()",
    ),
    "player_crosswalk": (
        "wehoop::load_wnba_player_crosswalk()",
        "sportsdataverse.wnba.load_wnba_player_crosswalk()",
    ),
    "percentiles": (
        "wehoop::load_wnba_percentiles()",
        "sportsdataverse.wnba.load_wnba_percentiles()",
    ),
}
assert set(LOADERS) == set(REGISTRY), "LOADERS must cover exactly the registry's datasets"

#: Datasets whose loaders are not in a wehoop / sportsdataverse-py version yet: they follow the
#: first published files. Drop a name here when its loaders ship.
LOADERS_PENDING = frozenset({"percentiles"})

_TEAM = "ESPN team id; the same id in every ESPN dataset here (joins `team_id`)."
#: id column -> what it joins to. A page lists the ones its schema carries, so
#: the section follows the columns instead of going stale beside them.
JOIN_KEYS: dict[str, str] = {
    "game_id": (
        "ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, "
        "`player_box`, `game_rosters` and `officials` key on it. "
        "`schedule_crosswalk.espn_game_id` maps it to WNBA Stats / Fox / Yahoo game ids."
    ),
    "team_id": (
        "ESPN team id. Shared by every ESPN dataset here; "
        "`team_crosswalk.espn_team_id` maps it to WNBA Stats / Fox / Yahoo team ids."
    ),
    "athlete_id": (
        "ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, "
        "`player_season_stats`, `game_rosters` and `draft` key on it. "
        "`player_crosswalk.espn_athlete_id` maps it to WNBA Stats / Fox / Yahoo player ids."
    ),
    "opponent_team_id": _TEAM,
    "home_team_id": _TEAM,
    "away_team_id": _TEAM,
    "home_id": _TEAM,
    "away_id": _TEAM,
    "current_team_id": _TEAM,
    "espn_team_id": _TEAM,
    "home_espn_team_id": _TEAM,
    "away_espn_team_id": _TEAM,
    "espn_game_id": "ESPN game id; joins `game_id`.",
    "espn_athlete_id": "ESPN athlete id; joins `athlete_id`.",
}
#: Provider-prefixed crosswalk ids, matched by prefix.
_JOIN_PREFIXES = (
    ("wnba_", "WNBA Stats API id; joins the `wnba_stats_*` releases (wehoop-wnba-stats-data)."),
    ("fox_", "Fox Sports id."),
    ("yahoo_", "Yahoo Sports id."),
)

#: Manifests that don't live at the default `wnba/<ds>/wnba_<ds>_in_data_repo.csv`
#: path: the three crosswalks share the `wnba/crosswalk/` directory.
_MANIFEST_OVERRIDES = {
    "team_crosswalk": "wnba/crosswalk/wnba_team_crosswalk_in_data_repo.csv",
    "schedule_crosswalk": "wnba/crosswalk/wnba_schedule_crosswalk_in_data_repo.csv",
    "player_crosswalk": "wnba/crosswalk/wnba_player_crosswalk_in_data_repo.csv",
}


@lru_cache(maxsize=1)
def _descriptions() -> dict[str, str]:
    """Column name -> description, merged across every schema in the store.

    A column named ``game_id`` means the same thing in every dataset, so the
    store is flattened by name. A ``dataset.column`` key wins over the plain name.
    """
    path = Path(__file__).with_name("column_descriptions.yaml")
    if not path.exists():
        return {}
    import yaml

    store = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {
        name: text.strip() for name, text in store.items() if isinstance(text, str) and text.strip()
    }


def _manifest(dataset: str) -> pl.DataFrame | None:
    rel = _MANIFEST_OVERRIDES.get(
        dataset, f"{LEAGUE}/{dataset}/{LEAGUE}_{dataset}_in_data_repo.csv"
    )
    path = REPO_ROOT / rel
    if not path.exists():
        return None
    try:
        frame = pl.read_csv(path)
    except Exception:
        return None
    # The schedules dir carries a games list, not a build manifest; anything
    # without the manifest columns renders as "no manifest" rather than crashing.
    if not {"season", "row_count"}.issubset(frame.columns):
        return None
    return frame


def release_status(tag: str, *, live: bool) -> dict[str, str]:
    """Last-published info for a release tag. Empty when offline or missing."""
    if not live:
        return {}
    try:
        out = subprocess.run(
            ["gh", "release", "view", tag, "--repo", RELEASE_REPO, "--json", "publishedAt,assets"],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        if out.returncode != 0:
            return {}
        data = json.loads(out.stdout)
        assets = data.get("assets") or []
        # `publishedAt` is when the TAG was created, which for a rolling
        # release is years stale. The newest asset timestamp is the honest
        # "last published".
        updated = max((a.get("updatedAt") or "" for a in assets), default="")
        return {
            "published": updated[:10],
            "created": (data.get("publishedAt") or "")[:10],
            "assets": str(len(assets)),
        }
    except Exception:
        return {}


def column_table(dataset: str) -> str:
    """The ``col_name | type | description`` table for one dataset."""
    if dataset not in MODELS:
        return "_No schema model yet._\n"
    descriptions = _descriptions()
    lines = ["| col_name | type | description |", "|---|---|---|"]
    for name, dtype in polars_schema(dataset).items():
        text = descriptions.get(f"{dataset}.{name}") or descriptions.get(name, "")
        lines.append(f"| `{name}` | {dtype} | {text} |")
    for name, dtype in FLAG_ONLY_COLUMNS.get(dataset, pl.Schema()).items():
        text = f"{descriptions.get(name, '')} Absent when built with `SDV_PBP_EVENT_ORDER=0` (the event order is on by default)."
        lines.append(f"| `{name}` | {dtype} | {text.strip()} |")
    return "\n".join(lines) + "\n"


def load_table(dataset: str) -> str:
    """The R + Python loader that reads this dataset's release."""
    r_loader, py_loader = LOADERS[dataset]
    table = f"| | |\n|---|---|\n| **R** | `{r_loader}` |\n| **Python** | `{py_loader}` |\n"
    if dataset in LOADERS_PENDING:
        table += (
            "\nThese loaders are in the GitHub versions of wehoop and sportsdataverse; "
            "they reach CRAN and PyPI with the next releases.\n"
        )
    return table


def _join_target(column: str) -> str | None:
    if column in JOIN_KEYS:
        return JOIN_KEYS[column]
    if column.endswith("_id"):
        return next((text for prefix, text in _JOIN_PREFIXES if column.startswith(prefix)), None)
    return None


def join_table(dataset: str) -> str:
    """The id columns this dataset carries and what each joins to."""
    if dataset not in MODELS:
        return "_No schema model yet._\n"
    rows = [
        f"| `{name}` | {target} |"
        for name in polars_schema(dataset)
        if (target := _join_target(name))
    ]
    if not rows:
        return "_No id columns._\n"
    return "\n".join(["| column | joins to |", "|---|---|", *rows]) + "\n"


def coverage_table(dataset: str) -> str:
    manifest = _manifest(dataset)
    if manifest is None or manifest.is_empty():
        return "_No build manifest yet._\n"
    lines = ["| season | rows | built (UTC) |", "|---:|---:|---|"]
    for row in manifest.sort("season").to_dicts():
        lines.append(
            f"| {row.get('season')} | {row.get('row_count'):,} | {row.get('generated_at_utc', '')} |"
        )
    return "\n".join(lines) + "\n"


def _seasons_built(manifest: pl.DataFrame | None) -> str:
    """Human summary of which seasons a dataset has been built for.

    Counts DISTINCT seasons, not manifest rows: some of these files are
    append-logs written one row per run rather than per season. A sparse range
    is labelled non-contiguous rather than implying completeness.
    """
    if manifest is None or manifest.is_empty() or "season" not in manifest.columns:
        return ""
    seasons = manifest["season"].drop_nulls().unique().sort()
    count = seasons.len()
    if count == 0:
        return ""
    low, high = seasons.min(), seasons.max()
    noun = "season" if count == 1 else "seasons"
    if count == 1:
        return f"{low} (1 season)"
    contiguous = count == (int(high) - int(low) + 1)
    span = f"{low}–{high}"
    return f"{span} ({count} {noun})" if contiguous else f"{span} ({count} {noun}, non-contiguous)"


def dataset_page(dataset: str, *, live: bool) -> str:
    spec = REGISTRY[dataset]
    status = release_status(spec.tag, live=live)
    manifest = _manifest(dataset)
    seasons = _seasons_built(manifest)

    note = f"\n{NOTES[dataset]}\n" if dataset in NOTES else ""

    return f"""# `{dataset}`
{note}
| | |
|---|---|
| **Builder** | [`{BUILDER[dataset]}`]({"../../" + BUILDER[dataset]}) |
| **Release tag** | [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) |
| **File stem** | `{spec.stem}_{{season}}.{{parquet,csv,rds}}` |
| **Seasons built** | {seasons or "—"} |
| **Last published** | {status.get("published") or "—"} (newest release asset) |
| **Tag created** | {status.get("created") or "—"} |
| **Release assets** | {status.get("assets") or "—"} |

## Load it

{load_table(dataset)}
## Join keys

{join_table(dataset)}
## Automation

{AUTOMATION_DERIVED if dataset in FIRST_SEASON else AUTOMATION}

## Columns

{column_table(dataset)}
## Coverage

{coverage_table(dataset)}"""


def summary_table(*, live: bool) -> str:
    """The block embedded in README.md and CLAUDE.md."""

    # Sort by the script NUMBER, not the path -- the stage number is the
    # ordering, and a path sort would not give it.
    def _order(dataset: str) -> int:
        stem_parts = Path(BUILDER[dataset]).stem.split("_")
        for part in stem_parts:
            if part.isdigit():
                return int(part)
        return 99

    numbered = sorted(REGISTRY, key=_order)
    lines = [
        "| Script | Dataset | Release tag | Last published |",
        "|---|---|---|---|",
    ]
    for dataset in numbered:
        spec = REGISTRY[dataset]
        status = release_status(spec.tag, live=live)
        lines.append(
            f"| [`{BUILDER[dataset]}`]({BUILDER[dataset]}) "
            f"| [`{dataset}`](docs/datasets/{dataset}.md) "
            f"| [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) "
            f"| {status.get('published', '—')} |"
        )
    return "\n".join(lines)


#: Lines whose values move on every publish, so the drift gate ignores them.
_VOLATILE = ("**Last published**", "**Tag created**", "**Release assets**", "**Seasons built**")


def _without_status(text: str) -> str:
    """Strip publish-status + payload-derived content so the drift gate
    compares structure only.

    Two kinds of noise, both keyed on data this repo doesn't commit to the
    generated files themselves: `_VOLATILE` lines move on every daily publish
    (release status), and the `## Coverage` section (always the last section
    of a dataset page) is read from the `wnba/<dataset>/*_in_data_repo.csv`
    manifests under the large payload trees CI's sparse checkout excludes --
    comparing it would redden every PR for a reason no PR caused, which is
    exactly the bug that broke the WBB pilot's CI.
    """
    kept: list[str] = []
    for line in text.splitlines():
        if line.strip() == "## Coverage":
            break  # coverage table is payload-derived and always the last section
        if any(marker in line for marker in _VOLATILE):
            continue
        # The summary table's trailing "| <date> |" column moves too; drop it.
        if line.startswith("| [`") and line.count("|") >= 5:
            line = "|".join(line.split("|")[:-2]) + "|"
        kept.append(line)
    return "\n".join(kept)


def _replace_block(text: str, block: str) -> str:
    if BEGIN not in text or END not in text:
        return text.rstrip() + f"\n\n## Datasets\n\n{BEGIN}\n{block}\n{END}\n"
    head, _, rest = text.partition(BEGIN)
    _, _, tail = rest.partition(END)
    return f"{head}{BEGIN}\n{block}\n{END}{tail}"


def generate(*, check: bool = False, live: bool = True) -> int:
    """Write (or verify) every generated doc. Returns 0 when in sync."""
    stale: list[str] = []
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    wanted: dict[Path, str] = {DOCS_DIR / f"{d}.md": dataset_page(d, live=live) for d in REGISTRY}
    block = summary_table(live=live)
    for name in ("README.md", "CLAUDE.md"):
        path = REPO_ROOT / name
        if path.exists():
            wanted[path] = _replace_block(path.read_text(encoding="utf-8"), block)

    for path, content in wanted.items():
        current = path.read_text(encoding="utf-8") if path.exists() else None
        if current == content:
            continue
        if check:
            # Compare everything EXCEPT the status block. Those values move
            # whenever a daily publish runs, so comparing them would turn every
            # PR red for a reason no PR caused.
            if current is not None and _without_status(current) == _without_status(content):
                continue
            stale.append(str(path.relative_to(REPO_ROOT)))
        else:
            path.write_text(content, encoding="utf-8", newline="")

    if check and stale:
        print("::error ::generated docs are stale; run `uv run python -m wnba_data_build.docs`")
        for item in stale:
            print(f"  {item}")
        return 1
    if not check:
        print(f"wrote {len(wanted)} generated file(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate per-dataset documentation.")
    parser.add_argument("--check", action="store_true", help="Fail if anything is stale")
    parser.add_argument(
        "--no-live",
        action="store_true",
        help="Skip `gh release view` (offline; status columns render as em dashes)",
    )
    args = parser.parse_args(argv)
    return generate(check=args.check, live=not args.no_live)


if __name__ == "__main__":
    raise SystemExit(main())
