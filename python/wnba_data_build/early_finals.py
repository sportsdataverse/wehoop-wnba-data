"""Final scores for the 1997 to 2001 schedules, from WNBA Stats.

ESPN never closed most games of those seasons. Its 1997 schedule has no scores and calls every game "TBD"; from
1998 to 2001 it calls about nine games in ten "In Progress". So ``status_type_completed`` was true for 53 of 1,017
games, and anything that counts finished games skipped them.

ESPN's scores can't settle it alone: five 2001 games stopped partway (Portland and Seattle at 47-52, final 56-61).
WNBA Stats has the final of every game, so a game it lists takes its score, winner and final status from there. The
887 other ESPN scores of these seasons are the same in both. A row WNBA Stats doesn't list (an All-Star game, five
2001 listings nobody played) keeps what ESPN says.
"""

from __future__ import annotations

import polars as pl

from wnba_data_build._logging import get_logger

log = get_logger()

SEASONS = range(1997, 2002)

#: Fewer matches than this share of a season's games means the wrong file, not five odd rows.
MIN_MATCHED = 0.95

#: ESPN calls the Sting "Charlotte" in 1997; WNBA Stats names every team in full.
_ESPN_NICKNAMES = {"Charlotte": "Sting"}

_FINAL = {
    "status_clock": 0.0,
    "status_display_clock": "0.0",
    "status_period": 0,  # what ESPN's own finals of these seasons say; six open 2001 rows hold numbers like 1119
    "status_type_id": 3,
    "status_type_name": "STATUS_FINAL",
    "status_type_state": "post",
    "status_type_completed": True,
    "status_type_description": "Final",
    "status_type_detail": "Final",
    "status_type_short_detail": "Final",
}


def load_finals(season: int) -> pl.DataFrame:
    """The season's WNBA Stats schedule, playoffs included: one row per game, with the final score."""
    from sportsdataverse.wnba import load_wnba_stats_schedules

    return load_wnba_stats_schedules([season])


def _nickname(col: str) -> pl.Expr:
    return pl.col(col).str.split(" ").list.last().replace(_ESPN_NICKNAMES)


def with_finals(raw: pl.DataFrame, finals: pl.DataFrame) -> pl.DataFrame:
    """``raw`` with the final score, winner and status of every game that ``finals`` lists.

    Games match on the Eastern date and the two teams. Row order, column order and dtypes stay; the score and winner
    columns that the 1997 file lacks are added at the end.
    """
    day = (
        pl.col("date")
        .str.to_datetime("%Y-%m-%dT%H:%MZ", time_zone="UTC")
        .dt.convert_time_zone("America/New_York")
        .dt.date()
    )
    keys = ["_day", "_home", "_away"]
    listed = finals.select(
        pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().alias("_day"),
        _nickname("home_team_name").alias("_home"),
        _nickname("away_team_name").alias("_away"),
        pl.col("home_pts").cast(pl.Int64).alias("_home_pts"),
        pl.col("away_pts").cast(pl.Int64).alias("_away_pts"),
    )
    if listed.select(pl.any_horizontal(pl.all().is_null()).any()).item():
        raise ValueError("WNBA Stats schedule has a game with no date, team or score")
    joined = raw.with_columns(
        day.alias("_day"),
        _nickname("home_display_name").alias("_home"),
        _nickname("away_display_name").alias("_away"),
    ).join(listed, on=keys, how="left", validate="1:1", maintain_order="left")

    final = pl.col("_home_pts").is_not_null()
    values: dict[str, pl.Expr] = {c: pl.lit(v) for c, v in _FINAL.items()}
    for side, other in (("home", "away"), ("away", "home")):
        values[f"{side}_score"] = pl.col(f"_{side}_pts")
        values[f"{side}_winner"] = pl.col(f"_{side}_pts") > pl.col(f"_{other}_pts")
    new_dtypes = {
        "home_score": pl.Utf8,
        "away_score": pl.Utf8,
        "home_winner": pl.Boolean,
        "away_winner": pl.Boolean,
    }
    out = joined.with_columns(
        [
            pl.when(final)
            .then(expr.cast(raw.schema.get(c, new_dtypes.get(c))))
            .otherwise(pl.col(c) if c in raw.columns else pl.lit(None))
            .alias(c)
            for c, expr in values.items()
            if c in raw.columns or c in new_dtypes
        ]
    ).select([*raw.columns, *(c for c in new_dtypes if c not in raw.columns)])
    matched = int(joined.select(final.sum()).item())
    log.info("schedules: %d of %d games closed with the WNBA Stats final", matched, raw.height)
    if matched < MIN_MATCHED * raw.height:
        raise ValueError(f"only {matched} of {raw.height} games match the WNBA Stats schedule")
    return out
