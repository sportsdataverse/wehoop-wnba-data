"""Parity: Python play_by_play vs the R-released parquet oracle.

Port provenance: ``wehoop:::helper_espn_wnba_pbp``
(``wehoop/R/espn_wnba_data.R`` lines 2056-2337, wehoop 3.0.0). Oracles:
``tests/fixtures/released/play_by_play_{2025,2026}.parquet`` — the published
``espn_wnba_pbp`` assets pre-filtered to the fixture games (2025:
401820325/401736112/401736113, 2026: 401856890/401856891/401856892). Both
seasons ship coordinates on every play, so both exercise the live coordinate
transform (FT pin + home-flip); the seasons are parametrized to cover the
type_abbreviation delta (absent in 2025, backfilled by the reshaper).
"""

import re
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse._basketball_pbp_flags import DESCRIPTOR_SCHEMA
from sportsdataverse._basketball_possession_context import ESPN_CONTEXT_SCHEMA
from sportsdataverse._espn_basketball_roles import ROLE_COLUMNS
from wnba_data_build import event_order
from wnba_data_build.build import build_season
from wnba_data_build.models import check_frame
from wnba_data_build.reshapers import second_chance_columns

from tests.wnba_data_build._parity_helpers import assert_parquet_parity

FX = Path(__file__).parent.parent / "fixtures"

KEYS = ["game_id", "game_play_number"]


NAME_COLS = ("athlete_name_1", "athlete_name_2", "athlete_name_3")

# sdv-py enrich_release_pbp (#1524): labeled actor roles, shot_distance and the play-text flags
ENRICH_COLS = (*ROLE_COLUMNS, *DESCRIPTOR_SCHEMA, *ESPN_CONTEXT_SCHEMA)
# sdv-py >= the score-repair PR rebuilds home_score/away_score from the scoring plays and adds
# score_source; sdv-py's tests/test_basketball_score_repair.py owns that contract, so the two
# score columns leave the oracle comparison and score_source is an allowed additive column.
SCORE_COLS = ("home_score", "away_score")
# sdv-py f54d9aa0 (#1044/#1047/#1097) reads the line from pickcenter and leaves a no-line game
# null; the frozen R oracle carries hoopR-era invented 2.5 lines, so these leave the value
# comparison (dtype kept) and the no-line contract is asserted on the Python frame instead.
LINE_COLS = ("game_spread", "home_favorite", "game_spread_available", "home_team_spread")


def _assert_no_invented_line(py: pl.DataFrame) -> None:
    no_line = py.filter(pl.col("game_spread_available") == False)  # noqa: E712
    for c in ("game_spread", "home_team_spread"):
        assert no_line.get_column(c).null_count() == no_line.height, f"{c} set on a no-line row"


# sportsdataverse-py #1412: the second-chance play flags the pbp build appends (test_second_chance.py
# checks their values against a hand count).
# sportsdataverse-py #1491: with the event order on (the default) the build places the rows by the v3
# event order and appends these five (test_event_order.py checks the order); with SDV_PBP_EVENT_ORDER=0
# the build carries none.
ORDER_COLS = ("order_index", "order_repair", "order_source", "v3_game_id", "v3_action_number")
ADDITIVE_COLS = (*NAME_COLS, "score_source", *second_chance_columns()["pbp"], *ENRICH_COLS)
# With the event order on these keep their array-order sequence by row position inside a placed tick
# (sportsdataverse-py espn_order_repairs: ESPN derives them from neighbouring rows), so keyed by
# game_play_number they differ from the array-order oracle by design; left out of the value comparison.
POSITIONAL = re.compile(r"^(end_\w+_seconds_remaining|(lag|lead)_(qtr|period|half|game_half))$")


@pytest.mark.parametrize("season", [2025, 2026])
def test_pbp_parity(season, tmp_path, monkeypatch):
    # The released oracle is ESPN's array order: compare with the event order off (it is on by default).
    # Set "1" to run the placed build (it reads the stats v3 release over the network).
    monkeypatch.setenv(event_order.ENV, "0")
    # Production path: build_season owns the R arrange(desc(game_date)) sort.
    py = build_season("pbp", season, base=tmp_path, raw_root=FX / "raw")
    # Additive name columns (2026-07): joined per game from boxscore.players.
    # The primary participant must resolve on nearly every id-bearing row
    # (the only legitimate misses are non-players, e.g. coach technicals).
    has_id = py.filter(pl.col("athlete_id_1").is_not_null())
    matched = has_id.filter(pl.col("athlete_name_1").is_not_null()).height
    assert matched >= 0.99 * has_id.height, (
        f"athlete_name_1 resolved on {matched}/{has_id.height} id-bearing rows"
    )
    oracle = FX / "released" / f"play_by_play_{season}.parquet"
    sample = [
        c
        for c in pl.read_parquet_schema(str(oracle))
        if c not in KEYS and c not in SCORE_COLS + LINE_COLS
    ]
    if event_order.enabled():
        sample = [c for c in sample if not POSITIONAL.match(c)]
    # the placement columns exist only with the switch on: a switched-off build must leak none of them
    if event_order.enabled():
        assert set(ORDER_COLS) <= set(py.columns)
    else:
        assert not set(ORDER_COLS) & set(py.columns), sorted(set(ORDER_COLS) & set(py.columns))
    # dtypes too: the flag-only columns, when present, carry their declared types
    assert [m for m in check_frame("pbp", py) if "flag-only" in m] == []
    assert "score_source" in py.columns
    _assert_no_invented_line(py)
    for c in SCORE_COLS + LINE_COLS:  # left the value comparison; keep the dtype contract
        assert py.schema[c] == pl.read_parquet_schema(str(oracle))[c], c
    assert_parquet_parity(
        py,
        oracle,
        keys=KEYS,
        sample_cols=sample,
        py_only_additive=ADDITIVE_COLS + (ORDER_COLS if event_order.enabled() else ()),
        # pbp column order is payload-first-seen; the raw repo has been
        # re-scraped since the oracle was compiled (the released 2025 and
        # 2026 assets already disagree on order), so order is not asserted.
        require_order=False,
        # Deliberate improvement: R/jsonlite has no int64, so the released
        # `id` is Float64 and collides above 2^53 (adjacent ~4e17 play ids
        # round to the same double). The Python producer emits exact Int64;
        # values still compare equal under the oracle's lossy Float64 view.
        dtype_upgrades={"id": (pl.Int64(), pl.Float64())},
    )
