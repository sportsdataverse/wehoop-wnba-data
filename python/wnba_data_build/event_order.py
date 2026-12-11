"""The ``SDV_PBP_EVENT_ORDER`` switch for the pbp event order (on by default; ``=0`` turns it off).

With the switch on the pbp build places each game's rows inside their clock ticks by the
stats.wnba.com v3 event order (sportsdataverse-py ``helper_wnba_play_by_play(..., v3_placement=True)``,
which reads the stats v3 release through ``load_wnba_stats_pbp`` and the schedule crosswalk through
``load_wnba_schedule_crosswalk`` itself), and every order-dependent step after it follows that order:
the athlete-name join keeps the row order and the second-chance flags count in ``order_index`` order.

Unset or empty means on, so the scheduled daily build and a full rebuild write the same order. An
explicit off value (``0`` / ``false`` / ``no`` / ``off``, case-insensitive) runs every one of those steps
in ESPN's array order, exactly as before the switch existed (the R-oracle parity run sets ``0``).
"""

from __future__ import annotations

import os

#: The environment variable that turns the event order off (``0`` / ``false`` / ``no`` / ``off``).
ENV = "SDV_PBP_EVENT_ORDER"

#: The values (stripped, lower-cased) that turn it off; anything else, unset or empty included, is on.
OFF_VALUES = frozenset({"0", "false", "no", "off"})


def enabled() -> bool:
    """False only when ``SDV_PBP_EVENT_ORDER`` is ``0`` / ``false`` / ``no`` / ``off`` (any case).

    Unset or empty is on. Read at call time, so a test can set it.
    """
    return os.environ.get(ENV, "").strip().lower() not in OFF_VALUES
