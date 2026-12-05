"""The ``SDV_PBP_EVENT_ORDER`` switch for the pbp event order (off by default).

With ``SDV_PBP_EVENT_ORDER=1`` the pbp build places each game's rows inside their clock ticks by the
stats.wnba.com v3 event order (sportsdataverse-py ``helper_wnba_play_by_play(..., v3_placement=True)``,
which reads the stats v3 release through ``load_wnba_stats_pbp`` and the schedule crosswalk through
``load_wnba_schedule_crosswalk`` itself), and every order-dependent step after it follows that order:
the athlete-name join keeps the row order and the second-chance flags count in ``order_index`` order.

Unset (or any other value), every one of those steps runs exactly as it did before the switch existed,
so a merged lock bump changes nothing the scheduled daily publishes until the owner turns it on.
"""

from __future__ import annotations

import os

#: The environment variable that turns the event order on (``"1"`` only).
ENV = "SDV_PBP_EVENT_ORDER"


def enabled() -> bool:
    """True when ``SDV_PBP_EVENT_ORDER`` is ``"1"`` (read at call time, so a test can set it)."""
    return os.environ.get(ENV, "").strip() == "1"
