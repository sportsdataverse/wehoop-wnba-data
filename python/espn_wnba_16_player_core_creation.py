"""Stage 16 -- player_core.

The R twin is R/espn_wnba_16_player_core_creation.R.

Thin shim over the tested build package: the pipeline logic lives in
``wnba_data_build``; this file exists so the stage sequence is readable from a
directory listing.

Equivalent to::

    python -m wnba_data_build --dataset player_core -s <start> -e <end>
"""

from __future__ import annotations

import sys

from wnba_data_build.cli import main

DATASET = "player_core"

if __name__ == "__main__":
    # DATASET is appended, not prepended: argparse takes the last value for a
    # single-value option, so a stray --dataset on the command line cannot make
    # stage 16 build something other than player_core.
    sys.exit(main([*sys.argv[1:], "--dataset", DATASET]))
