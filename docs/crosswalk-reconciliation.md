# WNBA crosswalk reconciliation

Run from the wehoop-wnba-data root with its locked environment installed.
The droplet owns stages 11–13. The ESPN workflow skips them even during its
November 1–7 extension. ESPN starts at 14:00 UTC. The droplet crontab uses
America/New_York. Stats starts at 09:00 local through November 7.

## Scheduler and checker integration

* Replace the WNBA producer's `15 11 * 5-10 *` restriction with
  `15 11,17 * * *` on the same host. Preserve logs and alerts. Both runs
  invoke `bash scripts/cron_crosswalks.sh` without a season. The later scan
  catches delayed completions. The longest scheduled gap is 19 hours at
  the fall time change. Manual archive corrections enter the same scan.
* Serialize both scheduled Stats refresh commands and the producer with
  `flock -o -w 3600 /tmp/wnba_archive.lock`. Manual archive writers should
  take the same lock. The producer also defers while the ESPN workflow on
  main is active, then fast-forwards under the existing Git sweep lock.
  Its GitHub CLI needs Actions read access. Keep the upstream checkout
  sweep running so externally committed Stats corrections arrive here.
* Replace **only** the WNBA date comparison in
  `/mnt/sdv_repos/bin/crosswalk_freshness.py` with the following command
  in the producer checkout. Use the same archive paths and persistent
  checkout as the producer. Pass through output and aggregate a nonzero
  exit with the other checks. Keep all coverage checks and other leagues.

```sh
.venv/bin/python -B -m wnba_data_build crosswalks --check
```

The checker records the first observed mismatch under the ignored
`wnba/.crosswalk-pending/` directory. Keep it across deployments. An unseen
change starts as pending, becomes stale after 72 hours, and does not reset
on another edit or retry. Missing required inputs and unreadable seasons
fail immediately. The checker never publishes or acknowledges inputs.
Normal scans include all ESPN roster-era seasons (2002 onward), previous
outputs, receipts and pending work. An upcoming season without completed games,
rosters, Stats boxes, summaries or prior work is idle. Explicit `-s YYYY` targets just that season
and forces a producer rebuild.

Each successful dataset updates `wnba/crosswalk/processed/YYYY.json` with its
input digest, output digest and processing time. These receipts travel with the producer
commit. A first scan rebuilds every eligible season lacking a receipt.
An unchanged frame leaves release assets and publication manifests alone.
Changed frames go through the normal publish guard, uploader and gap check
before promotion. Other datasets can succeed when one fails. A failed Git
push after the built-in retries requires resolving the outstanding commit
before the next run. Do not infer success from the release timestamp.

The signature follows the pinned sdv-py reader. Review the selected columns
when changing that pin. Stats games use traditional v3 boxes and summary v2
dates/codes with the regular-season and playoffs game-log date fallback.
Optional parsed Fox and Yahoo inputs are paired games/rosters. Current-season
live enrichment runs only on a real build. Historical and dry runs retain
committed provider legs on matching keys and use local alt history when present.
When the archived Fox label differs from a live name only in capitalization
on the same athlete ID, an offline rebuild keeps the live spelling.

## Safe verification

```sh
bash -n scripts/cron_crosswalks.sh
shellcheck scripts/cron_crosswalks.sh
bash scripts/cron_crosswalks.sh -n -s 2026
bash scripts/cron_crosswalks.sh -n
uv run --no-sync pytest -q tests/wnba_data_build/test_crosswalk_reconcile.py
```

Dry runs print a scratch directory. They neither advance receipts nor write
pending markers. For the full incident test, set `WNBA_REPLAY_REPOS` to the
parent of the two local Git repositories and `WNBA_REPLAY_BASELINE` to a
directory holding the three December 2026 release Parquets. The test extracts
pinned revisions in temporary storage and does not call GitHub.

```sh
uv run --no-sync pytest -q tests/wnba_data_build/test_crosswalk_incident.py
```

## Rebuilding the 2002 inputs

ESPN recapture `wehoop-wnba-raw@3d9c61899` reassigned Portland's team ID
from 12 to 132052 in 330 roster rows and substituted Tanya Kostic (244) for
Dawn Staley (375) in 34 games. This reached the compiled roster at `f23598b83`.
The same capture listed Sacramento's Monique Ambers (56) as Yuko Oga in
games 220609004 and 220611008, and changed Jackie Stiles (378) to Jackie
Marie Stiles. The earlier ESPN summaries, schedule and WNBA Stats boxes
establish the original identities. The roster compiler corrects these fields
after parsing either source and keeps the newer game flags. Raw captures
remain intact. The season roster uses the same Portland key when looking
up box metadata. Staley has no captured player-core page and the current
page for 56 describes Oga, so those unavailable bio fields stay null.

The same corrections apply to the 2002 player box, play participants and
roles, possession teams, shots, and standings. Use the season's franchise
IDs for Portland (12) and Sacramento (13) in player season stats. Player
core has identity-only rows for Staley and Ambers. Stiles retains her full
bio name and the shorter game display name. The original capture supplies
768 jersey values for 32 team/athlete pairs including the All-Star teams.
Each pair has exactly one jersey across all its games. Restoring missing
values preserves all 23 populated jerseys on the October player crosswalk,
including Ruth Riley's `00`. The formerly all-null box jersey column becomes
a string. The current season stats
helper also splits made-attempted pairs, retaining the original combined
values and adding 1,860 component rows.

The December 27 play-by-play release contains `shot_value` and updated
event flags that the pinned compiler does not reproduce. For an identity
repair of that file, apply `_play_identities_2002` to the verified release
Parquet and serialize with `io.write_dataset`. Check every non-identity
column against the release, then use the resulting file for player boxes
and shots. A standalone raw replay with the older pin still produces
169 columns and will fail the publication guard against the 170-column
release. Keep that guard enabled.

In a disposable copy, run the normal compiler in dependency order. The
dataset dry run writes under the selected base. Only the crosswalk wrapper
creates its own temporary output directory.

```sh
for ds in pbp player_box shots game_rosters player_core rosters player_season_stats standings; do
  uv run --no-sync python -m wnba_data_build --dataset "$ds" -s 2002 -e 2002 --raw-root ../wehoop-wnba-raw --dry-run || exit 1
done
bash scripts/cron_crosswalks.sh -n
```

The incident test also needs the local `wehoop-wnba-raw` Git repository
under `WNBA_REPLAY_REPOS`. It checks all 5,959 game roster keys against
`db7a598f7`, every changed column against the November capture, and the
derived 226 player/team rows. The archive replay checks all 95,117 plays
against the original summaries, non-identity fields against `ad47a84bb`,
the full player box against game rosters and independent downstream
rebuilds against the same chain. Run it with
`uv run --no-sync pytest tests/wnba_data_build/test_crosswalk_incident.py -k 2002`.

## Historical player matches

The shared archive matcher added `name_order` in sdv-py `79088ef715a`.
It pairs unused, unambiguous normalized word sets within a game and team.
This fills 2003 Seattle's Jung Sun-Min (483 → 100876) and New York's Han Xu
(4337216 → 1629566) in 2019, 2022, 2023 and 2026. The Stats boxes have no
jersey for these players. The confidence is agreement among matched games.
The offline `test_historical_name_order` checks the four historical rows,
all other crosswalk fields and 15 independently captured counting statistics
where both sources supply a line. Missing lines are never treated as zero.
