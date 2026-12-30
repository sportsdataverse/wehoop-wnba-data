#!/bin/bash
# Compile wehoop-wnba-data datasets, per season (Python-first cutover).
#
# The 11 daily raw-derived datasets are built by `wnba_data_build` (parity-
# validated port of espn_wnba_01..10). Build order matters: shots project the
# built pbp parquet; schedules stamp flags from the built pbp/team_box/
# player_box parquets (and rebuild the wnba_schedule_master +
# wnba_games_in_data_repo extras). Draft (08) is annual cadence and runs from
# annual_wnba_draft.yml, not here. Crosswalks (wnba_11-13) stay on R (live
# ESPN+Torvik+Fox inputs); the .rds is written natively by io.write_dataset
# in the same pass as the parquet (R/serialize_rds.R was retired in 120deafe).
#
# `-l R` is the rollback path over espn_wnba_01..10 (design D20/D21); it used
# to live in a separate daily_wnba_R_processor.sh, now a deprecation shim.
#
# `-l derived` builds and PUBLISHES only percentiles, from the committed tree (past seasons).
# `-l schedules` builds and PUBLISHES only the schedules (a correction to past seasons), with the two
# all-season files made from them.
#
# Usage: bash scripts/daily_wnba_data_processor.sh -s 2025 -e 2025 [-l python|R|derived|schedules]
set -uo pipefail

# -l selects the language for the raw-derived datasets. Python is the
# production default; `-l R` is the rollback path that used to live in a
# separate daily_wnba_R_processor.sh. One script, so the two paths cannot drift
# in season handling, logging or the load-bearing commit format.
# The R path does not compute the second-chance columns (pbp possession_number ..
# sc_play_pts, team_box sc_* / opp_sc_*, player_box sc_*; added in Python for
# ACC-2026-0080), so a `-l R` run ships those datasets without them.
while getopts s:e:l: flag; do
  case "${flag}" in
    s) START_YEAR=${OPTARG};;
    e) END_YEAR=${OPTARG};;
    l) LANG_MODE=${OPTARG};;
    *) echo "usage: $0 -s <start> [-e <end>] [-l python|R|derived|schedules]" >&2; exit 2;;
  esac
done
START_YEAR=${START_YEAR:-}
END_YEAR=${END_YEAR:-$START_YEAR}
LANG_MODE=${LANG_MODE:-python}
if [ -z "$START_YEAR" ]; then
  echo "usage: $0 -s <start_year> [-e <end_year>] [-l python|R|derived|schedules]" >&2
  exit 1
fi
case "$LANG_MODE" in
  python|R) ;;
  # Somebody asked for it by name, so it builds whatever SDV_PUBLISH_DERIVED says.
  derived) SDV_PUBLISH_DERIVED=1;;
  schedules) SDV_PUBLISH_DERIVED=0;;
  *) echo "::error ::unknown -l '$LANG_MODE' (expected python, R, derived or schedules)" >&2; exit 2;;
esac

# The raw repo can't be checked out in CI -- read it over HTTP like the R
# pipeline did (per-run cache under .wnba_raw_cache/, gitignored).
export WEHOOP_WNBA_RAW_ROOT="${WEHOOP_WNBA_RAW_ROOT:-https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-raw/main}"

# Scrape-log conventions: unbuffered + utf-8 so wnba_data_build's timestamped
# log lines land in the Actions console AND the tee'd season logfile live.
export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8

# The crosswalk builders' stats.nba.com / stats.wnba.com fetches raise on a
# refused or throttled request (sportsdataverse-py #522) instead of emitting
# null ids, and sdv-py retries nothing by default. Retry transient throttles
# first: 3 retries, linear backoff 5s/10s/15s. Override either from the env.
export SDV_PY_NBA_STATS_RETRIES="${SDV_PY_NBA_STATS_RETRIES:-3}"
export SDV_PY_NBA_STATS_BACKOFF="${SDV_PY_NBA_STATS_BACKOFF:-5}"

# Dependency order: pbp/team_box/player_box first (schedules reads their
# game-id sets; shots read the pbp parquet), then the rest. rosters come after
# game_rosters: a past season's are built from them.
PY_DATASETS="pbp team_box player_box player_core schedules shots player_season_stats team_season_stats standings game_rosters rosters officials"
# Crosswalks (stages 11-13). Python is production; `-l R` still runs the R
# scripts unchanged (design D20 rollback).
PY_CROSSWALKS="team_crosswalk schedule_crosswalk player_crosswalk"
R_CROSSWALKS=(R/wnba_11_team_crosswalk_creation.R R/wnba_12_schedule_crosswalk_creation.R R/wnba_13_player_crosswalk_creation.R)
# stats.wnba.com times out from GitHub runners: daily_wnba.yml sets SDV_SKIP_CROSSWALKS=1 and the
# droplet builds them from the stats archive instead (scripts/cron_crosswalks.sh, 2026-10-11).
[ "${SDV_SKIP_CROSSWALKS:-0}" = "1" ] && { PY_CROSSWALKS=""; R_CROSSWALKS=(); }
# The `-l R` rollback path. R has no counterpart for player_core, schedules or
# shots (espn_wnba_01 writes the schedules + shots subsets inline) -- hence the
# gaps, which are deliberate. Draft (08) is annual cadence and intentionally
# excluded in both modes: it runs from annual_wnba_draft.yml.
R_DATASETS=(
  R/espn_wnba_01_pbp_creation.R
  R/espn_wnba_02_team_box_creation.R
  R/espn_wnba_03_player_box_creation.R
  R/espn_wnba_04_rosters_creation.R
  R/espn_wnba_05_player_season_stats_creation.R
  R/espn_wnba_06_team_season_stats_creation.R
  R/espn_wnba_07_standings_creation.R
  R/espn_wnba_09_game_rosters_creation.R
  R/espn_wnba_10_officials_creation.R
)

# Derived dataset (ACC-2026-0365) and what it reads out of THIS run's tree. The daily workflow sets
# SDV_PUBLISH_DERIVED to "1" unless the repo variable of that name is "0".
PY_DERIVED="percentiles"
declare -A DERIVED_DEPENDS_ON=(
  [percentiles]="team_box schedules"
)
# First season (wnba_data_build.config.FIRST_SEASON): an older one is not a failure.
declare -A DERIVED_FIRST_SEASON=(
  [percentiles]=2004
)
[ "$LANG_MODE" = "derived" ] && { PY_DATASETS=""; PY_CROSSWALKS=""; }
[ "$LANG_MODE" = "schedules" ] && { PY_DATASETS="schedules"; PY_CROSSWALKS=""; }

mkdir -p logs
ANY_FAILED=0

# Commit + push, surviving a remote that moved while the build was running.
#
# The previous form pulled BEFORE staging, which can only ever abort: the build
# has just rewritten 23 tracked parquet/csv files, so `git pull` refuses with
# "Your local changes would be overwritten by merge". It then committed anyway,
# pushed into a non-fast-forward rejection, and swallowed the whole thing in
# `>/dev/null` with no rc check -- so the job went green having published
# nothing to the repo. (Release assets upload separately and were fine.)
#
# Order matters: stage and commit FIRST so the tree is clean, and only then
# reconcile with origin. `rebase --merge` rather than `pull --rebase` because
# git's default am backend base64-encodes every parquet blob it replays.
sdv_commit_push() {
  local msg="$1"; shift
  # Rotate any tracked *.log over 50 MiB before staging: GitHub's pre-receive hook rejects a
  # push carrying a blob over 100 MiB, and every later push then carries it too (2026-09-30,
  # cfb_player_stats_logfile_2026.log at 105 MB). A no-op where the droplet helper is absent.
  [ -x "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" ] && "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" -- "$@"
  git add -- "$@" >/dev/null 2>&1 || true
  if git diff --cached --quiet; then
    echo "nothing to commit for: $msg"
    return 0
  fi
  git commit -m "$msg" >/dev/null || { echo "::warning ::commit failed: $msg"; return 1; }

  local attempt
  for attempt in 1 2 3; do
    if git push origin HEAD >/dev/null 2>&1; then
      echo "pushed: $msg (attempt $attempt)"
      return 0
    fi
    echo "push rejected (attempt $attempt); syncing with origin"
    git fetch --quiet origin main || true
    if ! git rebase --merge origin/main >/dev/null 2>&1; then
      git rebase --abort >/dev/null 2>&1 || true
      echo "::error ::cannot rebase onto origin/main for: $msg"
      return 1
    fi
  done
  echo "::error ::push still rejected after 3 attempts: $msg"
  return 1
}

# A failed pbp build can leave this season's pbp files in the working tree (written before a failed
# publish), and the commit below would push them next to boxes that were skipped for want of that pbp.
# Put the tree back to the last commit so the repo keeps the pbp that matches the published boxes.
discard_local_pbp() {
  git restore --staged --worktree -- "$1" >/dev/null 2>&1 || true
  git clean -fdq -- "$1" >/dev/null 2>&1 || true
}

# The R stages 01 to 03 hand the season's schedule on through the tree, so a failed one can leave it without its
# flags, and the commit below would push it. git cannot put it back alone (the rds copies are ignored), hence a copy.
# keep_schedule fails when the copy is not complete.
keep_schedule() {
  local f
  [ -d "$2" ] || return 1
  for f in wnba/schedules/*/wnba_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mkdir -p "$2/$(dirname "$f")" && cp -p "$f" "$2/$f" || return 1
    fi
  done
}
# The copy sits under .git, on the tree's own disk and never staged, so putting it back is a rename: it needs no free
# space and never leaves half a file.
put_schedule_back() {
  local f
  for f in wnba/schedules/*/wnba_schedule_"$1".*; do
    [ -f "$2/$f" ] || rm -f "$f"
  done
  for f in "$2"/wnba/schedules/*/wnba_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mv -f "$f" "${f#"$2"/}" || return 1
    fi
  done
}

for i in $(seq "${START_YEAR}" "${END_YEAR}"); do
  LOGFILE="logs/wehoop_wnba_data_logfile_${i}.log"
  TMPLOG=$(mktemp "/tmp/wehoop_wnba_data_${i}.XXXXXX.log")
  # Tee inside the block writes to /tmp (untracked) so the `git pull` calls
  # don't trip over their own log output being written to a tracked file.
  {
    # main only: a bare pull in CI's one-commit checkout fetches every other branch with its history
    # (11 to 30 minutes a run in the bigger basketball repos, 2026-12-21)
    git pull origin main >/dev/null
    git config --local user.email "action@github.com"
    git config --local user.name "Github Action"
    SEASON_RC=0
    R_CHAIN_FAILED=0
    if [ "$LANG_MODE" = "R" ]; then
      if ! SCHEDULE_KEPT=$(mktemp -d "$(git rev-parse --git-dir)/schedule_kept.XXXXXX") || ! keep_schedule "$i" "$SCHEDULE_KEPT"; then
        echo "::warning ::season $i: could not copy the schedule aside, so stages 01 to 03, which change it, do not run"
        SEASON_RC=1; R_CHAIN_FAILED=1
      fi
    fi
    PBP_FAILED=0
    DS_FAILED=""
    BUILD_MARK=$(mktemp)

    # ::group:: markers collapse each dataset in the Actions UI; in the tee'd
    # season logfile they read as plain section headers.
    run_py() {
      local ds="$1"
      # team_box / player_box count their second-chance columns from the pbp built
      # in this run, shots read it, and schedules flag its games: after a failed
      # pbp build they would publish from a stale or missing pbp.
      case "$ds" in
        team_box|player_box|shots|schedules)
          if [ "$PBP_FAILED" = "1" ]; then
            echo "::warning ::skipping wnba_data_build $ds for season $i: the pbp build failed"
            DS_FAILED="${DS_FAILED:-} $ds"
            return 0
          fi
          ;;
      esac
      echo "::group::wnba_data_build $ds $i"
      # --allow-empty: the cron starts before opening night, when the season has no
      # game_json games yet (a failed game or a 0-game reshape still fails the dataset).
      # pbp: --allow-v3-fallback (owner 2026-12-11, NM-0127): nightly v3 placement; a game that falls
      # back to ESPN's array order logs one line instead of failing the season.
      local v3_fallback=""
      [ "$ds" = "pbp" ] && v3_fallback="--allow-v3-fallback"
      (cd python && uv run python -m wnba_data_build --dataset "$ds" --base ../wnba -s "$i" -e "$i" --publish --allow-empty \
        $v3_fallback) || {
        rc=$?; echo "::warning ::wnba_data_build $ds for season $i exited with code $rc"; SEASON_RC=$rc
        # exit 3 (cli.EXIT_PUBLISHED_GAP) = built and published, then the release has a season gap:
        # that pbp is out, so keep its local files and let the datasets that read it run
        if [ "$ds" = "pbp" ] && [ "$rc" != "3" ]; then PBP_FAILED=1; discard_local_pbp wnba/pbp; fi
        if [ "$rc" != "3" ]; then DS_FAILED="${DS_FAILED:-} $ds"; fi
      }
      echo "::endgroup::"
    }
    # Derived datasets read the finished tree, so nothing depends on them. In the daily run a
    # failure warns and never fails the run (the core datasets are the deliverable); a backfill
    # asked for exactly these, so there it does.
    run_py_derived() {
      local ds="$1"
      local dep
      if [ "$i" -lt "${DERIVED_FIRST_SEASON[$ds]}" ]; then
        echo "::notice ::wnba_data_build $ds starts in ${DERIVED_FIRST_SEASON[$ds]}; season $i skipped"
        return
      fi
      # A builder that finds no rows (a raw file it could not fetch) exits 0 and leaves the last file in
      # place, so the daily run also wants a parquet newer than the season's start. A backfill reads the
      # committed tree on purpose.
      local fresh f
      for dep in ${DERIVED_DEPENDS_ON[$ds]:-}; do
        fresh=0
        if [ "$LANG_MODE" = "derived" ]; then fresh=1; fi
        for f in wnba/"$dep"/parquet/*_"$i".parquet; do
          if [ "$f" -nt "$BUILD_MARK" ]; then fresh=1; fi
        done
        case " ${DS_FAILED:-} " in *" $dep "*) fresh=0;; esac
        if [ "$fresh" = "0" ]; then
          echo "::notice ::wnba_data_build $ds for season $i skipped: $dep was not rebuilt this run and $ds reads its tree output"
          return
        fi
      done
      echo "::group::wnba_data_build $ds $i"
      # --allow-gaps in a backfill only, which publishes season by season. The daily run checks
      # that the release has every season, so a hole a backfill left behind is reported.
      local gaps=""
      if [ "$LANG_MODE" = "derived" ]; then gaps="--allow-gaps"; fi
      # shellcheck disable=SC2086
      (cd python && uv run python -m wnba_data_build --dataset "$ds" --base ../wnba -s "$i" -e "$i" $gaps --publish) || {
        rc=$?
        echo "::warning ::wnba_data_build $ds for season $i exited with code $rc (derived dataset; non-fatal in the daily run)"
        if [ "$LANG_MODE" = "derived" ]; then SEASON_RC=$rc; fi
      }
      echo "::endgroup::"
    }
    run_r() {
      local script="$1"
      # 01, 02 and 03 pass the season's schedule on through the tree, each adding its flag, and 03
      # publishes it: after a failed 01 or 02 it would go out without that flag.
      case "$script" in
        *_01_pbp*|*_02_team_box*|*_03_player_box*)
          if [ "$R_CHAIN_FAILED" = "1" ]; then
            echo "::warning ::skipping $script for season $i: the season's schedule was not kept, or an earlier stage that passes it on failed"
            return 0
          fi
          ;;
      esac
      local started
      started=$(mktemp)
      echo "::group::$script $i"
      Rscript "$script" -s "$i" -e "$i" || {
        rc=$?; echo "::warning ::$script for season $i exited with code $rc"; SEASON_RC=$rc
        case "$script" in
          *_01_pbp*|*_02_team_box*|*_03_player_box*)
            R_CHAIN_FAILED=1
            # 03 writes the season's schedule after publishing it and before the all-season files. If it
            # got that far the schedule is complete; otherwise put the previous one back.
            if [[ "$script" != *_03_player_box* ]] \
              || [ -z "$started" ] \
              || [ ! "wnba/schedules/parquet/wnba_schedule_$i.parquet" -nt "$started" ]; then
              put_schedule_back "$i" "$SCHEDULE_KEPT" \
                || echo "::error ::season $i: its earlier schedule could not be put back; check wnba/schedules before the next run"
            fi
            ;;
        esac
      }
      rm -f "$started"
      echo "::endgroup::"
    }

    if [ "$LANG_MODE" = "R" ]; then
      for SCRIPT in "${R_DATASETS[@]}"; do run_r "$SCRIPT"; done
      rm -rf "$SCHEDULE_KEPT"
    else
      for ds in $PY_DATASETS; do run_py "$ds"; done
    fi

    # Crosswalks build from LIVE ESPN+WNBA Stats+Fox sources and are
    # known-fragile (timeout on external flakiness). Best-effort in BOTH modes:
    # warn only, do NOT flip SEASON_RC -- the 11 core datasets are the daily
    # deliverable and must not be reported as failed because of a live
    # external source.
    if [ "$LANG_MODE" = "R" ]; then
      for SCRIPT in "${R_CROSSWALKS[@]}"; do
        echo "::group::$SCRIPT $i"
        Rscript "$SCRIPT" -s "$i" -e "$i" || echo "::warning ::$SCRIPT for season $i exited with code $? (crosswalk; non-fatal, live external source)"
        echo "::endgroup::"
      done
    else
      for ds in $PY_CROSSWALKS; do
        echo "::group::wnba_data_build $ds $i"
        (cd python && uv run python -m wnba_data_build --dataset "$ds" --base ../wnba -s "$i" -e "$i" --publish) \
          || echo "::warning ::wnba_data_build $ds for season $i exited with code $? (crosswalk; non-fatal, live external source)"
        echo "::endgroup::"
      done
    fi

    # Last, so an optional dataset never holds the core ones back.
    if [ "${SDV_PUBLISH_DERIVED:-}" = "1" ] && [ "$LANG_MODE" != "R" ]; then
      for ds in $PY_DERIVED; do run_py_derived "$ds"; done
    fi

    rm -f "$BUILD_MARK"
    echo "RSCRIPT_RC=$SEASON_RC" > "/tmp/_rc_${i}"
    # Grep-able terminal line for the season logfile (scrape-log convention).
    echo "season $i EXIT=$SEASON_RC"
    # Commit whatever datasets succeeded even if one step errored -- the
    # per-dataset error handling keeps partial output usable.
    # Load-bearing subject: downstream tooling parses the years out of it.
    sdv_commit_push "WNBA Data Update (Start: $i End: $i)" wnba || PUSH_RC=1
  } 2>&1 | tee "$TMPLOG"

  RSCRIPT_RC=$(sed 's/RSCRIPT_RC=//' "/tmp/_rc_${i}" 2>/dev/null); rm -f "/tmp/_rc_${i}"
  cp "$TMPLOG" "$LOGFILE"
  sdv_commit_push "WNBA Data log update (Start: $i End: $i)" "$LOGFILE" || PUSH_RC=1
  rm -f "$TMPLOG"
  if [ "${RSCRIPT_RC:-0}" != "0" ]; then
    echo "::error ::At least one creation step for season $i exited with code $RSCRIPT_RC"
    ANY_FAILED=1
  fi
done

# ---- Refresh the generated docs the tests job gates on ----
# docs/datasets/*.md embed each season's BUILD STAMP, read from the parquet
# this run just rewrote, and tests.yml gates on those files being current
# (`wnba_data_build.docs --check --no-live`). Nothing regenerated them, so every
# SUCCESSFUL daily run made the docs stale and turned the next tests run red --
# a gate reporting on its own pipeline working. wehoop-wbb-data sat red from
# 2026-09-06 for exactly this: rosters rebuilt, row count unchanged at 9,778,
# only the stamp moved.
#
# Live, not --no-live: offline mode renders the release-metadata fields as an
# em dash (the --check gate ignores them, so it never notices), and committing
# that would erase real information. release_status() swallows every exception
# and returns empty, so a network failure looks exactly like offline mode --
# hence the blank-detector below. Fail closed: keep stale docs over blanked
# ones.
( cd python && uv run python -m wnba_data_build.docs ) || echo "::warning ::docs regeneration failed"
if git diff --quiet -- docs README.md CLAUDE.md; then
  echo "generated docs already current"
elif git diff -- docs README.md CLAUDE.md | grep -q '^+.*| — |'; then
  echo "::warning ::docs regeneration lost release metadata (release API unreachable) -- not committing"
  git checkout -- docs README.md CLAUDE.md
else
  sdv_commit_push "docs: refresh generated dataset tables" docs README.md CLAUDE.md || PUSH_RC=1
fi

# ---- Run summary: updated releases + remaining warnings/errors ----
# Prints a cli summary to the Action log and (when set) writes markdown to
# $GITHUB_STEP_SUMMARY so the run's Summary tab shows what landed and what didn't.
if [ "$LANG_MODE" = "R" ]; then
  Rscript R/run_summary.R -s "$START_YEAR" -e "$END_YEAR" || true
else
  ( cd python && uv run python -m wnba_data_build.summary --logs ../logs -s "$START_YEAR" -e "$END_YEAR" ) || true
fi
# A rejected push is a FAILED run, not a green one. Release assets upload on a
# separate path and can succeed while the repo mirror is left stale -- which is
# exactly how a concurrent-run race produced a green job that published nothing
# to the repo (2026-08-18, runs 32192069433 + 32192069566).
if [ "${PUSH_RC:-0}" != "0" ]; then
  echo "::error ::At least one commit failed to reach origin; the repo mirror is stale."
  ANY_FAILED=1
fi
[ "${ANY_FAILED:-0}" = "0" ] || exit 1
