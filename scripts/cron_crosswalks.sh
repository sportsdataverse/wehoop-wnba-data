#!/usr/bin/env bash
# Year-round archive reconciliation. See docs/crosswalk-reconciliation.md.
# -n uses the installed environment without a sync, lock, git, or release access.
set -euo pipefail
cd "$(dirname "$0")/.."
fail() { echo "::error ::$*" >&2; exit 1; }
trap 'echo "EXIT=$?"' EXIT
args=()
dry=0
while getopts s:n flag; do
  case "$flag" in
    s) [[ $OPTARG =~ ^[0-9]{4}$ ]] || exit 2; args+=(-s "$OPTARG");;
    n) dry=1;;
    *) exit 2;;
  esac
done
shift $((OPTIND-1))
[[ $# == 0 ]] || exit 2
export PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 PYTHONDONTWRITEBYTECODE=1

if ((dry)); then
  scratch=$(mktemp -d)
  echo "dry run: $scratch/crosswalk"
  UV_OFFLINE=1 uv run --no-sync python -m wnba_data_build crosswalks "${args[@]}" --dry-run "$scratch"
  exit 0
fi

# The droplet scheduler also serializes this job with the Stats archive writer.
# Don't reconcile a prior compiler snapshot while Actions is still producing it.
active=$(gh run list --repo sportsdataverse/wehoop-wnba-data --workflow daily_wnba.yml \
  --branch main --limit 20 --json status --jq '.[] | select(.status != "completed") | .status') \
  || fail "cannot check ESPN compiler readiness"
if [[ -n $active ]]; then
  echo "pending: ESPN compiler is running; retry at next scan"
  exit 0
fi

# Keep the pull sweep from autostashing outputs. Children must not inherit the lock.
exec 9>/tmp/git_pull_sdv.lock
flock -w 3600 9 || fail "git_pull sweep held its lock for 1h"
branch=$(git rev-parse --abbrev-ref HEAD)
dirty=$(git status --porcelain --untracked-files=no)
[[ $branch == main && -z $dirty ]] || fail "expected a clean main checkout"
git pull -q --ff-only 9>&-
if [[ $(git rev-list --count origin/main..HEAD) != 0 ]]; then
  fail "unpublished local commits; check the prior push before retrying"
fi

# Successful datasets survive another dataset failing.
rc=0
uv run --frozen python -m wnba_data_build crosswalks "${args[@]}" --publish 9>&- || rc=$?
git add -- wnba/crosswalk/parquet wnba/crosswalk/*_in_data_repo.csv
if [[ -d wnba/crosswalk/processed ]]; then git add -- wnba/crosswalk/processed; fi
if ! git diff --cached --quiet; then
  git commit -q -m "chore(wnba): reconcile crosswalk archive inputs" 9>&-
fi
if [[ $(git rev-list --count origin/main..HEAD) == 0 ]]; then exit "$rc"; fi
for attempt in 1 2 3; do
  git push -q origin HEAD 9>&- && exit "$rc"
  echo "push attempt $attempt failed"
  git fetch -q origin main 9>&- || fail "fetch failed"
  if ! git rebase -q --merge origin/main 9>&-; then
    git rebase --abort 2>/dev/null || true
    fail "cannot rebase onto origin/main"
  fi
done
fail "push rejected 3 times"
