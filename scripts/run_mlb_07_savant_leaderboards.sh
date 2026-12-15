#!/usr/bin/env bash
# Stage 07 -- Baseball Savant leaderboards (ONLINE capture, resumable; offline gate; publish).
#
#   ./scripts/run_mlb_07_savant_leaderboards.sh                       # capture every board, every season
#   ./scripts/run_mlb_07_savant_leaderboards.sh --boards expected_stats,poptime --start 2024
#   ./scripts/run_mlb_07_savant_leaderboards.sh gate                  # offline checks on the tree
#   ./scripts/run_mlb_07_savant_leaderboards.sh publish --dry-run     # or --publish
#
# Savant needs NO proxy (as stage 04), so this sources _env.sh OFFLINE.
# Pace is env-only: SDV_MLB_SAVANT_LB_SLEEP (seconds after every request, default 2),
# SDV_MLB_SAVANT_LB_BACKOFF (base seconds after a 403/429, doubling; default 60).
set -uo pipefail
OFFLINE=1 source "$(dirname "$0")/_env.sh"
run_stage "mlb_07_savant_leaderboards" python/mlb_07_savant_leaderboards.py "$@"
