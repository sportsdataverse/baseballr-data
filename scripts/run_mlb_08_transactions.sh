#!/usr/bin/env bash
# Stage 08 -- MLB and minor-league transactions, one request per calendar year
#
#   ./scripts/run_mlb_08_transactions.sh --season 2026
#   ./scripts/run_mlb_08_transactions.sh --start 2001 --end 2026
#
# Publish with run_mlb_05_publish.sh --dataset transactions --season 2026 --publish
set -uo pipefail
OFFLINE=1 source "$(dirname "$0")/_env.sh"   # OFFLINE = no NCAA proxy; statsapi goes through mlb_raw.transport
run_stage "mlb_08_transactions" python/mlb_08_transactions.py "$@"
