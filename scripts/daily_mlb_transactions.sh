#!/usr/bin/env bash
# MLB and minor-league transactions, every day of the year (droplet cron, ET: 50 7 * * *).
# Two requests: this year and last year, whose late corrections still arrive. A driver of its
# own because daily_mlb_capture.sh rests from December to February, when players sign.
#
#   watch:  tail -f logs/cron_mlb_transactions_$(date -u +%Y%m%d).log
set -uo pipefail
cd "$(dirname "$0")/.." || exit 2
YEAR="$(date +%Y)"; LAST=$((YEAR - 1)); rc=0

bash scripts/run_mlb_08_transactions.sh --start "$LAST" --end "$YEAR" --root . || rc=1

source scripts/_git_commit.sh
# No years in the subject: repository_dispatch reads a message's first and last integers as seasons.
sdv_commit_push "feat(mlb): daily transactions" mlb/transactions || rc=1

for season in "$LAST" "$YEAR"; do
  # In the first days of January the new year has no rows yet, so no file.
  [ -f "mlb/transactions/mlb_transactions_${season}.parquet" ] || continue
  bash scripts/run_mlb_05_publish.sh --dataset transactions --season "$season" --root . --publish || rc=1
done
echo "[$(date -u '+%F %T')Z] daily mlb transactions done EXIT=${rc}"
exit "$rc"
