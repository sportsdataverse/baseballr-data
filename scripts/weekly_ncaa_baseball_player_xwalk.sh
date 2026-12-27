#!/usr/bin/env bash
# Weekly in season, from the DROPLET CRONTAB: link the season's college players to their ESPN ids (stage 08) and push.
# A few minutes: one ESPN request a second for the games since the last run, nothing from stats.ncaa.org.
#
#   crontab (Eastern), Mondays from February to June, in ESPN's quiet hours and after the nightly capture has pushed:
#     20 14 * 2-6 1  cd /mnt/sdv_repos/baseballr-data && bash scripts/weekly_ncaa_baseball_player_xwalk.sh >> LOG 2>&1 || cron_alert.sh ...
#   by hand:  NCAAB_SEASON=2026 bash scripts/weekly_ncaa_baseball_player_xwalk.sh
#
# A run that ESPN cut short still pushes the games it read, and exits 1; the next run asks for the rest. Links that
# got fewer (MIN_KEPT, 98% of the last push) mean a half-read roster or team list: that season file is put back.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 2
. scripts/_venv.sh || exit 2
SEASON="${NCAAB_SEASON:-$(date +%Y)}"
FILE="ncaa/xwalk/espn_athlete_id/${SEASON}.json"
exec 9> "${LOCK:-/tmp/ncaa_baseball_player_xwalk.lock}"
flock -n 9 || { echo "another run is still going"; exit 1; }

# The daily captures work in this same checkout: wait for them, up to two hours, or a commit takes the other's files.
busy() { pgrep -f "${BUSY:-scripts/daily_(ncaa_baseball|mlb)_}" > /dev/null; }
for _ in $(seq 120); do busy || break; sleep "${PAUSE:-60}"; done
if busy; then echo "a daily capture is still running"; exit 1; fi

linked() { "$PY" -c 'import json, sys; print(sum(r["espn_athlete_id"] is not None for r in json.load(sys.stdin)))'; }

echo "[$(date '+%F %T')] player links: season=${SEASON}"
before=0
if git cat-file -e "HEAD:${FILE}" 2> /dev/null; then
  before=$(git show "HEAD:${FILE}" | linked) || exit 1
fi
RC=0
bash scripts/run_08_player_xwalk_build.sh --season "${SEASON}" || RC=1

if [ -f "${FILE}" ]; then
  after=$(linked < "${FILE}") || after=0
  echo "linked players: ${before} -> ${after}"
  if [ $((after * 100)) -lt $((before * ${MIN_KEPT:-98})) ]; then
    echo "::error ::too few links, the last pushed file stays"
    git checkout -q -- "${FILE}"; RC=1
  fi
fi

source scripts/_git_commit.sh
# The season is the subject's only number, twice, as the dispatch path expects (see daily_ncaa_baseball_capture.sh).
sdv_commit_push "feat(ncaa): season ${SEASON} player links to ESPN" \
  "${FILE}" "ncaa/xwalk/espn_game_athletes/${SEASON}" || RC=1
echo "[$(date '+%F %T')] player links done EXIT=${RC}"
exit "$RC"
