#!/usr/bin/env bash
# User-run launcher (stage 08): NCAA<->ESPN player crosswalk ->
# ncaa/xwalk/espn_athlete_id/{season}.json. OFFLINE for the NCAA transport; asks ESPN for the
# summary of each matched game with play-by-play, one a second, and keeps its player list in
# ncaa/xwalk/espn_game_athletes/{season}/ -- re-runs ask only for what is missing.
#   ./scripts/run_08_player_xwalk_build.sh --season 2026
#   ./scripts/run_08_player_xwalk_build.sh --season 2026 --no-fetch   # match what is on disk
#   watch:  tail -f logs/player_xwalk_<ts>.log
set -uo pipefail
OFFLINE=1 source "$(dirname "$0")/_env.sh"
# site.api.espn.com answers 403 to datacenter addresses; sdv-py then asks its twin host, which answers.
# If both refuse, it tries one ProxyBonanza address (flat rate; credentials from .Renviron). The leg
# after that, Decodo, bills per GB, and a season is over 1,000 summaries of 600 KB: its variables are
# dropped so that leg is never taken.
unset DECODO_USER_NAME DECODO_PASSWORD
RENV="${HOME}/.Renviron"; [ -f "$RENV" ] || RENV="${HOME}/Documents/.Renviron"
for v in PROXY_KEY PROXY_PKG; do
  if [ -z "${!v:-}" ]; then
    val="$(grep -E "^${v}=" "$RENV" 2>/dev/null | head -1 | cut -d= -f2- | tr -d "\"'\r")"
    [ -n "$val" ] && export "${v}=${val}"
  fi
done
export SDV_PY_ESPN_PROXY=1
# A refused request is retried 3 times, not sdv-py's 15: the stage stops after 5 failed games.
export SDV_PY_HTTP_RETRIES="${SDV_PY_HTTP_RETRIES:-3}"
run_stage player_xwalk python/ncaa_baseball_08_player_xwalk_build.py "$@"
