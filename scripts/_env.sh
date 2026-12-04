#!/usr/bin/env bash
# Shared env for the run_NN_*.sh launchers -- `source` it, never run it.
# (Mirrors ncaa-mfb-football-raw/scripts/_env.sh.)
#
# Sets: ROOT (repo root, cwd), PY (this repo's locked .venv, via _venv.sh), PYTHONPATH,
# PYTHONUNBUFFERED/PYTHONIOENCODING, and -- for ONLINE stages -- NCAA_PROXY_POOL
# (respected if already set; else built from the .Renviron Decodo creds).
# Pass OFFLINE=1 before sourcing to skip the transport block entirely.
#
# Usage inside a launcher:
#   source "$(dirname "$0")/_env.sh"            # online stage
#   OFFLINE=1 source "$(dirname "$0")/_env.sh"  # offline stage
#   run_stage <log-prefix> python/<shim>.py "$@"
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1   # -> baseballr-data repo root
ROOT="$(pwd)"
# stats.ncaa.org page cache: inside this repo on the data volume, as the hoops raw repos do. Unset, sdv-py
# defaults to ~/.sportsdataverse/ncaa_cache on the ROOT disk, where it grew to 45 GB (2026-11-03).
export SDV_PY_NCAA_CACHE_DIR="${SDV_PY_NCAA_CACHE_DIR:-${ROOT}/.ncaa_fetch_cache}"

# Python: this repo's own locked .venv (uv.lock pins sportsdataverse), never a sibling checkout.
. "${ROOT}/scripts/_venv.sh" || exit 1

if [ -n "${OFFLINE:-}" ]; then
  echo "offline stage: no proxy / transport needed"
elif [ -n "${NCAA_PROXY_POOL:-}" ]; then
  echo "transport: NCAA_PROXY_POOL already set (creds hidden)"
else
  # Fallback: US residential sticky pool (Decodo). Creds from .Renviron (call time only).
  RENV="${HOME}/.Renviron"; [ -f "$RENV" ] || RENV="${HOME}/Documents/.Renviron"
  getcred() { grep -E "^$1=" "$RENV" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d '\r'; }
  DECODO_USER="$(getcred DECODO_USER_NAME)"; DECODO_PASS="$(getcred DECODO_PASSWORD)"
  if [ -n "${DECODO_USER}" ] && [ -n "${DECODO_PASS}" ]; then
    pool=""
    # 200 ports, as run_backfill_all.sh: a port keeps one exit IP for minutes, so a small ring re-hits
    # an IP Akamai just denied.
    for p in $(seq 10001 10200); do
      pool="${pool}${pool:+,}http://${DECODO_USER}:${DECODO_PASS}@us.decodo.com:${p}"
    done
    export NCAA_PROXY_POOL="${pool}"
    echo "proxy pool: 200 US residential sticky sessions (creds hidden)"
  else
    echo "WARNING: NCAA_PROXY_POOL unset and no Decodo creds in ${RENV}" >&2
  fi
fi

export PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8

# run_stage <log-prefix> <python-entrypoint> [args...]
# Tees to logs/<prefix>_<ts>.log and propagates the PYTHON exit code -- `$?`
# after a pipe is tee's status, and a bare trailing `echo` would mask a ban
# hard-stop as success.
run_stage() {
  local prefix="$1" entry="$2"; shift 2
  mkdir -p logs
  local log="logs/${prefix}_$(date +%Y%m%d_%H%M%S).log"
  echo "log -> ${log}  (watch: tail -f ${log})"
  "${PY}" "${entry}" "$@" 2>&1 | tee -a "${log}"
  local rc=${PIPESTATUS[0]}
  echo "EXIT=${rc}" | tee -a "${log}"
  return "${rc}"
}
