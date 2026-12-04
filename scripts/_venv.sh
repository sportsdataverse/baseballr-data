# shellcheck shell=bash
# Sourced (not executed) by every scripts/*.sh launcher: picks THIS repo's own
# locked .venv (uv.lock pins sportsdataverse) instead of a sibling sdv-py checkout.
#   . scripts/_venv.sh || exit 1      # it finds the repo from its own path, so cwd does not matter
# Sets ROOT and PY and exports PYTHONPATH. An inherited PY is used as-is, unchecked (warned).
#
# The venv is synced (uv sync --frozen --all-extras --all-groups) when it is missing or was not synced from this exact
# uv.lock (a stamp holds the lock's sha256), and only while no other launcher of this repo runs
# from it: where flock exists, every launcher holds a shared lock on fd 5 for its whole life and
# a sync needs the exclusive one, so a running job never has its packages swapped underneath it.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Set, never append: an inherited entry pointing at an sdv-py checkout would
# shadow the locked sportsdataverse in the venv
# (and would fool the commit checks below, which import it too).
export PYTHONPATH="$ROOT/python"
_sdv_commit() {
  "$1" -c '
import json, importlib.metadata as m
try:
    print(json.loads(m.distribution("sportsdataverse").read_text("direct_url.json"))["vcs_info"]["commit_id"])
except Exception:
    print("unknown")
' 2>/dev/null
}
_sdv_pick() {
  # Git Bash on Windows = .venv/Scripts, Linux/droplet = .venv/bin
  if [ -x "$ROOT/.venv/Scripts/python.exe" ]; then PY="$ROOT/.venv/Scripts/python.exe"
  else PY="$ROOT/.venv/bin/python"; fi
}
if [ -n "${PY:-}" ]; then
  echo "PY override: $PY (uv.lock not checked)" >&2
else
  _sdv_pick
  _sdv_stamp="$ROOT/.venv/.sdv-lock.sha256"
  _sdv_want=$(sha256sum "$ROOT/uv.lock" 2>/dev/null | cut -d' ' -f1)
  _sdv_ok() { [ -x "$PY" ] && [ -n "$_sdv_want" ] && [ "$(cat "$_sdv_stamp" 2>/dev/null)" = "$_sdv_want" ]; }
  _sdv_lk=0
  if command -v flock >/dev/null 2>&1; then
    exec 5>"/tmp/sdv_venv_$(printf %s "$ROOT" | sha256sum | cut -c1-16).lock" && _sdv_lk=1
  fi
  if ! _sdv_ok; then
    if [ "$_sdv_lk" = 1 ] && ! flock -xn 5; then
      flock -s -w 900 5   # another launcher may be syncing it right now: wait for that, then re-check
      _sdv_pick
      if ! _sdv_ok; then
        echo "::error ::$ROOT/.venv is not synced from uv.lock and another job runs from it; refusing" >&2
        return 1 2>/dev/null || exit 1
      fi
    else
      echo "venv missing or not synced from this uv.lock: uv sync --frozen --all-extras --all-groups in $ROOT" >&2
      if ! (cd "$ROOT" && PATH="$HOME/.local/bin:$PATH" uv sync --frozen --inexact --all-extras --all-groups -q 5>&-); then
        echo "::error ::uv sync --frozen --all-extras --all-groups failed in $ROOT; refusing to run" >&2
        return 1 2>/dev/null || exit 1
      fi
      printf '%s\n' "$_sdv_want" > "$_sdv_stamp"
      _sdv_pick
    fi
  fi
  if [ "$_sdv_lk" = 1 ]; then flock -s 5; fi   # held (shared) until this launcher and its children exit
  # Belt and braces: the venv's sportsdataverse is the one git commit the lock pins, if it pins one.
  _sdv_pin=$(grep -oE 'sportsdataverse-py[^"#]*#[0-9a-f]{40}' "$ROOT/uv.lock" 2>/dev/null | sed 's/.*#//' | sort -u)
  if [ "$(printf '%s\n' "$_sdv_pin" | grep -c .)" = 1 ] && [ "$(_sdv_commit "$PY")" != "$_sdv_pin" ]; then
    echo "::error ::$PY is not at the locked sdv-py $_sdv_pin; refusing to run" >&2
    return 1 2>/dev/null || exit 1
  fi
fi
if [ -d "$PY" ] || ! command -v "$PY" >/dev/null 2>&1; then
  echo "::error ::no interpreter at $PY: create it with 'uv sync --frozen --all-extras --all-groups' in $ROOT" >&2
  return 1 2>/dev/null || exit 1
fi
echo "sdv-py $(_sdv_commit "$PY")"
