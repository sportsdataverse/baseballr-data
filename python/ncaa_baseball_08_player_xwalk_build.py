"""Stage 08 -- player_xwalk: NCAA <-> ESPN players -> ``ncaa/xwalk/espn_athlete_id/{season}.json``.

Thin shim over :func:`ncaa_pbp.player_xwalk.main`: the stage-05 rosters against the players ESPN's
game summaries name (kept per game in ``ncaa/xwalk/espn_game_athletes/{season}/`` -- re-runs never
re-hit ESPN), matched inside one ESPN team by sdv-py's player matcher.
"""

from __future__ import annotations

import sys

from ncaa_pbp import player_xwalk


def main(argv: "list[str] | None" = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    return player_xwalk.main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
