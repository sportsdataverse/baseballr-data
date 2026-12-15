"""Stage 07 -- Baseball Savant leaderboards -> committed per-board-season parquet.

Thin shim over :func:`mlb_raw.savant_leaderboards.main` (capture) and
:func:`mlb_raw.savant_leaderboards_publish.main` (gate / publish) -- durable
logic lives in the package, per the placement rule (numbered file = a runnable
stage with a CLI). The first argument picks the step; capture is the default.

  python python/mlb_07_savant_leaderboards.py [capture] --boards all
  python python/mlb_07_savant_leaderboards.py gate
  python python/mlb_07_savant_leaderboards.py publish --dry-run | --publish
"""

from __future__ import annotations

import sys

from mlb_raw import savant_leaderboards, savant_leaderboards_publish


def main(argv: "list[str] | None" = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    step = args.pop(0) if args and args[0] in ("capture", "gate", "publish") else "capture"
    if step == "capture":
        return savant_leaderboards.main(args)
    return savant_leaderboards_publish.main([step, *args])


if __name__ == "__main__":
    raise SystemExit(main())
