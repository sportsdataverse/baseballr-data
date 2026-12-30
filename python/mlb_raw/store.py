"""Where a season's saved ``feed/live`` files are.

Every finished season since 1988 is kept in ``sportsdataverse/baseballr-mlb-raw``, which saves the season being played
too, a week after each game. The nightly capture still writes its games here, to ``mlb/raw/{season}/``, for the parse
that follows it, but that folder is a working copy: it is not committed. With ``SDV_MLB_RAW_ROOT`` set to a
baseballr-mlb-raw checkout's ``mlb/raw`` both places are read, and a game held in both is read once, from here.
"""

from __future__ import annotations

import pathlib

from mlb_model_publish.raw_store import store_root


def local_path(root: pathlib.Path, season: int, game_pk: int) -> pathlib.Path:
    return root / "mlb" / "raw" / str(season) / f"{game_pk}.json.gz"


def season_files(root: pathlib.Path, season: int) -> "dict[int, pathlib.Path]":
    """``{game_pk: file}`` for every saved game of a season, in file name order."""
    folders = [root / "mlb" / "raw" / str(season)]
    if (store := store_root()) is not None:
        folders.insert(0, store / "statsapi" / str(season))
    found = {int(f.name.split(".")[0]): f for d in folders for f in d.glob("*.json.gz")}
    return dict(sorted(found.items(), key=lambda kv: str(kv[0])))
