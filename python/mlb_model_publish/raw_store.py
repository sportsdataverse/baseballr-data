"""Read finished seasons from a local checkout of ``sportsdataverse/baseballr-mlb-raw``.

The model builds pull a season live by default: about 55 minutes of Savant searches and
2,430 Stats API requests. The raw store already holds both feeds for every regular-season
and postseason game, so with ``SDV_MLB_RAW_ROOT`` set to that checkout's ``mlb/raw`` folder
a finished season's pitches, plays and feeds come from the stored files instead.

A season is read from the store only once its manifest is complete: a World Series game is
listed and every game that was not cancelled is Final with both files. Until then (every
in-season run: nothing captures into that repo nightly) the caller pulls live as before.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import os
from pathlib import Path

import polars as pl

ENV = "SDV_MLB_RAW_ROOT"

#: Regular season, then wild card, division series, championship series, World Series: the
#: game types the store captures and the only ones a published table is built from. A live
#: pull also holds spring training, exhibitions and the All-Star Game, which every builder drops.
POSTSEASON = ("F", "D", "L", "W")
GAME_TYPES = ("R", *POSTSEASON)

#: Games parsed together, about one of the live search's seven-day windows. Savant's CSV has
#: no types, so columns are typed per batch and widened by the concat, as the live pull does.
SAVANT_BATCH = 95


def store_root() -> Path | None:
    """``$SDV_MLB_RAW_ROOT``, or None when it is unset. A path without manifests is an error."""
    value = os.environ.get(ENV)
    if not value:
        return None
    root = Path(value)
    if not (root / "manifest").is_dir():
        raise FileNotFoundError(
            f"{ENV}={value} is not a baseballr-mlb-raw mlb/raw folder: no manifest/"
        )
    return root


def finished_games(root: Path, season: int) -> list[dict] | None:
    """The season's played games from its manifest, or None while the season is not complete."""
    path = root / "manifest" / f"{season}.csv"
    if not path.is_file():
        return None
    with open(path, newline="", encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if r["game_type"] in GAME_TYPES]
    games = [r for r in rows if r["status_code"] != "C"]
    complete = any(r["game_type"] == "W" for r in games) and all(
        r["status_code"] == "F" and r["statsapi_path"] and r["savant_path"] for r in games
    )
    return games if complete else None


def _read(root: Path, game: dict, kind: str) -> str:
    """One stored file as text, checked against the manifest's sha256."""
    data = (root / game[f"{kind}_path"]).read_bytes()
    if hashlib.sha256(data).hexdigest() != game[f"{kind}_sha256"]:
        raise ValueError(f"{game[f'{kind}_path']} does not match its manifest sha256")
    return gzip.decompress(data).decode("utf-8-sig")


def season_pitches(season: int) -> pl.DataFrame | None:
    """Every regular-season and postseason pitch of a finished season, typed as a live pull.

    ``player_name`` is left out: the stored files are Savant's per-game export, which names
    the pitcher there, while the live batter search names the batter. No model reads it.
    """
    root = store_root()
    games = finished_games(root, season) if root else None
    if games is None:
        return None
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_search

    frames = []
    for start in range(0, len(games), SAVANT_BATCH):
        header, bodies = None, []
        for game in games[start : start + SAVANT_BATCH]:
            first, _, body = _read(root, game, "savant").partition("\n")
            if header is None:
                header = first.strip()
            elif first.strip() != header:
                raise ValueError(
                    f"{game['savant_path']}: its columns differ from the season's other files"
                )
            bodies.append(body if not body or body.endswith("\n") else body + "\n")
        frames.append(parse_mlb_statcast_search(f"{header}\n{''.join(bodies)}"))
    pitches = pl.concat(frames, how="diagonal_relaxed")
    expected = sum(int(g["savant_rows"]) for g in games)
    if pitches.height != expected:
        raise ValueError(
            f"{season}: {pitches.height} stored pitches, the manifest lists {expected}"
        )
    return pitches.drop("player_name")


def season_pbp(season: int, *, postseason: bool = False) -> pl.DataFrame | None:
    """A finished season's plays, as ``collect_statsapi_pbp`` returns them.

    The regular season's by default, its postseason's with ``postseason=True``.

    Adds ``scheduled_innings`` from each game's own linescore. The stored ``feed/live``
    payload carries the ``playByPlay`` endpoint's payload whole, under ``liveData.plays``.
    """
    root = store_root()
    games = finished_games(root, season) if root else None
    if games is None:
        return None
    from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_play_by_play

    frames = []
    for game in games:
        if (game["game_type"] in POSTSEASON) != postseason:
            continue
        live = json.loads(_read(root, game, "statsapi"))["liveData"]
        plays = parse_mlb_api_play_by_play(live["plays"])
        if plays.height == 0:
            raise ValueError(f"{game['statsapi_path']} holds no plays")
        frames.append(
            plays.with_columns(
                pl.lit(game["game_pk"]).alias("game_id"),
                pl.lit(live["linescore"]["scheduledInnings"], dtype=pl.Int64).alias(
                    "scheduled_innings"
                ),
            )
        )
    return pl.concat(frames, how="diagonal_relaxed")


def stored_feed_path(season: int, game_pk: int) -> Path | None:
    """Where the store keeps one game's ``feed/live``, or None without a store or that file."""
    root = store_root()
    path = root / "statsapi" / str(season) / f"{game_pk}.json.gz" if root else None
    return path if path is not None and path.is_file() else None
