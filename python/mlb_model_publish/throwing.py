"""Catcher throwing from the same Savant pitches as framing plus StatsAPI runner events."""

from __future__ import annotations

import gzip
import json
import os
import time
from pathlib import Path

import polars as pl

from .builders import REPO_TREE
from .raw_store import stored_feed_path


def _is_final(feed: dict) -> bool:
    return feed.get("gameData", {}).get("status", {}).get("abstractGameState") == "Final"


def _feeds(games, season: int, root: Path | None):
    """Stored feeds, the raw store's first. An explicit root is strictly offline, missing games included."""
    for pk in games:
        path = (root if root is not None else REPO_TREE / "raw") / str(season) / f"{pk}.json.gz"
        if root is None:
            path = stored_feed_path(season, pk) or path
        feed = {}
        if path.is_file() or root is not None:
            with gzip.open(path, "rt", encoding="utf-8") as f:
                feed = json.load(f)
        if root is None and not _is_final(feed):
            # The archive can be absent or still hold the pregame snapshot.
            from sportsdataverse.mlb.mlb_api_extra import mlb_pbp_live

            time.sleep(float(os.environ.get("SDV_MLB_STATSAPI_SLEEP", "0.2")))
            feed = mlb_pbp_live(pk)
        plays = feed.get("liveData", {}).get("plays", {}).get("allPlays")
        if feed.get("gamePk") != pk or not plays or not _is_final(feed):
            raise ValueError(f"Incomplete or mismatched StatsAPI feed for game {pk}")
        yield pk, feed


def throwing_attempts(pitches: pl.DataFrame, season: int, *, root: Path | None = None):
    """Extract once for the regular season and playoffs, keyed by Savant game type."""
    from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_statsapi

    games = (
        pitches.filter(pl.col("game_type").is_in(["R", "F", "D", "L", "W"]))
        .select(pl.col("game_pk").cast(pl.Int64), "game_type")
        .unique()
        .sort("game_pk")
    )
    if games["game_pk"].null_count() or games["game_pk"].n_unique() != games.height:
        raise ValueError(f"{season}: each game must have one ID and game type")
    feeds = _feeds(games["game_pk"].to_list(), season, root)
    attempts = sb_attempts_from_statsapi(feeds, pitches)
    return attempts.filter("catcher_throw").join(games, on="game_pk", validate="m:1")


def throwing_table(attempts: pl.DataFrame, *, season_type: str) -> pl.DataFrame:
    """Score both phases against the regular season's caught-stealing rates per base."""
    from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
    from sportsdataverse.mlb.mlb_run_values import RUN_VALUES

    regular = attempts.filter(pl.col("game_type") == "R")
    if regular.is_empty():
        raise ValueError("No regular-season attempts for catcher throwing")
    if season_type == "regular":
        table = mlb_catcher_throwing(regular)
    elif season_type == "postseason":
        # The sdv-py scorer fits its input. Do not fit a new rate on a few playoff games.
        caught = (pl.col("outcome") == "caught").cast(pl.Int64)
        rates = regular.group_by("base").agg(caught.mean().alias("expected"))
        post = attempts.filter(pl.col("game_type").is_in(["F", "D", "L", "W"]))
        scored = post.join(rates, on="base", how="left", validate="m:1")
        if scored["expected"].null_count():
            raise ValueError("No regular-season baseline for a postseason base")
        table = (
            scored.group_by("catcher_id")
            .agg(
                pl.len().alias("attempts"),
                (caught - pl.col("expected")).sum().alias("cs_above_expected"),
            )
            .with_columns(
                (pl.col("cs_above_expected") * abs(RUN_VALUES["cs"] - RUN_VALUES["sb"])).alias(
                    "throwing_runs"
                )
            )
        )
    else:
        raise ValueError(f"Unknown season type {season_type}")
    return table.with_columns(pl.col("attempts").cast(pl.Int64)).sort(
        ["throwing_runs", "catcher_id"], descending=[True, False]
    )
