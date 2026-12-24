"""Mark the pitches MLB.com fills in for games whose pitches it does not have.

In part of 1988-1999 the feed sends the fewest pitches each result needs: one ball in play, three
strikes (almost always all swinging), four balls. MLB.com does not say so; this is our reading. It
matches Retrosheet, which has no pitches recorded in the same places: of the regular-season plate
appearances marked here, 99.7% have none there, and 97.6% of those with none there are marked.

Two rules, never applied after 1999:

* A run of ``MIN_RUN`` such plate appearances in a game. One is ordinary, a long run is not: from
  2000 on the longest in any game is 8.
* In 1999, a game's extra innings when every plate appearance in them looks like that. That season
  Retrosheet has no pitches from the 10th inning on in 190 of 191 games, about a third of them too
  short for the first rule.

``False`` means not found by these rules, not proven real. A plate appearance without a pitch row,
such as a runner caught stealing to end an inning, does not break a run.
"""

from __future__ import annotations

import polars as pl

LAST_SEASON = 1999
MIN_RUN = 10
# A plate appearance's call codes, in order. X, D and E are a ball in play (out, no out, run).
PLACEHOLDER = ["X", "D", "E", "SSS", "BBBB"]
# Intentional walks and hit batters: marked with the plate appearances around them, never counted.
EITHER = ["IIII", "H"]


def add_is_placeholder(pitches: pl.DataFrame, season: int, plays: pl.DataFrame) -> pl.DataFrame:
    """Add ``is_placeholder`` as the last column. Rows, order and other columns do not change.

    ``plays`` is the same season's plays, for the inning of each plate appearance.
    """
    if season > LAST_SEASON or pitches.is_empty():
        return pitches.with_columns(is_placeholder=pl.lit(False))
    key, run = ["game_pk", "at_bat_index"], ["game_pk", "run"]
    codes = pl.col("codes")
    looks = (
        pitches.sort(*key, "pitch_number")
        .group_by(key, maintain_order=True)
        .agg(codes=pl.col("call_code").fill_null("?").str.join(""))
        .with_columns(
            plain=codes.is_in(PLACEHOLDER), real=codes.is_in(PLACEHOLDER + EITHER) == False
        )
    )
    runs = (
        looks.with_columns(run=pl.col("real").cum_sum().over("game_pk"))
        .filter(pl.col("real") == False)
        .with_columns(at=pl.when(pl.col("plain") == True).then("at_bat_index"))
        .filter(
            pl.col("plain").sum().over(run) >= MIN_RUN,
            pl.col("at_bat_index").is_between(
                pl.col("at").min().over(run), pl.col("at").max().over(run)
            ),
        )
        .select(key)
    )
    extra = (
        looks.join(plays.select(*key, "inning"), on=key)
        .filter(pl.lit(season == 1999), pl.col("inning") >= 10)
        .filter(pl.col("real").any().over("game_pk") == False)
        .select(key)
    )
    marked = pl.concat([runs, extra]).unique().with_columns(is_placeholder=pl.lit(True))
    return pitches.join(marked, on=key, how="left", maintain_order="left").with_columns(
        pl.col("is_placeholder").fill_null(False)
    )
