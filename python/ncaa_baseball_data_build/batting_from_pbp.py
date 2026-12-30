"""Batting lines added up from the plays, for the seasons whose box page has no stat columns.

The stats.ncaa.org box pages of 2013 and 2015-2023 list each game's players but no numbers, so
``ncaa_baseball_player_stats`` is empty of stats there. The plays name the batter, which is enough
for a batting line. They name no pitcher and no fielder, so only batting can be rebuilt.

These are NOT official statistics. A play's batter is written many ways (``SMITH``, ``Smith, J``,
``J. Smith``), so a line is kept only when the name fits exactly one listed player of that team in
that game; a batter who fits nobody, or two teammates, gets no row.
"""

from __future__ import annotations

import polars as pl

from ncaa_baseball_data_build._logging import get_logger

log = get_logger()

#: Seasons whose ``player_stats`` pages carry no stat columns.
SEASONS = (2013, *range(2015, 2024))

HITS = ("single", "double", "triple", "home_run")
#: ``play_type`` values that end a plate appearance.
PLATE_APPEARANCES = (
    *HITS,
    *(
        "strikeout",
        "groundout",
        "flyout",
        "popup",
        "lineout",
        "foulout",
        "fielders_choice",
    ),
    *("double_play", "reached_on_error", "walk", "hit_by_pitch"),
)
STATS = (
    "pa",
    "ab",
    "r",
    "h",
    "2b",
    "3b",
    "hr",
    "rbi",
    "bb",
    "hbp",
    "k",
    "sf",
    "sh",
    "sb",
    "cs",
)
PLAYER = ("team_id", "number", "name", "position")
SUFFIX = r"(jr|sr|ii|iii|iv)\.?$"


def _fold(name: pl.Expr) -> pl.Expr:
    name = name.cast(pl.String).str.normalize("NFKD").str.replace_all(r"\p{M}", "")
    name = name.str.to_lowercase().str.strip_chars()
    # Some 2021 pages write Ellison Hanna II as "II,E Hanna".
    name = name.str.replace(r"^(?:jr|sr|ii|iii|iv)\.?\s*,\s*", "")
    return name.str.replace(r"[\s,]+" + SUFFIX, "")


def _last_words(name: pl.Expr) -> pl.Expr:
    name = _fold(name)
    last = (
        pl.when(name.str.contains(","))
        .then(name.str.extract(r"^([^,]+)"))
        .otherwise(pl.coalesce(name.str.extract(r"^\S+\s+(.+)$"), name))
    )
    return last.str.replace(r"\s" + SUFFIX, "")


def surname(name: pl.Expr) -> pl.Expr:
    """``Leonard, B.`` / ``B. Leonard`` / ``Brooks Leonard`` / ``LEONARD`` -> ``leonard``."""
    return _last_words(name).str.replace_all(r"[^a-z]", "").replace("", None)


def surnames(name: pl.Expr) -> pl.Expr:
    """Every surname a listed name may be written as: ``Jake Henry Williams`` -> ``henrywilliams``, ``williams``."""
    words = _last_words(name).str.split(" ")
    parts = [words.list.slice(i).list.join("").str.replace_all(r"[^a-z]", "") for i in range(4)]
    return pl.concat_list(parts).list.unique(maintain_order=True)


def initial(name: pl.Expr) -> pl.Expr:
    """First letter of the first name, null when the text gives only a last name."""
    name = _fold(name)
    return (
        pl.when(name.str.contains(","))
        .then(name.str.extract(r",\s*([a-z])"))
        .otherwise(name.str.extract(r"^([a-z])\S*\s+\S"))
    )


def listed_players(player_stats: pl.DataFrame) -> pl.DataFrame:
    """Each player a game's box page lists, once, with the school name the plays use."""
    # `team` is there from sportsdataverse-py #2036 on, when an opponent outside the NCAA stopped having a team_id
    side = ["contest_id", "team" if "team" in player_stats.columns else "team_id"]
    total = pl.col("position").is_null() & pl.col("number").is_null()
    school = player_stats.filter(total).select(*side, school="name").unique(side, keep="first")
    return (
        player_stats.filter(~total)
        .unique([*side, "number", "name"], keep="first", maintain_order=True)
        .join(school, on=side)
        .select("contest_id", *PLAYER, team="school")
        .with_columns(last=surnames(pl.col("name")), first=initial(pl.col("name")))
        .explode("last", empty_as_null=False)
        .filter(pl.col("last") != "")
    )


def match_names(written: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    """``(contest_id, team, wrote)`` -> the one listed player it fits; other names are left out."""
    key = ["contest_id", "team", "wrote"]
    fits = (
        written.unique(key)
        .with_columns(last=surname(pl.col("wrote")), wrote_first=initial(pl.col("wrote")))
        .join(players, on=["contest_id", "team", "last"])
        .with_columns(n=pl.len().over(key))
        .filter((pl.col("n") == 1) | (pl.col("wrote_first") == pl.col("first")))
        .with_columns(n=pl.len().over(key))
    )
    return fits.filter(pl.col("n") == 1).select(*key, *PLAYER)


def batting_from_pbp(plays: pl.DataFrame, player_stats: pl.DataFrame) -> pl.DataFrame:
    """One row per listed player with a batting play in the game.

    Args:
        plays: An ``ncaa_baseball_pbp`` season, labeled by the current parser.
        player_stats: The same season of ``ncaa_baseball_player_stats``; only its names are used.

    Returns:
        ``contest_id``, ``game_date``, ``team``, :data:`PLAYER` and :data:`STATS`.
    """
    kind, sac = pl.col("play_type"), pl.col("sac_type").fill_null("")
    text = pl.col("description").fill_null("")
    # the parser leaves this one an "out"; a bare "out at first" is as often a runner's, so it stays out
    interference = (kind == "out") & text.str.contains(r"\bout on batter's interference\b")
    pa = kind.is_in(PLATE_APPEARANCES) | interference
    count = {
        "pa": pa,
        "ab": pa & ~kind.is_in(["walk", "hit_by_pitch"]) & (sac == ""),
        "h": kind.is_in(HITS),
        "2b": kind == "double",
        "3b": kind == "triple",
        "hr": kind == "home_run",
        "bb": kind == "walk",
        "hbp": kind == "hit_by_pitch",
        "k": kind == "strikeout",
        "sf": sac.str.contains("(?i)fly|sf"),
        "sh": sac.str.contains("(?i)bunt|sac_hit|sh"),
        "sb": kind == "stolen_base",
        "cs": kind.is_in(["out", "caught_stealing"]) & text.str.contains("caught stealing"),
    }
    game = ["contest_id", "team"]
    p = plays.rename({"batting": "team"}).filter(pl.col("team").is_not_null())
    batted = p.select(
        *game,
        wrote="batter",
        rbi=pl.col("rbi").fill_null(0),
        **{k: v.fill_null(False).cast(pl.Int64) for k, v in count.items()},
    ).drop_nulls("wrote")
    scored = (
        p.select(*game, wrote="scoring_runners")
        .explode("wrote", empty_as_null=False)
        .drop_nulls("wrote")
        .with_columns(r=pl.lit(1, dtype=pl.Int64))
    )
    lines = pl.concat([batted, scored], how="diagonal")
    players = listed_players(player_stats)
    names = match_names(lines.select(*game, "wrote"), players)
    out = (
        lines.join(names, on=[*game, "wrote"])
        .group_by(*game, *PLAYER)
        .agg(pl.col(s).sum().cast(pl.Int64) for s in STATS)
        .join(
            plays.select("contest_id", "game_date").unique("contest_id"),
            on="contest_id",
        )
        .select("contest_id", "game_date", "team", *PLAYER, *STATS)
        .sort("contest_id", "team_id", "number", "name", nulls_last=True)
    )
    lost = batted.filter(pl.col("pa") == 1).join(names, on=[*game, "wrote"], how="anti").height
    log.info(
        "batting from plays: %d lines in %d of %d games; %d of %d plate appearances fit no one player",
        out.height,
        out.get_column("contest_id").n_unique(),
        player_stats.get_column("contest_id").n_unique(),
        lost,
        int(batted.get_column("pa").sum()),
    )
    return out
