"""Real per-tag compute wiring over the sdv-py MLB surface.

Each ``compute_*`` takes a season and returns ``{stem: DataFrame}``. The three
Savant-sourced tags (hitting / fielding / pitching) all read ONE shared
per-season pitch pull cached as parquet (:func:`load_season_pitches`) -- a
full-season Savant pull is ~55 minutes / ~700K rows, so it is paid once per
season, never once per model. The cache is also the backfill's resume
checkpoint. ``mlb_game_state`` is statsapi-sourced and independent of the
cache.

The builders inject these; hermetic tests stub them.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import polars as pl


def _cache_dir() -> Path:
    return Path(os.environ.get("SDV_MLB_STATCAST_CACHE", ".mlb_statcast_cache"))


def load_season_pitches(season: int, *, cache_dir=None) -> pl.DataFrame:
    """One full-season Savant pitch pull, cached as parquet.

    Uses ``pull_statcast_season`` (the helper the hitting models were fit
    under) so the published tables see the same data conventions as their
    oracle gates. With ``SDV_MLB_RAW_ROOT`` set, a finished season comes from
    the raw store instead (:mod:`mlb_model_publish.raw_store`).
    """
    cache = Path(cache_dir) if cache_dir else _cache_dir()
    cache.mkdir(parents=True, exist_ok=True)
    f = cache / f"statcast_{season}.parquet"
    if f.exists():
        return pl.read_parquet(f)
    from sportsdataverse.mlb.mlb_hitting_constants import pull_statcast_season

    from .raw_store import season_pitches

    pitches = season_pitches(season)
    if pitches is None:
        pitches = pull_statcast_season(season)
    assert isinstance(pitches, pl.DataFrame)
    if pitches.height > 0:
        pitches.write_parquet(f)
    return pitches


def has_postseason(pitches: pl.DataFrame) -> bool:
    """True when the pull holds postseason (``game_type`` F/D/L/W) pitches.

    The Savant tags publish a ``{stem}_postseason`` table beside each regular
    one, scored against the regular-season fit (sdv-py ``season_type=``). A
    season with no postseason rows yet (before October, or an in-progress
    pull) publishes no postseason stems rather than refusing as empty.
    """
    from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type

    return filter_season_type(pitches, "postseason").height > 0


def drop_empty_postseason(out: dict[str, pl.DataFrame], season: int) -> dict[str, pl.DataFrame]:
    """Drop postseason stems that came back empty, with a warning.

    Early in October a pull can hold postseason pitches before any of them
    qualify for a given table (no PA-ending row yet, say). ``build_tag``
    refuses an empty stem and would hold back the regular tables with it, so
    an empty postseason stem is not published this run. For a finished season
    an empty postseason table is a bug, not "too early", so it raises.
    """
    empty = sorted(k for k, v in out.items() if "_postseason" in k and v.height == 0)
    if empty:
        if season < date.today().year:
            raise ValueError(f"{season}: empty postseason table(s) for a finished season: {', '.join(empty)}")
        print(f"::warning::{season}: postseason table(s) not published yet (no rows): {', '.join(empty)}")
    return {k: v for k, v in out.items() if k not in empty}


def _pbp_cache_dir() -> Path:
    return Path(os.environ.get("SDV_MLB_STATSAPI_CACHE", ".mlb_statsapi_cache"))


def load_season_pbp(season: int, *, cache_dir=None, postseason: bool = False) -> pl.DataFrame:
    """One season's statsapi pbp (final games only), cached as parquet.

    Regular season by default; ``postseason=True`` pulls the wild card games through the World
    Series instead, into a cache file of its own. A season whose postseason has not begun gives
    an empty frame, which is not cached.

    The game_state analogue of :func:`load_season_pitches`: a season is
    ~2,430 games at ``SDV_MLB_STATSAPI_SLEEP`` pacing (default 0.2s/game), so
    the pull is paid once and the parquet doubles as the backfill's resume
    checkpoint. Same staleness contract as the Savant cache: delete an
    in-progress season's file to pick up new games.

    ``scheduled_innings`` is each game's scheduled length from the same schedule
    response (7 for most doubleheader games of 2020 and 2021); the pbp does not carry it.
    With ``SDV_MLB_RAW_ROOT`` set, a finished season comes from the raw store
    instead (:mod:`mlb_model_publish.raw_store`).
    """
    cache = Path(cache_dir) if cache_dir else _pbp_cache_dir()
    cache.mkdir(parents=True, exist_ok=True)
    f = cache / f"statsapi_pbp_{'postseason_' if postseason else ''}{season}.parquet"
    if f.exists():
        return pl.read_parquet(f)
    from .raw_store import POSTSEASON, season_pbp

    stored = season_pbp(season, postseason=postseason)
    if stored is not None:
        stored.write_parquet(f)
        return stored
    from sportsdataverse.mlb.mlb_api_extra import mlb_schedule
    from sportsdataverse.mlb.mlb_game_state_constants import collect_statsapi_pbp

    raw = mlb_schedule(season=season, game_type=",".join(POSTSEASON) if postseason else "R")
    # A suspended game is listed Final on both its start and its resume date
    # (448318 on 2016-07-23 and -24): pull it once, not once per listing.
    innings = {
        int(game["gamePk"]): game.get("scheduledInnings")
        for date_entry in (raw.get("dates") or [])
        for game in (date_entry.get("games") or [])
        if (game.get("status") or {}).get("codedGameState") == "F"
    }
    sleep = float(os.environ.get("SDV_MLB_STATSAPI_SLEEP", "0.2"))
    pbp = collect_statsapi_pbp(list(innings), sleep=sleep)
    if postseason:
        # the collector skips a game that answers without plays; in 30 to 50 games each one shows
        lost = {str(pk) for pk in innings} - set(pbp["game_id"])
        if lost:
            raise ValueError(f"{season}: no plays for finished postseason games {sorted(lost)}")
    if pbp.height > 0:
        length = pl.DataFrame(
            {"game_id": [str(pk) for pk in innings], "scheduled_innings": list(innings.values())},
            schema={"game_id": pl.Utf8, "scheduled_innings": pl.Int64},
        )
        pbp = pbp.join(length, on="game_id", how="left", maintain_order="left")
        pbp.write_parquet(f)
    return pbp


#: state-bucket key shared by the WE table and the leverage-index table.
_WE_KEY = [
    "inning_capped",
    "half",
    "base_state",
    "outs_start",
    "score_diff_bucket",
    "scheduled_innings",
]
#: ``inning_capped`` of every inning past the scheduled ones.
_EXTRA = 10

#: A state bucket with fewer than this many observations is flagged ``thin``.
#: DERIVED FROM OBSERVATION, not chosen: comparing each bucket's WE estimate
#: against the same bucket in the next season (every adjacent pair of full
#: seasons 2015-2026, 2020 excluded as the anomaly under test), mean |dWE| by
#: bucket size is .1260 (n<10), .0823 (10-25), .0586 (25-50), .0429 (50-100),
#: .0312 (100-200), .0296 (200+). Disagreement roughly doubles from the
#: large-bucket floor as size falls through 50, so that is where an estimate
#: stops being reusable across seasons. 2020's short season is the motivating
#: case: median bucket n=5 against 11 in every full season, and 93.1% of its
#: buckets thin against ~81.5% normally. The docs/models/game_state.qmd
#: writeup recomputes both tables on every render.
THIN_BUCKET_N = 50

#: First MLB regular season that opened every extra half-inning with a runner placed on 2nd:
#: 2020-2021 under that season's operating rules, 2022 under the March 2022 labor agreement,
#: permanent from 2023 (MLB glossary, "Automatic Runner",
#: https://www.mlb.com/glossary/rules/automatic-runner). Never used in the postseason, whose
#: games :func:`check_postseason_openings` checks instead.
AUTOMATIC_RUNNER_FIRST_SEASON = 2020
#: sdv-py ``pbp_base_out_states`` reads the automatic runner off these pbp columns. A frame
#: without them, or an sdv-py lock older than the seat, opens every extra half-inning
#: bases-empty without an error. The 2026-10 build was the second case (lock d192fe2d).
AUTOMATIC_RUNNER_COLUMNS = ("matchup_batter_id", "runners")


def check_automatic_runner(pbp: pl.DataFrame, states: pl.DataFrame, season: int) -> None:
    """Refuse a rule-era build in which an extra half-inning opens without its runner on 2nd.

    Checks the inputs first (the columns the seat is read from), then the output: in a rule
    season every half-inning past the game's scheduled length must start in ``_2_``/0, and a
    completed season must have some. The length is ``scheduled_innings``: 7 for most
    doubleheader games of 2020 and 2021, whose extras start in the 8th, and 9 where the pull
    does not carry it (:func:`game_results` refuses such a pull of those two seasons).

    Zero tolerance, on purpose: in the 2026-11-26 rebuild every half-inning from the 10th on
    opened on 2nd (2020-2026: 194, 600, 602, 554, 604, 602 and 570), and so did every one in the
    8th and 9th of a seven-inning game when all 26 that went past seven were read on 2026-12-26
    (24 in 2020, 40 in 2021). A miss means the input or the seat broke, not noise. If a real
    statsapi defect ever trips it, allowlist that game_id here with the reason; do not loosen it
    to a share.
    """
    if season < AUTOMATIC_RUNNER_FIRST_SEASON:
        return
    missing = [c for c in AUTOMATIC_RUNNER_COLUMNS if c not in pbp.columns]
    if missing:
        raise ValueError(
            f"{season}: pbp lacks {missing}; the extra-inning automatic runner cannot be seated"
        )
    half = ["game_id", "inning", "half"]
    extra = pl.col("inning") > 9
    if "scheduled_innings" in pbp.columns:
        length = pbp.group_by("game_id").agg(pl.col("scheduled_innings").max())
        states = states.join(length, on="game_id", how="left", maintain_order="left")
        extra = pl.col("inning") > pl.col("scheduled_innings").fill_null(9)
    opens = states.filter(
        extra & (pl.col("at_bat_index") == pl.col("at_bat_index").min().over(half))
    )
    # A full season has hundreds of extra half-innings; none means a broken or partial pull.
    # The current season can have none yet (early April), so only completed seasons count.
    if opens.height == 0 and season < date.today().year:
        raise ValueError(f"{season}: no extra half-innings found in a completed season")
    # outs_start is 0 on a half's first PA by construction in sdv-py; checked in case that moves
    empty = opens.filter(
        pl.col("base_state").ne_missing("_2_") | pl.col("outs_start").ne_missing(0)
    )
    if empty.height:
        raise ValueError(
            f"{season}: {empty.height} of {opens.height} extra half-innings open without the "
            f"automatic runner on 2nd, e.g. {empty.select(half).head(3).rows()}"
        )


def check_postseason_openings(states: pl.DataFrame, season: int) -> None:
    """Refuse a postseason build in which a half-inning opens with anyone on base.

    The postseason has never used the automatic runner. Win expectancy values a game's extra
    innings with him once a single extra half-inning is read as opening on 2nd, so a wrong
    reading of one play would move every extra inning of that game. All 8,628 half-innings of
    the 480 postseason games of 2015-2026 open empty.
    """
    half = ["game_id", "inning", "half"]
    opened = states.filter(
        (pl.col("at_bat_index") == pl.col("at_bat_index").min().over(half))
        & (pl.col("base_state").ne_missing("___") | pl.col("outs_start").ne_missing(0))
    )
    if opened.height:
        raise ValueError(
            f"{season}: {opened.height} postseason half-innings do not open with the bases empty "
            f"and nobody out, e.g. {opened.select(*half, 'base_state').head(3).rows()}"
        )


#: Seasons whose doubleheaders were scheduled for seven innings. Win expectancy needs the real
#: length there: read as nine, the last inning of 101 games in 2020 is valued as the 7th of nine.
SEVEN_INNING_SEASONS = (2020, 2021)


def game_results(pbp: pl.DataFrame, season: int) -> pl.DataFrame:
    """Final score per game, plus ``scheduled_innings`` where the pull carries it.

    Raises when a seven-inning season has games of unknown length: a cache file written
    before ``load_season_pbp`` kept the column, or a schedule that stopped sending it.
    """
    aggs = [
        pl.col("result_home_score").last().alias("home_score"),
        pl.col("result_away_score").last().alias("away_score"),
    ]
    if "scheduled_innings" in pbp.columns:
        aggs.append(pl.col("scheduled_innings").last())
    results = pbp.sort("game_id", "at_bat_index").group_by("game_id", maintain_order=True).agg(aggs)
    if season in SEVEN_INNING_SEASONS and (
        "scheduled_innings" not in results.columns or results["scheduled_innings"].null_count()
    ):
        raise ValueError(
            f"{season}: games without scheduled_innings (some were scheduled for seven); "
            "delete the cached statsapi_pbp file and pull the season again"
        )
    return results


#: How far a game's WPA may sum from its result (+0.5 home win, -0.5 home loss, 0 tie).
WPA_SUM_TOL = 1e-9


def check_wpa(wpa: pl.DataFrame, pbp: pl.DataFrame, states: pl.DataFrame, season: int) -> None:
    """Refuse a WPA table that is not one correct value per plate appearance.

    The files published up to December 2026 held each PA's value on the PA after it, on top of
    win expectancies read from thin buckets. Every game still summed to its result, so the sum
    check alone passed them. The check that fails them is on the play itself: a batting side
    gains more than half a win only when a run scores on the PA, and loses more than half a win
    only when the PA makes two outs or more. With the values on their own plays, 2015-2026 has
    866 swings that large and no exception; each published season had 131 to 196 exceptions.
    """
    key = ["game_id", "at_bat_index"]
    # One row per PA: the 2015-2019 assets shipped suspended games twice (NM-0371).
    repeated = wpa.filter(wpa.select(key).is_duplicated())
    if repeated.height:
        raise ValueError(
            f"{season}: mlb_wpa repeats {repeated.height} rows in games "
            f"{sorted(repeated['game_id'].unique().to_list())}"
        )
    if wpa.height != states.height or wpa.join(states, on=key, how="anti").height:
        raise ValueError(
            f"{season}: mlb_wpa has {wpa.height} rows for {states.height} plate appearances"
        )
    bad = wpa.filter(pl.col("wpa").is_null() | ~pl.col("wpa").is_finite())
    if bad.height:
        raise ValueError(
            f"{season}: {bad.height} mlb_wpa rows without a value, e.g. {bad.head(3).rows()}"
        )

    results = game_results(pbp, season)
    off = (
        wpa.group_by("game_id")
        .agg(pl.col("wpa").sum())
        .join(results, on="game_id", how="left")
        .filter(
            (pl.col("wpa") - (pl.col("home_score") - pl.col("away_score")).sign() * 0.5).abs()
            > WPA_SUM_TOL
        )
    )
    if off.height:
        raise ValueError(
            f"{season}: {off.height} games whose WPA does not sum to the result, "
            f"e.g. {off.select('game_id', 'wpa').head(3).rows()}"
        )

    plays = (
        pbp.select(
            "game_id",
            pl.col("about_at_bat_index").alias("at_bat_index"),
            pl.col("count_outs").alias("outs_end"),
            total=pl.col("result_home_score") + pl.col("result_away_score"),
        )
        .unique(key, keep="first", maintain_order=True)
        .sort(key)
        .with_columns(runs=pl.col("total") - pl.col("total").shift(1).over("game_id").fill_null(0))
    )
    swing = (
        wpa.join(states.select(*key, "half", "outs_start"), on=key)
        .join(plays, on=key)
        .with_columns(
            batting=pl.when(pl.col("half") == "top").then(-pl.col("wpa")).otherwise(pl.col("wpa")),
            outs=pl.col("outs_end") - pl.col("outs_start"),
        )
    )
    wrong = swing.filter(
        ((pl.col("batting") > 0.5) & (pl.col("runs") < 1))
        | ((pl.col("batting") < -0.5) & (pl.col("outs") < 2))
    )
    if wrong.height:
        raise ValueError(
            f"{season}: {wrong.height} plays swing more than half a win without a run scoring or two "
            f"outs, e.g. {wrong.select(*key, 'wpa', 'runs', 'outs').head(3).rows()}"
        )


#: Leverage-index sanity bands, written down on 2026-11-26 before the corrected estimator was
#: scored. The game's first PA (top 1st, bases empty, 0 out, tied) has a commonly published
#: leverage of about 0.86-0.9; the 2026-10 build put it at 0.41 because each PA was credited
#: with the swing of the PA before it.
LI_FIRST_PA_BAND = (0.75, 1.00)
#: Bottom of the 9th, tied, bases empty, 0 out must be at least this multiple of the first PA.
LI_LATE_OVER_FIRST_MIN = 1.5
#: The plate-appearance-weighted mean leverage is 1.0 by construction.
LI_MEAN_TOL = 1e-9
#: A regular season is over by this month/day; a later build of that season is a completed one.
REGULAR_SEASON_DONE = (10, 15)
#: The earliest first postseason game of 2015-2026 was on September 29 (2020 and 2026).
POSTSEASON_CAN_HAVE_BEGUN = (9, 29)


def check_leverage_index(li: pl.DataFrame, season: int) -> None:
    """Refuse a completed season's leverage table that fails the pre-registered sanity bands.

    ``li`` carries the WE-table key, ``leverage_index`` and the bucket count ``n``. A season still
    in progress is skipped: in early April its late, tied buckets hold a handful of PAs. The bands
    were set before the 2026-11-26 fix was scored and are never lowered to let a build through:
    a failure means the estimator or its input broke.
    """
    month, day = REGULAR_SEASON_DONE
    if date.today() < date(season, month, day):
        return
    mean = (li["leverage_index"] * li["n"]).sum() / li["n"].sum()
    if abs(mean - 1.0) > LI_MEAN_TOL:
        raise ValueError(f"{season}: PA-weighted mean leverage {mean:.12f} is not 1.0")

    def at(inning: int, half: str) -> float:
        row = li.filter(
            (pl.col("inning_capped") == inning)
            & (pl.col("scheduled_innings") == 9)
            & (pl.col("half") == half)
            & (pl.col("base_state") == "___")
            & (pl.col("outs_start") == 0)
            & (pl.col("score_diff_bucket") == 0)
        )
        if row.height != 1:
            raise ValueError(
                f"{season}: {row.height} {half} {inning} tied, bases-empty, 0-out leverage buckets"
            )
        return row["leverage_index"].item()

    first, late = at(1, "top"), at(9, "bottom")
    lo, hi = LI_FIRST_PA_BAND
    if not lo <= first <= hi:
        raise ValueError(f"{season}: first-PA leverage {first:.3f} outside [{lo}, {hi}]")
    if late < LI_LATE_OVER_FIRST_MIN * first:
        raise ValueError(
            f"{season}: bottom-9th tied leverage {late:.3f} < {LI_LATE_OVER_FIRST_MIN} x first PA {first:.3f}"
        )


#: Leverage reads WE from one table pooled over these regular seasons (and the building season,
#: if later). A single season's empirical WE is too noisy to difference: the game's first PA
#: moves WE by about 0.02, and a 1,650-PA bucket's WE carries about 0.012 of sampling error.
LI_POOL_FIRST_SEASON = 2015
LI_POOL_LAST_SEASON = 2026


def _published_we_table(season: int) -> pl.DataFrame:
    import io
    import urllib.request

    url = f"{_RELEASE_DL}/mlb_game_state/mlb_we_table_{season}.parquet"
    with urllib.request.urlopen(url, timeout=120) as r:
        return pl.read_parquet(io.BytesIO(r.read()))


def season_we_table(season: int, *, cache_dir=None) -> pl.DataFrame:
    """One season's WE table, built from its plays."""
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
    from sportsdataverse.mlb.mlb_win_expectancy import build_we_table

    pbp = load_season_pbp(season, cache_dir=cache_dir)
    states = pbp_base_out_states(pbp)
    check_automatic_runner(pbp, states, season)
    return build_we_table(states, game_results(pbp, season))


def pooled_we_table(season: int, we_table: pl.DataFrame, *, fetch=None) -> pl.DataFrame:
    """The WE table pooled over every regular season in the pool, for the leverage index only.

    Win counts come back exactly from each table, ``wins = home_win_exp * (n + 1) - 0.5`` (the
    Laplace-1 smoothing of ``build_we_table``), are summed per bucket and re-smoothed the same way.
    Extra innings are pooled only over seasons that opened them the way ``season`` did: with a
    runner on 2nd from 2020 on, empty before. ``season`` contributes ``we_table``, its fresh
    build, in place of its published copy; every other season is ``fetch(s)``, by default the
    published ``mlb_we_table_<s>``. A season that cannot be read raises, so the pool is never
    silently smaller than its definition, and so does one published before December 2026, whose
    ``inning_capped`` 9 mixes the 9th with extra innings: rebuild every season in one run then.
    """
    fetch = fetch or _published_we_table
    last = max(LI_POOL_LAST_SEASON, season)
    cols = [*_WE_KEY, "home_win_exp", "n"]
    runner = season >= AUTOMATIC_RUNNER_FIRST_SEASON
    tables = []
    for s in range(LI_POOL_FIRST_SEASON, last + 1):
        t = we_table if s == season else fetch(s)
        missing = [c for c in cols if c not in t.columns]
        if missing:
            raise ValueError(
                f"the WE table of {s} has no {missing}: build all of "
                f"{LI_POOL_FIRST_SEASON}:{last} in one run"
            )
        for k in _WE_KEY:
            assert t.schema[k] == we_table.schema[k], (k, t.schema[k], we_table.schema[k])
        if (s >= AUTOMATIC_RUNNER_FIRST_SEASON) != runner:
            t = t.filter(pl.col("inning_capped") < _EXTRA)
        tables.append(t.select(cols).with_columns(pl.col("n").cast(pl.Int64)))
    return (
        pl.concat(tables, how="vertical")
        .with_columns((pl.col("home_win_exp") * (pl.col("n") + 1) - 0.5).round(0).alias("wins"))
        .group_by(_WE_KEY)
        .agg(pl.col("wins").sum(), pl.col("n").sum())
        .with_columns(((pl.col("wins") + 0.5) / (pl.col("n") + 1)).alias("home_win_exp"))
        .select(*_WE_KEY, "home_win_exp", "n")
    )


def _season_wpa(pbp: pl.DataFrame, states: pl.DataFrame, season: int) -> pl.DataFrame:
    """One checked WPA value per plate appearance of ``pbp``."""
    from sportsdataverse.mlb.mlb_win_expectancy import (
        mlb_win_expectancy,
        mlb_win_probability_added,
    )

    # sdv-py ends each game with a "game over" row that carries the result and no WPA.
    wpa = mlb_win_probability_added(mlb_win_expectancy(pbp, game_results(pbp, season))).join(
        states.select("game_id", "at_bat_index"), on=["game_id", "at_bat_index"], how="semi"
    )
    check_wpa(wpa, pbp, states, season)
    return wpa


def postseason_wpa(season: int, *, cache_dir=None) -> pl.DataFrame | None:
    """WPA of the season's postseason games, or None before its postseason begins.

    Scored apart from the regular season, so that adding these games moves no regular-season
    value: the run distribution behind the win expectancies is counted from the plays it is given.
    """
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = load_season_pbp(season, cache_dir=cache_dir, postseason=True)
    if pbp.height == 0:
        # Every season since 2015 had postseason games by then. None after it is a broken pull,
        # and publishing it would take the postseason back out of the season's file.
        if date.today() >= date(season, *REGULAR_SEASON_DONE):
            raise ValueError(f"{season}: no postseason games found after the regular season")
        if date.today() >= date(season, *POSTSEASON_CAN_HAVE_BEGUN):
            print(f"::warning::{season}: mlb_wpa built without the postseason (no finished games)")
        return None
    states = pbp_base_out_states(pbp)
    check_postseason_openings(states, season)
    return _season_wpa(pbp, states, season)


def compute_game_state(season: int, *, cache_dir=None, fetch=None) -> dict[str, pl.DataFrame]:
    """RE24 matrix + WE state table + leverage index + per-play WE/WPA.

    Pulls the season's regular-season pbp ONCE (:func:`load_season_pbp`) and
    derives everything from it -- game results come from each game's terminal
    ``result_*_score``, so no second network surface is touched. ``mlb_wpa``
    also holds the postseason, from a pull of its own (:func:`postseason_wpa`);
    the other three tables are regular season only.

    The WE and leverage tables both carry the bucket count ``n`` and a
    ``thin`` flag (``n < THIN_BUCKET_N``) so a consumer can tell a
    well-estimated state from one backed by a handful of plate appearances --
    2020's short season was previously indistinguishable from a full one.
    ``fetch(season)`` gives the other seasons' WE tables to :func:`pooled_we_table`.
    """
    from sportsdataverse.mlb.mlb_run_expectancy import (
        mlb_run_expectancy_matrix,
        pbp_base_out_states,
    )
    from sportsdataverse.mlb.mlb_win_expectancy import build_we_table, leverage_index

    pbp = load_season_pbp(season, cache_dir=cache_dir)
    if pbp.height == 0:
        return {"mlb_re24_matrix": pl.DataFrame()}

    results = game_results(pbp, season)
    states = pbp_base_out_states(pbp)
    check_automatic_runner(pbp, states, season)
    we_table = build_we_table(states, results)
    wpa = _season_wpa(pbp, states, season)
    postseason = postseason_wpa(season, cache_dir=cache_dir)
    if postseason is not None:
        both = set(wpa["game_id"]) & set(postseason["game_id"])
        if both:
            raise ValueError(f"{season}: games {sorted(both)} are in both season types")
        wpa = pl.concat([wpa, postseason], how="vertical")
    matrix = mlb_run_expectancy_matrix(pbp=pbp)

    thin = (pl.col("n") < THIN_BUCKET_N).alias("thin")
    # Leverage index is per state bucket on the same key as the WE table, so
    # the bucket count + thin flag carry straight over -- a high-LI state
    # backed by 6 plate appearances must be readable as such.
    # pooled WE for the swing; n stays this season's own PA count per bucket
    li = leverage_index(
        states, pooled_we_table(season, we_table, fetch=fetch), results=results
    ).join(we_table.select(*_WE_KEY, "n"), on=_WE_KEY, how="left")
    # Both tables are built from the same `states` frame, so every leverage
    # bucket must find its count. A null here would silently produce a null
    # `thin` -- neither flagged nor cleared -- which is worse than either.
    assert li["n"].null_count() == 0, (
        f"{li['n'].null_count()} leverage buckets found no WE bucket count for {season}"
    )
    check_leverage_index(li, season)

    season_col = pl.lit(season, dtype=pl.Int64).alias("season")
    return {
        "mlb_re24_matrix": matrix.with_columns(season_col),
        "mlb_we_table": we_table.with_columns(thin, season_col),
        "mlb_leverage_index": li.with_columns(thin, season_col),
        "mlb_wpa": wpa.with_columns(season_col),
    }


_RELEASE_DL = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"


def bootstrap_history(season: int) -> pl.DataFrame | None:
    """Age-joined expected-stats history for ``season`` from the PUBLISHED assets.

    A single-season invocation (the daily current-season cron) has no
    in-process history accumulator, so without this the projection stem for
    the current season would never publish. Downloads the prior three
    seasons' ``mlb_expected_stats_{s}.parquet`` best-effort (missing seasons
    skip) and age-joins them -- no Savant pulls.
    """
    import io
    import urllib.request

    frames: list[pl.DataFrame] = []
    for s in (season - 3, season - 2, season - 1):
        url = f"{_RELEASE_DL}/mlb_hitting_models/mlb_expected_stats_{s}.parquet"
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                frames.append(pl.read_parquet(io.BytesIO(r.read())))
        except Exception:  # noqa: BLE001 -- missing season = skip, not fail
            continue
    if not frames:
        return None
    return age_join(pl.concat(frames, how="diagonal_relaxed"))


def compute_hitting(
    season: int, *, cache_dir=None, history: pl.DataFrame | None = None
) -> dict[str, pl.DataFrame]:
    """Expected stats + xHR + (history permitting) the batter projection.

    ``history`` is the AGE-JOINED concatenated ``mlb_expected_stats`` output of
    PRIOR seasons (the builder accumulates it season-ascending through
    :func:`age_join`) so the projection never re-pulls Savant for its training
    window. ``mlb_batter_projection``'s documented history contract requires
    the ``age`` column ("ages must already be present on a supplied history
    frame").
    """
    from sportsdataverse.mlb.mlb_batter_projection import mlb_batter_projection
    from sportsdataverse.mlb.mlb_expected_home_runs import mlb_expected_home_runs
    from sportsdataverse.mlb.mlb_expected_stats import mlb_expected_stats

    pitches = load_season_pitches(season, cache_dir=cache_dir)
    if pitches.height == 0:
        return {"mlb_expected_stats": pl.DataFrame()}

    puller = lambda start, end, **kw: pitches  # noqa: E731 -- injection seam
    start, end = f"{season}-01-01", f"{season}-12-01"
    season_col = pl.lit(season, dtype=pl.Int64).alias("season")
    xstats = mlb_expected_stats(start, end, puller=puller, season_type="regular").with_columns(
        season_col
    )
    # Publish-blocking SCALE gate (2026-09-01 incident): the rank-based oracle
    # gates are scale-blind, and mis-scaled seasons shipped with league-mean
    # "xwOBA" of .44-.73. An absolute band on the qualified league mean makes
    # that class un-shippable. Never widen a band to pass -- debug the build.
    #
    # The observed columns are REQUIRED, not optional: a missing-column skip
    # would silently disarm the half of this gate that catches an expected
    # stat drifting away from the outcome it is supposed to estimate.
    missing = {"woba", "ba"} - set(xstats.columns)
    if missing:
        raise ValueError(
            f"mlb_expected_stats is missing the observed columns {sorted(missing)} -- "
            "this builder requires an sdv-py carrying the observed wOBA/BA columns; "
            "re-lock with `uv lock --upgrade-package sportsdataverse`"
        )
    qualified = xstats.filter(pl.col("pa") >= 100)
    if qualified.height >= 50:
        mean_xwoba = float(qualified["xwoba"].mean())
        mean_xba = float(qualified["xba"].mean())
        mean_woba = float(qualified["woba"].mean())
        mean_ba = float(qualified["ba"].mean())
        assert 0.26 <= mean_xwoba <= 0.38, (
            f"xwoba scale out of band for {season}: qualified league mean {mean_xwoba:.4f} "
            "(plausible band .26-.38) -- refusing to publish a mis-scaled season"
        )
        # Floor re-derived 2026-09-02 after the untracked-batted-ball fix
        # (sdv-py): xBA previously ran .2026-.2229 because balls in play with
        # no launch data counted in `ab` with a zero numerator. Rebuilt on the
        # real 2015-2021 seasons it is .2400-.2532 against an observed BA of
        # .2410-.2575, so the band tightens from .18-.30 to .21-.29 -- a
        # re-derivation against a newly-measured quantity, not a loosening.
        assert 0.21 <= mean_xba <= 0.29, (
            f"xba scale out of band for {season}: qualified league mean {mean_xba:.4f} "
            "(plausible band .21-.29) -- refusing to publish a mis-scaled season"
        )
        # The observed columns must land on real MLB levels too -- they come
        # from the same denominators, so a denominator bug moves both.
        assert 0.26 <= mean_woba <= 0.38, (
            f"observed woba out of band for {season}: qualified league mean {mean_woba:.4f}"
        )
        assert 0.21 <= mean_ba <= 0.29, (
            f"observed ba out of band for {season}: qualified league mean {mean_ba:.4f}"
        )
        # An expected stat that diverges wildly from its own observed
        # counterpart is the scale-drift signature the rank gates cannot see.
        assert abs(mean_xwoba - mean_woba) <= 0.02, (
            f"xwoba/woba divergence for {season}: {mean_xwoba:.4f} vs {mean_woba:.4f} "
            "(observed max gap .0012 across 2015-2021)"
        )
        assert abs(mean_xba - mean_ba) <= 0.02, (
            f"xba/ba divergence for {season}: {mean_xba:.4f} vs {mean_ba:.4f} "
            "(observed max gap .0024, in 2020, across 2015-2021)"
        )
    xhr = mlb_expected_home_runs(start, end, puller=puller, season_type="regular").with_columns(
        season_col
    )
    out = {"mlb_expected_stats": xstats, "mlb_expected_hr": xhr}
    # ponytail: the scale gates above are regular-season only; a postseason
    # table has too few qualified batters (pa >= 100) for a league-mean band.
    if has_postseason(pitches):
        out["mlb_expected_stats_postseason"] = mlb_expected_stats(
            start, end, puller=puller, season_type="postseason"
        ).with_columns(season_col)
        out["mlb_expected_hr_postseason"] = mlb_expected_home_runs(
            start, end, puller=puller, season_type="postseason"
        ).with_columns(season_col)
    if history is not None and history.height > 0:
        out["mlb_batter_projection"] = mlb_batter_projection(season, history=history)
    return drop_empty_postseason(out, season)


#: batter id -> ISO birthDate string, cached for the process (a backfill sees
#: mostly the same ~1-3K batters across seasons; the bulk people endpoint
#: resolves ~100 ids per call, so the whole backfill costs a few dozen calls).
_BIRTHDATES: dict[int, str] = {}


def _resolve_birthdates(batter_ids: list[int]) -> None:
    from sportsdataverse.mlb.mlb_api import mlb_people

    missing = sorted({int(b) for b in batter_ids} - set(_BIRTHDATES))
    for i in range(0, len(missing), 100):
        chunk = missing[i : i + 100]
        people = mlb_people(person_ids=chunk)
        if people is None or people.height == 0:
            continue
        bd_col = next(
            (c for c in people.columns if c.lower().replace("_", "") == "birthdate"),
            None,
        )
        if bd_col is None:
            continue
        for pid, bd in zip(people["id"].to_list(), people[bd_col].to_list()):
            if bd:
                _BIRTHDATES[int(pid)] = str(bd)


def age_join(xstats: pl.DataFrame) -> pl.DataFrame:
    """Join MLB seasonal age (age on June 30 of ``season``) onto expected stats.

    Batters whose birthdate cannot be resolved get a null ``age`` and are
    dropped -- the aging curve cannot place them, and silently guessing an age
    would corrupt the year-over-year deltas.
    """
    if xstats.height == 0:
        return xstats
    _resolve_birthdates(xstats["batter"].to_list())
    bd = pl.DataFrame(
        {
            "batter": list(_BIRTHDATES.keys()),
            "_birth_date": list(_BIRTHDATES.values()),
        }
    ).with_columns(pl.col("batter").cast(pl.Int64), pl.col("_birth_date").str.to_date())
    return (
        xstats.with_columns(pl.col("batter").cast(pl.Int64))
        .join(bd, on="batter", how="left")
        .with_columns(
            (
                pl.col("season")
                - pl.col("_birth_date").dt.year()
                # seasonal age = age on June 30: born after the cutoff -> one year younger
                - (
                    (pl.col("_birth_date").dt.month() > 6)
                    | (
                        (pl.col("_birth_date").dt.month() == 6)
                        & (pl.col("_birth_date").dt.day() > 30)
                    )
                ).cast(pl.Int64)
            ).alias("age")
        )
        .drop("_birth_date")
        .drop_nulls(subset=["age"])
    )


#: A regular season's league framing totals (runs and strikes) are 0 up to float error.
FRAMING_TOTAL_TOL = 1e-6


def check_framing_centered(framing: pl.DataFrame, season: int) -> None:
    """Refuse a regular season's catcher framing table whose league total is not zero.

    Framing is runs above the average receiver, so each ``abs_era``'s catchers add up to zero, as
    Baseball Savant's do. sdv-py before 0a8cec7b left the league at -322 runs in 2024, about 7 for
    a full-time catcher. A postseason table is centered on its regular season and need not add up.
    """
    totals = framing.group_by("abs_era").agg(pl.col("framing_runs", "strikes_gained").sum())
    for era, runs, strikes in totals.iter_rows():
        if not (abs(runs) <= FRAMING_TOTAL_TOL and abs(strikes) <= FRAMING_TOTAL_TOL):
            raise ValueError(
                f"{season}: league framing totals {runs:.6f} runs and {strikes:.6f} strikes"
                f" (abs_era={era}), not 0"
            )


def compute_fielding(season: int, *, cache_dir=None) -> dict[str, pl.DataFrame]:
    """OAA, catcher framing and throwing, using one shared pitch cache.

    Mirrors the live full-season oracle's prep exactly
    (``tests/mlb/test_mlb_fielding_oracle_live.py``): balls in play are
    ``type == "X"`` rows; framing takes the raw pitch frame.
    """
    from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
    from sportsdataverse.mlb.mlb_fielding_oaa import mlb_fielding_oaa

    from .throwing import throwing_attempts, throwing_table

    pitches = load_season_pitches(season, cache_dir=cache_dir)
    if pitches.height == 0:
        return {"mlb_oaa": pl.DataFrame()}

    season_col = pl.lit(season, dtype=pl.Int64).alias("season")
    attempts = throwing_attempts(pitches, season)
    bip = pitches.filter(pl.col("type") == "X")
    out = {}
    for season_type in ("regular", "postseason") if has_postseason(pitches) else ("regular",):
        suffix = "" if season_type == "regular" else "_postseason"
        out[f"mlb_oaa{suffix}"] = mlb_fielding_oaa(bip, season_type=season_type).with_columns(
            season_col
        )
        # Additive per-direction split of the SAME scored balls in play (sdv-py
        # re-groups rather than re-fitting), so the in/back/lateral rows sum
        # exactly to mlb_oaa -- asserted in tests/test_mlb_model_publish.py.
        out[f"mlb_oaa_direction{suffix}"] = mlb_fielding_oaa(
            bip, by_direction=True, season_type=season_type
        ).with_columns(season_col)
        out[f"mlb_catcher_throwing{suffix}"] = throwing_table(
            attempts, season_type=season_type
        ).with_columns(season_col)
        out[f"mlb_catcher_framing{suffix}"] = mlb_catcher_framing(
            pitches, season_type=season_type
        ).with_columns(season_col)
    check_framing_centered(out["mlb_catcher_framing"], season)
    return drop_empty_postseason(out, season)


def compute_pitching(season: int, *, cache_dir=None) -> dict[str, pl.DataFrame]:
    """xERA + arsenal Stuff+ + pitcher Command+ off the shared cache.

    The substrate (``pitch_features`` -> ``add_sequence_features``) passes the
    raw Savant columns through, so xERA's inputs survive the feature step.
    SIERA-like (unfitted coefficients) and tunneling (no public oracle) are
    deliberately not built -- see the model card.
    """
    from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
    from sportsdataverse.mlb.mlb_pitch_era import x_era
    from sportsdataverse.mlb.mlb_pitch_features import (
        add_sequence_features,
        pitch_features,
    )
    from sportsdataverse.mlb.mlb_stuff_plus import mlb_stuff_plus

    pitches = load_season_pitches(season, cache_dir=cache_dir)
    if pitches.height == 0:
        return {"mlb_xera": pl.DataFrame()}

    feats = add_sequence_features(pitch_features(pitches))
    season_col = pl.lit(season, dtype=pl.Int64).alias("season")
    out = {}
    for season_type in ("regular", "postseason") if has_postseason(pitches) else ("regular",):
        suffix = "" if season_type == "regular" else "_postseason"
        kw = {"season_type": season_type}
        out[f"mlb_xera{suffix}"] = x_era(feats, season, **kw).with_columns(season_col)
        out[f"mlb_stuff_plus{suffix}"] = mlb_stuff_plus(feats, level="arsenal", **kw).with_columns(
            season_col
        )
        out[f"mlb_command_plus{suffix}"] = mlb_command_plus(
            feats, level="pitcher", **kw
        ).with_columns(season_col)
    return drop_empty_postseason(out, season)
