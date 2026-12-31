"""Game-grain dataset builders -- parsed payloads -> season frames, ONE pass.

Every game-grain dataset builds from this repo's parsed + enriched
``ncaa/json/{game_key}.json.gz`` payloads (stage 03), never from raw HTML.
Season membership is ``payload["season"]`` (a single calendar year); with
100k+ payloads in one flat directory, :func:`build_season` accumulates ALL
payload-family frames in a single sweep -- ``cli build --dataset all`` reuses
that one pass rather than re-scanning per dataset.

``pbp`` frames are reconstructed against sdv-py's ``PBP_SCHEMA`` (the payloads
were produced by that parser, so columns agree by construction; json's
stringified values are cast back per schema -- ``scoring_runners`` /
``runners_advanced`` round-trip as python lists). Legacy R-era payloads
(2012-2023) carry empty linescore/team/player/situational families; ``source``
distinguishes the eras downstream.
"""

from __future__ import annotations

import gzip
import json
import re
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from typing import Any, Iterator

import polars as pl

from ncaa_baseball_data_build._logging import get_logger

log = get_logger()

#: Divisions the RELEASE datasets cover (2026-08-27 scope call). The raw and
#: parsed trees archive every division captured; publishing filters to these so
#: a partially-captured division never ships as if it were complete. Widen via
#: ``build --all-divisions`` when a D-II/III capture backfill lands.
RELEASE_DIVISIONS = (1,)

#: Datasets built from the payload sweep (everything except teams/schedule/rosters).
PAYLOAD_DATASETS = (
    "pbp",
    "linescore",
    "team_stats",
    "player_stats",
    "situational_stats",
    "games",
)

GAMES_SCHEMA: "dict[str, pl.DataType]" = {
    "game_key": pl.Utf8,
    "contest_id": pl.Utf8,
    "game_pbp_id": pl.Int64,
    "season": pl.Int64,
    "source": pl.Utf8,
    "espn_game_id": pl.Utf8,
    "away_team": pl.Utf8,
    "away_final": pl.Int64,
    "home_team": pl.Utf8,
    "home_final": pl.Int64,
}

QA_SCHEMA: "dict[str, pl.DataType]" = {
    "game_key": pl.Utf8,
    "source": pl.Utf8,
    "final_away": pl.Int64,
    "final_home": pl.Int64,
    "pbp_away": pl.Int64,
    "pbp_home": pl.Int64,
    "finals_match": pl.Boolean,
    "text_away": pl.Int64,
    "text_home": pl.Int64,
    "text_match": pl.Boolean,
}


def division_contest_ids(
    root: Path, season: int, divisions: "tuple[int, ...]"
) -> "set[str] | None":
    """Contest ids in ``divisions`` per the season's schedule master.

    ``None`` when the master is absent (the legacy R-era seasons, which carry
    no division information in their payloads) -- callers then publish every
    payload they have, which is what those seasons' releases already contain.
    """
    master = root / "ncaa" / "schedule_master" / "parquet" / f"{season}.parquet"
    if not master.is_file():
        return None
    frame = pl.read_parquet(master).drop_nulls("contest_id")
    if "division" not in frame.columns:
        # master predates the division sweep -- publish everything it lists
        log.warning("%s has no division column; release scope not filtered", master.name)
        return None
    return set(
        frame.filter(pl.col("division").is_in(list(divisions))).get_column("contest_id").to_list()
    )


def recaptured_contests(root: Path, season: int) -> "set[str]":
    """Contest ids with a capture-era raw bundle (``ncaa/raw/{season}/{contest_id}.json.gz``).

    Non-empty for 2024+ and for every pre-2024 season re-scraped by the Python
    pipeline (2016, then 2017-2023 per the 2026-10-30 owner call); empty for a
    season that only has legacy R-era payloads.
    """
    raw = root / "ncaa" / "raw" / str(season)
    return (
        {p.name.removesuffix(".json.gz") for p in raw.glob("*.json.gz")} if raw.is_dir() else set()
    )


def _legacy_contest_map(root: Path, season: int) -> "dict[int, str]":
    """Legacy ``game_pbp_id`` -> ``contest_id`` from the committed R-era schedule.

    Legacy payloads carry ``game_pbp_id`` but no ``contest_id`` (2017-2022); this is
    how a re-captured game is recognised as the same game. Empty when the frame or
    either column is missing. 2023 has no such map: 82 of its legacy keys are
    contest ids, the rest are ``g<game_pbp_id>`` and are matched by ``_same_game``.
    """
    f = root / "ncaa" / "schedules" / "parquet" / f"ncaa_baseball_schedule_{season}.parquet"
    if not f.is_file():
        return {}
    frame = pl.read_parquet(f)
    if not {"game_pbp_id", "contest_id"} <= set(frame.columns):
        return {}
    frame = frame.select(
        pl.col("game_pbp_id").cast(pl.Int64, strict=False),
        pl.col("contest_id").cast(pl.Int64, strict=False),
    ).drop_nulls()
    return {gid: str(cid) for gid, cid in frame.iter_rows()}


def _play_texts(payload: "dict[str, Any]") -> "frozenset[str]":
    """A game's longer play texts, letters and digits only.

    Pitch counts such as ``(3-2 KBBFFB)`` go, because some copies lack them, and so does
    ``3a``, which is how some copies saved a semicolon.
    """
    texts = (str(p.get("description") or "") for p in payload.get("pbp") or [])
    return frozenset(
        re.sub(r"[^a-z0-9]", "", re.sub(r"\([^)]*\)|3a", " ", t.lower()))
        for t in texts
        if len(t) > 25
    )


# Games the old site listed twice, under two ids: the copy to drop -> the copy that stays.
# Read play by play on 2026-12-30: once inning totals are dropped, each pair has the same number
# of plays and the same runs; at most one play is scored differently and one pair swaps two rows.
# A scan of the built games of 2012-2026 that ignores names found no other full copy. (g4367066
# holds the first 31 plays of g4370643, probably a game stopped and finished later; both stay.)
_SECOND_COPIES = {
    "g4320457": "g4310591",  # 2017 Manhattanville-Penn College: both teams played others on 03/07
    # 2017 Minn.-Crookston-Mo.-St. Louis: eight batters of this copy are in no other game of the
    # season. It has pitch counts on 72 plays, which the copy that stays lacks.
    "g4325536": "g4317878",
    "g5079307": "g5079269",  # 2021 Concord-West Virginia St.: same day, this copy lost its semicolons
    "g5413714": "2390888",  # 2023 UC Riverside-Washington St.: the capture has the box score
    "2420232": "g5412128",  # 2023 Lynchburg-Piedmont: both teams played others on 02/19
}

# The kept copy's date is wrong: Minn.-Crookston played in Minneapolis on 03/08 and in Clearwater
# from 03/09, and the dropped copy is dated 03/11.
_GAME_DATES = {"g4317878": "03/11/2017"}


def _same_game(a: "frozenset[str]", b: "frozenset[str]") -> bool:
    """Whether two same-day payloads hold one game: they share a third of their play texts.

    Measured on every same-day pair of 2023: one game saved twice shares 41% or more, two
    different games share under 25%. Fewer than 10 texts decide nothing. A game whose two
    copies write names differently ("Anthony Mata", "A Mata") is not caught: 2023 has two,
    listed in ``_SECOND_COPIES``.
    """
    fewer = min(len(a), len(b))
    return fewer >= 10 and len(a & b) * 3 >= fewer


def _is_box_page(payload: "dict[str, Any]") -> bool:
    """A legacy payload scraped from a box score: its rows are table cells, not plays.

    The R pipeline read the table's "Hitting" heading as the away team and found no home
    team. 2017-2023 have 125 of these, and none holds a play.
    """
    return [t.get("team") for t in payload.get("teams") or []] == ["Hitting", None]


def _has_plays(payload: "dict[str, Any]") -> bool:
    """Whether any row has play text. 87 legacy copies hold one empty row and nothing else."""
    return any(str(r.get("description") or "").strip() for r in payload.get("pbp") or [])


def _legacy_id(payload: "dict[str, Any]") -> "int | None":
    """A legacy payload's ``game_pbp_id``, or the same id read from its ``g<id>`` key when the rows lost it."""
    gid = _int(payload.get("game_pbp_id"))
    key = str(payload.get("game_key") or "")
    return _int(key[1:]) if gid is None and key.startswith("g") else gid


def _from_schedule(payload: "dict[str, Any]", root: Path, season: int) -> None:
    """Give a legacy payload stored without season, date, teams or half innings what the schedule says.

    A schedule names home and away, not who batted first, so ``inning_top_bot`` is filled only when
    the plays agree: the away team bats first in every inning. Of the 36 games one disagrees
    (g4573992, where the home team batted first throughout) and keeps its halves blank.
    ``away`` is the team that batted first, as in every other legacy payload.
    """
    f = root / "ncaa" / "schedules" / "parquet" / f"ncaa_baseball_schedule_{season}.parquet"
    frame = pl.read_parquet(f)
    row = frame.filter(
        pl.col("game_pbp_id").cast(pl.Int64, strict=False) == _legacy_id(payload)
    ).row(0, named=True)
    payload["season"] = season
    payload["game_pbp_id"] = _legacy_id(payload)
    payload["game_date"] = payload.get("game_date") or row.get("date")
    sides = [(row.get(f"{s}_team"), _int(row.get(f"{s}_team_score"))) for s in ("away", "home")]
    plays = payload["pbp"]
    first: "dict[Any, Any]" = {}
    for r in plays:
        first.setdefault(r.get("inning"), r.get("batting"))
    if {r.get("batting") for r in plays} != {team for team, _ in sides}:
        log.warning("%s: the schedule's teams are not the plays' teams", payload.get("game_key"))
        return
    if set(first.values()) == {sides[0][0]}:
        for r in plays:
            r["inning_top_bot"] = "top" if r["batting"] == sides[0][0] else "bot"
    elif set(first.values()) == {sides[1][0]}:
        sides.reverse()
    payload["teams"] = [
        {"team": team, "home_away": side, "final": final, "final_source": "schedule"}
        for side, (team, final) in zip(("away", "home"), sides)
    ]


def _score_counts_plays(rows: "list[dict]") -> bool:
    """Whether the page's running score counts plays instead of runs: it rises on over half of them.

    Measured on every live season: it rises on 70% or more of a broken game's plays, and on 29% or
    less in every other game, including all 58,347 whose score ends on the schedule's final. That
    leaves out box-score pages (up to 46%), which never get this far. Under 20 plays decide nothing.
    """
    totals = [
        r["score_away"] + r["score_home"]
        for r in rows
        if r.get("score_away") is not None and r.get("score_home") is not None
    ]
    rises = sum(b > a for a, b in zip([0, *totals], totals))
    return len(totals) >= 20 and rises * 2 > len(totals)


def _blank_broken_score(payload: "dict[str, Any]") -> None:
    """Null a running score that counts plays, and a final taken from it. Plays and labels stay.

    :func:`_fill_broken_final` then looks the final up in the schedule.
    """
    rows = payload.get("pbp") or []
    if not _score_counts_plays(rows):
        return
    log.warning("%s: running score counts plays, blanked", payload.get("game_key"))
    for r in rows:
        r["score_away"] = r["score_home"] = None
    for team in payload.get("teams") or []:
        if team.get("final_source", "score_column") == "score_column":
            team |= {"final": None, "final_source": "broken"}


def _fill_broken_final(payload: "dict[str, Any]", root: Path, season: int) -> None:
    """Give a game whose finals were a broken score the finals of its schedule game.

    That game has the same date, both teams, and scores the runs in the play text allow: no team has
    more runs than its score, and together they are at most one short (a run the page or the
    parser misses). The runs tell the games of a doubleheader apart, and stop a wrong match when the
    schedule lacks the real game. No such game, or two with different scores, leaves the finals blank.
    """
    teams = payload.get("teams") or []
    f = root / "ncaa" / "schedules" / "parquet" / f"ncaa_baseball_schedule_{season}.parquet"
    if not any(t.get("final_source") == "broken" for t in teams) or not f.is_file():
        return
    runs = {t.get("team"): 0 for t in teams}
    for r in payload["pbp"]:
        if r["batting"] in runs:
            runs[r["batting"]] += r["runs_scored"] or 0
    fits: "list[dict]" = []
    day = pl.col("date") == str(payload.get("game_date"))[:10]
    for r in pl.read_parquet(f).filter(day).iter_rows(named=True):
        final = {r[f"{side}_team"]: _int(r[f"{side}_team_score"]) for side in ("away", "home")}
        if final.keys() != runs.keys() or None in final.values() or final in fits:
            continue
        short = [final[team] - runs[team] for team in runs]
        if min(short) >= 0 and sum(short) <= 1:
            fits.append(final)
    if len(fits) != 1:
        log.warning(
            "%s: %d schedule games fit, final left blank", payload.get("game_key"), len(fits)
        )
        return
    for t in teams:
        if t.get("final_source") == "broken":
            t |= {"final": fits[0][t["team"]], "final_source": "schedule"}


def iter_payloads(
    root: Path,
    season: int,
    keep_contests: "set[str] | None" = None,
) -> "Iterator[dict[str, Any]]":
    """Payloads whose ``season`` matches; a corrupt file logs and skips.

    The json tree is flat (both eras share it), so this scans every payload
    and filters on the stamped ``season`` -- the one pass ``build_season``
    amortises across all datasets.

    ``keep_contests`` (when given) additionally restricts CAPTURE payloads to those
    contest ids: the raw/parsed trees archive every division we ever captured, while
    the RELEASE datasets are D-I (2026-08-27 scope call).

    Legacy R-era payloads are not scoped by division. In a season the Python pipeline
    re-captured, a legacy payload is dropped only when a capture payload for the same
    game was actually released in this sweep (the same game twice otherwise); every
    other legacy game (D-II/III, a bundle whose parse failed, anything the re-scrape
    missed) is kept as already released. Candidates are decided after the sweep, so
    only their paths are held, never the payloads. In a season with no id map (2023) a
    legacy payload without a contest id is compared by play text with that day's other games.
    A legacy payload that is really a box-score page (``_is_box_page``) is always dropped, and
    so is a copy listed in ``_SECOND_COPIES`` when the copy that stays is stored too.

    A capture without plays never hides a legacy copy that has them: it is yielded with its own
    box score and the legacy plays (``pbp_source`` says so). 2019 has 11 of these.

    A legacy payload with plays but no season belongs to the season whose schedule lists its
    id: 36 games of 2018-2022, and the schedule's teams are the plays' teams in all of them.
    """
    recaptured = recaptured_contests(root, season)
    if keep_contests is not None:
        recaptured &= keep_contests
    legacy_ids = _legacy_contest_map(root, season)
    legacy_of = {cid: gid for gid, cid in legacy_ids.items()}
    if recaptured and not legacy_ids and season < 2023:
        log.warning(
            "season %s re-captured but no legacy game_pbp_id -> contest_id map: matching by play text",
            season,
        )
    released: "set[str]" = set()
    deferred: "list[tuple[Path, str]]" = []
    by_text = bool(recaptured) and not legacy_ids
    unmapped: "list[Path]" = []
    day_texts: "dict[str, list[frozenset[str]]]" = {}  # game day -> play texts of games yielded

    def is_new(payload: "dict[str, Any]") -> bool:
        texts = _play_texts(payload)
        seen = day_texts.setdefault(str(payload.get("game_date") or "")[:10], [])
        if any(_same_game(texts, t) for t in seen):
            return False
        seen.append(texts)
        return True

    json_dir = root / "ncaa" / "json"
    for p in sorted(json_dir.glob("*.json.gz")):
        kept = _SECOND_COPIES.get(p.name.removesuffix(".json.gz"))
        if kept is not None and (json_dir / f"{kept}.json.gz").is_file():
            continue
        payload = _load(p)
        if payload is None:
            continue
        legacy = str(payload.get("source", "")).startswith("legacy")
        if (
            legacy
            and payload.get("season") is None
            and _legacy_id(payload) in legacy_ids
            and _has_plays(payload)
        ):
            _from_schedule(payload, root, season)
        if payload.get("season") != season:
            continue
        cid = payload.get("contest_id")
        if legacy:
            if _is_box_page(payload):
                continue
            if cid is None:
                cid = legacy_ids.get(_legacy_id(payload))
            if cid is not None and str(cid) in recaptured:
                deferred.append((p, str(cid)))  # dropped only if its capture twin is released
                continue
            if cid is None and by_text:
                unmapped.append(p)
                continue
            if by_text:
                is_new(payload)  # record it: a payload without a contest id may repeat it
            yield payload
            continue
        if keep_contests is not None and cid is not None and str(cid) not in keep_contests:
            continue
        if cid is not None:
            released.add(str(cid))
            old = json_dir / f"g{legacy_of.get(str(cid))}.json.gz"
            if str(cid) in legacy_of and not _has_plays(payload) and old.is_file():
                copy = _load(old)
                if copy is not None and _has_plays(copy) and not _is_box_page(copy):
                    log.warning("capture %s has no plays: using those of %s", cid, old.name)
                    payload["pbp"] = [{**r, "contest_id": str(cid)} for r in copy["pbp"]]
                    payload["pbp_source"] = copy.get("source")
        if by_text:
            is_new(payload)
        yield payload
    for p, cid in deferred:
        if cid in released:
            continue  # the re-scrape owns this game
        payload = _load(p)
        if payload is not None:
            if payload.get("season") is None:
                _from_schedule(payload, root, season)
            log.warning("legacy %s kept: bundle %s has no capture payload", p.name, cid)
            yield payload
    twins = 0
    for p in unmapped:
        payload = _load(p)
        if payload is None:
            continue
        if is_new(payload):
            yield payload
        else:
            twins += 1
    if twins:
        log.info(
            "season %s: %d legacy games dropped, already there under another id", season, twins
        )


def _load(p: Path) -> "dict[str, Any] | None":
    try:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            payload = json.load(fh)
        payload["game_date"] = _GAME_DATES.get(payload.get("game_key"), payload.get("game_date"))
        return payload
    except Exception as exc:  # noqa: BLE001 -- one bad payload must not sink the season
        log.warning("unreadable payload %s: %s", p.name, exc)
        return None


def _frame(rows: "list[dict]", schema: "dict[str, pl.DataType]") -> pl.DataFrame:
    """Rows (json round-tripped) -> frame with the parser's schema and order."""
    if not rows:
        return pl.DataFrame(schema=schema)
    df = pl.DataFrame(rows, infer_schema_length=None)
    casts = {k: v for k, v in schema.items() if k in df.columns}
    return df.cast(casts).select([k for k in schema if k in df.columns])


def _stamp(df: pl.DataFrame, payload: "dict[str, Any]") -> pl.DataFrame:
    """Per-payload provenance + game-meta columns.

    ``game_date``/``location``/``attendance`` were per-row columns in the
    R-era released pbp -- ``baseballr::load_ncaa_baseball_pbp()`` consumers
    read them -- so the superseding build keeps them on every game-grain row.
    """
    return df.with_columns(
        pl.lit(payload.get("source"), dtype=pl.Utf8).alias("source"),
        pl.lit(payload.get("espn_game_id"), dtype=pl.Utf8).alias("espn_game_id"),
        pl.lit(str(payload.get("game_key")), dtype=pl.Utf8).alias("game_key"),
        pl.lit(payload.get("game_date"), dtype=pl.Utf8).alias("game_date"),
        pl.lit(payload.get("location"), dtype=pl.Utf8).alias("location"),
        pl.lit(_int(payload.get("attendance")), dtype=pl.Int64).alias("attendance"),
    )


def _team(payload: "dict[str, Any]", side: str) -> "dict[str, Any]":
    return next(
        (t for t in payload.get("teams") or [] if t.get("home_away") == side),
        {},
    )


def _int(v: Any) -> "int | None":
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def _game_row(payload: "dict[str, Any]") -> "dict[str, Any]":
    away, home = _team(payload, "away"), _team(payload, "home")
    return {
        "game_key": str(payload.get("game_key")),
        "contest_id": payload.get("contest_id"),
        "game_pbp_id": _int(payload.get("game_pbp_id")),
        "season": _int(payload.get("season")),
        "source": payload.get("source"),
        "espn_game_id": payload.get("espn_game_id"),
        "away_team": away.get("team"),
        "away_final": _int(away.get("final")),
        "home_team": home.get("team"),
        "home_final": _int(home.get("final")),
    }


def _text_runs(payload: "dict[str, Any]") -> "tuple[int | None, int | None]":
    """Per-side ``runs_scored`` sum from the play text (None, None) without any.

    A top half is the away side unless ``home_bats_first`` (stage 03 swaps the
    score columns for those games but keeps ``inning_top_bot`` as played).
    """
    top, bot = ("home", "away") if payload.get("home_bats_first") else ("away", "home")
    tot = {"away": 0, "home": 0}
    seen = False
    for r in payload.get("pbp") or []:
        rs, tb = _int(r.get("runs_scored")), r.get("inning_top_bot")
        if rs is None or tb is None:
            continue
        seen = True
        tot[top if tb == "top" else bot] += rs
    return (tot["away"], tot["home"]) if seen else (None, None)


def _qa_row(payload: "dict[str, Any]") -> "dict[str, Any]":
    """Payload teams[].final vs the last pbp row's running score and the play-text runs.

    ``finals_match`` False with ``text_match`` True = a stale page score column;
    both False = plays missing from the page or unparsed.
    """
    fa = _int(_team(payload, "away").get("final"))
    fh = _int(_team(payload, "home").get("final"))
    pbp = payload.get("pbp") or []
    pa = next((r["score_away"] for r in reversed(pbp) if r.get("score_away") is not None), None)
    ph = next((r["score_home"] for r in reversed(pbp) if r.get("score_home") is not None), None)
    comparable = None not in (fa, fh, pa, ph)
    ta, th = _text_runs(payload)
    return {
        "game_key": str(payload.get("game_key")),
        "source": payload.get("source"),
        "final_away": fa,
        "final_home": fh,
        "pbp_away": _int(pa),
        "pbp_home": _int(ph),
        "finals_match": (fa == pa and fh == ph) if comparable else None,
        "text_away": ta,
        "text_home": th,
        "text_match": (fa == ta and fh == th) if None not in (fa, fh, ta, th) else None,
    }


def _cat_frames(families: Any, payload: "dict[str, Any]") -> "list[pl.DataFrame]":
    """Dict-of-category -> stamped frames with a ``category`` column.

    Legacy payloads store these families as ``[]``/``{}`` -- both are falsy and
    yield nothing.
    """
    out = []
    for cat, rows in (families or {}).items():
        if not rows:
            continue
        df = pl.DataFrame(rows, infer_schema_length=None).with_columns(
            pl.lit(cat, dtype=pl.Utf8).alias("category")
        )
        out.append(_stamp(df, payload))
    return out


_EMPTY_CAT_SCHEMA: "dict[str, pl.DataType]" = {
    "contest_id": pl.Utf8,
    "category": pl.Utf8,
    "source": pl.Utf8,
    "espn_game_id": pl.Utf8,
    "game_key": pl.Utf8,
}


def _concat(frames: "list[pl.DataFrame]", empty_schema: "dict[str, pl.DataType]") -> pl.DataFrame:
    if not frames:
        return pl.DataFrame(schema=empty_schema)
    return pl.concat(frames, how="diagonal_relaxed")


#: What the page itself says about a play. Everything else in a pbp row is read from ``description``
#: by the parser, so it can be read again from the stored rows without the HTML.
PBP_BASE_COLUMNS: "tuple[str, ...]" = (
    "contest_id",
    "inning",
    "inning_top_bot",
    "batting",
    "fielding",
    "play_number",
    "score_away",
    "score_home",
    "description",
)


def relabel_plays(rows: "list[dict]") -> pl.DataFrame:
    """ONE game's stored play rows with every label read again by the installed parser.

    The labels in ``ncaa/json`` are the ones the parser gave on the day stage 03 ran, so a parser
    fix would otherwise need every page parsed again. Pass whole games: the parser decides from all
    of a game's lines whether the scorer writes in the present tense.
    """
    from sportsdataverse.baseball.college_baseball import decompose_college_baseball_plays

    return decompose_college_baseball_plays([{c: r.get(c) for c in PBP_BASE_COLUMNS} for r in rows])


def drop_inning_totals(plays: pl.DataFrame) -> pl.DataFrame:
    """Labeled plays without the rows that are a half inning's totals ("H: 1 LOB: 1"), not a play.

    The R-era copies of 2019-2023 hold them. Every other row keeps its ``play_number``, so the
    numbers of those games have gaps.

    Raises:
        ValueError: Such a row has a batter, a hit, an out or a run.
    """
    totals = (
        pl.col("description").str.contains(r"^\s*(?:(?:R|H|E|LOB):\s*\d+\s*)+$").fill_null(False)
    )
    is_play = pl.any_horizontal(
        pl.col("batter").is_not_null(),
        pl.col("is_hit", "is_out", "is_scoring_play"),
        pl.col("outs_on_play", "runs_scored", "rbi") > 0,
    )
    if (odd := plays.filter(totals & is_play.fill_null(False))).height:
        raise ValueError(f"inning totals labeled as a play: {odd['description'].to_list()[:3]}")
    return plays.filter(~totals)


def _games_adding_up(df: pl.DataFrame) -> int:
    """Games whose runs in the play text add up to the last running score."""
    per_game = df.group_by("game_key").agg(
        runs=pl.col("runs_scored").sum(),
        final=pl.col("score_away").last() + pl.col("score_home").last(),
    )
    return per_game.filter(pl.col("runs") == pl.col("final")).height


def relabel_season(df: pl.DataFrame) -> "tuple[pl.DataFrame, dict[str, int]]":
    """A built season pbp frame with its labels read again, and the rows changed per column.

    Works from the committed ``ncaa/pbp/parquet`` file, so it needs neither the raw pages nor the
    parsed payloads. Rows, order, column order and every non-label column stay as they were, except
    that a running score that counts plays is blanked, as in :func:`build_season`.

    Raises:
        ValueError: A game's rows are not next to each other, a column the page itself gives would
            change, or fewer games' runs add up to their final score than before.
    """
    runs = df.get_column("game_key").rle().struct.unnest()
    if runs.get_column("value").n_unique() != runs.height:
        raise ValueError("a game's plays are not next to each other")
    scores = [pl.col("score_away"), pl.col("score_home")]
    broken = [
        key
        for (key,), game in df.select("game_key", *scores).group_by(["game_key"])
        if _score_counts_plays(game.to_dicts())
    ]
    is_broken = pl.col("game_key").is_in(broken).fill_null(False) & pl.any_horizontal(
        s.is_not_null() for s in scores
    )
    n_blanked = df.filter(is_broken).height
    df = df.with_columns(pl.when(~is_broken).then(s).name.keep() for s in scores)
    base = df.select(PBP_BASE_COLUMNS)
    parts, start = [], 0
    for n in runs.get_column("len"):
        parts.append(relabel_plays(base.slice(start, n).to_dicts()))
        start += n
    if not parts:
        return df, {}
    new = pl.concat(parts)
    labels = [c for c in new.columns if c in df.columns]
    out = df.with_columns(new.get_column(c).cast(df.schema[c]) for c in labels)
    changed = {
        c: n for c in labels if (n := int(df.get_column(c).ne_missing(out.get_column(c)).sum()))
    }
    if moved := [c for c in PBP_BASE_COLUMNS if c in changed]:
        raise ValueError(f"relabeling changed columns that are not labels: {moved}")
    before, after = _games_adding_up(df), _games_adding_up(out)
    if after < before:
        raise ValueError(f"runs add up to the final in {after} games, {before} before")
    log.info("runs add up to the final in %d games (%d before)", after, before)
    if n_blanked:
        log.warning("running score counts plays, blanked: %s", sorted(broken))
        changed |= {"score_away": n_blanked, "score_home": n_blanked}
    return out, changed


#: What a player stats row says about the player, whatever the parser calls the team.
PLAYER_ROW = ("contest_id", "category", "number", "name", "position")
#: The columns :func:`refresh_player_ids` replaces or adds.
PLAYER_IDS = ("team_id", "team", "player_id")


def _player_rows(bundle: Path) -> pl.DataFrame:
    """One saved game's player stats rows as the installed parser reads them: names and ids only."""
    from sportsdataverse.baseball.college_baseball import parse_college_baseball_ncaa_player_stats

    with gzip.open(bundle, "rt", encoding="utf-8") as fh:
        saved = json.load(fh)
    families = parse_college_baseball_ncaa_player_stats(
        saved.get("individual_stats") or "", contest_id=str(saved["contest_id"])
    )
    columns = [c for c in (*PLAYER_ROW, *PLAYER_IDS) if c != "category"]
    return pl.concat(
        [
            f.select(pl.col(columns).cast(pl.Utf8)).with_columns(category=pl.lit(c))
            for c, f in families.items()
            if f.height
        ]
        or [pl.DataFrame(schema=dict.fromkeys((*columns, "category"), pl.Utf8))]
    )


def refresh_player_ids(df: pl.DataFrame, raw_dir: Path, *, workers: int = 4) -> pl.DataFrame:
    """A built player stats season with each team's own stats.ncaa.org id, read again from the saved pages.

    Seasons built before sportsdataverse-py #2036 carry a ``team_id`` the site makes up for each team in
    each game, which joins to nothing. Rows, order and every statistic stay as they were; ``team_id`` is
    replaced and ``team`` and ``player_id`` are added. An opponent outside the NCAA has no ``team_id``.

    Raises:
        ValueError: A game has no saved page, or its rows are not the ones the page gives now.
    """
    games = df.get_column("contest_id").unique(maintain_order=True).to_list()
    bundles = [raw_dir / f"{g}.json.gz" for g in games]
    if lost := [b.stem for b in bundles if not b.is_file()]:
        raise ValueError(f"{len(lost)} games have no saved page in {raw_dir}, first {lost[0]}")
    with ProcessPoolExecutor(workers, mp_context=get_context("spawn")) as pool:
        read = pl.concat(pool.map(_player_rows, bundles, chunksize=50))
    was, now = (f.select(pl.col(PLAYER_ROW).cast(pl.Utf8)) for f in (df, read))
    if not was.equals(now):
        n = pl.len().alias("n")
        off = (
            was.group_by(PLAYER_ROW)
            .agg(n)
            .join(
                now.group_by(PLAYER_ROW).agg(n), on=[*PLAYER_ROW, "n"], how="anti", nulls_equal=True
            )
        )
        example = (
            off.get_column("contest_id").min() if off.height else "extra rows or another order"
        )
        raise ValueError(
            f"the saved pages give other rows ({read.height}, {df.height} built): {example}"
        )
    return df.with_columns(read.get_column(c) for c in PLAYER_IDS)


def with_new_team_ids(lines: pl.DataFrame, old: pl.DataFrame, new: pl.DataFrame) -> pl.DataFrame:
    """Batting lines with the ``team_id`` that *new* gives the team *old* had under theirs; all else as it was."""
    ids = pl.DataFrame(
        {"contest_id": old["contest_id"], "team_id": old["team_id"], "team_id_new": new["team_id"]}
    ).unique()
    if ids.select("contest_id", "team_id").is_duplicated().any():
        raise ValueError("a team of the old player stats has two ids in the new ones")
    out = lines.join(
        ids.with_columns(found=pl.lit(True)),
        on=["contest_id", "team_id"],
        how="left",
        nulls_equal=True,
        maintain_order="left",
    )
    if out["found"].null_count():
        raise ValueError(
            f"{out['found'].null_count()} batting lines have a team the player stats lack"
        )
    return out.with_columns(team_id="team_id_new").select(lines.columns)


def build_season(
    season: int,
    root: Path,
    divisions: "tuple[int, ...]" = RELEASE_DIVISIONS,
) -> "dict[str, pl.DataFrame]":
    """ALL payload-family frames for a season from ONE payload sweep.

    Returns ``{name: frame}`` for every :data:`PAYLOAD_DATASETS` entry plus
    ``"qa"`` (the finals-QA frame, committed under ``ncaa/qa/``, never
    released). Payload-less seasons return all-empty frames -- the caller
    decides whether that is fatal.
    """
    from sportsdataverse.baseball.college_baseball import (
        LINESCORE_SCHEMA,
        PBP_SCHEMA,
        TEAM_STATS_SCHEMA,
    )

    acc: "dict[str, list[pl.DataFrame]]" = {
        n: [] for n in ("pbp", "linescore", "team_stats", "player_stats", "situational_stats")
    }
    games: "list[dict]" = []
    qa: "list[dict]" = []
    n_payloads = 0
    old_ids = False
    keep = division_contest_ids(root, season, divisions) if divisions else None
    for payload in iter_payloads(root, season, keep):
        n_payloads += 1
        _blank_broken_score(payload)
        # The stored labels are as old as the payload; publish the installed parser's.
        plays = relabel_plays(payload.get("pbp") or [])
        payload["pbp"] = drop_inning_totals(plays).to_dicts()
        _fill_broken_final(payload, root, season)
        for name, schema in (
            ("pbp", PBP_SCHEMA),
            ("linescore", LINESCORE_SCHEMA),
            ("team_stats", TEAM_STATS_SCHEMA),
        ):
            df = _frame(payload.get(name) or [], schema)
            if df.height:
                source = payload.get(f"{name}_source") or payload.get("source")
                acc[name].append(_stamp(df, payload | {"source": source}))
        acc["player_stats"].extend(_cat_frames(payload.get("player_stats"), payload))
        # Parsed before sportsdataverse-py #2036: the team ids are made up and there is no team.
        old_ids |= any(
            "team" not in row
            for rows in (payload.get("player_stats") or {}).values()
            for row in rows
        )
        acc["situational_stats"].extend(_cat_frames(payload.get("situational_stats"), payload))
        games.append(_game_row(payload))
        qa.append(_qa_row(payload))

    stamped = {"source": pl.Utf8, "espn_game_id": pl.Utf8, "game_key": pl.Utf8}
    out = {
        "pbp": _concat(acc["pbp"], {**PBP_SCHEMA, **stamped}),
        "linescore": _concat(acc["linescore"], {**LINESCORE_SCHEMA, **stamped}),
        "team_stats": _concat(acc["team_stats"], {**TEAM_STATS_SCHEMA, **stamped}),
        "player_stats": _concat(acc["player_stats"], _EMPTY_CAT_SCHEMA),
        "situational_stats": _concat(acc["situational_stats"], _EMPTY_CAT_SCHEMA),
        "games": pl.DataFrame(games, schema=GAMES_SCHEMA),
        "qa": pl.DataFrame(qa, schema=QA_SCHEMA),
    }
    players = out["player_stats"]
    if old_ids:
        raw = root / "ncaa" / "raw" / str(season)
        lost = [g for g in players["contest_id"].unique() if not (raw / f"{g}.json.gz").is_file()]
        if lost:
            log.warning(
                "player_stats %d: old payloads and no saved page for %d games, team_id joins to nothing",
                season,
                len(lost),
            )
        else:
            out["player_stats"] = refresh_player_ids(players, raw)
    log.info(
        "season %d: %d payloads -> %s",
        season,
        n_payloads,
        {k: v.height for k, v in out.items()},
    )
    return out
