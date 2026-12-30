"""Stage 03 -- parse: saved raw bundles -> tidy pbp, pitches, runners and officials parquet.

OFFLINE. Reads only saved games (``store.py``: this checkout's ``mlb/raw/{season}/`` and
the baseballr-mlb-raw checkout ``SDV_MLB_RAW_ROOT`` names), so a parser fix reprocesses
the whole corpus without touching the network -- which is the entire point of keeping
raw.

Measured 45.5 games/s single-core (13,141 pitch-rows/s), so the full
1988-2026 corpus parses in ~34 min on one core. The scrape is the cost, not this.

ID discipline (the recurring cross-language bug class): every id is written as
Int64, never float and never a stringified float. A missing id stays null rather
than becoming 0 or "None".
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import pathlib

import polars as pl
from mlb_model_publish.raw_store import ENV

from mlb_raw import store
from mlb_raw.placeholders import add_is_placeholder

# Explicit dtypes, never inferred. polars infers from the first N rows, and
# spin_rate arrives as an int for some pitches and a float for others -- which
# raised "could not append value: 2395 of type: i64" mid-season. An explicit
# schema also keeps every season's parquet identical even where an era carries
# none of the tracking fields (1988-2007 have no pitchData at all), so the
# columns do not silently change shape across the corpus.
_I, _F, _S, _B = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean

PLAY_SCHEMA = {
    "game_pk": _I, "at_bat_index": _I, "inning": _I, "half_inning": _S,
    "batter_id": _I, "pitcher_id": _I,
    "event_type": _S, "event": _S, "description": _S,
    "rbi": _I, "away_score": _I, "home_score": _I,
    "is_scoring_play": _B, "outs": _I, "start_time": _S, "end_time": _S,
    # POST-state base occupancy, shipped BY statsapi on the play
    # (matchup.postOnFirst/Second/Third). Present from 1988, the corpus
    # floor. This is a FACT, not a reconstruction -- deriving it from
    # runner movements is an approximation of data already in the payload.
    "post_on_first_id": _I, "post_on_second_id": _I, "post_on_third_id": _I,
    "game_type": _S,  # R regular season; F, D, L, W postseason; S, E, A only if captured
}
RUNNER_SCHEMA = {
    "game_pk": _I, "at_bat_index": _I, "runner_id": _I,
    "origin_base": _S, "start_base": _S, "end_base": _S, "out_base": _S,
    "is_out": _B, "out_number": _I,
    "event": _S, "event_type": _S, "movement_reason": _S,
    "is_scoring_event": _B, "rbi": _B, "earned": _B,
    "responsible_pitcher_id": _I,
}
PITCH_SCHEMA = {
    "game_pk": _I, "at_bat_index": _I, "pitch_number": _I,
    "batter_id": _I, "pitcher_id": _I,
    "pitch_type": _S, "pitch_name": _S, "call_code": _S, "call_description": _S,
    "balls": _I, "strikes": _I, "outs": _I,
    "start_speed": _F, "end_speed": _F, "spin_rate": _F, "extension": _F,
    "px": _F, "pz": _F, "sz_top": _F, "sz_bot": _F,
    "launch_speed": _F, "launch_angle": _F, "total_distance": _F,
    "trajectory": _S, "hardness": _S,
    # Ball-strike (ABS) challenge of this pitch; all three are null when the feed
    # records none. Season and postseason games have them from 2026. call_code is
    # the call AFTER it.
    "abs_challenge_team_id": _I, "abs_challenge_player_id": _I, "abs_challenge_overturned": _B,
}
OFFICIAL_SCHEMA = {
    "season": _I, "game_date": _S, "game_type": _S, "game_pk": _I,
    "official_id": _I, "official_name": _S, "official_position": _S,
}
# dataset -> (parquet stem, schema), in the order stage 03 writes them
DATASETS = {
    "pbp": ("mlb_pbp", PLAY_SCHEMA),
    "pitches": ("mlb_pitches", PITCH_SCHEMA),
    "runners": ("mlb_runners", RUNNER_SCHEMA),
    "officials": ("mlb_officials", OFFICIAL_SCHEMA),
}


def _iid(v):
    """Int64 or None -- never a float, never '123.0'."""
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _bl(v):
    """Bool or None -- ``bool(None)`` is False, which ASSERTS a fact statsapi
    did not state. movement.isOut is JSON-null in ~50 runner rows per season,
    and an out is load-bearing in the RE24 substrate these rows feed."""
    return None if v is None else bool(v)


def _abs_challenge(obj: dict) -> dict:
    """The ball-strike challenge on a play or pitch, or {}. The feed codes it "MJ"
    and can list it behind another review of the same play."""
    r = obj.get("reviewDetails") or {}
    return next((x for x in [r, *(r.get("additionalReviews") or [])] if x.get("reviewType") == "MJ"), {})


def parse_bundle(payload: dict) -> "tuple[list[dict], list[dict], list[dict]]":
    """plays, pitches, runners.

    Runners are extracted as the RELATIONAL FACT statsapi ships -- one row per
    runner movement -- not as reconstructed base-occupancy. RE24 needs
    pre_1/2/3 base state, which is derivable from these rows by walking a
    half-inning; doing that reconstruction here would bake one interpretation
    of ambiguous movements into the raw corpus. Ship the facts, derive the
    state downstream where it can be corrected without a re-parse.
    """
    game_pk = _iid(payload.get("gamePk"))
    game_type = ((payload.get("gameData") or {}).get("game") or {}).get("type")
    plays_out, pitches_out, runners_out = [], [], []
    for p in ((payload.get("liveData") or {}).get("plays") or {}).get("allPlays") or []:
        about, res, ma = p.get("about") or {}, p.get("result") or {}, p.get("matchup") or {}
        abi = _iid(about.get("atBatIndex"))
        bat, pit = (
            _iid((ma.get("batter") or {}).get("id")),
            _iid((ma.get("pitcher") or {}).get("id")),
        )
        plays_out.append(
            {
                "game_pk": game_pk,
                "at_bat_index": abi,
                "inning": _iid(about.get("inning")),
                "half_inning": about.get("halfInning"),
                "batter_id": bat,
                "pitcher_id": pit,
                "event_type": res.get("eventType"),
                "event": res.get("event"),
                "description": res.get("description"),
                "rbi": _iid(res.get("rbi")),
                "away_score": _iid(res.get("awayScore")),
                "home_score": _iid(res.get("homeScore")),
                "is_scoring_play": _bl(about.get("isScoringPlay")),
                "outs": _iid((p.get("count") or {}).get("outs")),
                "start_time": about.get("startTime"),
                "end_time": about.get("endTime"),
                "post_on_first_id": _iid((ma.get("postOnFirst") or {}).get("id")),
                "post_on_second_id": _iid((ma.get("postOnSecond") or {}).get("id")),
                "post_on_third_id": _iid((ma.get("postOnThird") or {}).get("id")),
                "game_type": game_type,
            }
        )
        for r in p.get("runners") or []:
            mv, de = r.get("movement") or {}, r.get("details") or {}
            runners_out.append({
                "game_pk": game_pk, "at_bat_index": abi,
                "runner_id": _iid((de.get("runner") or {}).get("id")),
                "origin_base": mv.get("originBase"), "start_base": mv.get("start"),
                "end_base": mv.get("end"), "out_base": mv.get("outBase"),
                "is_out": _bl(mv.get("isOut")), "out_number": _iid(mv.get("outNumber")),
                "event": de.get("event"), "event_type": de.get("eventType"),
                "movement_reason": de.get("movementReason"),
                "is_scoring_event": _bl(de.get("isScoringEvent")),
                "rbi": _bl(de.get("rbi")), "earned": _bl(de.get("earned")),
                "responsible_pitcher_id": _iid((de.get("responsiblePitcher") or {}).get("id")),
            })
        pitch_events = [e for e in p.get("playEvents") or [] if e.get("isPitch")]
        for e in pitch_events:
            # A challenge of the at-bat's last pitch is usually on the play, not the pitch.
            abs_ch = _abs_challenge(e) or (_abs_challenge(p) if e is pitch_events[-1] else {})
            det, cnt = e.get("details") or {}, e.get("count") or {}
            pd, co = e.get("pitchData") or {}, (e.get("pitchData") or {}).get("coordinates") or {}
            hd, br = e.get("hitData") or {}, (e.get("pitchData") or {}).get("breaks") or {}
            pitches_out.append(
                {
                    "game_pk": game_pk,
                    "at_bat_index": abi,
                    "pitch_number": _iid(e.get("pitchNumber")),
                    "batter_id": bat,
                    "pitcher_id": pit,
                    "pitch_type": (det.get("type") or {}).get("code"),
                    "pitch_name": (det.get("type") or {}).get("description"),
                    "call_code": (det.get("call") or {}).get("code"),
                    "call_description": (det.get("call") or {}).get("description"),
                    "balls": _iid(cnt.get("balls")),
                    "strikes": _iid(cnt.get("strikes")),
                    "outs": _iid(cnt.get("outs")),
                    "start_speed": pd.get("startSpeed"),
                    "end_speed": pd.get("endSpeed"),
                    "spin_rate": br.get("spinRate"),
                    "extension": pd.get("extension"),
                    "px": co.get("pX"),
                    "pz": co.get("pZ"),
                    "sz_top": pd.get("strikeZoneTop"),
                    "sz_bot": pd.get("strikeZoneBottom"),
                    "launch_speed": hd.get("launchSpeed"),
                    "launch_angle": hd.get("launchAngle"),
                    "total_distance": hd.get("totalDistance"),
                    "trajectory": hd.get("trajectory"),
                    "hardness": hd.get("hardness"),
                    "abs_challenge_team_id": _iid(abs_ch.get("challengeTeamId")),
                    "abs_challenge_player_id": _iid((abs_ch.get("player") or {}).get("id")),
                    "abs_challenge_overturned": _bl(abs_ch.get("isOverturned")),
                }
            )
    return plays_out, pitches_out, runners_out


def parse_officials(payload: dict) -> "list[dict]":
    """One row per umpire: who worked the game and at which position.

    From ``liveData.boxscore.officials``. MLB's record is thin before 2000: many
    1988-1999 games list only some of the crew, or none. From 2000 on 35 of
    65,077 finished games list nobody (all in 2000, whose feeds are empty) and 66
    list one to three. A short crew ships as it is -- never padded.
    """
    gd = payload.get("gameData") or {}
    game, when = gd.get("game") or {}, gd.get("datetime") or {}
    box = (payload.get("liveData") or {}).get("boxscore") or {}
    return [
        {
            "season": _iid(game.get("season")),
            "game_date": when.get("officialDate"),
            "game_type": game.get("type"),
            "game_pk": _iid(payload.get("gamePk")),
            "official_id": _iid((o.get("official") or {}).get("id")),
            "official_name": (o.get("official") or {}).get("fullName"),
            "official_position": o.get("officialType"),
        }
        for o in box.get("officials") or []
    ]


CHUNK = int(os.environ.get("SDV_MLB_PARSE_CHUNK", "250"))


def parse_season(root: pathlib.Path, season: int, only: "str | None" = None) -> dict:
    """Parse a season's bundles into one parquet file per dataset in ``DATASETS``.

    ``only`` writes that one dataset and leaves the season's other files alone, so
    adding a table to past seasons doesn't rewrite (and so re-publish) the rest.

    Accumulates in CHUNKS rather than holding a whole season of Python dicts.
    Measured on 2024 (2,473 bundles): the all-at-once form peaked at 2,452 MB
    RSS against 175 MB of actual frame -- ~93% transient dict overhead. It is
    bounded per season so it never OOM'd here, but a 7 GB CI runner is within
    ~3x and 2024 is not the largest season. Chunked concat caps peak near the
    frame size for the cost of a few pl.concat calls.
    """
    saved = store.season_files(root, season)
    files = list(saved.values())
    if not files:
        raise FileNotFoundError(
            f"no saved games of {season} -- run stage 02 first, or set {ENV} to a baseballr-mlb-raw checkout's mlb/raw"
        )
    built = root / "mlb" / "pbp" / f"mlb_pbp_{season}.parquet"
    if built.exists():
        gone = set(pl.read_parquet(built, columns=["game_pk"])["game_pk"].unique()) - set(saved)
        if gone:  # the raw files are not in git, so a fresh checkout can hold only part of a season
            raise ValueError(
                f"season {season}: {len(gone)} games of {built.name} have no saved file here (first {min(gone)}); "
                f"building from the other {len(saved)} would drop them. Set {ENV} to a baseballr-mlb-raw checkout's mlb/raw"
            )

    wanted = [only] if only else list(DATASETS)
    # The pitches need the plays' innings, so those are kept even when only pitches are written.
    kept = wanted if only != "pitches" else ["pbp", "pitches"]
    frames: "dict[str, list]" = {k: [] for k in kept}
    buf: "dict[str, list]" = {k: [] for k in kept}
    counts = dict.fromkeys(kept, 0)
    bad = 0

    def flush() -> None:
        for k, rows in buf.items():
            if rows:
                frames[k].append(pl.DataFrame(rows, schema=DATASETS[k][1]))
                counts[k] += len(rows)
                rows.clear()

    for i, f in enumerate(files, 1):
        try:
            payload = json.loads(gzip.open(f).read())
            rows = {"officials": parse_officials(payload)}
            if only != "officials":
                rows["pbp"], rows["pitches"], rows["runners"] = parse_bundle(payload)
            for k in kept:
                buf[k].extend(rows[k])
        except Exception as exc:  # noqa: BLE001 - a corrupt bundle must be named, not silent
            bad += 1
            print(f"  {f.name}: {type(exc).__name__}: {str(exc)[:80]}")
        if i % CHUNK == 0:
            flush()
    flush()

    first = wanted[0]  # pbp, or the one dataset asked for
    if not counts[first]:
        raise ValueError(f"season {season}: parsed 0 {first} rows from {len(files)} bundles")

    out = root / "mlb" / "pbp"
    out.mkdir(parents=True, exist_ok=True)
    for k in wanted:
        stem, schema = DATASETS[k]
        # An empty list would make concat raise; a season with zero runner rows
        # must still write a schema-carrying file so the corpus stays stackable.
        df = pl.concat(frames[k]) if frames[k] else pl.DataFrame([], schema=schema)
        if k == "pitches":  # needs whole games, so it runs after the bundles are joined
            df = add_is_placeholder(df, season, pl.concat(frames["pbp"]))
        df.write_parquet(out / f"{stem}_{season}.parquet")

    return {
        "games": len(files),
        **{("plays" if k == "pbp" else k): counts[k] for k in wanted},
        "unparsed": bad,
    }


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--season", type=int, required=True)
    ap.add_argument("--root", default=".")
    ap.add_argument("--only", choices=list(DATASETS), help="write this dataset and leave the others alone")
    a = ap.parse_args(argv)
    try:
        st = parse_season(pathlib.Path(a.root), a.season, a.only)
    except (FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}")
        return 2
    print(f"parse season {a.season}: {st}")
    return 1 if st["unparsed"] else 0
