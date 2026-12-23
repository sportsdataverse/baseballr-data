"""Stage 08 -- NCAA <-> ESPN player crosswalk.

Writes ``ncaa/xwalk/espn_athlete_id/{season}.json`` -- one row per NCAA roster entry:
``{ncaa_team_id, ncaa_player_id, espn_team_id, espn_athlete_id, match_method, unmatched_reason}``,
the shape the hoops and football ``-raw`` repos write, plus ``espn_other_athlete_ids``: the other ESPN ids
of a player who has more than one (:func:`merge_repeat_ids`), null for everyone else. The matching itself
is sdv-py's ``scrape.ncaa.espn_player_xwalk.match_players``: players are compared only inside one ESPN
team, a key must be unique on both sides, and a tie stays NULL. Without jerseys the fuzzy tier has only the
name to go on, so its pairs must also agree on the surname (:func:`drop_weak_fuzzy`). Short first names
(``"N. Squires"``, most of ESPN's 2015) are linked last, as ``match_method`` ``short_first_name``
(:func:`split_short_names`, :func:`link_short_names`).

* NCAA side -- ``ncaa/rosters/parquet/{season}.parquet`` (stage 05), its season team ids mapped to
  ESPN through the published team crosswalk, as stage 06 does.
* ESPN side -- ESPN publishes no baseball player release, and its roster endpoint ignores the season,
  so the athletes come from game summaries (``rosters`` and ``boxscore.players``: a reliever or a
  substitute is often only in the second). Each game's athlete list is kept in
  ``ncaa/xwalk/espn_game_athletes/{season}/{espn_game_id}.json``; a kept game is never asked for again.

**Coverage is partial in every season.** ESPN carries players only for the games it has play-by-play
for (2026: 1,374 of 5,342 matched games; 2020: none), so only those games are asked for, and a team that
never played in one has no ESPN players (``no_espn_players``). Read the match rate over the rosters of
teams that have some, which the log prints beside the overall one.

**ESPN's baseball jerseys are a placeholder** ("0" for everyone), so a team-game whose jerseys are all
one value counts as having none; matching on it would pair every NCAA #0 with a stranger.

A fetch that fails is not an empty game: nothing is written for it and a re-run asks again.
:data:`MAX_FAILURES_IN_A_ROW` failures stop the run (rc 1) instead of hammering a host that refuses.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path
from typing import Callable, List, Optional

import polars as pl

from ncaa_pbp import xwalk
from ncaa_pbp.schedules import REPO_ROOT

#: Seconds between two ESPN requests.
REQUEST_SPACING = 1.0
#: Jaro-Winkler floor between the surnames of a fuzzy pair (:func:`drop_weak_fuzzy`).
SURNAME_FLOOR = 0.85
#: ``match_method`` of a pair whose first names differ only in length (:func:`link_short_names`).
SHORT_FIRST_NAME = "short_first_name"
#: Stop after this many failed fetches with no success between them.
MAX_FAILURES_IN_A_ROW = 5

FetchGameFn = Callable[[str], dict]  # (espn_game_id) -> raw summary payload

_ATHLETE_SCHEMA = {
    "espn_game_id": pl.Utf8,
    "espn_team_id": pl.Utf8,
    "id": pl.Utf8,
    "name": pl.Utf8,
    "jersey": pl.Utf8,
}


class HarvestStopped(RuntimeError):
    """ESPN refused :data:`MAX_FAILURES_IN_A_ROW` requests running."""


def xwalk_path(root: "str | Path", season: int) -> Path:
    return Path(root) / "ncaa" / "xwalk" / "espn_athlete_id" / f"{season}.json"


def athletes_dir(root: "str | Path", season: int) -> Path:
    return Path(root) / "ncaa" / "xwalk" / "espn_game_athletes" / str(season)


def _write_json(path: Path, payload: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    tmp.replace(path)
    return path


def candidate_games(root: "str | Path", season: int) -> "List[str]":
    """Matched, finished ESPN games with play-by-play: the ones whose summary names players.

    Read from what stage 06 left on disk (the crosswalk and its scoreboard days), so it costs nothing.
    """
    matched = set(xwalk.load_espn_game_index(root, season).values())
    out = set()
    for day in sorted(xwalk.scoreboard_cache_dir(root, season).glob("*.json")):
        for event in json.loads(day.read_text(encoding="utf-8")).get("events") or []:
            game = (event.get("competitions") or [{}])[0]
            status = (game.get("status") or event.get("status") or {}).get("type") or {}
            if game.get("playByPlayAvailable") and status.get("completed"):
                out.add(str(event.get("id")))
    return sorted(out & matched, key=int)


def _clean_name(name: "Optional[str]") -> "Optional[str]":
    """ESPN writes some players with their position in the name: ``"Xander - P Mercurius"`` and, in older
    seasons, ``"J.C. (P) Flowers"``."""
    if not name:
        return None
    name = re.sub(r"\s+-\s+[A-Z0-9]{1,3}\s+", " ", name)
    return " ".join(re.sub(r"\([A-Z0-9]{1,3}\)", " ", name).split())


def game_athletes(payload: dict) -> "List[dict]":
    """``{team_id, athlete_id, name, jersey}`` for each player a summary names, once per team."""
    found: "dict[tuple[str, str], dict]" = {}

    def add(team: dict, entry: dict) -> None:
        athlete = entry.get("athlete") or {}
        team_id, athlete_id = (team.get("team") or {}).get("id"), athlete.get("id")
        if team_id is None or athlete_id is None:
            return
        row = found.setdefault(
            (str(team_id), str(athlete_id)),
            {
                "team_id": str(team_id),
                "athlete_id": str(athlete_id),
                "name": None,
                "jersey": None,
            },
        )
        row["name"] = row["name"] or _clean_name(athlete.get("displayName"))
        row["jersey"] = row["jersey"] or entry.get("jersey") or athlete.get("jersey")

    for team in payload.get("rosters") or []:
        for entry in team.get("roster") or []:
            add(team, entry)
    for team in (payload.get("boxscore") or {}).get("players") or []:
        for table in team.get("statistics") or []:
            for entry in table.get("athletes") or []:
                add(team, entry)
    return [found[k] for k in sorted(found)]


def _live_fetch_game(espn_game_id: str) -> dict:
    # Resolved at call time so tests can patch it there (as in the scoreboard fetch).
    from sportsdataverse.baseball import college_baseball

    # Never through the response cache: the athlete list is the cache, and a payload is 600 KB.
    return college_baseball.espn_college_baseball_summary(
        event_id=espn_game_id, return_parsed=False, cache_ttl=0
    )


def harvest(
    root: "str | Path",
    season: int,
    *,
    max_games: "Optional[int]" = None,
    fetch_game: "Optional[FetchGameFn]" = None,
    spacing: float = REQUEST_SPACING,
    sleep: "Callable[[float], None]" = time.sleep,
) -> "dict[str, int]":
    """Keep the athlete list of every candidate game not on disk yet.

    Returns:
        Counts: ``games`` (candidates), ``kept`` (on disk before), ``fetched``, ``no_data`` (ESPN has no
        such summary, kept as an empty list) and ``failed``.

    Raises:
        HarvestStopped: After :data:`MAX_FAILURES_IN_A_ROW` failures running.
    """
    from sportsdataverse.errors import NoDataError

    out_dir = athletes_dir(root, season)
    games = candidate_games(root, season)
    todo = [g for g in games if not (out_dir / f"{g}.json").is_file()]
    counts = {
        "games": len(games),
        "kept": len(games) - len(todo),
        "fetched": 0,
        "no_data": 0,
        "failed": 0,
    }
    running = 0
    for i, game in enumerate(todo[:max_games]):
        if i:
            sleep(spacing)
        try:
            payload = (fetch_game or _live_fetch_game)(game)
            # A 200 without a header is not a summary; keeping it would read as "no players".
            if not payload.get("header"):
                raise ValueError("answer has no header")
            athletes, outcome = game_athletes(payload), "fetched"
        except NoDataError:
            athletes, outcome = [], "no_data"
        except Exception as e:  # any other failure leaves the answer unknown
            counts["failed"] += 1
            running += 1
            print(f"[player_xwalk] {season} {game}: {type(e).__name__}: {e}", flush=True)
            if running >= MAX_FAILURES_IN_A_ROW:
                raise HarvestStopped(f"{running} failed requests in a row; {counts}") from e
            continue
        running = 0
        counts[outcome] += 1
        _write_json(out_dir / f"{game}.json", athletes)
        if (i + 1) % 100 == 0:
            print(f"[player_xwalk] {season}: {i + 1}/{len(todo)} requests  {counts}", flush=True)
    return counts


def espn_side(root: "str | Path", season: int) -> pl.DataFrame:
    """One row per ESPN team and athlete: ``espn_team_id``, ``id``, ``name``, ``jersey``, ``games``."""
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import _collapse_espn

    rows = [
        {
            "espn_game_id": path.stem,
            "espn_team_id": a["team_id"],
            "id": a["athlete_id"],
            "name": _clean_name(a["name"]),
            "jersey": a["jersey"],
        }
        for path in sorted(athletes_dir(root, season).glob("*.json"))
        for a in json.loads(path.read_text(encoding="utf-8"))
    ]
    frame = pl.DataFrame(rows, schema=_ATHLETE_SCHEMA)
    real = pl.col("jersey").drop_nulls().n_unique().over("espn_game_id", "espn_team_id") > 1
    side = _collapse_espn(frame.with_columns(pl.when(real).then("jersey")).drop("espn_game_id"))
    games = frame.group_by("espn_team_id", "id").agg(pl.len().alias("games"))
    return side.join(games, on=["espn_team_id", "id"], how="left").sort("espn_team_id", "id")


def _first_and_surname(name: "Optional[str]") -> "tuple[str, List[str]]":
    """``"J.B. Van Dyke"`` -> ``("jb", ["van", "dyke"])``; no surname gives an empty list."""
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import _person

    words = _person(name).split()
    n = 0
    while n < len(words) - 1 and len(words[n]) == 1:
        n += 1
    n = max(n, 1)
    return "".join(words[:n]), words[n:]


def split_short_names(
    ncaa: pl.DataFrame, espn: pl.DataFrame
) -> "tuple[pl.DataFrame, dict[tuple[str, str], List[str]]]":
    """Find the roster player behind each ESPN name whose first name is shortened, or is the longer form.

    ``"N. Squires"`` is Nate Squires, ``"Re. Roper"`` Reid Roper and ``"Cameron Foster"`` Cam Foster: one
    first name starts the other and the surname is the same. That must fit exactly one player of the
    team's WHOLE roster. With Jake and John Smith both on it, ``"J. Smith"`` stays unlinked, even when
    one of them has an ESPN id already.

    Returns:
        ``espn`` with the initials and dotted abbreviations that fit somebody blanked, so that no other
        tier guesses at them, and ``{(espn_team_id, ncaa_player_id): ESPN ids}``, the id in most games
        first. A name the roster has letter for letter is not a short one.
    """
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import _person

    listed: "set[tuple[str, str]]" = set()
    roster: "dict[tuple[str, str], List[tuple[str, str]]]" = {}
    for team, player, name in ncaa.select("espn_team_id", "id", "name").iter_rows():
        first, surname = _first_and_surname(name)
        if team is None or not surname:
            continue
        listed.add((team, _person(name)))
        # Under "Van Dyke" and "Dyke": the source may keep only the last word of a surname.
        for key in {"".join(surname), surname[-1]}:
            roster.setdefault((team, key), []).append((first, player))
    links: "dict[tuple[str, str], List[str]]" = {}
    blank: "set[tuple[str, str]]" = set()
    order = espn.sort("games", pl.col("id").cast(pl.Int64), descending=[True, False])
    for team, athlete, name in order.select("espn_team_id", "id", "name").iter_rows():
        first, surname = _first_and_surname(name)
        if not surname or (team, _person(name)) in listed:
            continue
        fits = {
            player
            for other, player in roster.get((team, "".join(surname)), [])
            if other.startswith(first) or first.startswith(other)
        }
        if fits and (len(first) == 1 or name.split()[0].endswith(".")):
            blank.add((team, athlete))
        if len(fits) == 1:
            links.setdefault((team, *fits), []).append(athlete)
    names = [
        None if (team, athlete) in blank else name
        for team, athlete, name in espn.select("espn_team_id", "id", "name").iter_rows()
    ]
    return espn.with_columns(pl.Series("name", names, dtype=pl.Utf8)), links


def _all_ids(row: dict) -> "List[str]":
    return [i for i in (row["espn_athlete_id"], *(row["espn_other_athlete_ids"] or [])) if i]


def link_short_names(
    frame: pl.DataFrame, links: "dict[tuple[str, str], List[str]]"
) -> pl.DataFrame:
    """Add the ids :func:`split_short_names` found: a link where a player has none, else one more id.

    Nothing already matched is moved: an id in use on the team is skipped, and a new one never replaces a
    player's first id. An id that would stand for two different NCAA players (it can appear on two teams)
    is left out.
    """
    rows = frame.to_dicts()
    used = {(row["espn_team_id"], i) for row in rows for i in _all_ids(row)}
    owners: "dict[str, set[str]]" = {}
    for row in rows:
        for i in _all_ids(row):
            owners.setdefault(i, set()).add(row["ncaa_player_id"])
    new = {
        (team, player): [i for i in ids if (team, i) not in used]
        for (team, player), ids in links.items()
    }
    for (_, player), ids in new.items():
        for i in ids:
            owners.setdefault(i, set()).add(player)
    for row in rows:
        ids = new.get((row["espn_team_id"], row["ncaa_player_id"]), [])
        ids = [i for i in ids if len(owners[i]) == 1]
        if ids and row["espn_athlete_id"] is None:
            row["espn_athlete_id"], *ids = ids
            row["match_method"], row["unmatched_reason"] = SHORT_FIRST_NAME, None
        if ids:
            row["espn_other_athlete_ids"] = [*(row["espn_other_athlete_ids"] or []), *ids]
    return pl.DataFrame(rows, schema=frame.schema)


def merge_repeat_ids(ncaa: pl.DataFrame, espn: pl.DataFrame) -> "tuple[pl.DataFrame, pl.DataFrame]":
    """Fold the other ESPN ids of a player into one.

    About one player in twelve has more than one ESPN id in a season (2,305 across 2019 and 2021 to 2026):
    mostly a new record from some date on, sometimes one id as a hitter and one as a pitcher (J.C. Flowers,
    Florida State 2019: 18671 and 26434). In all 19 pairs checked where both ids played in one game, they
    shared a position and lineup slot (or a pitching line), or one batted and the other pitched. Two
    athletes of one team with the same name are one person when the NCAA roster has that name exactly once;
    with two on the roster they stay apart, and the matcher leaves them NULL.

    Returns:
        ``espn`` with one id per person (the one in most games, then the lowest), and
        ``espn_team_id`` / ``espn_athlete_id`` / ``espn_other_athlete_ids`` for the folded ones.
    """
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import _keyed

    key = ["espn_team_id", "nk"]
    once = (
        _keyed(ncaa).drop_nulls("espn_team_id").group_by(key).len().filter(pl.col("len") == 1)
    ).select(key)
    people = (
        _keyed(espn)
        .filter(pl.col("nk") != "")
        .join(once, on=key, how="semi")
        .sort(pl.col("games"), pl.col("id").cast(pl.Int64), descending=[True, False])
        .group_by(key, maintain_order=True)
        .agg(pl.col("id"))
        .filter(pl.col("id").list.len() > 1)
        .select(
            "espn_team_id",
            pl.col("id").list.first().alias("espn_athlete_id"),
            pl.col("id").list.slice(1).alias("espn_other_athlete_ids"),
        )
    )
    extra = people.select(
        "espn_team_id",
        pl.col("espn_other_athlete_ids").alias("id"),
    ).explode("id", empty_as_null=False)
    return espn.join(extra, on=["espn_team_id", "id"], how="anti"), people


def _same_surname(a: "Optional[str]", b: "Optional[str]") -> bool:
    """Two names of at least two words whose last word, or everything after the first, is alike."""
    from sportsdataverse._common_crosswalk_basketball import jaro_winkler
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import _person

    x, y = _person(a).split(), _person(b).split()
    if len(x) < 2 or len(y) < 2:
        return False
    # The second form covers "VanDyke" / "Van Dyke" and "Rivera Flores" / "Rivera".
    pairs = ((x[-1], y[-1]), ("".join(x[1:]), "".join(y[1:])))
    return any(jaro_winkler(*pair) >= SURNAME_FLOOR for pair in pairs)


def drop_weak_fuzzy(frame: pl.DataFrame, ncaa: pl.DataFrame, espn: pl.DataFrame) -> pl.DataFrame:
    """Take back the ``jaro_winkler`` matches whose surnames differ.

    Jaro-Winkler rewards a shared start, so a shared first name alone clears the floor: in 2025 it paired
    Aiden Kwon with ESPN's Aiden Watson (0.93) and John Lawson with an athlete named only "Johnson" (0.927).
    """
    names = frame.join(
        ncaa.select(
            "ncaa_team_id", pl.col("id").alias("ncaa_player_id"), pl.col("name").alias("a")
        ),
        on=["ncaa_team_id", "ncaa_player_id"],
        how="left",
        validate="1:1",
        maintain_order="left",
    ).join(
        espn.select(
            "espn_team_id", pl.col("id").alias("espn_athlete_id"), pl.col("name").alias("b")
        ),
        on=["espn_team_id", "espn_athlete_id"],
        how="left",
        maintain_order="left",
    )
    weak = pl.Series(
        [
            method == "jaro_winkler" and not _same_surname(a, b)
            for method, a, b in names.select("match_method", "a", "b").iter_rows()
        ],
        dtype=pl.Boolean,
    )
    return frame.with_columns(
        pl.when(weak).then(None).otherwise("espn_athlete_id").alias("espn_athlete_id"),
        pl.when(weak).then(None).otherwise("match_method").alias("match_method"),
        pl.when(weak)
        .then(pl.lit("no_candidate"))
        .otherwise("unmatched_reason")
        .alias("unmatched_reason"),
    )


def ncaa_side(root: "str | Path", season: int, teams: pl.DataFrame) -> pl.DataFrame:
    """The season's NCAA rosters with each team's ESPN id (null outside the crosswalk), all ``Utf8``."""
    path = Path(root) / "ncaa" / "rosters" / "parquet" / f"{season}.parquet"
    jersey = pl.col("jersey").cast(pl.Utf8).str.strip_chars()
    roster = pl.read_parquet(path).select(
        pl.col("team_id").cast(pl.Int64).cast(pl.Utf8).alias("ncaa_team_id"),
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("id"),
        pl.col("player_name").alias("name"),
        pl.when(jersey != "").then(jersey).alias("jersey"),
    )
    lookup = teams.select(
        pl.col("ncaa_season_team_id").alias("ncaa_team_id"), pl.col("espn_team_id")
    )
    assert roster.schema["ncaa_team_id"] == lookup.schema["ncaa_team_id"], "id dtype drift"
    return (
        roster.drop_nulls("id")
        .unique(["ncaa_team_id", "id"], keep="first", maintain_order=True)
        .join(lookup, on="ncaa_team_id", how="left", validate="m:1")
    )


def build_season_xwalk(
    root: "str | Path", season: int, *, team_xwalk: "Optional[pl.DataFrame]" = None
) -> pl.DataFrame:
    """The season's player crosswalk from what is on disk; one row per NCAA roster entry."""
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import match_players

    teams = xwalk.team_map(
        team_xwalk if team_xwalk is not None else xwalk.fetch_team_xwalk(), season
    )
    ncaa = ncaa_side(root, season, teams)
    named, short = split_short_names(ncaa, espn_side(root, season))
    espn, repeats = merge_repeat_ids(ncaa, named)
    frame = drop_weak_fuzzy(match_players(ncaa, espn), ncaa, espn).join(
        repeats, on=["espn_team_id", "espn_athlete_id"], how="left", maintain_order="left"
    )
    return link_short_names(frame, short)


def summary_line(frame: pl.DataFrame, espn_players: int) -> str:
    """The match rate over every roster row, over teams ESPN has players for, and of ESPN's players."""
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import summarize

    s = summarize(frame)  # its own "matched" counts only the shared matcher's methods
    matched = frame.get_column("espn_athlete_id").count()
    covered = s["players"] - s["no_espn_team"] - s["no_espn_players"]
    other = frame.get_column("espn_other_athlete_ids").drop_nulls().explode(empty_as_null=False)
    linked = pl.concat([frame.get_column("espn_athlete_id").drop_nulls(), other]).n_unique()

    def pct(n: int, of: int) -> str:
        return f"{n}/{of} ({100 * n / of:.1f}%)" if of else f"{n}/0"

    return (
        f"roster rows {pct(matched, s['players'])}  "
        f"on teams with ESPN players {pct(matched, covered)}  "
        f"ESPN players linked {pct(linked, espn_players)}  "
        + " ".join(f"{k}={v}" for k, v in s.items() if k not in ("players", "matched"))
    )


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--season", type=int, nargs="+", required=True, help="calendar year(s) (2026 = spring 2026)"
    )
    ap.add_argument("--root", default=str(REPO_ROOT))
    ap.add_argument("--max", type=int, default=None, help="ask ESPN for at most N games per season")
    ap.add_argument("--no-fetch", action="store_true", help="match only what is on disk")
    args = ap.parse_args(argv)
    root = Path(args.root)

    team_xwalk = xwalk.fetch_team_xwalk()
    rc = 0
    for season in args.season:
        if not args.no_fetch:
            try:
                counts = harvest(root, season, max_games=args.max)
            except HarvestStopped as e:
                print(f"[player_xwalk] {season}: STOPPED, re-run later: {e}", flush=True)
                return 1
            print(f"[player_xwalk] {season}: {counts}", flush=True)
            rc = rc or int(counts["failed"] > 0)
        espn = espn_side(root, season).height
        if espn == 0:
            print(f"[player_xwalk] {season}: no ESPN players on disk, nothing written", flush=True)
            continue
        frame = build_season_xwalk(root, season, team_xwalk=team_xwalk)
        path = _write_json(xwalk_path(root, season), frame.to_dicts())
        print(f"[player_xwalk] {season}: {summary_line(frame, espn)} -> {path}", flush=True)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
