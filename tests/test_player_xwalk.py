"""Stage 08 player crosswalk tests -- real ESPN summary, scoreboard and NCAA rosters, offline."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from ncaa_pbp import player_xwalk, xwalk
from sportsdataverse.errors import AssetFetchError, NoDataError

FIXTURES = Path(__file__).parent / "fixtures" / "player_xwalk"
SEASON = 2026
GAME, SIBLING, NO_PBP = (
    e["id"] for e in json.loads((FIXTURES / "scoreboard_2026.json").read_text("utf-8"))["events"]
)
GEORGIA, OKLAHOMA = "78", "112"


def _summary() -> dict:
    return json.loads((FIXTURES / "summary_401874444.json").read_text("utf-8"))


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """A repo tree holding what stages 05 and 06 leave behind."""
    rosters = tmp_path / "ncaa" / "rosters" / "parquet"
    days = xwalk.scoreboard_cache_dir(tmp_path, SEASON)
    index = xwalk.xwalk_path(tmp_path, SEASON)
    for d in (rosters, days, index.parent):
        d.mkdir(parents=True)
    shutil.copy(FIXTURES / "rosters_2026.parquet", rosters / f"{SEASON}.parquet")
    shutil.copy(FIXTURES / "scoreboard_2026.json", days / "20260615.json")
    # one committed scoreboard day holds an empty event (2021/20210316.json)
    (days / "20260616.json").write_text('{"events": [{}]}', encoding="utf-8")
    index.write_text(
        json.dumps(
            [
                {"contest_id": str(i), "espn_game_id": g, "match_method": "exact"}
                for i, g in enumerate((GAME, SIBLING, NO_PBP))
            ]
        ),
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture
def teams() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "team_xwalk_2026.parquet")


def _boom(game: str) -> dict:
    raise AssertionError(f"network fetch attempted for {game}")


def test_only_matched_games_with_play_by_play_are_asked_for(root: Path) -> None:
    assert player_xwalk.candidate_games(root, SEASON) == sorted([GAME, SIBLING])
    xwalk.xwalk_path(root, SEASON).write_text(
        json.dumps([{"contest_id": "1", "espn_game_id": GAME, "match_method": "exact"}]), "utf-8"
    )
    assert player_xwalk.candidate_games(root, SEASON) == [GAME]


def test_an_unfinished_game_is_left_for_a_later_run(root: Path) -> None:
    day = xwalk.scoreboard_cache_dir(root, SEASON) / "20260615.json"
    payload = json.loads(day.read_text("utf-8"))
    payload["events"][0]["competitions"][0]["status"]["type"]["completed"] = False
    day.write_text(json.dumps(payload), "utf-8")
    assert player_xwalk.candidate_games(root, SEASON) == [SIBLING]


def test_a_summary_gives_every_player_of_both_lists_once() -> None:
    athletes = player_xwalk.game_athletes(_summary())
    assert len(athletes) == 26  # 23 in rosters, 3 more only in the box score
    assert {a["team_id"] for a in athletes} == {GEORGIA, OKLAHOMA}
    names = {a["name"] for a in athletes}
    assert "Xander Mercurius" in names  # ESPN: "Xander - P Mercurius"
    assert not any(" - " in n for n in names)


def test_harvest_keeps_each_game_and_never_asks_twice(root: Path) -> None:
    asked: "list[str]" = []
    waits: "list[float]" = []

    def fetch(game: str) -> dict:
        asked.append(game)
        return _summary()

    counts = player_xwalk.harvest(root, SEASON, fetch_game=fetch, sleep=waits.append)
    assert asked == sorted([GAME, SIBLING])
    assert waits == [player_xwalk.REQUEST_SPACING]
    assert counts == {"games": 2, "kept": 0, "fetched": 2, "no_data": 0, "failed": 0}
    again = player_xwalk.harvest(root, SEASON, fetch_game=_boom)
    assert again == {"games": 2, "kept": 2, "fetched": 0, "no_data": 0, "failed": 0}


def test_max_games_limits_the_requests(root: Path) -> None:
    counts = player_xwalk.harvest(
        root, SEASON, max_games=1, fetch_game=lambda g: _summary(), sleep=lambda s: None
    )
    assert counts["fetched"] == 1


@pytest.mark.parametrize(
    "answer", [AssetFetchError("HTTP 403"), ValueError("HTTP 400"), {}, {"code": 500}]
)
def test_a_failed_fetch_leaves_nothing_behind(root: Path, answer: "Exception | dict") -> None:
    def fetch(game: str) -> dict:
        if isinstance(answer, Exception):
            raise answer
        return answer

    counts = player_xwalk.harvest(root, SEASON, fetch_game=fetch, sleep=lambda s: None)
    assert (counts["failed"], counts["fetched"]) == (2, 0)
    assert not list(player_xwalk.athletes_dir(root, SEASON).glob("*"))


def test_a_game_espn_does_not_have_is_kept_as_empty(root: Path) -> None:
    def fetch(game: str) -> dict:
        raise NoDataError("404")

    counts = player_xwalk.harvest(root, SEASON, fetch_game=fetch, sleep=lambda s: None)
    assert counts["no_data"] == 2
    assert player_xwalk.harvest(root, SEASON, fetch_game=_boom)["kept"] == 2
    assert player_xwalk.espn_side(root, SEASON).height == 0


def test_failures_in_a_row_stop_the_run(root: Path, monkeypatch) -> None:
    monkeypatch.setattr(player_xwalk, "candidate_games", lambda r, s: [str(i) for i in range(40)])
    asked: "list[str]" = []

    def fetch(game: str) -> dict:
        asked.append(game)
        if game == "3":  # a success starts the count again
            return _summary()
        raise AssetFetchError("HTTP 403")

    with pytest.raises(player_xwalk.HarvestStopped):
        player_xwalk.harvest(root, SEASON, fetch_game=fetch, sleep=lambda s: None)
    assert len(asked) == 4 + player_xwalk.MAX_FAILURES_IN_A_ROW


def test_every_espn_player_of_the_game_finds_an_ncaa_player(root: Path, teams) -> None:
    player_xwalk.harvest(root, SEASON, max_games=1, fetch_game=lambda g: _summary())
    frame = player_xwalk.build_season_xwalk(root, SEASON, team_xwalk=teams)
    roster = pl.read_parquet(root / "ncaa" / "rosters" / "parquet" / f"{SEASON}.parquet")
    assert frame.height == roster.height
    hits = frame.drop_nulls("espn_athlete_id")
    assert hits["espn_athlete_id"].n_unique() == hits.height == 26
    names = dict(roster.select("player_id", "player_name").iter_rows())
    found = {e: names[n] for n, e in hits.select("ncaa_player_id", "espn_athlete_id").iter_rows()}
    assert found["4091989"] == "Xander Mercurius"
    # ids are plain digits, the third roster has no ESPN team
    assert hits["ncaa_player_id"].str.contains(r"^\d+$").all()
    assert frame.filter(pl.col("unmatched_reason") == "no_espn_team").height > 0
    assert "ESPN players linked 26/26 (100.0%)" in player_xwalk.summary_line(frame, 26)


def test_the_placeholder_jersey_is_not_a_jersey(root: Path) -> None:
    player_xwalk.harvest(root, SEASON, max_games=1, fetch_game=lambda g: _summary())
    assert player_xwalk.espn_side(root, SEASON)["jersey"].null_count() == 26
    # the day ESPN fills them in, a team-game with more than one number counts
    path = player_xwalk.athletes_dir(root, SEASON) / f"{GAME}.json"
    path = path if path.is_file() else path.with_name(f"{SIBLING}.json")
    rows = json.loads(path.read_text("utf-8"))
    for i, row in enumerate(r for r in rows if r["team_id"] == GEORGIA):
        row["jersey"] = str(i)
    path.write_text(json.dumps(rows), "utf-8")
    side = player_xwalk.espn_side(root, SEASON)
    assert side.filter(pl.col("espn_team_id") == GEORGIA)["jersey"].null_count() == 0
    assert side.filter(pl.col("espn_team_id") == OKLAHOMA)["jersey"].drop_nulls().len() == 0


def test_main_writes_the_crosswalk_and_reports_a_stop(
    root: Path, teams, monkeypatch, capsys
) -> None:
    monkeypatch.setattr(xwalk, "fetch_team_xwalk", lambda: teams)
    monkeypatch.setattr(player_xwalk.time, "sleep", lambda s: None)
    monkeypatch.setattr(player_xwalk, "MAX_FAILURES_IN_A_ROW", 2)
    argv = ["--season", str(SEASON), "--root", str(root)]

    def refuse(game: str) -> dict:
        raise AssetFetchError("HTTP 403")

    monkeypatch.setattr(player_xwalk, "_live_fetch_game", refuse)
    assert player_xwalk.main(argv) == 1
    assert player_xwalk.main([*argv, "--no-fetch"]) == 0  # nothing on disk, nothing written
    assert not player_xwalk.xwalk_path(root, SEASON).exists()

    monkeypatch.setattr(player_xwalk, "_live_fetch_game", lambda g: _summary())
    assert player_xwalk.main(argv) == 0
    rows = json.loads(player_xwalk.xwalk_path(root, SEASON).read_text("utf-8"))
    assert set(rows[0]) == {
        "ncaa_team_id",
        "ncaa_player_id",
        "espn_team_id",
        "espn_athlete_id",
        "match_method",
        "unmatched_reason",
        "espn_other_athlete_ids",
    }
    assert "ESPN players linked 26/26" in capsys.readouterr().out


def test_the_live_fetch_goes_through_the_wrapper(monkeypatch) -> None:
    """The real wrapper accepts the call and asks for the game's summary, uncached."""
    from sportsdataverse import _codegen_runtime

    seen: dict = {}

    def fake(download, url, params=None, **kwargs):
        seen.update(url=url, params=params, **kwargs)
        return _summary()

    monkeypatch.setattr(_codegen_runtime, "_download_json", fake)
    assert player_xwalk._live_fetch_game(GAME)["header"]["id"] == GAME
    assert seen["url"].endswith("/baseball/college-baseball/summary")
    assert (str(seen["params"]["event"]), seen["cache_ttl"]) == (GAME, 0)


FLORIDA_STATE = "72"
FLOWERS = ("18671", "26434")  # ESPN's ids for J.C. Flowers as a hitter and as a pitcher


def _florida_state(root: Path, *, cleaned: bool = True) -> "tuple[pl.DataFrame, pl.DataFrame]":
    """Both sides of Florida State 2019, from one real game and the season's roster."""
    payload = json.loads((FIXTURES / "summary_391661058.json").read_text("utf-8"))
    rows = player_xwalk.game_athletes(payload)
    if not cleaned:  # files saved before the tags were stripped hold ESPN's own text
        raw = {
            a["athlete"]["id"]: a["athlete"]["displayName"]
            for t in payload["boxscore"]["players"]
            for s in t["statistics"]
            for a in s["athletes"]
        }
        rows = [{**r, "name": raw[r["athlete_id"]]} for r in rows]
    out = player_xwalk.athletes_dir(root, 2019)
    out.mkdir(parents=True, exist_ok=True)
    (out / "391661058.json").write_text(json.dumps(rows), "utf-8")
    shutil.copy(
        FIXTURES / "rosters_2019.parquet", root / "ncaa" / "rosters" / "parquet" / "2019.parquet"
    )
    teams = pl.DataFrame({"ncaa_season_team_id": ["471296"], "espn_team_id": [FLORIDA_STATE]})
    return player_xwalk.ncaa_side(root, 2019, teams), player_xwalk.espn_side(root, 2019)


@pytest.mark.parametrize(
    ("espn", "clean"),
    [
        ("Xander - P Mercurius", "Xander Mercurius"),
        ("J.C. (P) Flowers", "J.C. Flowers"),
        ("J.C. (H) Flowers", "J.C. Flowers"),
        ("Nander De Sedas", "Nander De Sedas"),
        (None, None),
    ],
)
def test_position_tags_leave_the_name(espn: "str | None", clean: "str | None") -> None:
    assert player_xwalk._clean_name(espn) == clean


@pytest.mark.parametrize("cleaned", [True, False])
def test_a_player_with_two_ids_keeps_one_id_and_names_the_other(root: Path, cleaned: bool) -> None:
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import match_players

    ncaa, espn = _florida_state(root, cleaned=cleaned)
    assert set(espn.filter(pl.col("name") == "J.C. Flowers")["id"]) == set(FLOWERS)
    # without the merge the two ids tie and nobody is linked
    tied = match_players(ncaa, espn).filter(pl.col("ncaa_player_id") == "6016050")
    assert tied["espn_athlete_id"].to_list() == [None]
    merged, people = player_xwalk.merge_repeat_ids(ncaa, espn)
    assert people.to_dicts() == [
        {
            "espn_team_id": FLORIDA_STATE,
            "espn_athlete_id": FLOWERS[0],
            "espn_other_athlete_ids": [FLOWERS[1]],
        }
    ]
    assert merged.height == espn.height - 1
    hit = match_players(ncaa, merged).filter(pl.col("ncaa_player_id") == "6016050")
    assert hit["espn_athlete_id"].to_list() == [FLOWERS[0]]


def test_the_id_seen_in_more_games_is_the_one_kept(root: Path) -> None:
    ncaa, espn = _florida_state(root)
    more = espn.with_columns(
        pl.when(pl.col("id") == FLOWERS[1]).then(3).otherwise(1).alias("games")
    )
    people = player_xwalk.merge_repeat_ids(ncaa, more)[1]
    assert people["espn_athlete_id"].to_list() == [FLOWERS[1]]


def test_two_players_of_one_name_on_the_roster_are_never_merged(root: Path) -> None:
    ncaa, espn = _florida_state(root)
    flowers = ncaa.filter(pl.col("id") == "6016050").with_columns(pl.lit("1").alias("id"))
    merged, people = player_xwalk.merge_repeat_ids(pl.concat([ncaa, flowers]), espn)
    assert people.height == 0
    assert merged.height == espn.height


@pytest.mark.parametrize(
    ("ncaa", "espn", "same"),
    [
        # 2025 fuzzy pairs, all at or above the shared matcher's 0.92 on the full name
        ("Aiden Kwon", "Aiden Watson", False),
        ("John Lawson", "Johnson", False),
        ("Nelson Rivera Flores", "Nelson Rivera", True),
        ("Jafet Martinez Delgado", "Jafet Martinez", True),
        ("Packy Bradley-Cooney", "Packy Bradley", True),
        ("Carlos Rodriguez-Velez", "Carlos Rodriguez", True),
        ("Ty VanDyke", "Ty Van Dyke", True),
        (None, "Ty Van Dyke", False),
    ],
)
def test_a_fuzzy_pair_must_share_a_surname(ncaa: "str | None", espn: str, same: bool) -> None:
    assert player_xwalk._same_surname(ncaa, espn) is same


def test_only_the_weak_fuzzy_match_is_taken_back() -> None:
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import match_players

    # Prairie View 2025: the roster rows are real; ESPN names athlete 17324 only "Johnson".
    ncaa = pl.DataFrame(
        {
            "ncaa_team_id": ["596651"] * 2,
            "id": ["8885082", "9301189"],
            "name": ["John Lawson", "Brayden Johnson"],
            "jersey": ["43", "0"],
            "espn_team_id": ["188"] * 2,
        }
    )
    espn = pl.DataFrame(
        {
            "espn_team_id": ["188"] * 2,
            "id": ["17324", "1"],
            "name": ["Johnson", "Brayden Johnson"],
            "jersey": pl.Series([None, None], dtype=pl.Utf8),
        }
    )
    before = match_players(ncaa, espn)
    assert before["match_method"].to_list() == ["jaro_winkler", "name"]
    after = player_xwalk.drop_weak_fuzzy(before, ncaa, espn)
    assert after.columns == before.columns
    assert after["espn_athlete_id"].to_list() == [None, "1"]
    assert after["match_method"].to_list() == [None, "name"]
    assert after["unmatched_reason"].to_list() == ["no_candidate", None]


ILLINOIS, NOTRE_DAME = "153", "81"


def _illinois(root: Path) -> pl.DataFrame:
    """Leaves the 2015 game and both rosters on disk; returns the two teams' crosswalk rows."""
    payload = json.loads((FIXTURES / "summary_351511081.json").read_text("utf-8"))
    out = player_xwalk.athletes_dir(root, 2015)
    out.mkdir(parents=True)
    (out / "351511081.json").write_text(json.dumps(player_xwalk.game_athletes(payload)), "utf-8")
    shutil.copy(
        FIXTURES / "rosters_2015.parquet", root / "ncaa" / "rosters" / "parquet" / "2015.parquet"
    )
    return pl.DataFrame(
        {
            "season": [2015, 2015],
            "ncaa_season_team_id": ["17877", "17958"],
            "espn_team_id": [ILLINOIS, NOTRE_DAME],
        }
    )


def _sides(root: Path) -> "tuple[pl.DataFrame, pl.DataFrame, dict]":
    """Both sides of the 2015 game and the NCAA id of each roster name."""
    ncaa = player_xwalk.ncaa_side(root, 2015, _illinois(root))
    return ncaa, player_xwalk.espn_side(root, 2015), dict(ncaa.select("name", "id").iter_rows())


def test_every_player_of_a_2015_game_is_found_by_a_short_first_name(root: Path) -> None:
    frame = player_xwalk.build_season_xwalk(root, 2015, team_xwalk=_illinois(root))
    hits = frame.drop_nulls("espn_athlete_id")
    assert hits["espn_athlete_id"].n_unique() == hits.height == 21
    methods = dict(hits.group_by("match_method").len().iter_rows())
    assert methods == {"name": 7, "short_first_name": 14}
    roster = pl.read_parquet(FIXTURES / "rosters_2015.parquet")
    names = dict(roster.select("player_id", "player_name").iter_rows())
    found = {e: names[n] for n, e in hits.select("ncaa_player_id", "espn_athlete_id").iter_rows()}
    assert found["10306"] == "Reid Roper"  # ESPN: "Re. Roper"
    assert found["9340"] == "Ryne Roper"  # ESPN: "Ry. Roper"
    assert found["9336"] == "Pat McInerney"  # ESPN: "P Mcinerney"
    assert hits["unmatched_reason"].null_count() == hits.height
    line = player_xwalk.summary_line(frame, 21)
    assert "roster rows 21/71 (29.6%)" in line
    assert "ESPN players linked 21/21 (100.0%)" in line


def test_an_initial_that_fits_two_players_links_neither(root: Path) -> None:
    # Notre Dame had Cavan and Conor Biggio; "C. Biggio" is ESPN's own short name for Cavan.
    ncaa, espn, _ = _sides(root)
    short = pl.when(pl.col("id") == "10024").then(pl.lit("C. Biggio")).otherwise("name")
    named, links = player_xwalk.split_short_names(ncaa, espn.with_columns(short.alias("name")))
    assert "10024" not in [i for found in links.values() for i in found]
    # and the fuzzy tier does not get to guess
    assert named.filter(pl.col("id") == "10024")["name"].to_list() == [None]


@pytest.mark.parametrize("espn_name", ["Will Krug", "William Krug", "W. Krug", "Wi. Krug"])
def test_either_first_name_may_be_the_short_one(root: Path, espn_name: str) -> None:
    ncaa, espn, ids = _sides(root)
    krug = espn.filter(pl.col("id") == "10307").with_columns(pl.lit(espn_name).alias("name"))
    links = player_xwalk.split_short_names(ncaa, krug)[1]
    # "Will Krug" is the roster's own spelling: the full-name tier has it
    assert links == ({} if espn_name == "Will Krug" else {(ILLINOIS, ids["Will Krug"]): ["10307"]})


def test_a_different_first_name_or_surname_is_not_a_short_one(root: Path) -> None:
    ncaa, espn, _ = _sides(root)
    krug = espn.filter(pl.col("id") == "10307")
    for name in ("Walt Krug", "W. Kruger", "Krug", None):
        named, links = player_xwalk.split_short_names(
            ncaa, krug.with_columns(pl.lit(name, dtype=pl.Utf8).alias("name"))
        )
        assert links == {}
        assert named["name"].to_list() == [name]


def test_a_short_name_never_moves_a_match(root: Path) -> None:
    ncaa, espn, ids = _sides(root)
    from sportsdataverse.scrape.ncaa.espn_player_xwalk import match_players

    # Lane Richards is matched by name; a second record of him by initial becomes his other id.
    frame = match_players(ncaa, espn).with_columns(
        pl.lit(None, dtype=pl.List(pl.Utf8)).alias("espn_other_athlete_ids")
    )
    lane, reid = ids["Lane Richards"], ids["Reid Roper"]
    out = player_xwalk.link_short_names(
        frame,
        {
            (NOTRE_DAME, lane): ["1", "10029"],
            (ILLINOIS, reid): ["10306", "2"],
            (ILLINOIS, ids["Ryne Roper"]): ["3"],
            (NOTRE_DAME, ids["Conor Biggio"]): ["3"],  # one id, two players: neither
        },
    )
    rows = {r["ncaa_player_id"]: r for r in out.to_dicts()}
    before = {r["ncaa_player_id"]: r for r in frame.to_dicts()}
    assert rows[lane] == {**before[lane], "espn_other_athlete_ids": ["1"]}
    assert rows[lane]["espn_athlete_id"] == "10029"
    assert rows[reid]["espn_athlete_id"] == "10306"
    assert rows[reid]["espn_other_athlete_ids"] == ["2"]
    assert rows[reid]["match_method"] == "short_first_name"
    for name in ("Ryne Roper", "Conor Biggio"):
        assert rows[ids[name]] == before[ids[name]]
