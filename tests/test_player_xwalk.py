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
