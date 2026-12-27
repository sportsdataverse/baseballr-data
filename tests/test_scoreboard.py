"""Stage 01 in season: new games from the scoreboards. Saved pages only (fixtures/ncaa_scoreboard/README.md)."""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from ncaa_pbp import datasets, games, schedules
from ncaa_pbp.discover import parse_contest_ids, team_list_path
from ncaa_pbp.scoreboard import (
    MAX_FAILURES_IN_A_ROW,
    board_dates,
    contest_teams,
    games_on_boards,
    read_board,
    refresh_teams,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures"
BOARD = (FIXTURES / "ncaa_scoreboard" / "mba_d1_2026-05-16.html").read_text(encoding="utf-8")
BASKETBALL = (FIXTURES / "ncaa_scoreboard" / "mbb_d1_2025-11-11.html").read_text(encoding="utf-8")
BUTLER, OPPONENT, GAME, DAY = "614564", "614778", "6506768", date(2026, 5, 16)
TEAM_PAGE = (FIXTURES / "mba_team_page_614564.html").read_text(encoding="utf-8")


def _played() -> "dict[str, set[str]]":
    """The day's games and teams according to the saved team pages."""
    out: "dict[str, set[str]]" = defaultdict(set)
    with open(FIXTURES / "ncaa_scoreboard" / "mba_d1_2026-05-16_teams.csv", newline="") as f:
        for row in csv.DictReader(f):
            out[row["contest_id"]].add(row["team_id"])
    return dict(out)


def _board_with_teams() -> str:
    """The saved baseball page with its team links put back, in the order the site lists them."""
    page = BOARD
    for contest, teams in _played().items():
        links = "".join(f'<a target="TEAMS_WIN" class="skipMask" href="/teams/{t}">T</a>\n' for t in sorted(teams))
        page = page.replace(f'<a target="box_score_{contest}"', f'{links}<a target="box_score_{contest}"')
    return page


def _before(page: str, contest: str = GAME) -> str:
    """The team page as it was before ``contest`` was played: the row is there, its link is not."""
    cut, n = re.subn(rf'<a [^>]*href="/contests/{contest}/[^>]*>(.*?)</a>', "", page, flags=re.S)
    assert n
    return cut


def _site(pages: "dict[str, str]", calls: "list[str]"):
    def fetch(path: str) -> str:
        calls.append(path)
        if path.startswith("season_divisions/"):
            return pages["board"]  # any other date gets this page too, as the site answers a day off
        return pages[path]

    return fetch


def test_scoreboard_lists_exactly_the_games_of_the_saved_team_pages() -> None:
    assert set(contest_teams(BOARD)) == set(_played())
    assert len(_played()) == 138


def test_each_game_owns_the_teams_listed_above_it() -> None:
    got = contest_teams(BASKETBALL)
    assert len(got) == 82
    assert got["6456716"] == {"609576", "609602"}  # Iona at Kansas City
    assert got["6455167"] == {"609601"}  # IU Indy against a school without a page
    assert {len(t) for t in got.values()} == {1, 2}


def test_games_on_boards_reads_one_page_a_day_and_drops_another_days_page() -> None:
    calls: "list[str]" = []
    fetch = _site({"board": _board_with_teams()}, calls)
    got = games_on_boards([date(2026, 5, 15), DAY], 1, fetch)
    assert got == (_played(), 0)
    assert [c.split("/")[1] for c in calls] == ["18783", "18783"]  # Division I baseball, 2025-26
    assert "game_date=05%2F16%2F2026" in calls[1]
    assert games_on_boards([date(2026, 5, 15)], 1, fetch) == ({}, 0)


@pytest.mark.parametrize(
    ("page", "message"),
    [("<html>Access Denied</html>", "not a scoreboard"), (BOARD, "138 of its 138 games name no team")],
)
def test_a_page_that_is_no_scoreboard_is_not_a_day_without_games(page: str, message: str) -> None:
    with pytest.raises(RuntimeError, match=message):
        read_board(DAY, 1, lambda path: page)


def test_a_board_not_read_does_not_cost_the_others() -> None:
    def fetch(path: str) -> str:
        return _board_with_teams() if "05%2F16%2F2026" in path else "<html>Access Denied</html>"

    assert games_on_boards([DAY, date(2026, 5, 17)], 1, fetch) == (_played(), 1)
    with pytest.raises(RuntimeError, match="3 division 1 scoreboards in a row"):
        games_on_boards([date(2026, 5, n) for n in range(17, 25)], 1, fetch)


def test_another_day_every_day_in_midseason_is_an_error() -> None:
    fetch = _site({"board": _board_with_teams()}, [])
    with pytest.raises(RuntimeError, match="no game on 3 division 1 scoreboards"):
        games_on_boards([date(2026, 4, n) for n in (16, 17, 18)], 1, fetch)
    assert games_on_boards([date(2026, 12, n) for n in (29, 30, 31)], 1, fetch) == ({}, 0)


def test_new_game_reaches_the_master_and_only_teams_behind_are_fetched(tmp_path: Path) -> None:
    """The gap this closes: without the scoreboards a second run fetches nothing and the game is never seen."""
    saved = _before(TEAM_PAGE)
    pages = {
        team_list_path(2026, 1): f'<a href="/teams/{BUTLER}">Butler</a><a href="/teams/900001">Idle</a>',
        f"teams/{BUTLER}": saved,
        "teams/900001": "<html>no games</html>",
        "board": _board_with_teams(),
    }
    calls: "list[str]" = []
    fetch = _site(pages, calls)

    def run(days: int) -> int:
        teams = schedules.scrape_season(2026, (1,), root=tmp_path, fetch_fn=fetch)
        rc = 0
        if days:
            rc = schedules.refresh_from_scoreboards(
                2026, teams, days, root=tmp_path, fetch_fn=fetch, today=date(2026, 5, 17)
            )
        datasets.build_schedule_master(tmp_path, 2026)
        return rc

    run(0)
    pages[f"teams/{BUTLER}"] = TEAM_PAGE  # the game is played
    calls.clear()
    run(0)
    assert calls == [] and GAME not in games.contest_ids_from_master(tmp_path, 2026)

    assert run(2) == 0
    assert [c for c in calls if c.startswith("teams/")] == [f"teams/{BUTLER}"]
    assert GAME in games.contest_ids_from_master(tmp_path, 2026)
    master = pl.read_parquet(datasets.master_parquet_path(tmp_path, 2026))
    assert master.filter(pl.col("contest_id") == GAME)["date"].to_list() == ["05/16/2026"]

    calls.clear()
    assert run(2) == 0
    assert [c for c in calls if c.startswith("teams/")] == []  # up to date: the boards alone


def _dir_with(tmp_path: Path, html: str) -> Path:
    schedules.save_page(tmp_path / f"{BUTLER}.html", html)
    return tmp_path


@pytest.mark.parametrize("answer", ["<html>Access Denied</html>", "", RuntimeError("blocked"), "fewer"])
def test_a_bad_answer_keeps_the_saved_page(tmp_path: Path, answer) -> None:
    saved = _before(TEAM_PAGE)
    html_dir = _dir_with(tmp_path, saved)
    if answer == "fewer":
        answer = _before(saved, sorted(parse_contest_ids(saved))[0])

    def fetch(path: str) -> str:
        if isinstance(answer, Exception):
            raise answer
        return answer

    stats = refresh_teams({GAME: {BUTLER}}, [BUTLER], html_dir, fetch)
    assert stats == {"behind": 1, "refreshed": 0, "failed": 1, "unlinked": 0}
    assert (html_dir / f"{BUTLER}.html").read_text(encoding="utf-8") == saved


def test_a_game_not_linked_yet_is_counted_not_failed(tmp_path: Path) -> None:
    saved = _before(TEAM_PAGE)
    html_dir = _dir_with(tmp_path, saved)
    stats = refresh_teams({GAME: {BUTLER, OPPONENT}}, [BUTLER], html_dir, lambda path: saved)
    assert stats == {"behind": 1, "refreshed": 1, "failed": 0, "unlinked": 1}


def test_a_page_with_the_new_game_is_kept_though_two_others_went(tmp_path: Path) -> None:
    html_dir = _dir_with(tmp_path, _before(TEAM_PAGE))
    first, second = sorted(parse_contest_ids(_before(TEAM_PAGE)))[:2]
    now = _before(_before(TEAM_PAGE, first), second)
    stats = refresh_teams({GAME: {BUTLER}}, [BUTLER], html_dir, lambda path: now)
    assert stats == {"behind": 1, "refreshed": 1, "failed": 0, "unlinked": 0}


def test_pages_that_do_not_link_the_listed_games_are_an_error(tmp_path: Path) -> None:
    """What a wrong team for each game would look like."""
    tracked = sorted(set().union(*_played().values()))[:12]
    pages = {"board": _board_with_teams(), **{f"teams/{t}": _before(TEAM_PAGE) for t in tracked}}
    rc = schedules.refresh_from_scoreboards(
        2026, {1: tracked}, 1, root=tmp_path, fetch_fn=_site(pages, []), today=date(2026, 5, 17)
    )
    assert rc == 1


def test_a_division_that_stops_does_not_stop_the_next(tmp_path: Path) -> None:
    pages = {"board": _board_with_teams(), f"teams/{BUTLER}": TEAM_PAGE}
    site = _site(pages, [])

    def fetch(path: str) -> str:
        return "<html>Access Denied</html>" if path.startswith("season_divisions/18783/") else site(path)

    rc = schedules.refresh_from_scoreboards(
        2026, {1: ["900001"], 2: [BUTLER]}, 3, root=tmp_path, fetch_fn=fetch, today=date(2026, 5, 17)
    )
    assert rc == 1
    assert GAME in parse_contest_ids((tmp_path / "ncaa/schedules_html/2026" / f"{BUTLER}.html").read_text())


def test_a_run_of_failures_stops(tmp_path: Path) -> None:
    calls: "list[str]" = []

    def fetch(path: str) -> str:
        calls.append(path)
        raise RuntimeError("blocked")

    with pytest.raises(RuntimeError, match="in a row"):
        refresh_teams(_played(), sorted(set().union(*_played().values())), tmp_path, fetch)
    assert len(calls) == MAX_FAILURES_IN_A_ROW


def test_most_pages_failing_is_an_error(tmp_path: Path) -> None:
    fetch = _site({"board": _board_with_teams(), f"teams/{BUTLER}": "stub"}, [])
    rc = schedules.refresh_from_scoreboards(
        2026, {1: [BUTLER]}, 1, root=tmp_path, fetch_fn=fetch, today=date(2026, 5, 17)
    )
    assert rc == 1


@pytest.mark.parametrize(
    ("season", "today", "want"),
    [
        (2026, date(2026, 5, 17), [date(2026, 5, 15), DAY]),
        (2027, date(2027, 1, 1), []),  # the January 1 cron run
        (2027, date(2027, 1, 16), [date(2027, 1, 15)]),
        (2026, date(2026, 7, 2), [date(2026, 6, 30)]),
        (2026, date(2026, 12, 1), []),  # the monthly runs after the season
    ],
)
def test_board_dates_end_yesterday_and_stay_in_the_season(season: int, today: date, want: list) -> None:
    assert board_dates(season, 2, today) == want


def _main(monkeypatch, tmp_path: Path, fetch, *argv: str) -> int:
    monkeypatch.setattr(schedules, "proxy_pool_from_env", lambda: ["http://p:1"])
    monkeypatch.setattr(schedules, "browser_fetch_fn", lambda proxy_pool=None: fetch)
    return schedules.main(["--season", "2026", "--division", "1", "--root", str(tmp_path), *argv])


def test_a_stopped_refresh_still_builds_the_master(monkeypatch, tmp_path: Path) -> None:
    pages = {team_list_path(2026, 1): f'<a href="/teams/{BUTLER}">Butler</a>', f"teams/{BUTLER}": TEAM_PAGE}

    def fetch(path: str) -> str:
        if path.startswith("season_divisions/"):
            return "<html>Access Denied</html>"
        return pages[path]

    monkeypatch.setattr("ncaa_pbp.scoreboard.board_dates", lambda season, days, today=None: [DAY])
    assert _main(monkeypatch, tmp_path, fetch, "--scoreboard-days", "2") == 1
    assert GAME in games.contest_ids_from_master(tmp_path, 2026)
    assert _main(monkeypatch, tmp_path, fetch) == 0


@pytest.mark.parametrize("argv", [["--scoreboard-days", "2", "--shard", "0/2"], ["--scoreboard-days", "-1"]])
def test_refused_arguments(monkeypatch, tmp_path: Path, argv: "list[str]") -> None:
    with pytest.raises(SystemExit) as exc:
        _main(monkeypatch, tmp_path, None, *argv)
    assert exc.value.code == 2
