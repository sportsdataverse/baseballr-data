"""Stage 01, in season -- find new games from the daily scoreboards.

A team page links a game only once it has been played, and stage 01 never fetches a saved page again. So a season
in progress stays at the day its pages were first saved: no new contest id reaches the schedule master, and stage 02
finds nothing to capture. This step reads one scoreboard page per day (sdv-py ``scrape.ncaa.scoreboard``), and
fetches again only the pages of the teams whose saved page does not link a game listed there. The master is then
rebuilt from the pages, as for any other run.

The check is per team, not per night, so a run that was missed or cut short is made up by the next one, and a longer
``--scoreboard-days`` repairs a longer gap without fetching every team.
"""

from __future__ import annotations

import re
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set, Tuple

from ncaa_pbp.discover import FetchFn, parse_contest_ids

#: Failed team pages in a row that mean the session or the site, not the page.
MAX_FAILURES_IN_A_ROW = 5
MAX_BOARD_FAILURES_IN_A_ROW = 3

#: (month, day) range in which every division plays: 2022-2026 have at most one day in a row without a game in it.
EVERY_DAY = ((3, 1), (5, 9))

_LINK_RE = re.compile(r"/teams/(\d+)|/contests/(\d+)/")


def contest_teams(html: str) -> "Dict[str, Set[str]]":
    """``{contest_id: {team_id, ...}}`` from a scoreboard page.

    Each game lists its teams above its box-score link, so a contest owns the team links since the contest before it.
    That order is checked on whole basketball pages, not yet on a baseball one (the README of
    ``tests/fixtures/ncaa_scoreboard``). Were it different, the pages fetched would not link the games, which
    ``refresh_from_scoreboards`` reports.
    A game without a box-score link leaves its teams to the next one: a page fetched for nothing, never one missed.
    An opponent outside the NCAA has no link, so a contest can own one team.
    """
    out: "Dict[str, Set[str]]" = {}
    pending: "Set[str]" = set()
    for m in _LINK_RE.finditer(html or ""):
        if m.group(1):
            pending.add(m.group(1))
        else:
            out.setdefault(m.group(2), set()).update(pending)
            pending = set()
    return out


def board_dates(season: int, days: int, today: "Optional[date]" = None) -> "List[date]":
    """The ``days`` days up to yesterday between January 15 and June 30 of ``season``.

    The first games are on January 30 or later and the last in the final week of June (2022-2026).

    Today is left out: its games are listed before they are played, when no team page links them yet.
    """
    last = today or datetime.now(timezone.utc).date()
    dates = [last - timedelta(days=n) for n in range(days, 0, -1)]
    return [d for d in dates if date(season, 1, 15) <= d <= date(season, 6, 30)]


def read_board(d: date, division: int, fetch_fn: FetchFn) -> "Dict[str, Set[str]]":
    """``{contest_id: {team_id, ...}}`` on one day's scoreboard; empty when the site answers with another day.

    Raises ``RuntimeError`` for a page that is not a scoreboard, or one that names no team for a tenth of its games:
    either would otherwise read as a day with nothing to fetch.
    """
    from sportsdataverse.scrape.ncaa.scoreboard import ncaa_scoreboard_contests

    pages: "List[str]" = []

    def fetch(path: str) -> str:
        pages.append(fetch_fn(path) or "")
        return pages[-1]

    listed = ncaa_scoreboard_contests("baseball", d, division, fetch_html=fetch).get_column("contest_id").to_list()
    if "#game_date" not in pages[-1]:
        raise RuntimeError("the page is not a scoreboard")
    teams = contest_teams(pages[-1])
    bare = sum(not teams[c] for c in listed)
    if bare * 10 > len(listed):
        raise RuntimeError(f"{bare} of its {len(listed)} games name no team")
    return {c: teams[c] for c in listed}


def games_on_boards(
    dates: "Sequence[date]", division: int, fetch_fn: FetchFn
) -> "Tuple[Dict[str, Set[str]], int]":
    """The games of ``dates``' scoreboards, one page per date, and how many boards could not be read.

    A board that fails is counted and the rest are still used. Raises ``RuntimeError`` once
    :data:`MAX_BOARD_FAILURES_IN_A_ROW` fail in a row, and when three or more boards of :data:`EVERY_DAY` list no game
    at all: the site then answers with some other day.
    """
    games: "Dict[str, Set[str]]" = {}
    failed = in_a_row = midseason = 0
    for d in dates:
        try:
            board = read_board(d, division, fetch_fn)
        except Exception as exc:  # noqa: BLE001 - one board must not cost the others
            failed, in_a_row = failed + 1, in_a_row + 1
            print(f"[scoreboard] {d} d{division} not read: {type(exc).__name__}: {exc}", flush=True)
            if in_a_row >= MAX_BOARD_FAILURES_IN_A_ROW:
                raise RuntimeError(f"{in_a_row} division {division} scoreboards in a row not read") from exc
            continue
        in_a_row = 0
        midseason += EVERY_DAY[0] <= (d.month, d.day) <= EVERY_DAY[1]
        print(f"[scoreboard] {d} d{division}: {len(board)} games", flush=True)
        for c, teams in board.items():
            games.setdefault(c, set()).update(teams)
    if midseason >= 3 and not games:
        raise RuntimeError(f"no game on {midseason} division {division} scoreboards in midseason")
    return games, failed


def refresh_teams(
    games: "Dict[str, Set[str]]", tracked: "Sequence[str]", html_dir: Path, fetch_fn: FetchFn
) -> "Dict[str, int]":
    """Fetch again each tracked team's page that does not link one of its ``games``.

    A page without a schedule is not kept, nor one that misses a game and links fewer than the saved page (a cut-off
    body). Raises ``RuntimeError`` once :data:`MAX_FAILURES_IN_A_ROW` fetches fail in a row; pages saved before that
    stay.

    Returns counts: ``behind`` (pages to fetch), ``refreshed``, ``failed``, and ``unlinked`` -- games still missing
    from a fetched page, which the site had not linked yet or never will (a game called off).
    """
    from sportsdataverse.scrape.ncaa.reference import parse_ncaa_team_schedule

    from ncaa_pbp.schedules import save_page

    keep = set(tracked)
    expected: "Dict[str, Set[str]]" = {}
    for contest, teams in games.items():
        for team in teams & keep:
            expected.setdefault(team, set()).add(contest)

    stats: "Counter[str]" = Counter(behind=0, refreshed=0, failed=0, unlinked=0)
    in_a_row = 0
    for team, contests in sorted(expected.items()):
        path = html_dir / f"{team}.html"
        saved = set(parse_contest_ids(path.read_text(encoding="utf-8"))) if path.is_file() else set()
        if contests <= saved:
            continue
        stats["behind"] += 1
        html = error = ""
        try:
            html = fetch_fn(f"teams/{team}") or ""
        except Exception as exc:  # noqa: BLE001 - one page must not cost the teams after it
            error = f"{type(exc).__name__}: {exc}"
        linked = set(parse_contest_ids(html))
        if not error and not parse_ncaa_team_schedule(html, team_id=team).height:
            error = "no schedule on the page"
        elif not error and not contests <= linked and len(linked) < len(saved):
            error = f"links {len(linked)} games, the saved page {len(saved)}"
        if error:
            print(f"[scoreboard] team page {team} not refreshed: {error}", flush=True)
            stats["failed"] += 1
            in_a_row += 1
            if in_a_row >= MAX_FAILURES_IN_A_ROW:
                raise RuntimeError(f"{in_a_row} team pages in a row not refreshed; so far {dict(stats)}")
            continue
        in_a_row = 0
        save_page(path, html)
        stats["refreshed"] += 1
        stats["unlinked"] += len(contests - linked)
    return dict(stats)
