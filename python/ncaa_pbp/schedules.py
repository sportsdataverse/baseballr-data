"""Stage 01 -- schedules: team lists + team pages -> persisted html + schedule master.

Per division (1/2/3): fetch the ``team/inst_team_list`` page ->
``ncaa/teams_html/{season}_d{division}.html``, then every team's ``/teams/{id}``
page -> ``ncaa/schedules_html/{season}/{team_id}.html``. File-exists resumable:
persisted html is re-read, never re-fetched (a completed season fetches nothing).
A season being played needs ``--scoreboard-days N`` after that: it fetches again the
pages of the teams that played (:mod:`ncaa_pbp.scoreboard`).
Finishes by building ``ncaa/schedule_master/parquet/{season}.parquet`` from the
persisted tree (the same builder stage 05 runs offline).

Season key = calendar year (2026 = spring 2026); stats.ncaa.org's
``academic_year`` param equals it for spring sports -- no offset anywhere.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import date
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from ncaa_pbp.discover import (
    FetchFn,
    browser_fetch_fn,
    parse_shard,
    proxy_pool_from_env,
    team_list_path,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DIVISIONS = (1, 2, 3)
#: Divisions the EXPENSIVE stages touch by default: D-I only (2026-08-27 scope
#: call -- D-II/III game capture is a `--division` flag away when wanted).
#: Discovery (this module) deliberately still sweeps all of DIVISIONS: the
#: R-era `ncaa_baseball_schedules` releases ship D-I..D-III, so a D-I-only
#: schedule master would REGRESS a published dataset, and team pages are ~3%
#: of a season's fetch cost.
DEFAULT_DIVISIONS = (1,)


def teams_html_path(root: "str | Path", season: int, division: int) -> Path:
    return Path(root) / "ncaa" / "teams_html" / f"{season}_d{division}.html"


def schedule_html_path(root: "str | Path", season: int, team_id: str) -> Path:
    return Path(root) / "ncaa" / "schedules_html" / str(season) / f"{team_id}.html"


def fetch_persisted(path: Path, fetch_fn: FetchFn, url_path: str) -> str:
    """Resumable fetch: re-read persisted html; fetch + persist only on a miss."""
    if path.is_file():
        return path.read_text(encoding="utf-8")
    html = fetch_fn(url_path)
    save_page(path, html)
    return html


def save_page(path: Path, html: str) -> None:
    """Write a page, replacing the saved one if there is one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # atomic: concurrent shards re-read the team lists, so a reader must never see
    # a half-written page (it would parse to too few teams)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.write_text(html, encoding="utf-8")
    tmp.replace(path)


def scrape_season(
    season: int,
    divisions: "Tuple[int, ...]" = DIVISIONS,
    *,
    root: "str | Path" = REPO_ROOT,
    fetch_fn: FetchFn,
    shard: "Optional[Tuple[int, int]]" = None,
    empty_retries: int = 2,
    retry_wait: float = 30.0,
) -> "Dict[int, List[str]]":
    """Persist team-list + team-page html for each division.

    ``shard=(i, n)`` fetches only every n-th team page (all divisions pooled), so n
    processes split a season's ~950 pages; every shard still reads the team lists.

    A team list with no teams is refetched ``empty_retries`` times (``retry_wait`` s
    apart) and never kept on disk: under load the page can render its season picker
    without the team table, and a persisted empty list read as the coverage floor.

    Returns ``{division: [team_id, ...]}``. Raises ``ValueError`` on a division
    resolving zero teams (a hollow list would silently skip the whole division).
    """
    from sportsdataverse.scrape.ncaa.reference import parse_ncaa_team_list

    out: "Dict[int, List[str]]" = {}
    for division in divisions:
        path = teams_html_path(root, season, division)
        for attempt in range(empty_retries + 1):
            html = fetch_persisted(path, fetch_fn, team_list_path(season, division))
            teams = parse_ncaa_team_list(html).get_column("team_id").to_list()
            if teams:
                break
            path.unlink(missing_ok=True)  # an empty list on disk would be re-read forever
            if attempt < empty_retries:
                time.sleep(retry_wait)
        if not teams:
            raise ValueError(f"no teams for season={season} division={division}")
        out[division] = teams
    pages = [t for teams in out.values() for t in teams]
    if shard:
        pages = pages[shard[0] :: shard[1]]
    for team_id in pages:
        fetch_persisted(schedule_html_path(root, season, team_id), fetch_fn, f"teams/{team_id}")
    return out


def refresh_from_scoreboards(
    season: int,
    teams: "Dict[int, List[str]]",
    days: int,
    *,
    root: "str | Path",
    fetch_fn: FetchFn,
    today: "Optional[date]" = None,
) -> int:
    """Bring the saved team pages up to the last ``days`` days of scoreboards. Returns the exit code.

    ``teams`` is :func:`scrape_season`'s answer: only its divisions' boards are read and only its teams fetched.
    The answer is 1 when a board could not be read, or when most of the pages that were behind failed or still do not
    link their games (ten or more: a few are games called off). A division that stops does not stop the next one.
    """
    from ncaa_pbp.scoreboard import board_dates, games_on_boards, refresh_teams

    dates = board_dates(season, days, today)
    if not dates:
        print(f"[scoreboard] {season}: none of the last {days} days is in the season", flush=True)
        return 0
    html_dir = schedule_html_path(root, season, "0").parent
    rc = 0
    for division, ids in teams.items():
        try:
            listed, unread = games_on_boards(dates, division, fetch_fn)
            stats = refresh_teams(listed, ids, html_dir, fetch_fn)
        except RuntimeError as exc:
            print(f"[scoreboard] {season} d{division} STOPPED: {exc}", file=sys.stderr, flush=True)
            rc = 1
            continue
        print(f"[scoreboard] {season} d{division}: {stats}, boards not read: {unread}", flush=True)
        if unread or stats["failed"] * 2 > stats["behind"]:
            rc = 1
        if stats["unlinked"] >= 10 and stats["unlinked"] * 2 > stats["refreshed"]:
            print(f"[scoreboard] {season} d{division}: fetched pages do not link the games listed", file=sys.stderr)
            rc = 1
    return rc


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--season", type=int, required=True, help="calendar year (2026 = spring 2026)")
    ap.add_argument(
        "--division",
        type=int,
        choices=DIVISIONS,
        default=None,
        help="one division (default: all three -- schedules stay D-I..D-III)",
    )
    ap.add_argument("--root", default=str(REPO_ROOT))
    ap.add_argument(
        "--shard",
        type=parse_shard,
        default=None,
        help="i/N -- fetch only every N-th team page (fan-out); the master is built unsharded",
    )
    ap.add_argument(
        "--scoreboard-days",
        type=int,
        default=0,
        metavar="N",
        help="season being played: read the scoreboards of the N days up to yesterday and fetch again the team "
        "pages that do not link a game listed there (default 0: saved pages are never fetched again)",
    )
    args = ap.parse_args(argv)
    if args.scoreboard_days < 0:
        ap.error("--scoreboard-days wants 0 or more")
    if args.scoreboard_days and args.shard:
        ap.error("--scoreboard-days runs as one process, without --shard")

    pool = proxy_pool_from_env()
    if not pool:
        print("NCAA_PROXY_POOL is empty -- set a US-residential proxy pool", file=sys.stderr)
        return 2
    fetch = browser_fetch_fn(proxy_pool=pool)  # one held session

    divisions = (args.division,) if args.division else DIVISIONS
    got = scrape_season(
        args.season, divisions, root=Path(args.root), fetch_fn=fetch, shard=args.shard
    )
    if args.shard:  # the unsharded run after the shards builds the master
        print(f"[schedules] {args.season} shard {args.shard[0]}/{args.shard[1]} done", flush=True)
        return 0
    for division, teams in got.items():
        print(f"[schedules] {args.season} d{division}: {len(teams)} teams", flush=True)

    rc = 0
    if args.scoreboard_days:
        rc = refresh_from_scoreboards(
            args.season, got, args.scoreboard_days, root=Path(args.root), fetch_fn=fetch
        )

    from ncaa_pbp.datasets import build_schedule_master

    path, frame = build_schedule_master(Path(args.root), args.season)
    print(f"[schedules] master: {frame.height} team-game rows -> {path}", flush=True)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
