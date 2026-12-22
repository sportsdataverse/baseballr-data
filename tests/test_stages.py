"""Offline stage-module tests -- real fixtures + injected fetch_fn, tmp roots.

Covers stage 01 (scrape flow + resumability), 02 (master-driven contest ids,
sharding, raw-tree layout), 04 (roster scrape + skip), and 05 (offline parquet
builds from persisted html). Stage 06 lives in test_xwalk.py. No network.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest
from ncaa_pbp import datasets, games, rosters, schedules
from ncaa_pbp.discover import team_list_path

FIXTURES = Path(__file__).resolve().parent / "fixtures"
TEAM_LIST = (FIXTURES / "mba_team_list_2026_d1.html").read_text(encoding="utf-8")
TEAM_PAGE = (FIXTURES / "mba_team_page_614839.html").read_text(encoding="utf-8")
ROSTER = (FIXTURES / "mba_roster_614839.html").read_text(encoding="utf-8")

TINY_LIST = '<a href="/teams/614839">Team A</a><a href="/teams/900001">Team B</a>'


def _fetch(pages: "dict[str, str]", calls: "list[str] | None" = None):
    def fetch(path: str) -> str:
        if calls is not None:
            calls.append(path)
        return pages[path]

    return fetch


def _scraped_root(tmp_path: Path) -> Path:
    """A tmp repo root with a scraped season: tiny d1 list + one real team page."""
    pages = {
        team_list_path(2026, 1): TINY_LIST,
        "teams/614839": TEAM_PAGE,
        "teams/900001": "<html>no games</html>",
    }
    schedules.scrape_season(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages))
    return tmp_path


# --- stage 01 -------------------------------------------------------------


def test_schedules_scrape_persists_html_and_resumes(tmp_path: Path) -> None:
    pages = {
        team_list_path(2026, 1): TINY_LIST,
        "teams/614839": TEAM_PAGE,
        "teams/900001": "<html>no games</html>",
    }
    calls: "list[str]" = []
    got = schedules.scrape_season(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages, calls))
    assert got == {1: ["614839", "900001"]}
    assert schedules.teams_html_path(tmp_path, 2026, 1).is_file()
    assert schedules.schedule_html_path(tmp_path, 2026, "614839").is_file()
    assert len(calls) == 3
    # resumable: a completed season fetches NOTHING
    calls.clear()
    schedules.scrape_season(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages, calls))
    assert calls == []


def test_schedules_shards_split_team_pages_across_divisions(tmp_path: Path) -> None:
    # every shard reads the team lists; each fetches a disjoint slice of the team
    # pages, and together they cover every team in every division
    d2 = '<a href="/teams/900002">C</a><a href="/teams/900003">D</a>'
    pages = {
        team_list_path(2026, 1): TINY_LIST,
        team_list_path(2026, 2): d2,
        **{f"teams/{t}": "<html></html>" for t in ("614839", "900001", "900002", "900003")},
    }
    fetched = []
    for i in range(3):
        calls: "list[str]" = []
        schedules.scrape_season(
            # own root per shard: a shared one would hide an unsliced shard behind resume
            2026,
            (1, 2),
            root=tmp_path / str(i),
            fetch_fn=_fetch(pages, calls),
            shard=(i, 3),
        )
        fetched.append([c for c in calls if c.startswith("teams/")])
    flat = [p for f in fetched for p in f]
    assert sorted(flat) == sorted(p for p in pages if p.startswith("teams/"))
    assert len(flat) == len(set(flat))


NO_TABLE = (FIXTURES / "mba_team_list_2019_d1_no_table.html").read_text(encoding="utf-8")


def test_team_list_without_its_table_is_refetched(tmp_path: Path) -> None:
    # 2019-10-31: the d1 list rendered its season picker but no team table, was
    # persisted, and the empty list read as the coverage floor. A refetch recovers it.
    path = schedules.teams_html_path(tmp_path, 2026, 1)
    path.parent.mkdir(parents=True)
    path.write_text(NO_TABLE, encoding="utf-8")  # the bad page already on disk
    pages = {team_list_path(2026, 1): TINY_LIST, "teams/614839": TEAM_PAGE, "teams/900001": "x"}
    got = schedules.scrape_season(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages), retry_wait=0)
    assert got == {1: ["614839", "900001"]}
    assert path.read_text(encoding="utf-8") == TINY_LIST


def test_team_list_still_empty_after_retries_raises_and_is_not_kept(tmp_path: Path) -> None:
    calls: "list[str]" = []
    with pytest.raises(ValueError, match="no teams"):
        schedules.scrape_season(
            2026,
            (1,),
            root=tmp_path,
            fetch_fn=_fetch({team_list_path(2026, 1): NO_TABLE}, calls),
            retry_wait=0,
        )
    assert len(calls) == 3  # first fetch + 2 retries
    assert not schedules.teams_html_path(tmp_path, 2026, 1).exists()


def test_schedules_scrape_zero_teams_raises(tmp_path: Path) -> None:
    pages = {team_list_path(2026, 2): "<html>empty</html>"}
    with pytest.raises(ValueError, match="no teams"):
        schedules.scrape_season(2026, (2,), root=tmp_path, fetch_fn=_fetch(pages), retry_wait=0)


# --- stage 05 -------------------------------------------------------------


def test_build_teams_real_fixture(tmp_path: Path) -> None:
    path = schedules.teams_html_path(tmp_path, 2026, 1)
    path.parent.mkdir(parents=True)
    path.write_text(TEAM_LIST, encoding="utf-8")
    written = datasets.build_teams(tmp_path, 2026)
    assert written == [datasets.teams_parquet_path(tmp_path, 2026, 1)]
    frame = pl.read_parquet(written[0])
    assert frame.height > 250  # 2026 D1 is ~300 teams
    assert frame.get_column("division").unique().to_list() == [1]
    assert frame.get_column("season").unique().to_list() == [2026]
    assert frame.schema["team_id"] == pl.Utf8


def test_build_schedule_master_real_fixture(tmp_path: Path) -> None:
    _scraped_root(tmp_path)
    path, frame = datasets.build_schedule_master(tmp_path, 2026)
    assert path == datasets.master_parquet_path(tmp_path, 2026)
    assert path.is_file()
    for col in ("contest_id", "game_number", "division", "season", "date", "opponent"):
        assert col in frame.columns, col
    assert frame.height > 20  # one real team page = a full season of games
    assert frame.get_column("team_id").unique().to_list() == ["614839"]
    assert frame.get_column("division").unique().to_list() == [1]
    assert frame.get_column("contest_id").drop_nulls().len() > 0


def test_build_schedule_master_empty_tree_keeps_schema(tmp_path: Path) -> None:
    _, frame = datasets.build_schedule_master(tmp_path, 2027)
    assert frame.height == 0
    assert {"contest_id", "division", "season"} <= set(frame.columns)


def test_build_rosters_real_fixture(tmp_path: Path) -> None:
    path = rosters.roster_html_path(tmp_path, 2026, "614839")
    path.parent.mkdir(parents=True)
    path.write_text(ROSTER, encoding="utf-8")
    out, frame = datasets.build_rosters(tmp_path, 2026)
    assert out.is_file()
    assert frame.height > 10
    assert frame.get_column("team_id").unique().to_list() == ["614839"]
    assert frame.get_column("season").unique().to_list() == [2026]


# --- stage 02 -------------------------------------------------------------


def test_contest_ids_from_master(tmp_path: Path) -> None:
    _scraped_root(tmp_path)
    datasets.build_schedule_master(tmp_path, 2026)
    ids = games.contest_ids_from_master(tmp_path, 2026)
    assert ids == sorted(set(ids))
    assert len(ids) > 20
    assert all(i.isdigit() for i in ids)


def test_contest_ids_require_stage_01(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="run stage 01"):
        games.contest_ids_from_master(tmp_path, 2026)


def test_shard_parse_and_disjoint() -> None:
    assert games.parse_shard("0/2") == (0, 2)
    with pytest.raises(Exception):
        games.parse_shard("2/2")
    with pytest.raises(Exception):
        games.parse_shard("nope")
    ids = [str(i) for i in range(11)]
    shards = [ids[i::4] for i in range(4)]
    assert sorted(sum(shards, [])) == sorted(ids)  # disjoint + complete


def test_games_capture_writes_raw_season_tree(tmp_path: Path) -> None:
    from ncaa_pbp.capture import bundle_path, capture_season

    pbp = (FIXTURES / "mba_pbp_6357953.html").read_text(encoding="utf-8")
    out_dir = games.raw_dir(tmp_path, 2026)
    stats = capture_season(["6357953"], lambda p: pbp, out_dir)
    assert stats == {"captured": 1, "skipped": 0, "failed": 0}
    expected = tmp_path / "ncaa" / "raw" / "2026" / "6357953.json.gz"
    assert bundle_path("6357953", out_dir) == expected
    assert expected.is_file()


# --- stage 04 -------------------------------------------------------------


def test_count_missing_counts_master_contests_without_a_bundle(
    tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    from ncaa_pbp.capture import capture_contest

    _scraped_root(tmp_path)
    datasets.build_schedule_master(tmp_path, 2026)
    ids = games.contest_ids_from_master(tmp_path, 2026)
    pbp = (FIXTURES / "mba_pbp_6357953.html").read_text(encoding="utf-8")
    assert capture_contest(lambda p: pbp, ids[0], games.raw_dir(tmp_path, 2026)) == "captured"
    argv = ["--season", "2026", "--root", str(tmp_path), "--count-missing"]
    assert games.main(argv) == 0
    assert capsys.readouterr().out == f"{len(ids) - 1}\n"  # stdout is ONLY the count


@pytest.mark.parametrize(
    ("today", "settled"),
    [
        (date(2026, 6, 25), False),  # the College World Series just ended: pbp can still post
        (date(2026, 7, 31), False),
        (date(2026, 8, 1), True),
        (date(2026, 12, 22), True),  # same calendar year, season long over
        (date(2025, 12, 22), False),
    ],
)
def test_season_settled_from_august(today: date, settled: bool) -> None:
    assert games.season_settled(2026, today) is settled


def test_games_stage_keeps_a_finished_seasons_game_without_plays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In December 2026 every 2026 game without plays failed again on each run."""
    _master(tmp_path, 2026, ["294867"])
    page = (FIXTURES / "mba_pbp_no_plays_294867.html").read_text(encoding="utf-8")
    monkeypatch.setattr(games, "browser_fetch_fn", lambda proxy_pool: lambda path: page)
    monkeypatch.setenv("NCAA_PROXY_POOL", "http://p:1")
    argv = ["--season", "2026", "--root", str(tmp_path)]
    for settled in (False, True):
        monkeypatch.setattr(games, "season_settled", lambda season, s=settled: s)
        assert games.main(argv) == 0
        stored = games.raw_dir(tmp_path, 2026) / "294867.json.gz"
        assert stored.is_file() is settled


def test_rosters_scrape_resumable(tmp_path: Path) -> None:
    _scraped_root(tmp_path)
    pages = {
        "teams/614839/roster": ROSTER,
        "teams/900001/roster": "<html>bare</html>",
    }
    stats = rosters.scrape_rosters(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages))
    assert stats == {"fetched": 2, "skipped": 0}
    assert rosters.roster_html_path(tmp_path, 2026, "614839").is_file()
    stats = rosters.scrape_rosters(2026, (1,), root=tmp_path, fetch_fn=_fetch(pages))
    assert stats == {"fetched": 0, "skipped": 2}


def test_rosters_scrape_shards_are_disjoint_and_cover_every_team(tmp_path: Path) -> None:
    _scraped_root(tmp_path)
    pages = {
        "teams/614839/roster": ROSTER,
        "teams/900001/roster": "<html>bare</html>",
    }
    per_shard: "list[list[str]]" = [[], []]
    for i in range(2):
        rosters.scrape_rosters(
            2026, (1,), root=tmp_path, fetch_fn=_fetch(pages, per_shard[i]), shard=(i, 2)
        )
    assert [len(c) for c in per_shard] == [1, 1]  # each shard fetches only its own team
    assert sorted(per_shard[0] + per_shard[1]) == sorted(pages)  # together: every team, once


def test_rosters_scrape_requires_stage_01(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="run stage 01"):
        rosters.scrape_rosters(2026, (1,), root=tmp_path, fetch_fn=lambda p: "")


def test_contest_ids_from_master_filters_divisions(tmp_path: Path) -> None:
    """D-I only by default (2026-08-27 scope call); every division on request."""
    import polars as pl
    from ncaa_pbp.datasets import master_parquet_path

    out = master_parquet_path(tmp_path, 2026)
    out.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "contest_id": ["1", "1", "2", "3", None],
            "division": [1, 1, 2, 3, 1],
        }
    ).write_parquet(out)
    assert games.contest_ids_from_master(tmp_path, 2026) == ["1"]
    assert games.contest_ids_from_master(tmp_path, 2026, (2, 3)) == ["2", "3"]
    assert games.contest_ids_from_master(tmp_path, 2026, None) == ["1", "2", "3"]


def _master(tmp_path: Path, season: int, contest_ids: list) -> None:
    import polars as pl
    from ncaa_pbp.datasets import master_parquet_path

    path = master_parquet_path(tmp_path, season)
    path.parent.mkdir(parents=True)
    pl.DataFrame(
        {"contest_id": contest_ids, "division": [1] * len(contest_ids)},
        schema={"contest_id": pl.String, "division": pl.Int64},
    ).write_parquet(path)


def test_count_missing_refuses_a_master_without_contest_ids(tmp_path: Path, capsys) -> None:
    """2011 (2026-11-26): no game links on the schedule pages -> 0 ids -> "0 missing" skipped stage 02."""
    from ncaa_pbp import games

    _master(tmp_path, 2011, [None, None])
    assert games.main(["--season", "2011", "--root", str(tmp_path), "--count-missing"]) == 2
    out = capsys.readouterr()
    assert (
        out.out == "" and "no contest ids" in out.err
    )  # nothing on stdout for the gate to read as a count
