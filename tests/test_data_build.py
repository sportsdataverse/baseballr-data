"""Hermetic build test: a synthetic payload tree in tmp_path -> release layout.

Two capture-era payloads (2024) + one legacy R-era payload (2015, empty
linescore/team/player/situational families) + reference parquet + a committed
legacy-schedule parquet. Asserts per-dataset outputs, the per-payload stamps,
the schedules plural-tag/singular-stem quirk, and the finals-QA frame.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from ncaa_baseball_data_build.cli import main
from ncaa_baseball_data_build.config import REGISTRY

SEASON = 2024
LEGACY_SEASON = 2015


def _pbp_row(cid: str, n: int, away: int, home: int) -> dict:
    return {
        "contest_id": cid,
        "inning": 9,
        "inning_top_bot": "bot",
        "batting": "Home U.",
        "fielding": "Away U.",
        "play_number": n,
        "score_away": away,
        "score_home": home,
        "batter": "B. Batter",
        "play_type": "single",
        "is_hit": True,
        "rbi": 0,
        "runs_scored": 0,
        "scoring_runners": ["A. Runner"],
        "runners_advanced": [],
        "is_scoring_play": False,
        "description": "B. Batter singled.",
    }


def _capture_payload(cid: str, away_final: int, home_final: int, pbp_home: int) -> dict:
    return {
        "game_key": cid,
        "contest_id": cid,
        "game_pbp_id": None,
        "season": SEASON,
        "source": "capture",
        "espn_game_id": "401" + cid,
        "teams": [
            {"team": "Away U.", "home_away": "away", "final": away_final},
            {"team": "Home U.", "home_away": "home", "final": home_final},
        ],
        "pbp": [_pbp_row(cid, 1, 0, 0), _pbp_row(cid, 2, away_final, pbp_home)],
        "linescore": [
            {"contest_id": cid, "team": "Away U.", "home_away": "away", "inning": "1", "runs": 1},
            {"contest_id": cid, "team": "Home U.", "home_away": "home", "inning": "1", "runs": 2},
        ],
        "team_stats": [{"contest_id": cid, "category": "hitting", "stat": "H", "away_value": "9"}],
        "situational_stats": {
            "with_runners_on": [{"contest_id": cid, "team": "Away U.", "ab": "12"}]
        },
        "player_stats": {
            "hitting": [{"contest_id": cid, "team": "Away U.", "name": "B. Batter", "ab": "4"}],
            "pitching": [{"contest_id": cid, "team": "Home U.", "name": "P. Pitcher", "ip": "9.0"}],
        },
    }


def _legacy_payload(gid: int) -> dict:
    key = str(gid)
    return {
        "game_key": key,
        "contest_id": None,
        "game_pbp_id": gid,
        "season": LEGACY_SEASON,
        "source": "legacy_r",
        "espn_game_id": None,
        "teams": [
            {"team": "Old Away", "home_away": "away", "final": 3},
            {"team": "Old Home", "home_away": "home", "final": 5},
        ],
        "pbp": [_pbp_row(key, 1, 3, 5)],
        "linescore": [],
        "team_stats": [],
        "situational_stats": [],  # legacy shape: LIST, not dict
        "player_stats": {},
    }


def _write_payload(root: Path, payload: dict) -> None:
    d = root / "ncaa" / "json"
    d.mkdir(parents=True, exist_ok=True)
    with gzip.open(d / f"{payload['game_key']}.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(payload, fh)


@pytest.fixture()
def tree(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    # payloads: one finals-matching capture game, one mismatching, one legacy
    _write_payload(root, _capture_payload("7000001", 4, 6, 6))
    _write_payload(root, _capture_payload("7000002", 2, 3, 9))  # pbp_home 9 != final 3
    _write_payload(root, _legacy_payload(4400001))
    # capture-era reference parquet
    (root / "ncaa/teams/parquet").mkdir(parents=True)
    for div in (1, 2):
        pl.DataFrame({"team_id": [str(div)], "division": [div]}).write_parquet(
            root / f"ncaa/teams/parquet/{SEASON}_d{div}.parquet"
        )
    (root / "ncaa/rosters/parquet").mkdir(parents=True)
    pl.DataFrame({"player_id": ["9"]}).write_parquet(
        root / f"ncaa/rosters/parquet/{SEASON}.parquet"
    )
    (root / "ncaa/schedule_master/parquet").mkdir(parents=True)
    pl.DataFrame({"contest_id": ["7000001", "7000002"]}).write_parquet(
        root / f"ncaa/schedule_master/parquet/{SEASON}.parquet"
    )
    # committed legacy R-era schedule (no season column; columns are load-bearing)
    (root / "ncaa/schedules/parquet").mkdir(parents=True)
    pl.DataFrame(
        {"year": [LEGACY_SEASON], "home_team": ["Old Home"], "away_team": ["Old Away"]}
    ).write_parquet(root / f"ncaa/schedules/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet")
    return root


def _build(base: Path, root: Path, season: int, dataset: str = "all") -> int:
    return main(
        [
            "build",
            "--dataset",
            dataset,
            "--season",
            str(season),
            "--base",
            str(base),
            "--raw-root",
            str(root),
        ]
    )


PAYLOAD_TESTED = ["pbp", "linescore", "team_stats", "player_stats", "situational_stats", "games"]


def test_build_all_capture_season(tree: Path, tmp_path: Path) -> None:
    base = tmp_path / "out"
    assert _build(base, tree, SEASON) == 0

    for name in ["teams", "schedule", "rosters", *PAYLOAD_TESTED]:
        stem = REGISTRY[name].stem
        out = base / "ncaa" / name / "parquet" / f"{stem}_{SEASON}.parquet"
        assert out.is_file(), name
        df = pl.read_parquet(out)
        assert df.get_column("season").to_list() == [SEASON] * df.height, name
        if name in PAYLOAD_TESTED:
            assert set(df.get_column("source").to_list()) == {"capture"}, name
            assert set(df.get_column("espn_game_id").to_list()) == {"4017000001", "4017000002"}

    teams = pl.read_parquet(base / f"ncaa/teams/parquet/ncaa_baseball_teams_{SEASON}.parquet")
    assert sorted(teams.get_column("division").to_list()) == [1, 2]

    pbp = pl.read_parquet(base / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{SEASON}.parquet")
    assert pbp.height == 4  # 2 games x 2 plays
    assert pbp.schema["scoring_runners"] == pl.List(pl.Utf8)
    assert pbp.schema["inning"] == pl.Int64
    assert set(pbp.get_column("game_key").to_list()) == {"7000001", "7000002"}

    ps = pl.read_parquet(
        base / f"ncaa/player_stats/parquet/ncaa_baseball_player_stats_{SEASON}.parquet"
    )
    assert sorted(set(ps.get_column("category").to_list())) == ["hitting", "pitching"]
    ss = pl.read_parquet(
        base / f"ncaa/situational_stats/parquet/ncaa_baseball_situational_stats_{SEASON}.parquet"
    )
    assert set(ss.get_column("category").to_list()) == {"with_runners_on"}
    assert ss.height == 2  # one row per payload

    games = pl.read_parquet(base / f"ncaa/games/parquet/ncaa_baseball_games_{SEASON}.parquet")
    assert games.height == 2
    row = games.filter(pl.col("game_key") == "7000001").to_dicts()[0]
    assert row["away_team"] == "Away U." and row["away_final"] == 4
    assert row["home_team"] == "Home U." and row["home_final"] == 6
    assert row["source"] == "capture" and row["espn_game_id"] == "4017000001"


def test_qa_frame_compares_finals_to_last_pbp_score(tree: Path, tmp_path: Path) -> None:
    base = tmp_path / "out"
    assert _build(base, tree, SEASON) == 0
    qa = pl.read_parquet(base / "ncaa" / "qa" / f"qa_pbp_finals_{SEASON}.parquet")
    assert qa.height == 2
    by_key = {r["game_key"]: r for r in qa.to_dicts()}
    assert by_key["7000001"]["finals_match"] is True
    assert by_key["7000002"]["finals_match"] is False
    assert by_key["7000002"]["pbp_home"] == 9
    assert by_key["7000002"]["final_home"] == 3


def test_build_all_legacy_season(tree: Path, tmp_path: Path) -> None:
    """Legacy season: teams/rosters skipped (no source), schedule from the
    committed legacy parquet AS-IS + season stamp, empty capture-only families
    still written with their documented schemas."""
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON) == 0

    # teams / rosters have no 2015 source -> skipped, not fatal
    assert not (
        base / "ncaa/teams/parquet" / f"ncaa_baseball_teams_{LEGACY_SEASON}.parquet"
    ).exists()
    assert not (
        base / "ncaa/rosters/parquet" / f"ncaa_baseball_rosters_{LEGACY_SEASON}.parquet"
    ).exists()

    sched = pl.read_parquet(
        base / "ncaa/schedule/parquet" / f"ncaa_baseball_schedule_{LEGACY_SEASON}.parquet"
    )
    # AS-IS columns preserved, season added
    assert {"year", "home_team", "away_team", "season"} == set(sched.columns)
    assert sched.schema["season"] == pl.Int64
    assert sched.get_column("season").to_list() == [LEGACY_SEASON]

    pbp = pl.read_parquet(base / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{LEGACY_SEASON}.parquet")
    assert pbp.height == 1
    assert pbp.get_column("source").to_list() == ["legacy_r"]
    assert pbp.get_column("game_key").to_list() == ["4400001"]

    # capture-only families: empty but present, with the documented schema
    ls = pl.read_parquet(
        base / f"ncaa/linescore/parquet/ncaa_baseball_linescore_{LEGACY_SEASON}.parquet"
    )
    assert ls.height == 0
    assert {"contest_id", "team", "runs", "source", "game_key", "season"} <= set(ls.columns)

    games = pl.read_parquet(
        base / f"ncaa/games/parquet/ncaa_baseball_games_{LEGACY_SEASON}.parquet"
    )
    row = games.to_dicts()[0]
    assert row["game_pbp_id"] == 4400001
    assert row["contest_id"] is None
    assert row["source"] == "legacy_r"

    qa = pl.read_parquet(base / "ncaa" / "qa" / f"qa_pbp_finals_{LEGACY_SEASON}.parquet")
    assert qa.to_dicts()[0]["finals_match"] is True


def test_single_dataset_build_rescans(tree: Path, tmp_path: Path) -> None:
    base = tmp_path / "out"
    assert _build(base, tree, SEASON, dataset="pbp") == 0
    out = base / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{SEASON}.parquet"
    assert out.is_file()
    # no sibling datasets written by a single-dataset build
    assert not (base / "ncaa/linescore").exists()
    assert not (base / "ncaa/qa").exists()


def test_schedule_prefers_capture_master(tree: Path, tmp_path: Path) -> None:
    base = tmp_path / "out"
    assert _build(base, tree, SEASON, dataset="schedule") == 0
    sched = pl.read_parquet(base / f"ncaa/schedule/parquet/ncaa_baseball_schedule_{SEASON}.parquet")
    assert "contest_id" in sched.columns  # came from schedule_master, not legacy


def test_legacy_schedule_wins_over_backfilled_master(tree: Path, tmp_path: Path) -> None:
    # a pre-2024 capture backfill writes a master; the released R-era asset keeps its shape
    pl.DataFrame({"contest_id": ["1"]}).write_parquet(
        tree / f"ncaa/schedule_master/parquet/{LEGACY_SEASON}.parquet"
    )
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="schedule") == 0
    sched = pl.read_parquet(
        base / f"ncaa/schedule/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet"
    )
    assert "home_team" in sched.columns and "contest_id" not in sched.columns


def test_missing_season_fails_loudly(tree: Path, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        _build(tmp_path / "out", tree, 2013, dataset="pbp")


def test_legacy_season_does_not_publish_the_empty_capture_only_families(
    tree: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy season must BUILD the capture-era families empty (above) but must
    not RELEASE them.

    The season-level guard only checks ``frames["games"]``, which is populated for
    legacy seasons, so every payload dataset used to publish alongside it — shipping
    schema-only assets that made each tag advertise coverage it does not have (28 of
    them across player_stats/team_stats/situational_stats/linescore, 2017-2023).
    """
    from ncaa_baseball_data_build import cli

    published: list[str] = []
    monkeypatch.setattr(
        cli, "_publish", lambda spec, season, base, dry_run: published.append(spec.name)
    )

    assert (
        cli.main(
            [
                "build",
                "--dataset",
                "all",
                "--season",
                str(LEGACY_SEASON),
                "--base",
                str(tmp_path / "out"),
                "--raw-root",
                str(tree),
                "--dry-run",
            ]
        )
        == 0
    )

    for empty_family in ("linescore", "team_stats", "player_stats", "situational_stats"):
        assert empty_family not in published, (
            f"{empty_family} has 0 rows for {LEGACY_SEASON} and must not be released"
        )
    # the populated families still publish
    assert "games" in published
    assert "pbp" in published


# --- re-captured legacy seasons (2017-2023 re-scrape, owner call 2026-10-30) -----------
# The re-scrape is D-I only; legacy R payloads stay for every game it did not re-capture
# (D-II/III), and the re-captured season publishes its capture-era schedule master.


def _recaptured_tree(root: Path) -> None:
    """LEGACY_SEASON re-scraped: game 4400001 (legacy key g-less here) == contest 7100001,
    now captured; legacy 4400002 == contest 7100002 is D-II and was not re-captured."""
    _write_payload(root, _legacy_payload(4400002))
    cap = _capture_payload("7100001", 4, 6, 6)
    cap["season"] = LEGACY_SEASON
    _write_payload(root, cap)
    raw = root / "ncaa" / "raw" / str(LEGACY_SEASON)
    raw.mkdir(parents=True)
    (raw / "7100001.json.gz").write_bytes(b"")  # the capture bundle (contents unread)
    pl.DataFrame({"contest_id": ["7100001", "7100002"], "division": [1, 2]}).write_parquet(
        root / f"ncaa/schedule_master/parquet/{LEGACY_SEASON}.parquet"
    )
    pl.DataFrame(
        {
            "year": [LEGACY_SEASON] * 2,
            "date": ["02/01/2020", "02/02/2020"],
            "home_team": ["Old Home"] * 2,
            "home_team_score": [5, 5],
            "away_team": ["Old Away"] * 2,
            "away_team_score": [3, 3],
            "contest_id": [7100001, 7100002],
            "game_pbp_id": [4400001, 4400002],
        }
    ).write_parquet(root / f"ncaa/schedules/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet")


def test_recaptured_season_drops_only_the_legacy_games_it_recaptured(
    tree: Path, tmp_path: Path
) -> None:
    _recaptured_tree(tree)
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="games") == 0
    games = pl.read_parquet(
        base / f"ncaa/games/parquet/ncaa_baseball_games_{LEGACY_SEASON}.parquet"
    )
    by_source = dict(zip(games["source"].to_list(), games["game_key"].to_list()))
    assert games.height == 2  # not 3: legacy 4400001 is the same game as capture 7100001
    assert by_source == {"capture": "7100001", "legacy_r": "4400002"}  # D-II legacy kept


def test_recaptured_season_publishes_the_capture_schedule_master(
    tree: Path, tmp_path: Path
) -> None:
    _recaptured_tree(tree)
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="schedule") == 0
    sched = pl.read_parquet(
        base / f"ncaa/schedule/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet"
    )
    assert "division" in sched.columns  # the master, not the legacy R frame


def test_recaptured_bundle_without_a_capture_payload_keeps_the_legacy_game(
    tree: Path, tmp_path: Path
) -> None:
    """A bundle whose parse failed must not take the legacy game down with it."""
    _recaptured_tree(tree)
    (tree / "ncaa" / "json" / "7100001.json.gz").unlink()  # bundle present, payload missing
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="games") == 0
    games = pl.read_parquet(
        base / f"ncaa/games/parquet/ncaa_baseball_games_{LEGACY_SEASON}.parquet"
    )
    assert sorted(games["game_key"].to_list()) == ["4400001", "4400002"]  # legacy twin kept


def _frames(tree: Path) -> "dict[str, pl.DataFrame]":
    from ncaa_baseball_data_build import builders

    return builders.build_season(LEGACY_SEASON, tree)


def test_a_capture_without_plays_takes_them_from_the_legacy_copy(tree: Path) -> None:
    _recaptured_tree(tree)
    blank = _capture_payload("7100001", 4, 6, 6) | {"season": LEGACY_SEASON, "pbp": []}
    _write_payload(tree, blank)
    legacy = _with_plays(_legacy_payload(4400001), ["Smith singled.", "Jones walked."])
    _write_payload(tree, legacy | {"game_key": "g4400001"})
    out = _frames(tree)
    game = out["pbp"].filter(pl.col("game_key") == "7100001")
    assert game["description"].to_list() == ["Smith singled.", "Jones walked."]
    assert game["contest_id"].unique().to_list() == ["7100001"]
    assert game["source"].unique().to_list() == ["legacy_r"]
    # one game, one id: the box score is still the capture's, and the legacy copy adds no second game
    assert out["linescore"].filter(pl.col("game_key") == "7100001")[
        "source"
    ].unique().to_list() == ["capture"]
    assert "g4400001" not in out["games"]["game_key"].to_list()


@pytest.mark.parametrize("text", ["", None])
def test_a_legacy_copy_without_play_text_fills_nothing(tree: Path, text: "str | None") -> None:
    _recaptured_tree(tree)
    _write_payload(
        tree, _capture_payload("7100001", 4, 6, 6) | {"season": LEGACY_SEASON, "pbp": []}
    )
    legacy = _with_plays(_legacy_payload(4400001), [text])
    _write_payload(tree, legacy | {"game_key": "g4400001"})
    out = _frames(tree)
    assert "7100001" not in out["pbp"]["game_key"].to_list()
    assert out["games"]["game_key"].to_list().count("7100001") == 1


def test_a_capture_with_plays_keeps_its_own(tree: Path) -> None:
    _recaptured_tree(tree)
    legacy = _with_plays(_legacy_payload(4400001), ["Smith singled."])
    _write_payload(tree, legacy | {"game_key": "g4400001"})
    game = _frames(tree)["pbp"].filter(pl.col("game_key") == "7100001")
    assert game["description"].unique().to_list() == ["B. Batter singled."]
    assert game["source"].unique().to_list() == ["capture"]


def test_a_legacy_game_without_a_season_takes_it_from_the_schedule(tree: Path) -> None:
    _recaptured_tree(tree)

    def lost(key: str, texts: "list[str]", gid: "int | None" = None) -> None:
        p = _with_plays(_legacy_payload(1), texts)
        _write_payload(tree, p | {"game_key": key, "game_pbp_id": gid, "season": None})

    (tree / "ncaa/json/4400002.json.gz").unlink()
    lost("g4400002", ["Smith singled."])  # the id only in the key, listed in the schedule
    lost("g4400003", ["Jones walked."], 4400003)  # not in the schedule: no season can be shown
    lost("None", ["Brown flied out."])  # no id at all
    out = _frames(tree)
    assert "g4400002" in out["pbp"]["game_key"].to_list()
    assert out["games"].filter(pl.col("game_key") == "g4400002")["season"].to_list() == [
        LEGACY_SEASON
    ]
    assert not {"g4400003", "None"} & set(out["games"]["game_key"])

    lost("g4400002", [""])  # listed, but the stored copy holds no play
    assert "g4400002" not in _frames(tree)["games"]["game_key"].to_list()


def _lost(gid: int, **over: object) -> dict:
    """A legacy payload of the tree's schedule whose rows lost their id and season."""
    p = _with_plays(_legacy_payload(gid), ["Smith singled."])
    return p | {"game_key": f"g{gid}", "game_pbp_id": None, "season": None} | over


def test_a_seasonless_copy_of_a_captured_game_does_not_come_out_twice(tree: Path) -> None:
    _recaptured_tree(tree)
    _write_payload(tree, _lost(4400001))  # its capture 7100001 is released
    keys = _frames(tree)["games"]["game_key"].to_list()
    assert "7100001" in keys and "g4400001" not in keys


def test_a_seasonless_game_kept_for_its_failed_capture_is_still_dated(tree: Path) -> None:
    _recaptured_tree(tree)
    _write_payload(tree, _lost(4400001))
    (tree / "ncaa/json/7100001.json.gz").unlink()  # bundle there, its parse failed
    game = _frames(tree)["games"].filter(pl.col("game_key") == "g4400001")
    assert game.select("season", "game_pbp_id").rows() == [(LEGACY_SEASON, 4400001)]


def test_a_seasonless_game_is_dated_in_a_season_that_was_not_recaptured(tree: Path) -> None:
    _recaptured_tree(tree)
    (tree / f"ncaa/raw/{LEGACY_SEASON}/7100001.json.gz").unlink()
    _write_payload(tree, _lost(4400002))
    assert "g4400002" in _frames(tree)["games"]["game_key"].to_list()


@pytest.mark.parametrize(
    "over",
    [
        {"source": "capture"},  # only the R-era copies lost their season
        {"game_key": "4400002"},  # a bare key is a contest id, whatever number it is
    ],
)
def test_only_a_legacy_page_id_is_looked_up_in_the_schedule(tree: Path, over: dict) -> None:
    _recaptured_tree(tree)
    (tree / "ncaa/json/4400002.json.gz").unlink()
    _write_payload(tree, _lost(4400002, **over))
    assert _frames(tree)["games"]["game_key"].to_list() == ["7100001"]


def test_a_capture_without_plays_never_takes_a_box_page(tree: Path) -> None:
    _recaptured_tree(tree)
    blank = _capture_payload("7100001", 4, 6, 6) | {"season": LEGACY_SEASON, "pbp": []}
    _write_payload(tree, blank)
    page = _with_plays(_legacy_payload(4400001), ["Vogt, Jake, cf"]) | {"game_key": "g4400001"}
    page["teams"] = [page["teams"][0] | {"team": "Hitting"}, page["teams"][1] | {"team": None}]
    _write_payload(tree, page)
    assert "7100001" not in _frames(tree)["pbp"]["game_key"].to_list()


def _schedule_row(tree: Path, away: str, home: str) -> None:
    """The schedule row of 4400002, as the committed files write one."""
    pl.DataFrame(
        {
            "date": ["02/08/2020"],
            "away_team": [away],
            "away_team_score": [2],
            "home_team": [home],
            "home_team_score": [1],
            "contest_id": [7100002],
            "game_pbp_id": [4400002],
        }
    ).write_parquet(tree / f"ncaa/schedules/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet")


@pytest.mark.parametrize(
    ("away", "home", "halves", "teams"),
    [
        ("Reds", "Blues", ["top", "bot", "top"], ["Reds", 2, "Blues", 1]),
        ("Blues", "Reds", [None] * 3, ["Reds", 1, "Blues", 2]),  # the home team batted first
        ("Reds", "Greens", [None] * 3, [None, None, None, None]),  # not the teams in the plays
    ],
)
def test_a_game_without_a_date_takes_date_and_halves_from_the_schedule(
    tree: Path, away: str, home: str, halves: list, teams: list
) -> None:
    _recaptured_tree(tree)
    _schedule_row(tree, away, home)
    row = _pbp_row("g4400002", 1, 0, 0) | {"inning_top_bot": None}
    bats = [(1, "Reds"), (1, "Blues"), (2, "Reds")]
    p = _legacy_payload(4400002) | {
        "season": None,
        "game_date": None,
        "teams": [{"team": None, "home_away": s, "final": None} for s in ("away", "home")],
        "pbp": [
            row | {"inning": i, "batting": b, "play_number": n} for n, (i, b) in enumerate(bats)
        ],
    }
    _write_payload(tree, p)
    out = _frames(tree)
    game = out["pbp"].filter(pl.col("game_key") == "4400002")
    assert game["inning_top_bot"].to_list() == halves
    assert game["game_date"].unique().to_list() == ["02/08/2020"]
    got = out["games"].filter(pl.col("game_key") == "4400002")
    assert list(got.select("away_team", "away_final", "home_team", "home_final").row(0)) == teams


def test_halves_stay_blank_when_the_away_team_does_not_always_bat_first(tree: Path) -> None:
    _recaptured_tree(tree)
    _schedule_row(tree, "Reds", "Blues")
    row = _pbp_row("g4400002", 1, 0, 0) | {"inning_top_bot": None}
    bats = [(1, "Reds"), (1, "Blues"), (2, "Blues"), (2, "Reds")]
    pbp = [row | {"inning": i, "batting": b, "play_number": n} for n, (i, b) in enumerate(bats, 1)]
    dated = {"season": None, "game_date": "02/09/2020", "pbp": pbp}
    _write_payload(tree, _legacy_payload(4400002) | dated)
    game = _frames(tree)["pbp"].filter(pl.col("game_key") == "4400002")
    assert game["inning_top_bot"].to_list() == [None] * 4
    assert game["game_date"].unique().to_list() == ["02/09/2020"]  # its own date wins


def _scores(totals: "list[int]") -> "list[dict]":
    return [_pbp_row("g1", i, n, 0) for i, n in enumerate(totals)]


def test_a_running_score_is_broken_only_when_it_counts_plays() -> None:
    from ncaa_baseball_data_build.builders import _score_counts_plays

    assert _score_counts_plays(_scores(list(range(1, 41))))  # up on every play
    assert _score_counts_plays(
        _scores([i * 71 // 100 for i in range(1, 101)])
    )  # the least broken one
    assert not _score_counts_plays(
        _scores([i * 29 // 100 for i in range(1, 101)])
    )  # the wildest real one
    assert not _score_counts_plays(_scores([i * 46 // 100 for i in range(1, 101)]))  # a box page
    assert not _score_counts_plays(_scores([0] * 40))  # never filled in
    assert not _score_counts_plays(_scores([1]))  # one play decides nothing
    assert not _score_counts_plays([r | {"score_away": None} for r in _scores(list(range(40)))])


def test_a_broken_running_score_is_blanked_and_nothing_else(
    tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ncaa_baseball_data_build import builders

    _recaptured_tree(tree)
    p = _legacy_payload(4400002)
    p["pbp"] = [r | {"contest_id": "4400002"} for r in _scores(list(range(1, 41)))]
    p["teams"][0]["final_source"] = "schedule"
    p["teams"][1]["final_source"] = "score_column"
    _write_payload(tree, p)
    after = _frames(tree)
    monkeypatch.setattr(builders, "_blank_broken_score", lambda payload: None)
    before = _frames(tree)
    changed = pl.col("game_key") == "4400002"
    blank = [pl.when(~changed).then(c).alias(c) for c in ("score_away", "score_home")]
    assert before["pbp"].filter(changed)["score_away"].to_list()[-1] == 40
    assert after["pbp"].equals(before["pbp"].with_columns(blank))
    final = after["games"].filter(changed)
    assert final.select("away_final", "home_final").row(0) == (3, None)  # the schedule's stays


def test_inning_total_rows_are_dropped_and_play_numbers_kept(tree: Path) -> None:
    _recaptured_tree(tree)
    text = [
        "Smith singled.",
        "H: 1 LOB: 1",
        "Jones homered, RBI.",
        " R: 1 H: 1 E: 0 LOB: 0 ",
        "Lee walked.",
    ]
    _write_payload(tree, _with_plays(_legacy_payload(4400002), text))
    game = _frames(tree)["pbp"].filter(pl.col("game_key") == "4400002")
    kept = [(n, s) for n, s in enumerate(text, 1) if "LOB" not in s]
    assert game.select("play_number", "description").rows() == kept


def test_only_a_line_of_totals_is_an_inning_total() -> None:
    from ncaa_baseball_data_build.builders import drop_inning_totals, relabel_plays

    plays = [
        "Smith singled. LOB: 1",
        "H: 1 Smith singled.",
        "LOB:",
        "1",
        "0-0",
        "SB: 1",
        "PH: 2",
        "",
        None,
    ]
    df = relabel_plays(
        [_pbp_row("g1", i, 0, 0) | {"description": s} for i, s in enumerate(plays, 1)]
    )
    assert drop_inning_totals(df).equals(df)
    total = relabel_plays([_pbp_row("g1", 1, 0, 0) | {"description": "H: 1 LOB: 1"}])
    assert drop_inning_totals(total).height == 0
    labels = {
        "batter": "Smith",
        "is_hit": True,
        "is_out": True,
        "runs_scored": 1,
        "outs_on_play": 1,
        "rbi": 1,
        "is_scoring_play": True,
    }
    for column, value in labels.items():
        with pytest.raises(ValueError, match="labeled as a play"):
            drop_inning_totals(total.with_columns(pl.lit(value).alias(column)))


_FITS = ("Reds", 2, "Blues", 1)  # exactly the runs in the plays


@pytest.mark.parametrize(
    ("rows", "source", "finals"),
    [
        ([_FITS], "score_column", (2, 1)),
        ([("Blues", 1, "Reds", 2)], "score_column", (2, 1)),  # the schedule swaps the sides
        ([("Reds", 2, "Blues", 2)], "score_column", (2, 2)),  # the plays are one run short
        ([("Reds", 0, "Blues", 6), _FITS], "score_column", (2, 1)),  # two games that day
        ([_FITS, _FITS], "score_column", (2, 1)),  # one game listed twice
        ([_FITS, ("Reds", None, "Blues", None)], "score_column", (2, 1)),
        ([_FITS, ("Reds", 2, "Blues", 2)], "score_column", (None, None)),  # both fit
        ([("Reds", 3, "Blues", 2)], "score_column", (None, None)),  # two runs short
        ([("Reds", 1, "Blues", 3)], "score_column", (None, None)),  # one team has more in the plays
        ([("Reds", None, "Blues", 1)], "score_column", (None, None)),
        ([("Reds", 2, "Greens", 1)], "score_column", (None, None)),
        ([], "score_column", (None, None)),
        (None, "score_column", (None, None)),  # no schedule file
        ([_FITS], "linescore", (23, 0)),  # not a broken final: never touched
        ([_FITS], "schedule", (23, 0)),
        ([_FITS], "score_column linescore", (2, 0)),  # only one of the two is broken
    ],
)
def test_a_broken_final_comes_from_the_one_schedule_game_that_fits(
    rows: "list | None", source: str, finals: tuple, tmp_path: Path
) -> None:
    from ncaa_baseball_data_build import builders

    names = ("away_team", "away_team_score", "home_team", "home_team_score")
    if rows is not None:
        # contest_id is null, as in 12,202 rows of the 2023 schedule
        listed = [{"date": "02/08/2020", "contest_id": None} | dict(zip(names, r)) for r in rows]
        listed.append(
            {"date": "02/09/2020", "contest_id": 9} | dict(zip(names, ("Reds", 2, "Blues", 2)))
        )
        f = tmp_path / "ncaa/schedules/parquet/ncaa_baseball_schedule_2020.parquet"
        f.parent.mkdir(parents=True)
        pl.DataFrame(listed, infer_schema_length=None).write_parquet(f)
    bats = ["Reds"] * 22 + ["Blues"]
    payload = {
        "game_date": "02/08/2020 TBA",
        "teams": [
            {"team": "Reds", "home_away": "away", "final": 23, "final_source": source.split()[0]},
            {"team": "Blues", "home_away": "home", "final": 0, "final_source": source.split()[-1]},
        ],
        "pbp": [
            {"batting": b, "runs_scored": int(n in (1, 2, 23)), "score_away": n, "score_home": 0}
            for n, b in enumerate(bats, 1)
        ],
    }
    payload["pbp"].append({"batting": None, "runs_scored": 1, "score_away": 24, "score_home": 0})
    payload["pbp"].append(
        {"batting": "Reds", "runs_scored": None, "score_away": 25, "score_home": 0}
    )
    builders._blank_broken_score(payload)
    builders._fill_broken_final(payload, tmp_path, 2020)
    assert tuple(team["final"] for team in payload["teams"]) == finals


def test_a_season_build_fills_a_broken_final(tree: Path) -> None:
    _recaptured_tree(tree)
    text = ["Lee homered.", "Lee homered."] + ["Lee walked."] * 28
    p = _with_plays(_legacy_payload(4400002), text)
    for n, row in enumerate(p["pbp"], 1):
        row |= {"batting": "Old Away", "score_away": n, "score_home": 0}
    for team, name, final in zip(p["teams"], ("Old Away", "Old Home"), (30, 0)):
        team |= {"team": name, "final": final, "final_source": "score_column"}
    p["game_date"] = "02/02/2020"
    _write_payload(tree, p)
    f = tree / f"ncaa/schedules/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet"
    pl.read_parquet(f).with_columns(
        away_team_score=pl.lit(2), home_team_score=pl.lit(1)
    ).write_parquet(f)
    game = _frames(tree)["games"].filter(pl.col("game_key") == "4400002")
    assert game.select("away_final", "home_final").row(0) == (2, 1)


def test_relabel_blanks_a_broken_running_score_and_nothing_else() -> None:
    from ncaa_baseball_data_build.builders import relabel_plays, relabel_season

    games = [relabel_plays(_scores(t)) for t in (list(range(1, 41)), [i // 10 for i in range(40)])]
    df = pl.concat(g.with_columns(game_key=pl.lit(k)) for g, k in zip(games, ("broken", "fine")))
    out, changed = relabel_season(df)
    assert changed == {"score_away": 40, "score_home": 40}  # so the season is written
    fine = pl.col("game_key") == "fine"
    blank = [pl.when(fine).then(c).alias(c) for c in ("score_away", "score_home")]
    assert out.equals(df.with_columns(blank))
    again, changed = relabel_season(out)
    assert again.equals(out) and not changed


def test_string_game_pbp_id_still_matches_its_recaptured_game(tree: Path, tmp_path: Path) -> None:
    _recaptured_tree(tree)
    legacy = _legacy_payload(4400001)
    legacy["game_pbp_id"] = "4400001"  # stringified id in an older payload
    _write_payload(tree, legacy)
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="games") == 0
    games = pl.read_parquet(
        base / f"ncaa/games/parquet/ncaa_baseball_games_{LEGACY_SEASON}.parquet"
    )
    assert games.height == 2  # no duplicate of 7100001


def _with_plays(payload: dict, texts: "list[str]") -> dict:
    row = payload["pbp"][0]
    payload["pbp"] = [{**row, "play_number": i + 1, "description": t} for i, t in enumerate(texts)]
    return payload


def test_recaptured_season_without_an_id_map_matches_legacy_games_by_play_text(
    tree: Path, tmp_path: Path
) -> None:
    """2023: legacy games keyed g<game_pbp_id> have no contest id and the schedule has no map."""
    _recaptured_tree(tree)
    pl.DataFrame({"year": [LEGACY_SEASON], "contest_id": [7100001]}).write_parquet(
        tree / f"ncaa/schedules/parquet/ncaa_baseball_schedule_{LEGACY_SEASON}.parquet"
    )
    first = [f"Batter{i} grounded out to shortstop, ss to 1b (1-{i % 3} BK)." for i in range(20)]
    second = [f"Batter{i} flied out to center field (0-{i % 3} K)." for i in range(20)]
    third = [f"Batter{i} singled; Runner{i} advanced to third." for i in range(20)]
    cap = _with_plays(_capture_payload("7100001", 4, 6, 6), first)
    cap |= {"season": LEGACY_SEASON, "game_date": "05/29/2015 07:00 PM"}
    _write_payload(tree, cap)

    def legacy(pbp_id: int, day: str, texts: "list[str]") -> None:
        payload = _with_plays(_legacy_payload(pbp_id), texts)
        _write_payload(tree, payload | {"contest_id": None, "game_date": day})

    # the same game: one play and the pitch counts are missing, and half the names differ
    legacy(4400001, "05/29/2015", [t.split(" (")[0] + "." for t in first[10:]] + second[10:19])
    legacy(4400002, "05/29/2015", second + first[:4])  # the doubleheader's other game
    legacy(4400003, "05/30/2015", first)  # the same texts on another day
    legacy(4400004, "05/29/2015", third)  # saved twice by the old pipeline only
    legacy(4400005, "05/29/2015", [t.replace(";", "3a") for t in third])
    legacy(4400006, "05/29/2015", first[:9])  # too few texts to decide
    # saved by the old pipeline under a contest id and again without one; the two copies
    # share 8 of 20 texts, near the lowest share measured on real twins (41%)
    fourth = [f"Batter{i} lined into double play ss to 2b to 1b." for i in range(20)]
    fifth = [f"Batter{i} reached on a throwing error by the catcher." for i in range(12)]
    with_cid = _with_plays(_legacy_payload(4300001), fourth)
    _write_payload(tree, with_cid | {"contest_id": 4300001, "game_date": "05/29/2015"})
    legacy(4400007, "05/29/2015", fourth[:8] + fifth)
    base = tmp_path / "out"
    assert _build(base, tree, LEGACY_SEASON, dataset="games") == 0
    games = pl.read_parquet(
        base / f"ncaa/games/parquet/ncaa_baseball_games_{LEGACY_SEASON}.parquet"
    )
    assert sorted(games["game_key"].to_list()) == [
        "4300001",
        "4400002",
        "4400003",
        "4400004",
        "4400006",
        "7100001",
    ]


def test_listed_second_copy_goes_only_when_the_kept_copy_is_stored(
    tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ncaa_baseball_data_build import builders

    monkeypatch.setattr(
        builders, "_SECOND_COPIES", {"g4400021": "g4400020", "g4400022": "g4400099"}
    )
    monkeypatch.setattr(builders, "_GAME_DATES", {"g4400020": "05/30/2015"})
    for pbp_id in (4400020, 4400021, 4400022):
        _write_payload(
            tree, _legacy_payload(pbp_id) | {"game_key": f"g{pbp_id}", "game_date": "05/29/2015"}
        )
    dates = {
        p["game_key"]: p["game_date"] for p in builders.iter_payloads(tree, LEGACY_SEASON, None)
    }
    assert dates["g4400020"] == "05/30/2015"
    assert dates["g4400022"] == "05/29/2015"  # stays: its kept copy is not stored
    assert "g4400021" not in dates


def test_reviewed_second_copies() -> None:
    from ncaa_baseball_data_build.builders import _GAME_DATES, _SECOND_COPIES

    assert set(_SECOND_COPIES) == {"g4320457", "g4325536", "g5079307", "g5413714", "2420232"}
    assert not set(_SECOND_COPIES) & set(_SECOND_COPIES.values())
    assert _GAME_DATES == {"g4317878": "03/11/2017"}


def test_box_score_pages_saved_as_games_are_skipped(tree: Path, tmp_path: Path) -> None:
    from ncaa_baseball_data_build import builders

    page = _with_plays(_legacy_payload(4400009), ["Player", "Vogt, Jake, cf", "Opdahl, Jon, 2b"])
    page["teams"] = [
        {**page["teams"][0], "team": "Hitting"},
        {**page["teams"][1], "team": None},
    ]
    _write_payload(tree, page)
    _write_payload(tree, _legacy_payload(4400010))
    keys = [p["game_key"] for p in builders.iter_payloads(tree, LEGACY_SEASON, None)]
    assert "4400009" not in keys and "4400010" in keys


def test_qa_row_text_runs_split_stale_score_column_from_missing_plays() -> None:
    from ncaa_baseball_data_build.builders import _qa_row

    def payload(rows: list, hbf: bool | None = None) -> dict:
        teams = [{"home_away": "away", "final": 3}, {"home_away": "home", "final": 2}]
        return {"game_key": "g", "teams": teams, "pbp": rows, "home_bats_first": hbf}

    def row(tb: str, rs: int, sa: int, sh: int) -> dict:
        return {"inning_top_bot": tb, "runs_scored": rs, "score_away": sa, "score_home": sh}

    # page score column stale (last row 3-1) but the plays sum to the 3-2 final
    stale = _qa_row(payload([row("top", 3, 3, 0), row("bot", 1, 3, 1), row("bot", 1, 3, 1)]))
    assert (stale["finals_match"], stale["text_match"]) == (False, True)
    assert (stale["text_away"], stale["text_home"]) == (3, 2)
    # a missing bottom-half run: both checks fail
    gap = _qa_row(payload([row("top", 3, 3, 0), row("bot", 1, 3, 1)]))
    assert (gap["finals_match"], gap["text_match"]) == (False, False)
    # home batted first: top halves are the home side's runs
    flipped = _qa_row(payload([row("top", 2, 0, 2), row("bot", 3, 3, 2)], hbf=True))
    assert (flipped["text_away"], flipped["text_home"], flipped["text_match"]) == (3, 2, True)
    # no runs_scored at all -> unverifiable, not a mismatch
    assert _qa_row(payload([{"inning_top_bot": "top"}]))["text_match"] is None


# --- relabeling (a parser fix without the raw pages) -----------------------------------
REAL_PAGE = Path(__file__).parent / "fixtures" / "mba_pbp_6357953.html"


def _stale_season(base: Path) -> pl.DataFrame:
    """A built season of one real captured game, its labels wiped as an older parser might leave them."""
    from sportsdataverse.baseball.college_baseball import parse_college_baseball_ncaa_pbp

    good = parse_college_baseball_ncaa_pbp(
        REAL_PAGE.read_text(encoding="utf-8"), contest_id=6357953
    ).with_columns(
        source=pl.lit("capture"),
        espn_game_id=pl.lit(None, dtype=pl.Utf8),
        game_key=pl.lit("6357953"),
        season=pl.lit(SEASON, dtype=pl.Int64),
    )
    out = base / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{SEASON}.parquet"
    out.parent.mkdir(parents=True)
    good.with_columns(
        play_type=pl.lit("unknown"),
        is_sacrifice=pl.lit(False),
        outs_on_play=pl.lit(0, dtype=pl.Int64),
    ).write_parquet(out)
    return good


def test_relabel_restores_every_label_of_a_real_game(tmp_path: Path) -> None:
    good = _stale_season(tmp_path)
    assert good.get_column("play_type").n_unique() > 5  # the page has labels to lose
    assert main(["relabel", "--season", str(SEASON), "--base", str(tmp_path)]) == 0
    got = pl.read_parquet(tmp_path / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{SEASON}.parquet")
    assert got.equals(good) and got.schema == good.schema


def test_build_publishes_current_labels_not_the_payloads(tree: Path, tmp_path: Path) -> None:
    payload = _capture_payload("7000001", 4, 6, 6)
    payload["pbp"][0]["play_type"] = "unknown"  # what an older parser stored
    _write_payload(tree, payload)
    base = tmp_path / "out"
    assert _build(base, tree, SEASON, dataset="pbp") == 0
    pbp = pl.read_parquet(base / f"ncaa/pbp/parquet/ncaa_baseball_pbp_{SEASON}.parquet")
    assert set(pbp.get_column("play_type").to_list()) == {"single"}


def test_relabel_skips_a_current_season_and_stops_when_the_rds_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ncaa_baseball_data_build import cli, rds

    published: list[int] = []
    monkeypatch.setattr(cli, "_publish", lambda spec, season, base, dry: published.append(season))
    monkeypatch.setattr(rds, "to_rds", lambda src, dst: dst)
    args = ["relabel", "--season", f"{SEASON}:{SEASON}", "--base", str(tmp_path), "--publish"]
    _stale_season(tmp_path)
    assert main(args) == 0 and published == [SEASON]
    assert main(args) == 0 and published == [SEASON]  # labels are current now
    assert main([*args, "--force"]) == 0 and published == [SEASON, SEASON]

    def no_r(src: Path, dst: Path) -> Path:
        raise RuntimeError("Rscript not found")

    monkeypatch.setattr(rds, "to_rds", no_r)
    with pytest.raises(RuntimeError, match="Rscript"):
        main([*args, "--force"])
    assert published == [SEASON, SEASON]


def test_relabel_refuses_split_games_and_a_worse_run_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ncaa_baseball_data_build import builders

    good = _stale_season(tmp_path)
    other = good.with_columns(game_key=pl.lit("other"))
    with pytest.raises(ValueError, match="next to each other"):
        builders.relabel_season(pl.concat([good.head(5), other, good.tail(-5)]))

    fresh = builders.relabel_plays
    assert builders._games_adding_up(good) == 1
    monkeypatch.setattr(
        builders, "relabel_plays", lambda rows: fresh(rows).with_columns(runs_scored=pl.lit(0))
    )
    with pytest.raises(ValueError, match="add up"):
        builders.relabel_season(good)
    monkeypatch.setattr(
        builders, "relabel_plays", lambda rows: fresh(rows).with_columns(inning=pl.lit(1))
    )
    with pytest.raises(ValueError, match="not labels"):
        builders.relabel_season(good)
