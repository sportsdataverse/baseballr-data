"""Stage 03's umpire table, on two real feed bundles (``fixtures/mlb_officials/README.md``)."""

from __future__ import annotations

import gzip
import json
import pathlib

import polars as pl
import pytest
from mlb_raw import parse, publish

FIX = pathlib.Path(__file__).parent / "fixtures" / "mlb_officials"


def _bundle(game_pk: int) -> dict:
    return json.loads((FIX / f"{game_pk}.json").read_text(encoding="utf-8"))


@pytest.fixture
def root(tmp_path):
    """A repo root holding each fixture as the committed bundle of its season."""
    for season, game_pk in ((1988, 194639), (2015, 446251)):
        d = tmp_path / "mlb" / "raw" / str(season)
        d.mkdir(parents=True)
        (d / f"{game_pk}.json.gz").write_bytes(gzip.compress(json.dumps(_bundle(game_pk)).encode()))
    return tmp_path


def test_a_postseason_crew_is_six_rows_in_the_box_score_order():
    """Checked against the feed's own "Umpires" note, quoted in the fixture README."""
    rows = parse.parse_officials(_bundle(446251))
    assert [(r["official_position"], r["official_name"]) for r in rows] == [
        ("Home Plate", "Mike Winters"),
        ("First Base", "Mark Carlson"),
        ("Second Base", "Dana DeMuth"),
        ("Third Base", "Brian Knight"),
        ("Left Field", "Phil Cuzzi"),
        ("Right Field", "Bill Welke"),
    ]
    assert rows[0] == {
        "season": 2015,
        "game_date": "2015-10-12",
        "game_type": "D",
        "game_pk": 446251,
        "official_id": 427552,
        "official_name": "Mike Winters",
        "official_position": "Home Plate",
    }


def test_a_short_crew_ships_as_mlb_recorded_it():
    rows = parse.parse_officials(_bundle(194639))
    assert [(r["official_position"], r["official_name"]) for r in rows] == [
        ("Third Base", "Tim McClelland")
    ]


def test_the_season_parse_writes_officials_beside_the_play_tables(root):
    st = parse.parse_season(root, 2015)
    assert st == {"games": 1, "plays": 2, "pitches": st["pitches"], "runners": st["runners"],
                  "officials": 6, "unparsed": 0}
    out = root / "mlb" / "pbp"
    assert sorted(p.name for p in out.iterdir()) == [
        "mlb_officials_2015.parquet",
        "mlb_pbp_2015.parquet",
        "mlb_pitches_2015.parquet",
        "mlb_runners_2015.parquet",
    ]
    assert pl.read_parquet(out / "mlb_officials_2015.parquet").schema == parse.OFFICIAL_SCHEMA


def test_only_officials_leaves_the_other_tables_alone(root):
    """A backfill of one table must not rewrite the published ones."""
    assert parse.main(["--season", "1988", "--root", str(root), "--only", "officials"]) == 0
    assert [p.name for p in (root / "mlb" / "pbp").iterdir()] == ["mlb_officials_1988.parquet"]


def test_a_season_with_no_umpires_is_refused(root):
    bundle = _bundle(446251)
    bundle["liveData"]["boxscore"]["officials"] = []
    path = root / "mlb" / "raw" / "2015" / "446251.json.gz"
    path.write_bytes(gzip.compress(json.dumps(bundle).encode()))
    with pytest.raises(ValueError, match="parsed 0 officials rows"):
        parse.parse_season(root, 2015, "officials")


def test_the_nightly_publish_leaves_officials_out(monkeypatch):
    """``--dataset all`` is what the nightly driver runs; officials go up only when named."""
    seen = []

    def record(root, ds, season, **kw):
        seen.append(ds)
        return {}

    monkeypatch.setattr(publish, "publish_season", record)
    assert publish.main(["--dataset", "all", "--season", "2026", "--dry-run"]) == 0
    assert seen == ["pbp", "pitches", "runners", "schedule", "statcast"]
    seen.clear()
    assert publish.main(["--dataset", "officials", "--season", "2026", "--dry-run"]) == 0
    assert seen == ["officials"]
