"""Real 2019 StatsAPI and Savant captures. See fixtures/catcher_throwing/README.md."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from mlb_model_publish import throwing
from polars.testing import assert_frame_equal

FIXTURE = Path(__file__).parent / "fixtures" / "catcher_throwing"


@pytest.fixture
def captured(tmp_path):
    feeds = json.loads((FIXTURE / "plays.json").read_text(encoding="utf-8"))
    raw = tmp_path / "2019"
    raw.mkdir()
    for game, feed in feeds.items():
        with gzip.open(raw / f"{game}.json.gz", "wt", encoding="utf-8") as f:
            json.dump(feed, f)
    return pl.read_parquet(FIXTURE / "pitches.parquet"), tmp_path


def test_regular_and_postseason_use_the_same_baseline(captured):
    pitches, root = captured
    attempts = throwing.throwing_attempts(pitches, 2019, root=root)
    season = throwing.throwing_table(attempts, season_type="regular")
    playoffs = throwing.throwing_table(attempts, season_type="postseason")
    assert season["attempts"].sum() == 15
    assert playoffs["attempts"].sum() == 7
    assert season["catcher_id"].n_unique() == season.height == 6
    assert playoffs["catcher_id"].n_unique() == playoffs.height == 4
    assert playoffs.schema == season.schema
    # The five regular-season games have 3/10 caught at second, 1/5 at third.
    # Catcher 641598 allowed one of each. Catcher 455117 caught one at second.
    assert dict(playoffs.select("catcher_id", "cs_above_expected").rows()) == pytest.approx(
        {"518595": -0.9, "455117": 0.7, "596142": -0.3, "641598": -0.5}
    )
    assert dict(season.select("catcher_id", "throwing_runs").rows()) == pytest.approx(
        {
            "643376": 0.4494,
            "572033": 0.321,
            "518960": 0.1284,
            "553882": -0.1926,
            "543877": -0.321,
            "595956": -0.3852,
        }
    )
    without_october = throwing.throwing_attempts(
        pitches.filter(pl.col.game_type == "R"), 2019, root=root
    )
    assert_frame_equal(season, throwing.throwing_table(without_october, season_type="regular"))


def test_missing_or_wrong_stored_game_fails_closed(captured):
    pitches, root = captured
    a, b = (root / "2019" / f"{g}.json.gz" for g in (599337, 599338))
    a.write_bytes(b.read_bytes())
    with pytest.raises(ValueError, match="599337"):
        throwing.throwing_attempts(pitches, 2019, root=root)
    a.unlink()
    with pytest.raises(FileNotFoundError):
        throwing.throwing_attempts(pitches, 2019, root=root)


def test_daily_job_fetches_only_the_late_game(captured, monkeypatch):
    from sportsdataverse.mlb import mlb_api_extra

    pitches, root = captured
    expected = throwing.throwing_attempts(pitches, 2019, root=root)
    monkeypatch.setattr(throwing, "REPO_TREE", root)
    (root / "raw").mkdir()
    (root / "2019").rename(root / "raw/2019")
    path = root / "raw/2019/599338.json.gz"
    with gzip.open(path, "rt", encoding="utf-8") as f:
        feed = json.load(f)
    path.unlink()
    calls = []

    def missing(pk):
        calls.append(pk)
        return feed

    monkeypatch.setattr(mlb_api_extra, "mlb_pbp_live", missing)
    actual = throwing.throwing_attempts(pitches, 2019)
    assert calls == [599338]
    assert_frame_equal(expected, actual, check_row_order=False)


def test_scheduled_snapshot_needs_a_final_feed(tmp_path, monkeypatch):
    from sportsdataverse.mlb import mlb_api_extra

    preview, final = json.loads((FIXTURE / "status.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(throwing, "REPO_TREE", tmp_path)
    raw = tmp_path / "raw"
    (raw / "2026").mkdir(parents=True)
    with gzip.open(raw / "2026/823543.json.gz", "wt", encoding="utf-8") as f:
        json.dump(preview, f)
    with pytest.raises(ValueError, match="823543"):
        list(throwing._feeds([823543], 2026, raw))
    monkeypatch.setattr(mlb_api_extra, "mlb_pbp_live", lambda pk: preview)
    with pytest.raises(ValueError, match="823543"):
        list(throwing._feeds([823543], 2026, None))
    monkeypatch.setattr(mlb_api_extra, "mlb_pbp_live", lambda pk: final)
    assert list(throwing._feeds([823543], 2026, None)) == [(823543, final)]
