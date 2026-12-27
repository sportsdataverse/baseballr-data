"""Finished seasons read from baseballr-mlb-raw. Real files: see fixtures/mlb_raw_store/README.md."""

import csv
import gzip
import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from mlb_model_publish import computes, raw_store, throwing
from polars.testing import assert_frame_equal

FIXTURE = Path(__file__).parent / "fixtures" / "mlb_raw_store"


def _live(*args, **kwargs):
    raise AssertionError("pulled live")


@pytest.fixture
def store(tmp_path, monkeypatch):
    """A writable copy of the sample store, with every live pull turned into an error."""
    from sportsdataverse.mlb import mlb_api_extra, mlb_game_state_constants, mlb_hitting_constants

    root = tmp_path / "raw"
    shutil.copytree(FIXTURE, root)
    monkeypatch.setenv(raw_store.ENV, str(root))
    monkeypatch.setattr(mlb_hitting_constants, "pull_statcast_season", _live)
    monkeypatch.setattr(mlb_game_state_constants, "collect_statsapi_pbp", _live)
    monkeypatch.setattr(mlb_api_extra, "mlb_schedule", _live)
    monkeypatch.setattr(mlb_api_extra, "mlb_pbp_live", _live)
    return root


def _edit_manifest(root, game_pk, **changes):
    path = root / "manifest" / "2020.csv"
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        if row["game_pk"] == game_pk:
            row.update(changes)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, rows[0])
        writer.writeheader()
        writer.writerows(rows)


def test_pitches_come_from_the_store_and_are_cached(store, tmp_path):
    pitches = computes.load_season_pitches(2020, cache_dir=tmp_path / "cache")
    counts = pitches.group_by("game_pk", "game_type").len().sort("game_pk").rows()
    assert counts == [(630851, "R", 174), (631262, "R", 181), (635886, "W", 261)]
    assert pitches["release_speed"].dtype == pl.Float64
    assert "player_name" not in pitches.columns
    # The second call reads the cache, not the store.
    shutil.rmtree(store / "savant")
    assert_frame_equal(pitches, computes.load_season_pitches(2020, cache_dir=tmp_path / "cache"))


def test_pbp_holds_the_regular_season_with_its_scheduled_innings(store, tmp_path):
    pbp = computes.load_season_pbp(2020, cache_dir=tmp_path / "cache")
    games = pbp.group_by("game_id", "scheduled_innings").len().sort("game_id").rows()
    assert games == [("630851", 9, 45), ("631262", 7, 47)]
    assert pbp.schema["game_id"] == pl.String
    assert pbp.schema["scheduled_innings"] == pl.Int64
    shutil.rmtree(store / "statsapi")
    assert_frame_equal(pbp, computes.load_season_pbp(2020, cache_dir=tmp_path / "cache"))


def test_postseason_pbp_comes_from_the_store_and_has_its_own_cache_file(store, tmp_path):
    cache = tmp_path / "cache"
    pbp = computes.load_season_pbp(2020, cache_dir=cache, postseason=True)
    assert pbp.group_by("game_id", "scheduled_innings").len().rows() == [("635886", 9, 65)]
    assert computes.load_season_pbp(2020, cache_dir=cache)["game_id"].n_unique() == 2
    assert len(list(cache.iterdir())) == 2


def test_throwing_reads_the_store_before_the_live_feed(store):
    [(pk, feed)] = throwing._feeds([635886], 2020, None)
    with gzip.open(FIXTURE / "statsapi/2020/635886.json.gz", "rt", encoding="utf-8") as f:
        assert (pk, feed) == (635886, json.load(f))


@pytest.mark.parametrize(
    ("game_pk", "changes"),
    [
        ("635886", {"game_type": "L"}),  # no World Series game yet
        ("630851", {"status_code": "S"}),  # a game still to be played
        ("630851", {"savant_path": ""}),  # played, not captured
        ("630851", {"statsapi_path": ""}),
    ],
)
def test_an_incomplete_season_is_pulled_live(store, tmp_path, game_pk, changes):
    _edit_manifest(store, game_pk, **changes)
    assert raw_store.season_pitches(2020) is None
    assert raw_store.season_pbp(2020) is None
    with pytest.raises(AssertionError, match="pulled live"):
        computes.load_season_pitches(2020, cache_dir=tmp_path / "cache")
    with pytest.raises(AssertionError, match="pulled live"):
        computes.load_season_pbp(2020, cache_dir=tmp_path / "cache")


def test_a_season_the_store_does_not_list_is_pulled_live(store):
    assert raw_store.season_pitches(2021) is None
    assert raw_store.stored_feed_path(2021, 635886) is None


def test_without_the_setting_nothing_is_read_from_a_store(monkeypatch):
    monkeypatch.delenv(raw_store.ENV, raising=False)
    assert raw_store.season_pitches(2020) is None
    assert raw_store.season_pbp(2020) is None
    assert raw_store.stored_feed_path(2020, 635886) is None


def test_a_wrong_folder_is_an_error_not_a_live_pull(tmp_path, monkeypatch):
    monkeypatch.setenv(raw_store.ENV, str(tmp_path))
    with pytest.raises(FileNotFoundError, match="no manifest/"):
        raw_store.season_pitches(2020)


@pytest.mark.parametrize("kind", ["savant", "statsapi"])
def test_a_file_that_differs_from_its_manifest_row_stops_the_build(store, kind):
    [a] = (store / kind / "2020").glob("630851.*")
    [b] = (store / kind / "2020").glob("631262.*")
    a.write_bytes(b.read_bytes())
    read = raw_store.season_pitches if kind == "savant" else raw_store.season_pbp
    with pytest.raises(ValueError, match="630851.*sha256"):
        read(2020)


def test_a_pitch_count_that_differs_from_the_manifest_stops_the_build(store):
    _edit_manifest(store, "631262", savant_rows="180")
    with pytest.raises(ValueError, match="616 stored pitches, the manifest lists 615"):
        raw_store.season_pitches(2020)


def test_files_with_different_columns_are_not_joined(store):
    import hashlib

    path = store / "savant/2020/631262.csv.gz"
    header, _, body = gzip.decompress(path.read_bytes()).decode("utf-8-sig").partition("\n")
    first, second, *rest = header.split(",")
    path.write_bytes(gzip.compress(f"{','.join([second, first, *rest])}\n{body}".encode()))
    _edit_manifest(store, "631262", savant_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError, match="631262.*columns differ"):
        raw_store.season_pitches(2020)
