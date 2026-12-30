"""Stage 02 keeps finished feeds only, on real payloads (``fixtures/mlb_capture/README.md``)."""

from __future__ import annotations

import gzip
import json
import pathlib

import polars as pl
import pytest
from mlb_raw import capture, parse, store, transport

FIX = pathlib.Path(__file__).parent / "fixtures" / "mlb_capture"


def _serve(monkeypatch, body: bytes) -> None:
    monkeypatch.setattr(capture.transport, "get", lambda url, worker=0: body)


def test_a_pregame_feed_of_a_finished_game_is_not_saved(monkeypatch, tmp_path):
    """849817 was over when the schedule listed it, but the feed still said Scheduled with no plays."""
    body = gzip.decompress((FIX / "849817_pregame.json.gz").read_bytes())
    _serve(monkeypatch, body)
    with pytest.raises(transport.TransportError, match="'Preview', not Final"):
        capture.capture_one(tmp_path, 2026, 849817)
    assert not store.local_path(tmp_path, 2026, 849817).exists()  # so the next run asks again


def test_a_final_feed_is_saved_once(monkeypatch, tmp_path):
    body = gzip.decompress((FIX / "824445_final.json.gz").read_bytes())
    _serve(monkeypatch, body)
    assert capture.capture_one(tmp_path, 2026, 824445) == "captured"
    saved = gzip.decompress(store.local_path(tmp_path, 2026, 824445).read_bytes())
    assert json.loads(saved) == json.loads(body)
    assert capture.capture_one(tmp_path, 2026, 824445) == "skipped"


def _save(folder: pathlib.Path) -> pathlib.Path:
    folder.mkdir(parents=True)
    path = folder / "824445.json.gz"
    path.write_bytes((FIX / "824445_final.json.gz").read_bytes())
    return path


@pytest.fixture
def raw_store(monkeypatch, tmp_path):
    """A baseballr-mlb-raw checkout's mlb/raw that holds game 824445."""
    root = tmp_path / "store"
    (root / "manifest").mkdir(parents=True)
    _save(root / "statsapi" / "2026")
    monkeypatch.setenv("SDV_MLB_RAW_ROOT", str(root))
    return root


def test_a_game_in_the_raw_repository_is_parsed_and_not_fetched(monkeypatch, tmp_path, raw_store):
    here = tmp_path / "here"
    monkeypatch.setattr(capture.schedules, "completed_game_pks", lambda *_: [824445])
    monkeypatch.setattr(
        capture.transport, "get", lambda *_, **__: pytest.fail("fetched a saved game")
    )
    assert capture.capture_season(here, 2026) == {"captured": 0, "skipped": 1, "failed": 0}
    assert parse.parse_season(here, 2026)["games"] == 1
    assert pl.read_parquet(here / "mlb/pbp/mlb_pbp_2026.parquet")["game_pk"].unique().to_list() == [
        824445
    ]


def test_a_game_saved_in_both_places_is_read_once_from_here(tmp_path, raw_store):
    mine = _save(tmp_path / "mlb" / "raw" / "2026")
    assert store.season_files(tmp_path, 2026) == {824445: mine}


def test_a_season_is_not_rebuilt_without_a_game_it_already_has(monkeypatch, tmp_path):
    monkeypatch.delenv("SDV_MLB_RAW_ROOT", raising=False)
    _save(tmp_path / "mlb" / "raw" / "2026")
    built = tmp_path / "mlb" / "pbp" / "mlb_pbp_2026.parquet"
    built.parent.mkdir(parents=True)
    pl.DataFrame({"game_pk": [824445, 824446]}).write_parquet(built)
    before = built.read_bytes()
    with pytest.raises(ValueError, match="1 games of mlb_pbp_2026.parquet have no saved file here"):
        parse.parse_season(tmp_path, 2026)
    assert built.read_bytes() == before
