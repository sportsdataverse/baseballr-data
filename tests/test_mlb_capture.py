"""Stage 02 keeps finished feeds only, on real payloads (``fixtures/mlb_capture/README.md``)."""

from __future__ import annotations

import gzip
import json
import pathlib

import pytest
from mlb_raw import capture, transport

FIX = pathlib.Path(__file__).parent / "fixtures" / "mlb_capture"


def _serve(monkeypatch, body: bytes) -> None:
    monkeypatch.setattr(capture.transport, "get", lambda url, worker=0: body)


def test_a_pregame_feed_of_a_finished_game_is_not_saved(monkeypatch, tmp_path):
    """849817 was over when the schedule listed it, but the feed still said Scheduled with no plays."""
    body = gzip.decompress((FIX / "849817_pregame.json.gz").read_bytes())
    _serve(monkeypatch, body)
    with pytest.raises(transport.TransportError, match="'Preview', not Final"):
        capture.capture_one(tmp_path, 2026, 849817)
    assert not capture.bundle_path(tmp_path, 2026, 849817).exists()  # so the next run asks again


def test_a_final_feed_is_saved_once(monkeypatch, tmp_path):
    body = gzip.decompress((FIX / "824445_final.json.gz").read_bytes())
    _serve(monkeypatch, body)
    assert capture.capture_one(tmp_path, 2026, 824445) == "captured"
    saved = gzip.decompress(capture.bundle_path(tmp_path, 2026, 824445).read_bytes())
    assert json.loads(saved) == json.loads(body)
    assert capture.capture_one(tmp_path, 2026, 824445) == "skipped"
