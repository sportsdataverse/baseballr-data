"""Offline capture tests -- injected fetch_fn, tmp out_dir, real fixture (no network)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest
from ncaa_pbp.capture import bundle_path, capture_contest, capture_season, is_captured

FIX = Path(__file__).resolve().parent / "fixtures" / "mba_pbp_6357953.html"


def _real_pbp() -> str:
    return FIX.read_text(encoding="utf-8")


def _fetch(pbp: str, box: str = "<html>box</html>"):
    def f(path: str) -> str:
        return pbp if "play_by_play" in path else box

    return f


def test_capture_contest_writes_bundle(tmp_path: Path) -> None:
    res = capture_contest(_fetch(_real_pbp()), "6357953", tmp_path)
    assert res == "captured"
    p = bundle_path("6357953", tmp_path)
    assert p.exists()
    with gzip.open(p, "rt", encoding="utf-8") as fh:
        bundle = json.load(fh)
    assert bundle["contest_id"] == "6357953"
    assert 'class="table"' in bundle["play_by_play"].lower()
    assert bundle["box_score"] is not None
    assert "captured_at" in bundle


def test_all_game_tabs_are_bundled(tmp_path: Path) -> None:
    import re

    def fetch(path: str) -> str:
        if "play_by_play" in path:
            return _real_pbp()
        m = re.search(r"contests/\d+/(\w+)", path)
        return f"<html>TAB:{m.group(1)}" if m else "x"

    assert capture_contest(fetch, "6357953", tmp_path) == "captured"
    with gzip.open(bundle_path("6357953", tmp_path), "rt", encoding="utf-8") as fh:
        b = json.load(fh)
    for tab in ("box_score", "team_stats", "individual_stats", "situational_stats"):
        assert b[tab] == f"<html>TAB:{tab}", tab


def test_capture_is_idempotent(tmp_path: Path) -> None:
    fetch = _fetch(_real_pbp())
    assert capture_contest(fetch, "6357953", tmp_path) == "captured"
    assert is_captured("6357953", tmp_path)
    assert capture_contest(fetch, "6357953", tmp_path) == "skipped"


def test_null_tab_is_not_captured_and_is_repaired_alone(tmp_path: Path) -> None:
    """A tab refused through a Terms lockout is stored null. That bundle used to
    count as captured forever -- the retry passes and publish gate never saw it."""

    def refuse_team_stats(path: str) -> str:
        if path.endswith("team_stats"):
            raise RuntimeError("stats.ncaa.org terms gate not accepted")
        return _real_pbp() if "play_by_play" in path else f"<html>{path}"

    assert capture_contest(refuse_team_stats, "6357953", tmp_path) == "captured"
    assert not is_captured("6357953", tmp_path)  # partial: stage 02 must come back for it

    calls: "list[str]" = []

    def ok(path: str) -> str:
        calls.append(path)
        return f"<html>{path}"

    assert capture_contest(ok, "6357953", tmp_path) == "captured"
    assert calls == ["contests/6357953/team_stats"]  # only the hole; pbp + good tabs kept
    assert is_captured("6357953", tmp_path)
    with gzip.open(bundle_path("6357953", tmp_path), "rt", encoding="utf-8") as fh:
        b = json.load(fh)
    assert 'class="table"' in b["play_by_play"].lower()  # the stored pbp survived the repair
    assert b["box_score"] == "<html>contests/6357953/box_score"
    assert capture_contest(ok, "6357953", tmp_path) == "skipped"


_UMPIRES = "<table></table>" + "x" * 16_000 + "Terms and Conditions"


def _with_umpires(calls: "list[str]", umpires: str = _UMPIRES, linked: bool = True):
    def fetch(path: str) -> str:
        calls.append(path.rsplit("/", 1)[-1])
        if path.endswith("play_by_play"):
            page = _real_pbp().replace("/contests/6357953/officials", "")
            return (
                page.replace("<body", "<a href='/contests/6357953/officials'></a><body", 1)
                if linked
                else page
            )
        return umpires if path.endswith("officials") else f"<html>{path}"

    return fetch


def test_umpires_are_added_to_a_saved_bundle_only_when_asked_for(tmp_path: Path) -> None:
    calls: "list[str]" = []
    fetch = _with_umpires(calls)
    assert capture_contest(fetch, "6357953", tmp_path) == "captured"
    assert "officials" not in calls
    assert is_captured("6357953", tmp_path)  # the D-I nightly must not come back for it
    assert not is_captured("6357953", tmp_path, umpires=True)

    calls.clear()
    assert capture_contest(fetch, "6357953", tmp_path, umpires=True) == "captured"
    assert calls == ["officials"]
    assert is_captured("6357953", tmp_path, umpires=True)
    assert capture_contest(fetch, "6357953", tmp_path, umpires=True) == "skipped"


def test_outage_leaves_saved_bundles_alone_and_trips_the_breaker(tmp_path: Path) -> None:
    ids = [str(6357953 + i) for i in range(30)]
    for i in ids:
        capture_contest(lambda p, i=i: _with_umpires([])(p).replace("6357953", i), i, tmp_path)
    before = {i: bundle_path(i, tmp_path).read_bytes() for i in ids}
    assert not any(is_captured(i, tmp_path, umpires=True) for i in ids)

    def down(path: str) -> str:
        raise RuntimeError("503")

    with pytest.raises(RuntimeError):
        capture_season(ids, down, tmp_path, umpires=True)
    assert {i: bundle_path(i, tmp_path).read_bytes() for i in ids} == before


def test_game_without_an_umpires_tab_is_complete(tmp_path: Path) -> None:
    calls: "list[str]" = []
    capture_season(["6357953"], _with_umpires(calls, linked=False), tmp_path, umpires=True)
    assert "officials" not in calls
    assert is_captured("6357953", tmp_path, umpires=True)


def test_umpires_page_cut_off_on_the_way_is_asked_for_again(tmp_path: Path) -> None:
    calls: "list[str]" = []
    capture_season(["6357953"], _with_umpires(calls, umpires="<html>stub"), tmp_path, umpires=True)
    assert calls[-1] == "officials"
    assert is_captured("6357953", tmp_path)
    assert not is_captured("6357953", tmp_path, umpires=True)


def test_unreadable_bundle_is_refetched(tmp_path: Path) -> None:
    """A write cut short by a kill must not pass as captured."""
    p = bundle_path("6357953", tmp_path)
    p.write_bytes(gzip.compress(b'{"contest_id": "6357')[:-8])  # truncated gzip
    assert not is_captured("6357953", tmp_path)
    assert capture_contest(_fetch(_real_pbp()), "6357953", tmp_path) == "captured"
    assert is_captured("6357953", tmp_path)
    assert not list(tmp_path.glob("*.tmp"))  # the atomic write left no temp file


def test_capture_rejects_stub(tmp_path: Path) -> None:
    # a tiny/table-less body is not real content
    assert capture_contest(_fetch("NCAA Statistics"), "9", tmp_path) == "failed"
    assert not is_captured("9", tmp_path)


NO_PLAYS = Path(__file__).resolve().parent / "fixtures" / "mba_pbp_no_plays_294867.html"


def test_game_page_without_plays_is_captured(tmp_path: Path) -> None:
    # stats.ncaa.org has no pbp for some games (2016 Longwood-VMI): the page renders
    # the linescore + tabs but no inning tables. Retrying never changes it, so the
    # bundle is kept (box score etc. still parse) instead of blocking the publish gate.
    html = NO_PLAYS.read_text(encoding="utf-8")
    assert capture_contest(_fetch(html), "294867", tmp_path, pbp_settled=True) == "captured"
    assert is_captured("294867", tmp_path)


def test_current_season_game_without_plays_is_retried(tmp_path: Path) -> None:
    # pbp can post days after the final -- an unsettled season keeps retrying it
    html = NO_PLAYS.read_text(encoding="utf-8")
    assert capture_contest(_fetch(html), "294867", tmp_path) == "failed"
    assert not is_captured("294867", tmp_path)


def test_page_for_another_contest_is_not_a_game_without_plays(tmp_path: Path) -> None:
    html = NO_PLAYS.read_text(encoding="utf-8")
    assert capture_contest(_fetch(html), "9", tmp_path, pbp_settled=True) == "failed"


@pytest.mark.parametrize("tables", [0, 3])  # cut above the innings, or after a few of them
def test_page_cut_off_on_the_way_is_not_captured(tmp_path: Path, tables: int) -> None:
    whole = _real_pbp()
    parts = whole.split('<table class="table"')
    assert len(parts) > 5
    cut = '<table class="table"'.join(parts[: tables + 1])
    assert len(cut) > 15_000 and "/contests/6357953/box_score" in cut  # only the footer is missing
    assert capture_contest(_fetch(cut), "6357953", tmp_path, pbp_settled=True) == "failed"


def test_capture_counts_fetch_failure_as_failed(tmp_path: Path) -> None:
    def boom(path: str) -> str:
        raise RuntimeError("transport down")

    assert capture_contest(boom, "9", tmp_path) == "failed"


def test_capture_season_stats_and_breaker(tmp_path: Path) -> None:
    real = _real_pbp()

    import re

    def flaky(path: str) -> str:
        # contest ids 1..3 real, the rest stub -> exercises captured + failed.
        # capture_contest fetches "contests/{id}/play_by_play" (no leading slash).
        m = re.search(r"contests/(\d+)/", path)
        return real if m and m.group(1) in {"1", "2", "3"} else "x"

    stats = capture_season(["1", "2", "3", "8", "9"], flaky, tmp_path, max_consecutive_failures=25)
    assert stats["captured"] == 3
    assert stats["failed"] == 2

    # breaker trips on a storm
    with pytest.raises(RuntimeError, match="breaker tripped"):
        capture_season(
            [str(i) for i in range(100, 130)],
            lambda p: "x",
            tmp_path,
            max_consecutive_failures=5,
        )
