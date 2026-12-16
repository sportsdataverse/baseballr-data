"""Stage 07 (Savant leaderboards) on REAL captured payloads, no network.

Fixtures under ``tests/fixtures/savant_leaderboards/`` are live Savant answers
captured 2026-12-15 through the sdv-py wrappers with this stage's own request
parameters, trimmed to their first 6 rows (provenance in ``README.json``): one
board-season per query family -- ``year`` CSV, ``season_start`` CSV,
``seasonStart`` CSV, a variant folded into ``year`` (active spin), and the
HTML-embedded FRV page -- plus the running-splits pair proving Savant ignores
``type=raw|percent``. The wrapper's ``_get`` is replaced by the fixture text, so
each test drives the real generated wrapper and the real sdv-py parser.
"""

from __future__ import annotations

import dataclasses
import json
import pathlib

import polars as pl
import pytest
from mlb_raw import savant_leaderboards as sl
from mlb_raw import savant_leaderboards_publish as slp

FIX = pathlib.Path(__file__).parent / "fixtures" / "savant_leaderboards"
META = json.loads((FIX / "README.json").read_text(encoding="utf-8"))


def _text(name: str) -> str:
    return (FIX / name).read_text(encoding="utf-8")


@pytest.fixture
def served(monkeypatch):
    """Serve fixture text from the generated wrapper's ``_get``; record each request."""
    from sportsdataverse.mlb import mlb_statcast

    calls: list = []
    queue: dict = {}

    def fake_get(url, params=None, **kw):
        calls.append((url, dict(params or {})))
        key = url.rsplit("/leaderboard/", 1)[1]
        return queue[key].pop(0) if isinstance(queue[key], list) else queue[key]

    monkeypatch.setattr(mlb_statcast, "_get", fake_get)
    return calls, queue


SLUG = {
    "expected_stats": "expected_statistics",
    "baserunning_run_value": "baserunning-run-value",
    "catcher_framing": "catcher-framing",
    "active_spin": "active-spin",
    "running_splits": "running_splits",
    "fielding_run_value": "fielding-run-value",
}


@pytest.mark.parametrize("fixture", [k for k in META if META[k]["variant"] != "percent"])
def test_wrapper_path_on_real_payloads(fixture, served):
    calls, queue = served
    m = META[fixture]
    queue[SLUG[m["board"]]] = _text(fixture)
    params = sl.request_params(sl.BOARDS[m["board"]], m["variant"], m["season"])
    assert params == m["params"]  # the spec still sends what the fixture was captured with

    df = sl.default_fetch(m["board"], params)
    assert df.height == 6
    # the board's season and variant parameters reach Savant
    sent = calls[-1][1]
    assert all(str(sent[k]) == str(v) for k, v in params.items())
    # CSV boards ask for csv=true; the two HTML boards (FRV, park factors) have no csv param
    assert sent.get("csv") == ("true" if m["family"].startswith("csv") else None)

    sl.check_season_echo(df, m["season"], fixture)
    out, left = sl.pin_ids(df, fixture)
    ids = [c for c in out.columns if sl.is_id_column(c)]
    assert ids, f"{fixture}: no id column found"
    for c in ids:
        assert c in left or out.schema[c] == pl.Int64
        assert out.get_column(c).null_count() == df.get_column(c).null_count()


def test_season_echo_refuses_another_season():
    # expected_stats carries `year`, baserunning `start_year`/`end_year`: asked for the
    # wrong season, both must refuse rather than bank a plausible frame.
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    xs = parse_mlb_statcast_leaderboard(_text("expected_stats_batter_2024.csv"))
    sl.check_season_echo(xs, 2024, "xs")
    with pytest.raises(sl.SeasonMismatch):
        sl.check_season_echo(xs, 2019, "xs")
    br = parse_mlb_statcast_leaderboard(_text("baserunning_run_value_all_2016.csv"))
    with pytest.raises(sl.SeasonMismatch):
        sl.check_season_echo(br, 2024, "br")


def test_pin_ids_refuses_a_lossy_cast():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    xs = parse_mlb_statcast_leaderboard(_text("expected_stats_batter_2024.csv"))
    # a real non-integral float column under an id name must fail, never truncate
    with pytest.raises(sl.IdCastError):
        sl.pin_ids(xs.rename({"est_woba": "fake_id"}).drop("player_id"), "xs")
    # a real name column under an id name is left as read, never nulled
    out, left = sl.pin_ids(xs.rename({"last_name, first_name": "name_id"}), "xs")
    assert left == ["name_id"] and out.get_column("name_id").null_count() == 0
    # player_id arrives Int64 from the sdv-py parser path already, or is pinned
    assert out.schema["player_id"] == pl.Int64


def _capture(tmp_path, name, seasons, served_queue, monkeypatch, board=None, **kw):
    if board is not None:
        monkeypatch.setitem(sl.BOARDS, name, board)
    counters, manifest = sl.Counters(), {}
    status = sl.capture_board(
        tmp_path, name, seasons, counters, manifest, sleep=lambda s: None, today="2026-12-15", **kw
    )
    return status, counters, manifest


def test_capture_banks_resumes_and_records(tmp_path, served, monkeypatch):
    calls, queue = served
    queue["baserunning-run-value"] = _text("baserunning_run_value_all_2016.csv")
    status, counters, manifest = _capture(
        tmp_path, "baserunning_run_value", [2016], queue, monkeypatch
    )
    out = sl.board_path(tmp_path, "baserunning_run_value", 2016)
    assert status[2016].startswith("captured") and out.exists()
    df = pl.read_parquet(out)
    assert df.columns[:2] == ["season", "variant"]
    assert df.get_column("season").to_list() == [2016] * 6 and set(df["variant"]) == {"all"}
    assert df.schema["player_id"] == pl.Int64
    assert manifest["baserunning_run_value"]["2016"]["rows"] == 6
    assert counters.requests == 1 and calls[-1][1]["season_start"] == "2016"

    n = len(calls)
    status, counters, _ = _capture(tmp_path, "baserunning_run_value", [2016], queue, monkeypatch)
    assert status[2016] == "skipped" and len(calls) == n and counters.requests == 0
    assert not list(out.parent.glob("*.tmp"))


def test_variant_ignored_is_refused(tmp_path, served, monkeypatch):
    # Savant answers type=raw and type=percent with the same rows: real evidence.
    _, queue = served
    queue["running_splits"] = [
        _text("running_splits_all_2024.csv"),
        _text("running_splits_percent_2024.csv"),
    ]
    board = sl.Board(2015, sl.YEAR, sl._types("raw", "percent"))
    status, _, _ = _capture(tmp_path, "running_splits", [2024], queue, monkeypatch, board=board)
    assert "ignored the variant parameter" in status[2024]
    assert not sl.board_path(tmp_path, "running_splits", 2024).exists()


def test_season_ignored_is_refused(tmp_path, served, monkeypatch):
    # active_spin carries no season column, so only the content guard can catch
    # Savant answering every season with the same rows.
    _, queue = served
    queue["active-spin"] = _text("active_spin_spin-based_2024.csv")
    board = dataclasses.replace(
        sl.BOARDS["active_spin"], variants={"spin-based": {"year": "{season}_spin-based"}}
    )
    status, _, _ = _capture(tmp_path, "active_spin", [2023, 2024], queue, monkeypatch, board=board)
    assert status[2023].startswith("captured")
    assert "ignored the season parameter" in status[2024]
    assert not sl.board_path(tmp_path, "active_spin", 2024).exists()


def test_repeated_403_stops_the_board(tmp_path, monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    slept = []

    def blocked(name, params):
        raise AssetFetchError(
            "baseballsavant.mlb.com/leaderboard/poptime answered HTTP 403: Forbidden"
        )

    counters, manifest = sl.Counters(), {}
    with pytest.raises(sl.BoardStopped):
        sl.capture_board(
            tmp_path,
            "poptime",
            [2015, 2016, 2017],
            counters,
            manifest,
            fetch=blocked,
            sleep=slept.append,
        )
    assert counters.http_403 == sl.MAX_CONSECUTIVE_BLOCKS == counters.requests
    assert [s for s in slept if s >= sl.BACKOFF] == [sl.BACKOFF, 2 * sl.BACKOFF]
    assert not list((tmp_path / sl.OUT_DIR).rglob("*.parquet"))


def test_gate_and_dry_run_publish(tmp_path, served, monkeypatch):
    _, queue = served
    queue["baserunning-run-value"] = _text("baserunning_run_value_all_2016.csv")
    _, _, manifest = _capture(tmp_path, "baserunning_run_value", [2016], queue, monkeypatch)
    # the gate covers board.first .. LAST_SEASON: with only 2016 banked, every
    # later season is neither banked nor recorded empty
    g = slp.gate_board(tmp_path, "baserunning_run_value", manifest)
    assert not g["ok"] and any("2017: neither banked" in f for f in g["failures"])
    monkeypatch.setattr(slp, "LAST_SEASON", 2016)
    g = slp.gate_board(tmp_path, "baserunning_run_value", manifest)
    assert g["ok"] and g["first"] == g["last"] == 2016 and g["rows"] == 6

    # a hole and a repeated season both fail the gate
    monkeypatch.setattr(slp, "LAST_SEASON", 2018)
    src = sl.board_path(tmp_path, "baserunning_run_value", 2016)
    dst = sl.board_path(tmp_path, "baserunning_run_value", 2018)
    pl.read_parquet(src).with_columns(season=pl.lit(2018, pl.Int64)).write_parquet(dst)
    bad = slp.gate_board(tmp_path, "baserunning_run_value", manifest)
    assert not bad["ok"]
    assert any("2017: neither banked nor recorded empty" in f for f in bad["failures"])
    assert any("identical to season 2016" in f for f in bad["failures"])
    # recorded empty between two seasons with rows is still a hole
    manifest["baserunning_run_value"]["2017"] = {"status": "empty", "captured_on": "2026-12-15"}
    bad = slp.gate_board(tmp_path, "baserunning_run_value", manifest)
    assert any("2017: empty between seasons with rows" in f for f in bad["failures"])
    dst.unlink()
    del manifest["baserunning_run_value"]["2017"]
    monkeypatch.setattr(slp, "LAST_SEASON", 2016)

    body = slp.release_body("baserunning_run_value", g, manifest)
    assert "Data: MLB Advanced Media / Baseball Savant." in body
    assert "mlb_statcast_leaderboard_baserunning_run_value()" in body
    assert "Captured 2026-12-15" in body
    assert '"season_start": "{season}"' in body
    url = (
        "/releases/download/mlb_savant_baserunning_run_value/mlb_savant_baserunning_run_value_2016"
    )
    assert url + ".parquet" in body

    st = slp.publish_board(tmp_path, "baserunning_run_value", g, manifest, dry_run=True)
    assert st["assets"] == 3 and st["uploaded"] == 0  # parquet + csv.gz + rds, nothing sent
    assert not list(tmp_path.glob(".publish_tmp_*"))


def test_gate_fails_an_undeclared_row_cap(tmp_path, monkeypatch):
    # swing_take answered exactly 300 rows for every group and season
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    xs = parse_mlb_statcast_leaderboard(_text("expected_stats_batter_2024.csv"))
    monkeypatch.setattr(slp, "LAST_SEASON", 2026)

    def gate(cap):
        board = sl.Board(2024, sl.YEAR, sl._types("batter"), cap=cap)
        monkeypatch.setitem(sl.BOARDS, "expected_stats", board)
        for i, s in enumerate((2024, 2025, 2026)):
            out = sl.board_path(tmp_path, "expected_stats", s)
            out.parent.mkdir(parents=True, exist_ok=True)
            frame = xs.with_columns(year=pl.lit(s, pl.Int64), pa=pl.col("pa") + i)
            sl.assemble("expected_stats", s, {"batter": frame}).write_parquet(out)
        return slp.gate_board(tmp_path, "expected_stats", {})

    assert gate(None)["failures"] == [
        f"batter: {xs.height} rows in every season -- an undeclared row cap?"
    ]
    assert gate(xs.height)["ok"]
    assert gate(xs.height - 1)["failures"] == [
        f"batter: {xs.height} rows, over the declared cap of {xs.height - 1}"
    ]
    assert "300 players with the most pitches" in sl.BOARDS["swing_take"].note


def test_gate_fails_unpinned_dtypes(tmp_path, monkeypatch):
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    xs = parse_mlb_statcast_leaderboard(_text("expected_stats_batter_2024.csv"))
    board = sl.Board(2024, sl.YEAR, sl._types("batter"), dtypes={"pa": "Int64", "ba": "Float64"})
    monkeypatch.setitem(sl.BOARDS, "expected_stats", board)
    monkeypatch.setattr(slp, "LAST_SEASON", 2025)

    def gate(second):
        for s, frame in ((2024, xs), (2025, second.with_columns(year=pl.lit(2025, pl.Int64)))):
            out = sl.board_path(tmp_path, "expected_stats", s)
            out.parent.mkdir(parents=True, exist_ok=True)
            sl.assemble("expected_stats", s, {"batter": frame}).write_parquet(out)
        return slp.gate_board(tmp_path, "expected_stats", {})["failures"]

    raw = xs.with_columns(pl.col("pa").cast(pl.String), ba=pl.lit(None, pl.String))
    assert gate(raw) == [
        "2025: column 'pa' stores numbers as text",
        "2025: column 'pa' is String, but Int64 in 2024",
        "2025: column 'ba' is String, but Float64 in 2024",
    ]
    assert gate(sl.pin_dtypes(raw, board)) == []
    with pytest.raises(pl.exceptions.InvalidOperationError):
        sl.pin_dtypes(raw.with_columns(pa=pl.lit("n/a")), board)


def test_gate_fails_identical_variants_and_string_ids(tmp_path, monkeypatch):
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    raw = parse_mlb_statcast_leaderboard(_text("running_splits_all_2024.csv"))
    pct = parse_mlb_statcast_leaderboard(_text("running_splits_percent_2024.csv"))
    board = sl.Board(2024, sl.YEAR, sl._types("raw", "percent"))
    monkeypatch.setitem(sl.BOARDS, "running_splits", board)
    monkeypatch.setitem(slp.BOARDS, "running_splits", board)
    monkeypatch.setattr(slp, "LAST_SEASON", 2024)
    out = sl.board_path(tmp_path, "running_splits", 2024)
    out.parent.mkdir(parents=True)
    sl.assemble("running_splits", 2024, {"raw": raw, "percent": pct}).write_parquet(out)
    g = slp.gate_board(tmp_path, "running_splits", {})
    assert any("variants 'raw' and 'percent' hold identical rows" in f for f in g["failures"])

    # a digit-string id that lost its Int64 pin fails
    sl.assemble("running_splits", 2024, {"raw": raw}).with_columns(
        pl.col("player_id").cast(pl.String)
    ).write_parquet(out)
    g = slp.gate_board(tmp_path, "running_splits", {})
    assert any("'player_id' is String, not Int64" in f for f in g["failures"])
    assert any("2024/percent: variant missing and not recorded empty" in f for f in g["failures"])


def test_pin_ids_digit_strings_round_trip():
    from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard

    xs = parse_mlb_statcast_leaderboard(_text("expected_stats_batter_2024.csv"))
    as_text = xs.with_columns(pl.col("player_id").cast(pl.String) + ".0")
    out, left = sl.pin_ids(as_text, "xs")
    assert left == [] and out.get_column("player_id").to_list() == xs["player_id"].to_list()
    as_float = xs.with_columns(pl.col("player_id").cast(pl.Float64))
    out, _ = sl.pin_ids(as_float, "xs")
    assert out.schema["player_id"] == pl.Int64
    assert out["player_id"].to_list() == xs["player_id"].to_list()


def test_run_aborts_after_three_stopped_boards(tmp_path, capsys):
    from sportsdataverse.errors import AssetFetchError

    def blocked(name, params):
        raise AssetFetchError(
            f"baseballsavant.mlb.com/leaderboard/{name} answered HTTP 429: slow down"
        )

    boards = ["poptime", "sprint_speed", "outfield_jump", "catch_probability"]
    rc = sl.run_capture(tmp_path, boards, [2016, 2017], False, fetch=blocked, sleep=lambda s: None)
    log = capsys.readouterr().out
    assert rc == 1 and "ABORT: 3 boards stopped" in log
    assert "BOARD catch_probability" not in log  # the fourth board is never asked
    assert "http429=6" in log and "requests=6" in log


def test_publish_creates_missing_release_and_uploads_only_its_tag(tmp_path, served, monkeypatch):
    from mlb_model_publish import artifacts

    _, queue = served
    queue["baserunning-run-value"] = _text("baserunning_run_value_all_2016.csv")
    _, _, manifest = _capture(tmp_path, "baserunning_run_value", [2016], queue, monkeypatch)
    monkeypatch.setattr(slp, "LAST_SEASON", 2016)
    g = slp.gate_board(tmp_path, "baserunning_run_value", manifest)
    gh_calls, runner_calls = [], []

    class Done:
        returncode, stderr = 0, ""

    def fake_gh(args):
        gh_calls.append(args)
        return Done()

    # no release until `gh release create` ran; an empty one after it
    monkeypatch.setattr(slp, "_gh", fake_gh)
    monkeypatch.setattr(artifacts, "release_digests", lambda tag, repo: {} if gh_calls else None)
    st = slp.publish_board(
        tmp_path, "baserunning_run_value", g, manifest, dry_run=False, runner=runner_calls.append
    )
    tag = "mlb_savant_baserunning_run_value"
    assert gh_calls and gh_calls[0][:3] == ["release", "create", tag]
    assert "--latest=false" in gh_calls[0]
    uploads = [c for c in runner_calls if c[:2] == ["release", "upload"]]
    assert all(c[2] == tag for c in uploads)  # every upload, sidecars included, targets this tag
    sidecars = [
        pathlib.Path(c[3]).name for c in uploads if not pathlib.Path(c[3]).name.startswith(tag)
    ]
    assert "timestamp.txt" in sidecars
    uploads = [c for c in uploads if pathlib.Path(c[3]).name.startswith(tag)]
    assert [pathlib.Path(c[3]).name for c in uploads] == [
        f"{tag}_2016.csv.gz",
        f"{tag}_2016.rds",
        f"{tag}_2016.parquet",
    ]
    assert all(c[2] == tag for c in uploads) and st["created"] and st["uploaded"] == 3

    # a rerun that uploads nothing still refreshes the notes, and stamps the release when an
    # earlier run died between the last upload and the sidecars
    digests = {
        f"{tag}_2016.parquet": artifacts.file_sha256(
            sl.board_path(tmp_path, "baserunning_run_value", 2016)
        ),
        f"{tag}_2016.csv.gz": "sha256:x",
        f"{tag}_2016.rds": "sha256:x",
    }
    monkeypatch.setattr(artifacts, "release_digests", lambda tag, repo: digests)
    for stamped in (False, True):
        if stamped:
            digests["timestamp.txt"] = "sha256:x"
        gh_calls.clear()
        runner_calls.clear()
        st = slp.publish_board(
            tmp_path,
            "baserunning_run_value",
            g,
            manifest,
            dry_run=False,
            runner=runner_calls.append,
        )
        assert not st["created"] and st["uploaded"] == 0 and st["skipped"] == 3
        assert [c[:3] for c in gh_calls] == [["release", "edit", tag]]
        sent = {pathlib.Path(c[3]).name for c in runner_calls if c[:2] == ["release", "upload"]}
        assert ("timestamp.txt" in sent) is not stamped


def test_publish_stops_at_the_first_failed_board(tmp_path, monkeypatch, capsys):
    asked = []

    def fail(root, name, *a, **k):
        asked.append(name)
        raise RuntimeError("gh: You have exceeded a secondary rate limit")

    monkeypatch.setattr(
        slp,
        "gate_board",
        lambda root, name, manifest: {
            "ok": True,
            "seasons": {},
            "drift": [],
            "variants": [],
            "failures": [],
        },
    )
    monkeypatch.setattr(slp, "publish_board", fail)
    args = ["publish", "--publish", "--root", str(tmp_path), "--boards", "poptime,sprint_speed"]
    assert slp.main(args) == 1
    assert asked == ["poptime"] and "STOPPED" in capsys.readouterr().out
