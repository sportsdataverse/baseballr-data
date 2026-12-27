"""Hermetic tests for the mlb model-publish builders.

Compute seams are stubbed -- these assert orchestration (three-format
tree writes, season ordering, empty-stem refusal, floor, merged cards,
per-file upload, the hitting history accumulation + bootstrap) -- not the
model math (gated in sdv-py's MLB oracle suites).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import polars as pl
import pytest
from mlb_model_publish.artifacts import upload_artifacts
from mlb_model_publish.builders import MIN_SEASON, build_tag, write_card
from mlb_model_publish.cli import _seasons, main


def _fake_game_state(season: int) -> dict:
    return {
        "mlb_re24_matrix": pl.DataFrame({"base_state": ["___"], "season": [season]}),
        "mlb_we_table": pl.DataFrame({"base_state": ["___"], "season": [season]}),
        "mlb_wpa": pl.DataFrame({"game_id": [1, 2], "season": [season, season]}),
    }


def test_build_tag_writes_three_formats_per_stem_per_season(tmp_path):
    results = build_tag("mlb_game_state", [2016, 2015], tmp_path, compute=_fake_game_state)

    # processed ascending regardless of input order
    assert [r["season"] for r in results] == [2015, 2016]
    for season in (2015, 2016):
        for stem in ("mlb_re24_matrix", "mlb_we_table", "mlb_wpa"):
            # the family tree convention: parquet + csv + rds per stem-season
            for fmt in ("parquet", "csv", "rds"):
                assert (tmp_path / fmt / f"{stem}_{season}.{fmt}").exists(), (stem, fmt)
            frame = pl.read_parquet(tmp_path / "parquet" / f"{stem}_{season}.parquet")
            assert frame["season"].unique().to_list() == [season]
    assert results[0]["rows"] == 1  # primary stem = re24 matrix


def test_build_tag_refuses_an_empty_stem(tmp_path):
    def compute(season):
        out = _fake_game_state(season)
        out["mlb_wpa"] = out["mlb_wpa"].clear()
        return out

    with pytest.raises(ValueError, match="mlb_wpa"):
        build_tag("mlb_game_state", [2020], tmp_path, compute=compute)

    assert not (tmp_path / "parquet" / "mlb_wpa_2020.parquet").exists()


def test_build_tag_rejects_seasons_below_the_statcast_floor(tmp_path):
    with pytest.raises(ValueError, match=str(MIN_SEASON)):
        build_tag("mlb_game_state", [MIN_SEASON - 1], tmp_path, compute=_fake_game_state)


def test_card_carries_stem_rows_and_gate_anchors(tmp_path):
    results = build_tag("mlb_game_state", [2020], tmp_path, compute=_fake_game_state)
    path = write_card("mlb_game_state", results, tmp_path)

    card = json.loads(path.read_text(encoding="utf-8"))
    assert card["tag"] == "mlb_game_state"
    assert card["rows_by_season"]["2020"]["mlb_wpa"] == 2
    assert card["gate_anchors"]["re24_vs_tango_max_abs_diff"] == pytest.approx(0.05)


def test_card_merges_with_the_published_card(tmp_path):
    """A partial-range invocation (the daily current-season cron) must carry
    the already-published seasons forward -- this run's seasons win on
    collision. Three clobber incidents made this a rule."""
    results = build_tag("mlb_game_state", [2026], tmp_path, compute=_fake_game_state)
    existing = {
        "seasons": [2015, 2026],
        "rows_by_season": {
            "2015": {"mlb_re24_matrix": 24, "mlb_we_table": 5023, "mlb_wpa": 186878},
            "2026": {"mlb_re24_matrix": 24, "mlb_we_table": 1, "mlb_wpa": 1},  # stale
        },
    }
    path = write_card("mlb_game_state", results, tmp_path, existing=existing)

    card = json.loads(path.read_text(encoding="utf-8"))
    assert card["seasons"] == [2015, 2026]
    assert card["rows_by_season"]["2015"]["mlb_wpa"] == 186878  # carried forward
    assert card["rows_by_season"]["2026"]["mlb_wpa"] == 2  # this run wins


def test_hitting_history_accumulates_across_seasons(tmp_path, monkeypatch):
    """The projection stem appears from the SECOND season on, trained on the
    accumulated expected-stats history -- never a fresh Savant pull."""
    import mlb_model_publish.cli as cli
    import mlb_model_publish.computes as computes

    seen_history: dict[int, int | None] = {}

    def fake_hitting(season, *, cache_dir=None, history=None):
        seen_history[season] = None if history is None else history.height
        out = {
            "mlb_expected_stats": pl.DataFrame({"batter": [1, 2], "season": [season, season]}),
            "mlb_expected_hr": pl.DataFrame({"batter": [1], "season": [season]}),
        }
        if history is not None:
            out["mlb_batter_projection"] = pl.DataFrame({"batter": [1], "season": [season]})
        return out

    monkeypatch.setattr(computes, "compute_hitting", fake_hitting)
    # the accumulator age-joins each season's frame; stub it as identity so
    # the hermetic test stays offline (the join hits the statsapi people API)
    monkeypatch.setattr(computes, "age_join", lambda df: df)
    # no published assets to bootstrap from in this scenario (fresh backfill)
    monkeypatch.setattr(computes, "bootstrap_history", lambda season: None)
    monkeypatch.setattr(
        cli,
        "upload_artifacts",
        lambda *a, **k: pytest.fail("--build-only must not upload"),
    )

    rc = main(["hitting", "--seasons", "2015:2017", "--out", str(tmp_path), "--build-only"])

    assert rc == 0
    assert seen_history == {2015: None, 2016: 2, 2017: 4}
    assert not (tmp_path / "parquet" / "mlb_batter_projection_2015.parquet").exists()
    assert (tmp_path / "parquet" / "mlb_batter_projection_2016.parquet").exists()
    assert (tmp_path / "mlb_hitting_models_card.json").exists()


def test_single_season_run_bootstraps_history_from_published_assets(tmp_path, monkeypatch):
    """The daily current-season cron runs one season with an empty accumulator;
    without the bootstrap its projection stem would never publish."""
    import mlb_model_publish.cli as cli
    import mlb_model_publish.computes as computes

    seen_history: dict[int, int | None] = {}

    def fake_hitting(season, *, cache_dir=None, history=None):
        seen_history[season] = None if history is None else history.height
        out = {
            "mlb_expected_stats": pl.DataFrame({"batter": [1], "season": [season]}),
            "mlb_expected_hr": pl.DataFrame({"batter": [1], "season": [season]}),
        }
        if history is not None:
            out["mlb_batter_projection"] = pl.DataFrame({"batter": [1], "season": [season]})
        return out

    monkeypatch.setattr(computes, "compute_hitting", fake_hitting)
    monkeypatch.setattr(computes, "age_join", lambda df: df)
    monkeypatch.setattr(
        computes,
        "bootstrap_history",
        lambda season: pl.DataFrame({"batter": [1, 2, 3], "season": [season - 1] * 3}),
    )
    monkeypatch.setattr(
        cli,
        "upload_artifacts",
        lambda *a, **k: pytest.fail("--build-only must not upload"),
    )

    rc = main(["hitting", "--seasons", "2026", "--out", str(tmp_path), "--build-only"])

    assert rc == 0
    assert seen_history == {2026: 3}  # the bootstrapped frame reached the compute
    assert (tmp_path / "parquet" / "mlb_batter_projection_2026.parquet").exists()


def test_upload_pattern_reaches_format_subdirs_and_card(tmp_path):
    for fmt in ("parquet", "csv", "rds"):
        (tmp_path / fmt).mkdir()
        (tmp_path / fmt / f"mlb_re24_matrix_2020.{fmt}").write_bytes(b"x")
    (tmp_path / "mlb_game_state_card.json").write_text("{}")
    (tmp_path / "unrelated.txt").write_text("no")

    calls: list = []
    res = upload_artifacts(
        tmp_path,
        "mlb_game_state",
        "sportsdataverse/sportsdataverse-data",
        pattern="**/mlb_*.*",
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )

    names = sorted(p.rsplit("\\", 1)[-1].rsplit("/", 1)[-1] for p in res["files"])
    assert names == [
        "mlb_game_state_card.json",
        "mlb_re24_matrix_2020.csv",
        "mlb_re24_matrix_2020.parquet",
        "mlb_re24_matrix_2020.rds",
    ]
    assert res["uploaded"] == 4
    assert all("--clobber" in c for c in calls)


def test_upload_takes_an_explicit_file_list(tmp_path):
    (tmp_path / "parquet").mkdir()
    keep = tmp_path / "parquet" / "mlb_oaa_2024.parquet"
    keep.write_bytes(b"x")
    (tmp_path / "parquet" / "mlb_oaa_2019.parquet").write_bytes(b"stale")
    calls: list = []
    res = upload_artifacts(
        tmp_path,
        "mlb_fielding_models",
        "sportsdataverse/sportsdataverse-data",
        files=[str(keep)],
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )
    assert res["files"] == [str(keep)]
    assert res["uploaded"] == 1
    with pytest.raises(ValueError, match="exactly one"):
        upload_artifacts(tmp_path, "t", "r", files=[str(keep)], pattern="**/*", dry_run=True)
    with pytest.raises(ValueError, match="exactly one"):
        upload_artifacts(tmp_path, "t", "r", dry_run=True)


def test_publish_uploads_only_this_runs_files_not_stale_tree_files(tmp_path, monkeypatch):
    """A file left in the committed tree from an older build (a stale season, a
    retired stem) must never be re-uploaded over the newer release asset."""
    import mlb_model_publish.cli as cli
    import mlb_model_publish.computes as computes

    (tmp_path / "parquet").mkdir()
    stale = tmp_path / "parquet" / "mlb_re24_matrix_2019.parquet"
    stale.write_bytes(b"stale")
    monkeypatch.setattr(computes, "compute_game_state", _fake_game_state)
    monkeypatch.setattr(cli, "_fetch_existing_card", lambda tag, repo: None)
    sent: dict = {}

    def fake_upload(artifacts_dir, tag, repo, **kw):
        sent.update(kw)
        return {"uploaded": len(kw["files"]), "tag": tag}

    monkeypatch.setattr(cli, "upload_artifacts", fake_upload)

    assert main(["game-state", "--seasons", "2020", "--out", str(tmp_path)]) == 0

    assert "pattern" not in sent
    assert str(stale) not in sent["files"]
    names = sorted(Path(f).name for f in sent["files"])
    assert names == sorted(
        [
            f"{stem}_2020.{fmt}"
            for stem in ("mlb_re24_matrix", "mlb_we_table", "mlb_wpa")
            for fmt in ("parquet", "csv", "rds")
        ]
        + ["mlb_game_state_card.json"]
    )


def _captured_attempts(*args):
    from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_statsapi

    fixture = Path(__file__).parent / "fixtures" / "catcher_throwing"
    plays = json.loads((fixture / "plays.json").read_text(encoding="utf-8"))
    pitches = pl.read_parquet(fixture / "pitches.parquet")
    attempts = sb_attempts_from_statsapi(((int(k), v) for k, v in plays.items()), pitches)
    return attempts.filter("catcher_throw").join(
        pitches.select("game_pk", "game_type").unique(), on="game_pk"
    )


def _league_average_framing() -> pl.DataFrame:
    # the framing gate reads the league totals, so a stubbed table has to carry them
    return pl.DataFrame(
        {"catcher_id": ["1"], "abs_era": [False], "framing_runs": [0.0], "strikes_gained": [0.0]}
    )


def _stub_savant_models(monkeypatch, pitches: pl.DataFrame, *, empty_postseason=False) -> list:
    """Stub every Savant model the fielding/pitching/hitting computes call,
    recording the season_type each was asked for and tagging each frame with it
    (``_st``); ``empty_postseason`` returns zero-row postseason frames."""
    import importlib

    from mlb_model_publish import computes

    calls: list = []
    monkeypatch.setattr(computes, "load_season_pitches", lambda season, cache_dir=None: pitches)

    def rec(name, frame):
        def f(*a, season_type="regular", **k):
            calls.append((name, season_type))
            out = frame.with_columns(pl.lit(season_type).alias("_st"))
            return out.head(0) if empty_postseason and season_type == "postseason" else out

        return f

    def one(col):
        return pl.DataFrame({col: [1]})

    from mlb_model_publish.throwing import throwing_table

    def record_throwing(attempts, *, season_type):
        table = throwing_table(attempts, season_type=season_type)
        return rec("throwing", table)(season_type=season_type)

    stubs = {
        "mlb_model_publish.throwing": {
            "throwing_attempts": _captured_attempts,
            "throwing_table": record_throwing,
        },
        "sportsdataverse.mlb.mlb_fielding_oaa": {"mlb_fielding_oaa": rec("oaa", one("fielder_id"))},
        "sportsdataverse.mlb.mlb_catcher_framing": {
            "mlb_catcher_framing": rec("framing", _league_average_framing())
        },
        "sportsdataverse.mlb.mlb_pitch_era": {"x_era": rec("xera", one("pitcher"))},
        "sportsdataverse.mlb.mlb_stuff_plus": {"mlb_stuff_plus": rec("stuff", one("pitcher"))},
        "sportsdataverse.mlb.mlb_command_plus": {
            "mlb_command_plus": rec("command", one("pitcher"))
        },
        "sportsdataverse.mlb.mlb_pitch_features": {
            "pitch_features": lambda p: p,
            "add_sequence_features": lambda p: p,
        },
        "sportsdataverse.mlb.mlb_expected_home_runs": {
            "mlb_expected_home_runs": rec("xhr", one("batter"))
        },
        "sportsdataverse.mlb.mlb_expected_stats": {
            "mlb_expected_stats": rec(
                "xstats", pl.DataFrame({"batter": [1], "pa": [10], "woba": [0.3], "ba": [0.25]})
            )
        },
    }
    for mod, attrs in stubs.items():
        m = importlib.import_module(mod)
        for name, fn in attrs.items():
            monkeypatch.setattr(m, name, fn)
    return calls


SAVANT_STEMS = {
    "fielding": ["mlb_oaa", "mlb_oaa_direction", "mlb_catcher_framing", "mlb_catcher_throwing"],
    "pitching": ["mlb_xera", "mlb_stuff_plus", "mlb_command_plus"],
    "hitting": ["mlb_expected_stats", "mlb_expected_hr"],
}


@pytest.mark.parametrize("family", sorted(SAVANT_STEMS))
def test_savant_tags_add_postseason_stems_when_the_pull_has_postseason_games(monkeypatch, family):
    from mlb_model_publish import computes

    pitches = pl.DataFrame({"type": ["X", "X", "X"], "game_type": ["S", "R", "D"]})
    calls = _stub_savant_models(monkeypatch, pitches)

    out = getattr(computes, f"compute_{family}")(2024)

    regular = SAVANT_STEMS[family]
    assert sorted(out) == sorted(regular + [f"{s}_postseason" for s in regular])
    assert {st for _, st in calls} == {"regular", "postseason"}
    # every model is asked for each season type exactly as often
    assert sum(st == "regular" for _, st in calls) == sum(st == "postseason" for _, st in calls)
    # and each stem holds its own season type's rows, never the other's
    for s in regular:
        assert set(out[s]["_st"]) == {"regular"}, s
        assert set(out[f"{s}_postseason"]["_st"]) == {"postseason"}, s


@pytest.mark.parametrize("family", sorted(SAVANT_STEMS))
def test_empty_postseason_tables_are_dropped_in_season_and_refused_after(
    monkeypatch, family, capsys
):
    from datetime import date

    from mlb_model_publish import computes

    pitches = pl.DataFrame({"type": ["X", "X", "X"], "game_type": ["S", "R", "D"]})
    _stub_savant_models(monkeypatch, pitches, empty_postseason=True)
    compute = getattr(computes, f"compute_{family}")

    out = compute(date.today().year)
    assert sorted(out) == sorted(SAVANT_STEMS[family])
    assert "::warning::" in capsys.readouterr().out
    with pytest.raises(ValueError, match="finished season"):
        compute(date.today().year - 1)


@pytest.mark.parametrize(
    "returncode, stderr, ok",
    [
        (1, "release not found", True),
        (1, "no assets match the file pattern", True),
        (1, "HTTP 502", False),
    ],
)
def test_card_fetch_returns_none_only_for_a_missing_card(monkeypatch, returncode, stderr, ok):
    import subprocess

    from mlb_model_publish import cli

    done = subprocess.CompletedProcess([], returncode, stdout="", stderr=stderr)
    monkeypatch.setattr(cli.subprocess, "run", lambda *a, **k: done)
    if ok:
        assert cli._fetch_existing_card("mlb_hitting_models", "o/r") is None
    else:
        with pytest.raises(RuntimeError, match="HTTP 502"):
            cli._fetch_existing_card("mlb_hitting_models", "o/r")


@pytest.mark.parametrize("family", sorted(SAVANT_STEMS))
def test_savant_tags_publish_no_postseason_stems_before_october(monkeypatch, family):
    """An in-progress season (no F/D/L/W rows yet) must not trip build_tag's
    empty-stem refusal with empty postseason tables."""
    from mlb_model_publish import computes

    pitches = pl.DataFrame({"type": ["X", "X"], "game_type": ["S", "R"]})
    calls = _stub_savant_models(monkeypatch, pitches)

    out = getattr(computes, f"compute_{family}")(2026)

    assert sorted(out) == sorted(SAVANT_STEMS[family])
    assert {st for _, st in calls} == {"regular"}


def test_empty_postseason_stems_are_dropped_and_regular_stems_kept():
    from mlb_model_publish.computes import drop_empty_postseason

    empty = pl.DataFrame({"batter": []}, schema={"batter": pl.Int64})
    full = pl.DataFrame({"batter": [1]})
    out = drop_empty_postseason(
        {"mlb_oaa": empty, "mlb_oaa_postseason": empty, "mlb_xera_postseason": full}, 9999
    )
    # an empty regular stem stays so build_tag still refuses it
    assert sorted(out) == ["mlb_oaa", "mlb_xera_postseason"]


def test_savant_cards_note_the_postseason_stems_and_game_state_does_not(tmp_path):
    results = build_tag("mlb_game_state", [2020], tmp_path, compute=_fake_game_state)
    gs = json.loads(write_card("mlb_game_state", results, tmp_path).read_text(encoding="utf-8"))
    assert not any("_postseason" in n for n in gs["notes"])

    savant = [{"season": 2024, "rows": 1, "stems": {"mlb_oaa": 1}}]
    card = json.loads(
        write_card("mlb_fielding_models", savant, tmp_path).read_text(encoding="utf-8")
    )
    assert any("_postseason" in n for n in card["notes"])


def test_seasons_parses_range_and_single():
    assert _seasons("2024") == [2024]
    assert _seasons("2015:2018") == [2015, 2016, 2017, 2018]


def _season_pbp(monkeypatch, pbp, postseason=None):
    """Feed ``compute_game_state`` this regular season and, when given, this postseason."""
    from mlb_model_publish import computes

    def load(season, *, cache_dir=None, **kwargs):
        return postseason if kwargs.get("postseason") else pbp

    monkeypatch.setattr(computes, "load_season_pbp", load)
    if postseason is None:
        monkeypatch.setattr(computes, "postseason_wpa", lambda season, cache_dir=None: None)


def test_game_state_publishes_leverage_index_with_bucket_counts(monkeypatch):
    """[79]/[80]: LI ships as its own stem, and both state-bucket tables carry
    `n` + a `thin` flag so a state backed by a handful of plate appearances is
    distinguishable from a well-estimated one (2020's short season was not)."""
    from mlb_model_publish import computes

    we = pl.DataFrame(
        {
            "inning_capped": [1, 9],
            "half": ["top", "bottom"],
            "base_state": ["___", "1_3"],
            "outs_start": [0, 2],
            "score_diff_bucket": [0, 1],
            "scheduled_innings": [9, 9],
            "home_win_exp": [0.5, 0.8],
            "n": [500, 7],  # one well-estimated bucket, one thin
        }
    )
    li = we.drop("home_win_exp", "n").with_columns(pl.Series("leverage_index", [0.9, 3.4]))

    fake_pbp = pl.DataFrame(
        {
            "game_id": ["g1", "g1"],
            "at_bat_index": [0, 1],
            "result_home_score": [0, 3],
            "result_away_score": [0, 1],
            "matchup_batter_id": ["1", "2"],
            "runners": ["[]", "[]"],
            "scheduled_innings": [9, 9],
        }
    )
    _season_pbp(monkeypatch, fake_pbp)
    # the stub LI has two buckets; the leverage gate and the WE pool have their own tests below
    monkeypatch.setattr(computes, "check_leverage_index", lambda li, season: None)
    monkeypatch.setattr(computes, "pooled_we_table", lambda season, we, fetch=None: we)
    monkeypatch.setattr(computes, "check_wpa", lambda wpa, pbp, states, season: None)
    # `import sportsdataverse.mlb.mlb_x as m` binds the FUNCTION, not the
    # module -- the package __init__ re-exports each function under its
    # module's own name and shadows it. sys.modules is the unambiguous handle.
    import sportsdataverse.mlb.mlb_run_expectancy  # noqa: F401 -- populate sys.modules
    import sportsdataverse.mlb.mlb_win_expectancy  # noqa: F401

    re_mod = sys.modules["sportsdataverse.mlb.mlb_run_expectancy"]
    we_mod = sys.modules["sportsdataverse.mlb.mlb_win_expectancy"]

    # one regulation PA and one extra half opening on 2nd, so the automatic-runner gate passes
    states = pl.DataFrame(
        {
            "game_id": ["g1", "g1"],
            "inning": [1, 10],
            "half": ["top", "top"],
            "at_bat_index": [0, 1],
            "base_state": ["___", "_2_"],
            "outs_start": [0, 0],
        }
    )
    monkeypatch.setattr(re_mod, "pbp_base_out_states", lambda pbp: states)
    monkeypatch.setattr(
        re_mod, "mlb_run_expectancy_matrix", lambda pbp=None: pl.DataFrame({"re": [0.5]})
    )
    monkeypatch.setattr(we_mod, "build_we_table", lambda s, r: we)
    monkeypatch.setattr(we_mod, "leverage_index", lambda s, t, results: li)
    monkeypatch.setattr(we_mod, "mlb_win_expectancy", lambda pbp, res: pl.DataFrame({"w": [1]}))
    monkeypatch.setattr(
        we_mod,
        "mlb_win_probability_added",
        lambda w: pl.DataFrame({"game_id": ["g1"], "at_bat_index": [0], "wpa": [0.1]}),
    )

    out = computes.compute_game_state(2020)

    assert "mlb_leverage_index" in out
    for stem in ("mlb_we_table", "mlb_leverage_index"):
        assert "thin" in out[stem].columns and "n" in out[stem].columns, stem
        # the n=7 bucket is thin, the n=500 one is not -- a flag that marked
        # everything (or nothing) would pass a mere presence check
        assert out[stem]["thin"].to_list() == [False, True], stem


def test_fielding_direction_splits_sum_to_the_published_oaa(monkeypatch):
    """[76]: the in/back/lateral stem must PARTITION mlb_oaa. Re-fitting per
    direction (the tempting implementation) would not sum back."""
    from mlb_model_publish import computes

    plain = pl.DataFrame(
        {
            "fielder_id": ["10", "20"],
            "position": [8, 9],
            "opportunities": [30, 20],
            "oaa": [2.5, -1.5],
        }
    )
    split = pl.DataFrame(
        {
            "fielder_id": ["10", "10", "10", "20", "20"],
            "position": [8, 8, 8, 9, 9],
            "direction": ["in", "back", "lateral", "in", "back"],
            "opportunities": [10, 12, 8, 11, 9],
            "oaa": [1.0, 1.0, 0.5, -1.0, -0.5],
        }
    )
    monkeypatch.setattr(
        computes,
        "load_season_pitches",
        lambda season, cache_dir=None: pl.DataFrame({"type": ["X"], "game_type": ["R"]}),
    )
    import sportsdataverse.mlb.mlb_catcher_framing  # noqa: F401
    import sportsdataverse.mlb.mlb_fielding_oaa  # noqa: F401

    fr_mod = sys.modules["sportsdataverse.mlb.mlb_catcher_framing"]
    oaa_mod = sys.modules["sportsdataverse.mlb.mlb_fielding_oaa"]

    monkeypatch.setattr(
        oaa_mod,
        "mlb_fielding_oaa",
        lambda bip, by_direction=False, season_type="regular": split if by_direction else plain,
    )
    monkeypatch.setattr(
        fr_mod,
        "mlb_catcher_framing",
        lambda p, season_type="regular": _league_average_framing(),
    )

    # This test isolates the OAA partition. Test the runner feed separately on captured games.
    from mlb_model_publish import throwing

    monkeypatch.setattr(throwing, "throwing_attempts", _captured_attempts)
    out = computes.compute_fielding(2024)

    assert "mlb_oaa_direction" in out
    rolled = (
        out["mlb_oaa_direction"]
        .group_by(["fielder_id", "position"])
        .agg(pl.col("oaa").sum().alias("s"), pl.col("opportunities").sum().alias("o"))
        .join(out["mlb_oaa"], on=["fielder_id", "position"], how="inner")
    )
    assert rolled.height == out["mlb_oaa"].height
    assert float((rolled["s"] - rolled["oaa"]).abs().max()) < 1e-9
    assert int((rolled["o"] - rolled["opportunities"]).abs().max()) == 0


FRAMING_FIX = Path(__file__).parent / "fixtures" / "mlb_fielding"


def test_fielding_build_refuses_the_uncentered_framing_table(monkeypatch):
    # the 2024 table as published 2026-12-12: the league adds up to -317.9 runs
    from mlb_model_publish import computes

    published = pl.read_parquet(FRAMING_FIX / "catcher_framing_2024_published_2026_12.parquet")
    _stub_savant_models(monkeypatch, pl.DataFrame({"type": ["X"], "game_type": ["R"]}))
    monkeypatch.setattr(
        sys.modules["sportsdataverse.mlb.mlb_catcher_framing"],
        "mlb_catcher_framing",
        lambda p, season_type="regular": published.drop("season"),
    )
    with pytest.raises(ValueError, match=r"2024: league framing totals -317\.89"):
        computes.compute_fielding(2024)


def test_framing_gate_passes_the_centered_table_and_checks_each_era():
    from mlb_model_publish import computes

    rebuilt = pl.read_parquet(FRAMING_FIX / "catcher_framing_2024_rebuilt_2026_12_25.parquet")
    computes.check_framing_centered(rebuilt, 2024)

    # one era's surplus must not hide another's deficit
    shifted = pl.concat(
        [
            rebuilt.with_columns(pl.col("framing_runs") + 1.0),
            rebuilt.with_columns(pl.col("framing_runs") - 1.0, abs_era=True),
        ]
    )
    assert abs(shifted["framing_runs"].sum()) < 1e-6
    with pytest.raises(ValueError, match="league framing totals"):
        computes.check_framing_centered(shifted, 2024)


def test_hitting_requires_the_observed_columns_rather_than_skipping_the_gate(monkeypatch):
    """The observed-column half of the scale gate must FAIL LOUDLY when the
    pinned sdv-py predates the columns -- a presence check that silently
    skipped would disarm exactly the gate the 2026-09-01 incident added."""
    from mlb_model_publish import computes

    stale = pl.DataFrame(
        {
            "batter": [1],
            "season": [2024],
            "pa": [500],
            "ab": [450],
            "xwoba": [0.32],
            "xba": [0.25],
            "xslg": [0.42],
        }
    )
    monkeypatch.setattr(
        computes,
        "load_season_pitches",
        lambda season, cache_dir=None: pl.DataFrame({"type": ["X"], "game_type": ["R"]}),
    )
    import sportsdataverse.mlb.mlb_expected_stats  # noqa: F401

    xs_mod = sys.modules["sportsdataverse.mlb.mlb_expected_stats"]

    monkeypatch.setattr(
        xs_mod, "mlb_expected_stats", lambda s, e, puller=None, season_type="regular": stale
    )

    with pytest.raises(ValueError, match="observed columns"):
        computes.compute_hitting(2024)


# Real statsapi pbp (games 718735 and 718511, 2023): 6 extra half-innings, each opening
# with the automatic runner on 2nd. See tests/fixtures/mlb_game_state/README.md.
EXTRA_INNINGS_FIXTURE = (
    Path(__file__).parent / "fixtures" / "mlb_game_state" / "pbp_extra_innings_2023.parquet"
)


def _extra_innings_pbp() -> pl.DataFrame:
    # the live parse carries at_bat_index beside about_at_bat_index; the fixture kept one
    return pl.read_parquet(EXTRA_INNINGS_FIXTURE).with_columns(
        pl.col("about_at_bat_index").alias("at_bat_index")
    )


def test_automatic_runner_gate_passes_on_real_extra_innings():
    """The locked sdv-py seats the runner on the real fixture, so the gate passes."""
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = _extra_innings_pbp()
    states = pbp_base_out_states(pbp)
    firsts = states.filter(
        (pl.col("inning") >= 10)
        & (pl.col("at_bat_index") == pl.col("at_bat_index").min().over("game_id", "inning", "half"))
    )
    assert firsts.height == 6
    assert firsts["base_state"].unique().to_list() == ["_2_"]
    computes.check_automatic_runner(pbp, states, 2023)


def test_automatic_runner_gate_refuses_pbp_without_the_runner_columns():
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = _extra_innings_pbp().drop("matchup_batter_id", "runners")
    with pytest.raises(ValueError, match="lacks"):
        computes.check_automatic_runner(pbp, pbp_base_out_states(pbp), 2023)


def test_automatic_runner_gate_refuses_extra_halves_opened_empty():
    """The pre-seat behaviour (every half opens bases-empty) is what the 2026-10 build shipped."""
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = _extra_innings_pbp()
    states = pbp_base_out_states(pbp)
    first = pl.col("at_bat_index") == pl.col("at_bat_index").min().over("game_id", "inning", "half")
    unseated = states.with_columns(
        pl.when(first).then(pl.lit("___")).otherwise("base_state").alias("base_state")
    )
    with pytest.raises(ValueError, match="6 of 6 extra half-innings"):
        computes.check_automatic_runner(pbp, unseated, computes.AUTOMATIC_RUNNER_FIRST_SEASON)
    # before the rule there is no runner to seat, so the same frame is accepted
    computes.check_automatic_runner(pbp, unseated, computes.AUTOMATIC_RUNNER_FIRST_SEASON - 1)


def _seven_inning_extras_pbp() -> pl.DataFrame:
    """Two real seven-inning games (631674 of 2020, 632822 of 2021) that went to extras, beside
    the nine-inning games of the 2023 fixture."""
    seven = pl.read_parquet(
        EXTRA_INNINGS_FIXTURE.with_name("pbp_seven_inning_extras_2020_2021.parquet")
    ).with_columns(pl.col("about_at_bat_index").alias("at_bat_index"))
    nine = _extra_innings_pbp().with_columns(scheduled_innings=pl.lit(9, dtype=pl.Int64))
    return pl.concat([seven, nine], how="diagonal")


@pytest.mark.parametrize("season", [2020, 2021])
def test_automatic_runner_gate_checks_the_extra_innings_of_seven_inning_games(season):
    """A seven-inning game's extras start in the 8th: 10 half-innings on top of the 6 of the
    nine-inning games, whose own 8th and 9th open empty and are not extra."""
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = _seven_inning_extras_pbp()
    states = pbp_base_out_states(pbp)
    computes.check_automatic_runner(pbp, states, season)

    half = ["game_id", "inning", "half"]
    first = pl.col("at_bat_index") == pl.col("at_bat_index").min().over(half)
    for inning in (8, 9):
        unseated = states.with_columns(
            pl.when(first & (pl.col("inning") == inning))
            .then(pl.lit("___"))
            .otherwise("base_state")
            .alias("base_state")
        )
        with pytest.raises(ValueError, match="4 of 16 extra half-innings"):
            computes.check_automatic_runner(pbp, unseated, season)


def test_game_state_build_seats_the_automatic_runner_end_to_end(monkeypatch):
    """compute_game_state on real pbp with the real sdv-py models. The 3 RE24-eligible extra
    half-openings (the tops of the 10th and 11th; bottoms of the 9th on are excluded) move from
    ___/0 to _2_/0, and the WE table changes only in its extra-inning buckets.
    With a lock older than the seat the gate raises instead."""
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import (
        mlb_run_expectancy_matrix,
        pbp_base_out_states,
    )
    from sportsdataverse.mlb.mlb_win_expectancy import build_we_table

    pbp = _extra_innings_pbp()
    _season_pbp(monkeypatch, pbp)
    # two games are too few for the season-level leverage bands, and the WE pool needs the
    # published tables; both have their own tests below
    seen = []
    monkeypatch.setattr(computes, "check_leverage_index", lambda li, season: seen.append(season))
    monkeypatch.setattr(computes, "pooled_we_table", lambda season, we, fetch=None: we)
    out = computes.compute_game_state(2023)

    def n_at(m, base):
        hit = m.filter((pl.col("base_state") == base) & (pl.col("outs") == 0))["n"]
        return hit.item() if hit.len() else 0

    unseated = pbp.drop("matchup_batter_id", "runners")
    old_m = mlb_run_expectancy_matrix(pbp=unseated)
    new_m = out["mlb_re24_matrix"]
    assert n_at(new_m, "_2_") - n_at(old_m, "_2_") == 3
    assert n_at(old_m, "___") - n_at(new_m, "___") == 3

    res = (
        pbp.sort("game_id", "at_bat_index")
        .group_by("game_id", maintain_order=True)
        .agg(
            pl.col("result_home_score").last().alias("home_score"),
            pl.col("result_away_score").last().alias("away_score"),
        )
    )
    key = computes._WE_KEY
    old_we = build_we_table(pbp_base_out_states(unseated), res).select(*key, "home_win_exp", "n")
    new_we = out["mlb_we_table"].select(*key, "home_win_exp", "n")
    both = new_we.join(old_we, on=key, how="full", coalesce=True, suffix="_old")
    changed = both.filter(
        (pl.col("n") != pl.col("n_old")).fill_null(True)
        | (pl.col("home_win_exp") != pl.col("home_win_exp_old")).fill_null(True)
    )
    assert changed.height > 0
    assert changed["inning_capped"].unique().to_list() == [10]
    assert seen == [2023]  # the build ran the leverage gate on its own table

    # the build itself refuses the unseated input
    _season_pbp(monkeypatch, unseated)
    with pytest.raises(ValueError, match="lacks"):
        computes.compute_game_state(2023)


def test_automatic_runner_gate_refuses_a_completed_season_with_no_extra_innings():
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    pbp = _extra_innings_pbp()
    regulation = pbp_base_out_states(pbp).filter(pl.col("inning") <= 9)
    with pytest.raises(ValueError, match="no extra half-innings"):
        computes.check_automatic_runner(pbp, regulation, 2023)


FIX = Path(__file__).parent / "fixtures" / "mlb_game_state"


def _li_2024_published() -> pl.DataFrame:
    # mlb_leverage_index_2024 as published 2026-11-26: every PA credited with the swing before it.
    # Every game of 2024 was scheduled for nine innings, which that file does not say.
    li = pl.read_parquet(FIX / "leverage_index_2024_published_2026_11_26.parquet")
    return li.with_columns(pl.lit(9, dtype=pl.Int64).alias("scheduled_innings"))


def test_leverage_gate_refuses_the_backward_swing_table():
    from mlb_model_publish import computes

    with pytest.raises(ValueError, match=r"first-PA leverage 0\.414 outside"):
        computes.check_leverage_index(_li_2024_published(), 2024)


def test_leverage_gate_passes_the_rebuilt_table():
    # forward swing, WE pooled over 2015-2026, extra innings apart: first PA 0.921, bottom 9th
    # tied 2.463 x first
    from mlb_model_publish import computes

    li = pl.read_parquet(FIX / "leverage_index_2024_rebuilt_2026_12_27.parquet")
    computes.check_leverage_index(li, 2024)


def test_leverage_gate_refuses_a_mean_off_one_and_a_missing_bucket():
    from mlb_model_publish import computes

    li = _li_2024_published()
    with pytest.raises(ValueError, match="PA-weighted mean"):
        computes.check_leverage_index(li.with_columns(pl.col("leverage_index") * 1.01), 2024)
    first = (
        (pl.col("inning_capped") == 1)
        & (pl.col("half") == "top")
        & (pl.col("base_state") == "___")
        & (pl.col("outs_start") == 0)
        & (pl.col("score_diff_bucket") == 0)
    )
    rest = li.filter(~first)
    # renormalized, so the missing bucket is the only thing wrong
    rest = rest.with_columns(
        pl.col("leverage_index") / ((rest["leverage_index"] * rest["n"]).sum() / rest["n"].sum())
    )
    with pytest.raises(ValueError, match="0 top 1 tied"):
        computes.check_leverage_index(rest, 2024)


def test_leverage_gate_skips_a_season_in_progress():
    from mlb_model_publish import computes

    # the same failing table is let through while its season is still being played
    computes.check_leverage_index(_li_2024_published(), computes.date.today().year + 1)


def _we(season: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"we_table_{season}.parquet")


def test_pooled_we_table_sums_the_seasons_win_counts(monkeypatch):
    from mlb_model_publish import computes

    monkeypatch.setattr(computes, "LI_POOL_FIRST_SEASON", 2023)
    monkeypatch.setattr(computes, "LI_POOL_LAST_SEASON", 2024)
    calls = []

    def fetch(s):
        calls.append(s)
        return _we(s)

    pooled = computes.pooled_we_table(2024, _we(2024), fetch=fetch)
    assert calls == [2023]  # the building season uses its own table, never its published copy
    key = computes._WE_KEY
    a, b = _we(2023), _we(2024)
    both = a.join(b, on=key, how="inner", suffix="_b").join(pooled, on=key, suffix="_p")
    assert both.height > 4000
    assert (both["n_p"] == both["n"] + both["n_b"]).all()
    wins = (both["home_win_exp"] * (both["n"] + 1) - 0.5) + (
        both["home_win_exp_b"] * (both["n_b"] + 1) - 0.5
    )
    assert ((wins + 0.5) / (both["n_p"] + 1) - both["home_win_exp_p"]).abs().max() < 1e-9
    # a bucket only one season reached keeps that season's count
    assert pooled.height == a.join(b, on=key, how="full", coalesce=True).height


def test_pooled_we_table_keeps_extra_innings_to_the_seasons_with_the_same_rule(monkeypatch):
    """Extra innings open with a runner on 2nd from 2020 on. The two real tables stand in for a
    season on each side of a rule change in 2024."""
    from mlb_model_publish import computes

    monkeypatch.setattr(computes, "LI_POOL_FIRST_SEASON", 2023)
    monkeypatch.setattr(computes, "LI_POOL_LAST_SEASON", 2024)
    monkeypatch.setattr(computes, "AUTOMATIC_RUNNER_FIRST_SEASON", 2024)
    a, b = _we(2023), _we(2024)
    extra = pl.col("inning_capped") == 10
    for season, own, other in ((2024, b, a), (2023, a, b)):
        pooled = computes.pooled_we_table(season, own, fetch=lambda s, t=other: t)
        assert pooled.filter(extra)["n"].sum() == own.filter(extra)["n"].sum() > 2000
        assert pooled.filter(~extra)["n"].sum() == (
            a.filter(~extra)["n"].sum() + b.filter(~extra)["n"].sum()
        )


def test_pooled_we_table_refuses_a_table_that_mixes_the_9th_with_extra_innings(monkeypatch):
    from mlb_model_publish import computes

    monkeypatch.setattr(computes, "LI_POOL_FIRST_SEASON", 2023)
    monkeypatch.setattr(computes, "LI_POOL_LAST_SEASON", 2024)
    with pytest.raises(ValueError, match=r"table of 2023 .*build all of 2023:2024 in one run"):
        computes.pooled_we_table(2024, _we(2024), fetch=lambda s: _we(s).drop("scheduled_innings"))


def test_a_range_of_seasons_pools_the_tables_it_is_building(monkeypatch):
    """A range replaces the published WE tables, so it must not read them back."""
    from mlb_model_publish import cli, computes

    asked: list[tuple[str, int]] = []
    monkeypatch.setattr(
        computes, "season_we_table", lambda season: asked.append(("built", season)) or _we(2024)
    )
    monkeypatch.setattr(
        computes,
        "_published_we_table",
        lambda season: asked.append(("published", season)) or _we(2024),
    )

    def build(season, *, fetch=None):
        return {s: fetch(s) for s in (2023, 2024, 2025) if s != season}

    monkeypatch.setattr(computes, "compute_game_state", build)
    args = cli.build_parser().parse_args(["game-state", "--seasons", "2023:2024"])
    compute = cli._make_compute("game-state", args)
    compute(2023), compute(2024)
    assert asked == [("built", 2024), ("published", 2025), ("built", 2023)]  # each read once
    # the daily run builds one season and pools the published copies of the others
    args = cli.build_parser().parse_args(["game-state", "--seasons", "2024"])
    assert cli._make_compute("game-state", args) is build


def test_pooled_we_table_refuses_a_missing_season(monkeypatch):
    from mlb_model_publish import computes

    monkeypatch.setattr(computes, "LI_POOL_FIRST_SEASON", 2023)
    monkeypatch.setattr(computes, "LI_POOL_LAST_SEASON", 2024)

    def fetch(s):
        raise OSError(f"HTTP 404 for {s}")

    with pytest.raises(OSError, match="2023"):
        computes.pooled_we_table(2024, _we(2024), fetch=fetch)


# 448318 was suspended 2016-07-23 and resumed 07-24: statsapi lists it Final on both dates
SUSPENDED_PK = 448318


def _suspended_season(monkeypatch):
    """Real 2016-07-23/24 schedule + real 448318 pbp behind the producer's two network seams."""
    import sportsdataverse.mlb.mlb_api_extra as api_extra
    import sportsdataverse.mlb.mlb_game_state_constants as gsc
    from mlb_model_publish import computes

    sched = json.loads((FIX / "schedule_2016_07_23_24.json").read_text(encoding="utf-8"))
    pbp = pl.read_parquet(FIX / "pbp_suspended_448318_2016.parquet")
    for d in sched["dates"]:
        for g in d["games"]:
            g["scheduledInnings"] = 9  # statsapi's value; the fixture was cut to fewer fields
    listed = [g["gamePk"] for d in sched["dates"] for g in d["games"]]
    assert listed.count(SUSPENDED_PK) == 2  # the fixture still carries the double listing
    pulled: list[int] = []

    def collect(pks, *, sleep=0.0):
        pulled.extend(pks)
        # only the suspended game has a real pbp here; a repeat pull returns it again
        return pl.concat([pbp for pk in pks if pk == SUSPENDED_PK], how="diagonal_relaxed")

    monkeypatch.setattr(api_extra, "mlb_schedule", lambda season, game_type: sched)
    monkeypatch.setattr(gsc, "collect_statsapi_pbp", collect)
    monkeypatch.setattr(computes, "postseason_wpa", lambda season, cache_dir=None: None)
    return pbp, pulled


def test_suspended_game_is_pulled_once_and_wpa_has_one_row_per_pa(monkeypatch, tmp_path):
    """NM-0371: a suspended game is listed Final on two dates and was pulled twice.
    One pull, one mlb_wpa row per real PA (the locked sdv-py also collapses a doubled
    game, so the pull count is what fails without the dedupe)."""
    from mlb_model_publish import computes

    pbp, pulled = _suspended_season(monkeypatch)
    monkeypatch.setattr(computes, "check_leverage_index", lambda li, season: None)
    monkeypatch.setattr(computes, "pooled_we_table", lambda season, we, fetch=None: we)
    out = computes.compute_game_state(2016, cache_dir=tmp_path)

    assert pulled.count(SUSPENDED_PK) == 1
    assert len(pulled) == len(set(pulled))
    cached = pl.read_parquet(tmp_path / "statsapi_pbp_2016.parquet")
    assert cached["scheduled_innings"].to_list() == [9] * 75  # kept from the schedule
    wpa = out["mlb_wpa"]
    # one row per PA, no game-end row (the published 448318 had 151 rows)
    assert wpa.height == pbp.height == 75
    assert wpa["wpa"].null_count() == 0
    assert wpa.select("game_id", "at_bat_index").is_duplicated().sum() == 0


def test_game_state_build_refuses_a_wpa_table_that_repeats_a_game(monkeypatch):
    """Whatever doubles a game (a double pull, an sdv-py that stops collapsing repeats),
    the build refuses an mlb_wpa with a repeated PA instead of publishing it."""
    import sportsdataverse.mlb.mlb_win_expectancy  # noqa: F401 -- populate sys.modules
    from mlb_model_publish import computes

    we_mod = sys.modules["sportsdataverse.mlb.mlb_win_expectancy"]

    pbp = pl.read_parquet(FIX / "pbp_suspended_448318_2016.parquet")
    real = we_mod.mlb_win_probability_added
    _season_pbp(monkeypatch, pbp)
    monkeypatch.setattr(
        we_mod, "mlb_win_probability_added", lambda we: pl.concat([real(we), real(we)])
    )
    with pytest.raises(ValueError, match=r"mlb_wpa repeats 150 rows in games \['448318'\]"):
        computes.compute_game_state(2016)


def _big_swing_games() -> pl.DataFrame:
    """Three real games whose endings swing more than half a win, both ways."""
    return pl.read_parquet(FIX / "pbp_big_swings.parquet")


def _wpa_inputs(season: int):
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
    from sportsdataverse.mlb.mlb_win_expectancy import (
        mlb_win_expectancy,
        mlb_win_probability_added,
    )

    pbp = _big_swing_games().filter(pl.col("season") == season).drop("season")
    states = pbp_base_out_states(pbp)
    wpa = mlb_win_probability_added(
        mlb_win_expectancy(pbp, computes.game_results(pbp, season))
    ).join(states, on=["game_id", "at_bat_index"], how="semi")
    return pbp, states, wpa


@pytest.mark.parametrize(
    ("season", "at_bat_index", "expected", "tol"),
    [
        # Baseball Savant's own delta_home_win_exp for the two 2024 plays
        (2024, 71, 0.624, 0.02),  # Albies' three-run double, 30 Sep 2024
        (2024, 75, -0.644, 0.02),  # Lindor's two-run homer an inning later
        # no Savant value here: a walk-off is worth what the home side still lacked
        (2020, 68, 0.76, 0.01),  # Bohm's walk-off single in a seven-inning game
        (2016, 74, -0.544, 0.01),  # Jay's game-ending double play, bases loaded
    ],
)
def test_wpa_puts_the_big_swings_on_the_plays_that_made_them(season, at_bat_index, expected, tol):
    from mlb_model_publish import computes

    pbp, states, wpa = _wpa_inputs(season)
    computes.check_wpa(wpa, pbp, states, season)
    assert wpa.filter(pl.col("at_bat_index") == at_bat_index)["wpa"].item() == pytest.approx(
        expected, abs=tol
    )


@pytest.mark.parametrize("season", [2016, 2020, 2024])
def test_wpa_gate_refuses_values_on_the_next_plate_appearance(season):
    """The published fault: each value one PA late. Every game still sums to its result."""
    from mlb_model_publish import computes

    pbp, states, wpa = _wpa_inputs(season)
    late = wpa.sort("game_id", "at_bat_index").with_columns(
        pl.col("wpa").shift(1).over("game_id").fill_null(pl.col("wpa").last().over("game_id"))
    )
    assert late["wpa"].sum() == pytest.approx(wpa["wpa"].sum())
    with pytest.raises(ValueError, match="swing more than half a win without a run scoring"):
        computes.check_wpa(late, pbp, states, season)


def test_wpa_gate_refuses_missing_rows_missing_values_and_a_wrong_sum():
    from mlb_model_publish import computes

    pbp, states, wpa = _wpa_inputs(2024)
    with pytest.raises(ValueError, match="81 rows for 82 plate appearances"):
        computes.check_wpa(wpa.head(81), pbp, states, 2024)
    first = pl.col("at_bat_index") == 0
    blank = wpa.with_columns(pl.when(first).then(None).otherwise(pl.col("wpa")).alias("wpa"))
    with pytest.raises(ValueError, match="1 mlb_wpa rows without a value"):
        computes.check_wpa(blank, pbp, states, 2024)
    off = wpa.with_columns(pl.when(first).then(0.1).otherwise(pl.col("wpa")).alias("wpa"))
    with pytest.raises(ValueError, match="1 games whose WPA does not sum"):
        computes.check_wpa(off, pbp, states, 2024)


def test_a_seven_inning_season_needs_the_scheduled_length():
    """631149 was a seven-inning doubleheader game: read as nine, Bohm's walk-off in the
    bottom of the 7th is not a walk-off at all."""
    from mlb_model_publish import computes

    pbp = _big_swing_games().filter(pl.col("season") == 2020).drop("season")
    assert computes.game_results(pbp, 2020)["scheduled_innings"].to_list() == [7]
    with pytest.raises(ValueError, match="without scheduled_innings"):
        computes.game_results(pbp.drop("scheduled_innings"), 2020)
    # any other season is nine innings throughout, so an older cache still builds
    assert (
        "scheduled_innings"
        not in computes.game_results(pbp.drop("scheduled_innings"), 2024).columns
    )


def _postseason_pbp() -> pl.DataFrame:
    """Two real World Series games that went to extra innings under the automatic-runner rule."""
    return pl.read_parquet(FIX / "pbp_postseason_extras_2024_2025.parquet")


def _check_season_stubs(monkeypatch):
    """Two games are too few for the season-level leverage bands; the pool needs the release."""
    from mlb_model_publish import computes

    monkeypatch.setattr(computes, "check_leverage_index", lambda li, season: None)
    monkeypatch.setattr(computes, "pooled_we_table", lambda season, we, fetch=None: we)


def test_postseason_wpa_matches_savant_through_the_eighteenth_inning(monkeypatch):
    """775300 ends on Freeman's grand slam (Savant +0.718); 813032 went 18 innings. Savant sums a
    PA's pitches and rounds each to three decimals, and misses steals between pitches."""
    from mlb_model_publish import computes

    pbp = _postseason_pbp()
    monkeypatch.setattr(computes, "load_season_pbp", lambda season, cache_dir=None, **kw: pbp)
    wpa = computes.postseason_wpa(2025)
    assert wpa.height == pbp.height == 236

    slam = wpa.filter((pl.col("game_id") == "775300") & (pl.col("at_bat_index") == 82))
    assert slam["wpa"].item() == pytest.approx(0.718, abs=0.005)
    both = wpa.join(pbp, on=["game_id", "at_bat_index"]).with_columns(
        gap=(pl.col("wpa") - pl.col("savant_delta_home_win_exp")).abs()
    )
    assert both["gap"].null_count() == 0
    extra = both.filter(pl.col("about_inning") > 9)
    assert extra.height == 83
    # observed 0.0007 on average and 0.0025 at most; played with the automatic runner instead,
    # the same extra innings are 0.040 off on average and 0.226 at most
    assert extra["gap"].mean() < 0.001
    assert extra["gap"].max() < 0.004


def test_postseason_openings_gate_refuses_a_runner_on_second():
    from mlb_model_publish import computes
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    states = pbp_base_out_states(_postseason_pbp())
    computes.check_postseason_openings(states, 2025)
    first = (pl.col("game_id") == "813032") & (pl.col("inning") == 10) & (pl.col("half") == "top")
    opening = first & (pl.col("at_bat_index") == pl.col("at_bat_index").filter(first).min())
    seated = states.with_columns(
        pl.when(opening).then(pl.lit("_2_")).otherwise(pl.col("base_state")).alias("base_state")
    )
    with pytest.raises(ValueError, match="1 postseason half-innings do not open"):
        computes.check_postseason_openings(seated, 2025)
    # the regular season's extra innings are exactly what this gate must not see
    with pytest.raises(ValueError, match="6 postseason half-innings do not open"):
        computes.check_postseason_openings(pbp_base_out_states(_extra_innings_pbp()), 2023)


def test_postseason_games_join_mlb_wpa_and_move_nothing_else(monkeypatch):
    from mlb_model_publish import computes
    from polars.testing import assert_frame_equal

    _check_season_stubs(monkeypatch)
    regular, postseason = _extra_innings_pbp(), _postseason_pbp()
    _season_pbp(monkeypatch, regular)
    before = computes.compute_game_state(2023)
    monkeypatch.undo()
    _check_season_stubs(monkeypatch)
    _season_pbp(monkeypatch, regular, postseason)
    after = computes.compute_game_state(2023)

    for stem in ("mlb_re24_matrix", "mlb_we_table", "mlb_leverage_index"):
        key = [c for c in before[stem].columns if before[stem].schema[c] != pl.Float64]
        assert_frame_equal(after[stem].sort(key), before[stem].sort(key), check_exact=True)
    n = regular.height
    assert_frame_equal(after["mlb_wpa"].head(n), before["mlb_wpa"], check_exact=True)
    added = after["mlb_wpa"].slice(n)
    assert sorted(added["game_id"].unique()) == ["775300", "813032"]
    assert added.height == 236
    assert added["season"].unique().to_list() == [2023]

    # a runner on 2nd at the start of an extra inning stops the build, not only the check
    _season_pbp(monkeypatch, regular, regular)
    with pytest.raises(ValueError, match="6 postseason half-innings do not open"):
        computes.compute_game_state(2023)

    # the same game in both pulls would be counted twice
    _season_pbp(monkeypatch, regular, regular.filter(pl.col("about_inning") <= 9))
    with pytest.raises(ValueError, match=r"games \['718511', '718735'\] are in both"):
        monkeypatch.setattr(computes, "check_wpa", lambda *a: None)
        computes.compute_game_state(2023)


def test_both_pulls_use_the_callers_cache_folder(monkeypatch, tmp_path):
    from mlb_model_publish import computes

    _check_season_stubs(monkeypatch)
    seen = []

    def load(season, *, cache_dir=None, postseason=False):
        seen.append((postseason, cache_dir))
        return _postseason_pbp() if postseason else _extra_innings_pbp()

    monkeypatch.setattr(computes, "load_season_pbp", load)
    computes.compute_game_state(2023, cache_dir=tmp_path)
    assert seen == [(False, tmp_path), (True, tmp_path)]


def test_a_season_that_is_over_must_have_postseason_games(monkeypatch, capsys):
    from datetime import date

    from mlb_model_publish import computes

    class Clock(date):
        now = date(2026, 10, 14)

        @classmethod
        def today(cls):
            return cls.now

    monkeypatch.setattr(
        computes, "load_season_pbp", lambda season, cache_dir=None, **kw: pl.DataFrame()
    )
    monkeypatch.setattr(computes, "date", Clock)
    assert computes.postseason_wpa(2026) is None
    assert "::warning::2026: mlb_wpa built without the postseason" in capsys.readouterr().out
    Clock.now = date(2026, 9, 28)
    assert computes.postseason_wpa(2026) is None
    assert capsys.readouterr().out == ""
    for season, today in ((2025, date(2026, 10, 14)), (2026, date(2026, 10, 15))):
        Clock.now = today
        with pytest.raises(ValueError, match="no postseason games found after"):
            computes.postseason_wpa(season)


def test_the_live_pull_asks_for_one_season_type(monkeypatch, tmp_path):
    import sportsdataverse.mlb.mlb_api_extra as api_extra
    import sportsdataverse.mlb.mlb_game_state_constants as gsc
    from mlb_model_publish import computes

    asked, collected = [], []

    def schedule(season, game_type):
        asked.append(game_type)
        # as statsapi lists a series that ended early: the last game never got played
        games = [
            {"gamePk": 813032, "scheduledInnings": 9, "status": {"codedGameState": "F"}},
            {"gamePk": 813033, "scheduledInnings": 9, "status": {"codedGameState": "C"}},
        ]
        return {"dates": [{"games": games}]}

    def collect(pks, *, sleep=0.0):
        collected.append(pks)
        return _postseason_pbp().filter(pl.col("game_id") == "813032").drop("scheduled_innings")

    real_collect = gsc.collect_statsapi_pbp
    monkeypatch.setattr(api_extra, "mlb_schedule", schedule)
    monkeypatch.setattr(gsc, "collect_statsapi_pbp", collect)
    pbp = computes.load_season_pbp(2025, cache_dir=tmp_path, postseason=True)
    assert (asked, collected) == (["F,D,L,W"], [[813032]])
    assert pbp["scheduled_innings"].unique().to_list() == [9]
    assert [f.name for f in tmp_path.iterdir()] == ["statsapi_pbp_postseason_2025.parquet"]

    # a finished game that comes back without plays must not go missing quietly
    games = [
        {"gamePk": pk, "scheduledInnings": 9, "status": {"codedGameState": "F"}}
        for pk in (813032, 813033)
    ]
    monkeypatch.setattr(
        api_extra, "mlb_schedule", lambda season, game_type: {"dates": [{"games": games}]}
    )
    with pytest.raises(ValueError, match=r"finished postseason games \['813033'\]"):
        computes.load_season_pbp(2024, cache_dir=tmp_path, postseason=True)

    # before October the schedule lists nothing finished: an empty frame, and no cache file
    games.clear()
    monkeypatch.setattr(gsc, "collect_statsapi_pbp", real_collect)
    assert computes.load_season_pbp(2026, cache_dir=tmp_path, postseason=True).height == 0
    assert [f.name for f in tmp_path.iterdir()] == ["statsapi_pbp_postseason_2025.parquet"]
