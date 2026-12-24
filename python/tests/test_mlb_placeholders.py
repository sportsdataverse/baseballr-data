"""``is_placeholder`` on real games: their call codes, as published, in ``fixtures/mlb_pitch_calls.json``."""

from __future__ import annotations

import gzip
import json
import pathlib

import polars as pl
import pytest
from mlb_raw import parse
from mlb_raw.placeholders import MIN_RUN, add_is_placeholder

GAMES = json.loads(
    (pathlib.Path(__file__).parent / "fixtures" / "mlb_pitch_calls.json").read_text("utf-8")
)


def _pitches(calls: "dict[int, str]", game_pk: int = 1) -> pl.DataFrame:
    rows = [
        {"game_pk": game_pk, "at_bat_index": int(ab), "pitch_number": n, "call_code": c}
        for ab, codes in calls.items()
        for n, c in enumerate(codes, 1)
    ]
    return pl.DataFrame(rows, schema=parse.PITCH_SCHEMA)


def _plays(pitches: pl.DataFrame, tenth: "int | None" = None) -> pl.DataFrame:
    """One row a plate appearance; the 10th inning starts at plate appearance ``tenth``."""
    late = pl.lit(False) if tenth is None else pl.col("at_bat_index") >= tenth
    inning = pl.when(late).then(10).otherwise(1).cast(parse.PLAY_SCHEMA["inning"])
    return pitches.select("game_pk", "at_bat_index").unique().with_columns(inning=inning)


def _marked(calls, season: int, tenth: "int | None" = None) -> "list[int]":
    pitches = _pitches(calls)
    out = add_is_placeholder(pitches, season, _plays(pitches, tenth))
    assert out.columns == [*pitches.columns, "is_placeholder"]
    assert out.drop("is_placeholder").equals(pitches)
    assert out["is_placeholder"].null_count() == 0
    # a plate appearance is marked whole or not at all
    per_ab = out.group_by("at_bat_index").agg(pl.col("is_placeholder").n_unique())
    assert per_ab["is_placeholder"].to_list() == [1] * per_ab.height
    return sorted(out.filter("is_placeholder")["at_bat_index"].unique().to_list())


@pytest.mark.parametrize(
    ("game", "marked"),
    [
        ("210940", range(74)),  # 1996: the whole game
        ("205535", range(34)),  # 1993: made up, then real
        ("209093", range(21, 71)),  # 1995: real, then made up
        ("2309", []),  # 1999: a real game
        ("1301", range(69, 74)),  # 1999: made up from the 10th on, only five plate appearances
        ("2615", []),  # 1999: real extra innings
        ("317873", []),  # 2012: a real game
        ("199434", range(79)),  # 1990: Retrosheet has real pitches, MLB.com sends placeholders
        ("200781", range(76)),  # 1990: the same
    ],
)
def test_marks_the_placeholder_part_of_real_games(game, marked):
    one = GAMES[game]
    assert _marked(one["calls"], one["season"], one["tenth"]) == list(marked)


def test_short_extra_innings_are_marked_whole_or_not_at_all_and_only_in_1999():
    calls = {0: "X", 1: "CBX", 2: "X", 3: "SSS", 4: "IIII"}
    assert _marked(calls, 1999, tenth=2) == [2, 3, 4]
    assert _marked(calls, 1999) == []
    assert _marked(calls, 1998, tenth=2) == [] == _marked(calls, 2000, tenth=2)
    assert _marked({**calls, 5: "BX"}, 1999, tenth=2) == []
    # one game's real extra innings do not unmark another's
    both = pl.concat([_pitches(calls, 1), _pitches({**calls, 5: "BX"}, 2)])
    out = add_is_placeholder(both, 1999, _plays(both, 2)).filter("is_placeholder")
    assert set(out["game_pk"]) == {1}


def test_no_season_after_1999_is_marked():
    assert _marked(GAMES["210940"]["calls"], 1999) == list(range(74))
    assert _marked(GAMES["210940"]["calls"], 2000) == []


def test_a_run_needs_ten_and_ends_at_a_real_plate_appearance():
    ten = dict.fromkeys(range(MIN_RUN), "X")
    assert _marked(ten, 1996) == list(range(10))
    for real in ("CBX", "CCC", "CSS", "BBBCB", "S"):
        assert _marked({**ten, 4: real}, 1996) == []
    # An intentional walk or a hit batter inside the run is marked but not counted,
    # and one at the edge is left out.
    nine = {**ten, 0: "IIII", 5: "H", 10: "SSS"}
    assert _marked(nine, 1996) == []
    assert _marked({**nine, 11: "BBBB"}, 1996) == list(range(1, 12))


def test_a_missing_call_code_breaks_a_run_and_a_missing_plate_appearance_does_not():
    blank = pl.when(pl.col("call_code") != "?").then("call_code").alias("call_code")
    for codes in ("?", "?X"):
        ten = _pitches({**dict.fromkeys(range(10), "X"), 4: codes}).with_columns(blank)
        assert ten["call_code"].null_count() == 1
        assert not add_is_placeholder(ten, 1996, _plays(ten))["is_placeholder"].any()
    gap = {ab: "X" for ab in range(11) if ab != 4}
    assert _marked(gap, 1996) == list(gap)


def test_runs_do_not_cross_games_and_order_does_not_matter():
    six = dict.fromkeys(range(6), "X")
    two = pl.concat([_pitches(six, 1), _pitches({k + 6: v for k, v in six.items()}, 2)])
    assert not add_is_placeholder(two, 1996, _plays(two))["is_placeholder"].any()
    shuffled = _pitches(GAMES["205535"]["calls"]).sample(fraction=1, shuffle=True, seed=1)
    out = add_is_placeholder(shuffled, 1993, _plays(shuffled))
    assert out.drop("is_placeholder").equals(shuffled)
    assert out.filter("is_placeholder")["at_bat_index"].n_unique() == 34


@pytest.mark.parametrize("only", [None, "pitches"])
@pytest.mark.parametrize(
    ("season", "inning", "plays", "marked"),
    [(1996, 1, 12, 12), (1999, 10, 3, 3), (1999, 10, 12, 12), (1999, 9, 3, 0), (2005, 10, 12, 0)],
)
def test_the_season_file_has_the_column(tmp_path, season, inning, plays, marked, only):
    raw = tmp_path / "mlb" / "raw" / str(season)
    raw.mkdir(parents=True)
    rows = [
        {
            "about": {"atBatIndex": i, "inning": inning},
            "playEvents": [{"isPitch": True, "pitchNumber": 1, "details": {"call": {"code": "X"}}}],
        }
        for i in range(plays)
    ]
    bundle = {"gamePk": 1, "liveData": {"plays": {"allPlays": rows}}}
    (raw / "1.json.gz").write_bytes(gzip.compress(json.dumps(bundle).encode()))
    stats = parse.parse_season(tmp_path, season, only=only)
    assert stats["pitches"] == plays and ("plays" in stats) == (only is None)
    out = pl.read_parquet(tmp_path / "mlb" / "pbp" / f"mlb_pitches_{season}.parquet")
    assert out.columns == [*parse.PITCH_SCHEMA, "is_placeholder"]
    assert out["is_placeholder"].sum() == marked and out.height == plays
    written = {f.name.rsplit("_", 1)[0] for f in (tmp_path / "mlb" / "pbp").iterdir()}
    assert written == ({"mlb_pitches"} if only else {stem for stem, _ in parse.DATASETS.values()})


def test_every_chunk_of_plays_reaches_the_rule(tmp_path, monkeypatch):
    monkeypatch.setattr(parse, "CHUNK", 1)
    raw = tmp_path / "mlb" / "raw" / "1999"
    raw.mkdir(parents=True)
    call = [{"isPitch": True, "pitchNumber": 1, "details": {"call": {"code": "X"}}}]
    for pk in (1, 2, 3):
        rows = [{"about": {"atBatIndex": i, "inning": 10}, "playEvents": call} for i in range(3)]
        bundle = {"gamePk": pk, "liveData": {"plays": {"allPlays": rows}}}
        (raw / f"{pk}.json.gz").write_bytes(gzip.compress(json.dumps(bundle).encode()))
    parse.parse_season(tmp_path, 1999, only="pitches")
    out = pl.read_parquet(tmp_path / "mlb" / "pbp" / "mlb_pitches_1999.parquet")
    assert out.height == 9 and out["is_placeholder"].all()


def test_a_season_without_pitches_still_stops_a_pitches_only_run(tmp_path):
    raw = tmp_path / "mlb" / "raw" / "1999"
    raw.mkdir(parents=True)
    rows = [{"about": {"atBatIndex": 0, "inning": 1}, "playEvents": []}]
    bundle = {"gamePk": 1, "liveData": {"plays": {"allPlays": rows}}}
    (raw / "1.json.gz").write_bytes(gzip.compress(json.dumps(bundle).encode()))
    with pytest.raises(ValueError, match="parsed 0 pitches rows"):
        parse.parse_season(tmp_path, 1999, only="pitches")


def test_an_empty_season_keeps_the_column():
    empty = pl.DataFrame([], schema=parse.PITCH_SCHEMA)
    out = add_is_placeholder(empty, 1996, _plays(empty))
    assert out.height == 0 and out.schema["is_placeholder"] == pl.Boolean
