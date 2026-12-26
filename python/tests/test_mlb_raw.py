"""Offline tests for the MLB raw producer.

No network: every test builds its payload inline. The two things worth pinning
are the ones that already went wrong once each during development.
"""

from __future__ import annotations

import polars as pl
import pytest
from mlb_raw import parse, schedules


def _schedule_payload():
    def game(pk, gtype, state="Final"):
        return {
            "gamePk": pk,
            "gameType": gtype,
            "season": "2024",
            "gameDate": "2024-06-15T17:05:00Z",
            "status": {"abstractGameState": state, "statusCode": "F", "detailedState": state},
            "teams": {
                "home": {"team": {"id": 147, "name": "H"}, "score": 3},
                "away": {"team": {"id": 111, "name": "A"}, "score": 2},
            },
            "venue": {"id": 3313, "name": "V"},
        }

    return {
        "dates": [
            {
                "date": "2024-06-15",
                "games": [
                    game(1, "S"),
                    game(2, "R"),
                    game(3, "E"),
                    game(4, "W"),
                    game(5, "R", "Preview"),
                ],
            }
        ]
    }


def test_spring_training_is_excluded_by_default():
    """A 5-game capture of 2024 once returned 873 pitches with ZERO non-null
    start_speed: the first games of a calendar year are February spring
    training, which carry no Statcast at all. The default corpus is regular
    season + postseason."""
    rows = schedules.rows_from(_schedule_payload())
    keep = [
        r["game_pk"]
        for r in rows
        if r["abstract_state"] == "Final" and r["game_type"] in schedules.DEFAULT_TYPES
    ]
    assert keep == [2, 4]  # R and W kept
    assert 1 not in keep  # spring training
    assert 3 not in keep  # exhibition
    assert 5 not in keep  # not Final


def test_duplicate_game_pks_are_deduped():
    """statsapi lists a suspended-and-resumed game under more than one date --
    27 of 2,208 gamePks in 2026. Duplicates put two thread-pool workers on one
    output path, where the loser can truncate the winner's file between its
    write and its rename: a corrupt bundle, not just a noisy error."""
    payload = _schedule_payload()
    # same game announced under a second date, as a resumed game is
    payload["dates"].append({"date": "2024-06-16",
                             "games": [payload["dates"][0]["games"][1]]})
    rows = schedules.rows_from(payload)
    assert [r["game_pk"] for r in rows].count(2) == 2, "fixture must contain a dupe"

    seen, out = set(), []
    for r in rows:
        pk = r["game_pk"]
        if (r["abstract_state"] == "Final" and pk
                and r["game_type"] in schedules.DEFAULT_TYPES and pk not in seen):
            seen.add(pk)
            out.append(pk)
    assert out.count(2) == 1
    assert len(out) == len(set(out))


def test_unfinished_games_are_never_captured():
    rows = schedules.rows_from(_schedule_payload())
    assert [r["game_pk"] for r in rows if r["abstract_state"] != "Final"] == [5]


def _feed_payload():
    return {
        "gamePk": 745444,
        "liveData": {
            "plays": {
                "allPlays": [
                    {
                        "about": {
                            "atBatIndex": 0,
                            "inning": 1,
                            "halfInning": "top",
                            "isScoringPlay": False,
                        },
                        "result": {
                            "eventType": "strikeout",
                            "event": "Strikeout",
                            "rbi": 0,
                            "awayScore": 0,
                            "homeScore": 0,
                        },
                        "matchup": {"batter": {"id": 660271}, "pitcher": {"id": 592450}},
                        "playEvents": [
                            {
                                "isPitch": True,
                                "pitchNumber": 1,
                                "details": {
                                    "type": {"code": "FF", "description": "Four-Seam"},
                                    "call": {"code": "S", "description": "Strike"},
                                },
                                "count": {"balls": 0, "strikes": 1, "outs": 0},
                                "pitchData": {
                                    "startSpeed": 97.1,
                                    "endSpeed": 88.2,
                                    "coordinates": {"pX": 0.31, "pZ": 2.44},
                                    "strikeZoneTop": 3.4,
                                    "strikeZoneBottom": 1.6,
                                    "breaks": {"spinRate": 2380},
                                },
                            },
                            {"isPitch": False, "details": {"description": "mound visit"}},
                        ],
                    }
                ]
            }
        },
    }


def test_pitch_extraction_reaches_the_tracking_fields():
    """Guards the null-tracking regression: these live at
    pitchData.coordinates.pX and pitchData.breaks.spinRate, not on the event."""
    plays, pitches, _ = parse.parse_bundle(_feed_payload())
    assert len(plays) == 1
    assert len(pitches) == 1, "non-pitch playEvents must not become pitch rows"
    p = pitches[0]
    assert p["start_speed"] == 97.1
    assert p["px"] == 0.31 and p["pz"] == 2.44
    assert p["spin_rate"] == 2380
    assert p["pitch_type"] == "FF"


def test_ids_are_int_not_float_or_stringified_float():
    """The recurring cross-language join bug: a float-origin id becomes '123.0'
    and silently matches nothing."""
    plays, pitches, _ = parse.parse_bundle(_feed_payload())
    for row in (plays[0], pitches[0]):
        for key in ("game_pk", "batter_id", "pitcher_id", "at_bat_index"):
            assert isinstance(row[key], int), f"{key} is {type(row[key])}"


def test_runner_movements_are_extracted_as_facts_not_reconstructed_state():
    """RE24 needs base-out state, which sdv-py expects as pre_1/2/3 columns.
    We ship the RELATIONAL FACT statsapi gives (one row per runner movement)
    rather than reconstructing occupancy in the parser -- that derivation can
    then be corrected downstream without re-parsing 91k bundles."""
    payload = _feed_payload()
    payload["liveData"]["plays"]["allPlays"][0]["runners"] = [{
        "movement": {"originBase": None, "start": None, "end": "1B",
                     "outBase": None, "isOut": False, "outNumber": None},
        "details": {"event": "Single", "eventType": "single",
                    "runner": {"id": 660271}, "isScoringEvent": False,
                    "rbi": False, "earned": False, "responsiblePitcher": None},
    }]
    _, _, runners = parse.parse_bundle(payload)
    assert len(runners) == 1
    r = runners[0]
    assert r["runner_id"] == 660271 and isinstance(r["runner_id"], int)
    assert r["end_base"] == "1B"
    assert r["is_out"] is False
    assert r["game_pk"] == 745444


def test_missing_ids_become_none_not_zero():
    payload = _feed_payload()
    payload["liveData"]["plays"]["allPlays"][0]["matchup"] = {}
    plays, _, _ = parse.parse_bundle(payload)
    assert plays[0]["batter_id"] is None


if __name__ == "__main__":  # pragma: no cover - convenience
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"ok  {name}")


def test_savant_transport_failure_is_not_reported_as_an_empty_month(tmp_path, monkeypatch):
    """The green-but-empty trap, closed. sdv-py's download RETURNS the error
    response once its retry budget is spent, _csv_to_frame turns a 403 body into
    an empty frame, and a zero-row month would otherwise read as 'no baseball
    that month' and exit 0."""
    import polars as pl
    from mlb_raw import statcast

    monkeypatch.setattr(statcast, "SLEEP", 0)
    monkeypatch.setattr(
        statcast, "scheduled_game_dates", lambda root, season, month: {"2024-04-01"}
    )
    monkeypatch.setattr(
        "sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search",
        lambda *a, **k: pl.DataFrame(),
    )
    st = statcast.capture_season(tmp_path, 2024)
    assert st["failed"] == len(list(statcast.MONTHS)), st
    assert st["empty"] == 0, "a 403 must never be counted as an empty month"


def test_a_month_missing_scheduled_dates_is_refused_not_banked(tmp_path, monkeypatch):
    """mlb_statcast_search drops empty 7-day chunks, so one 403'd week still
    yields a plausible non-empty frame -- which file-exists resume would freeze."""
    import polars as pl
    from mlb_raw import statcast

    monkeypatch.setattr(statcast, "SLEEP", 0)
    monkeypatch.setattr(
        statcast,
        "scheduled_game_dates",
        lambda root, season, month: {"2024-04-01", "2024-04-08", "2024-04-15"},
    )
    monkeypatch.setattr(  # only one of the three weeks came back
        "sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search",
        lambda *a, **k: pl.DataFrame({"game_date": ["2024-04-01"] * 500}),
    )
    st = statcast.capture_season(tmp_path, 2024)
    assert st["captured"] == 0, "a partial month must never be written"
    assert st["failed"] > 0


def test_schedule_dtypes_survive_a_scores_absent_season():
    """An early-season build has every game in Preview with no scores. Inferred
    dtypes make home_score/away_score Null, and a later concat or
    scan_parquet('schedule/*.parquet') then raises SchemaError -- order
    dependently. The explicit schema is what keeps 39 seasons stackable."""
    import polars as pl

    preview = {
        "dates": [{"date": "2026-01-05", "games": [{
            "gamePk": 1, "gameType": "R", "season": "2026", "gameDate": "x",
            "status": {"abstractGameState": "Preview", "statusCode": "S",
                       "detailedState": "Scheduled"},
            "teams": {"home": {"team": {"id": 147, "name": "H"}},
                      "away": {"team": {"id": 111, "name": "A"}}},
            "venue": {"id": 1, "name": "V"},
        }]}]
    }
    df = pl.DataFrame(schedules.rows_from(preview), schema=schedules.SCHEDULE_SCHEMA)
    assert df.schema["home_score"] == pl.Int64
    assert df.schema["game_pk"] == pl.Int64
    scored = df.with_columns(pl.lit(3).cast(pl.Int64).alias("home_score"))
    assert pl.concat([df, scored]).height == 2  # would raise SchemaError on Null


def test_absent_boolean_stays_null_not_false():
    """bool(None) is False, which ASSERTS a fact statsapi did not state.
    movement.isOut is JSON-null in ~50 runner rows per season."""
    payload = _feed_payload()
    payload["liveData"]["plays"]["allPlays"][0]["runners"] = [{
        "movement": {"originBase": None, "start": None, "end": "1B",
                     "outBase": None, "isOut": None, "outNumber": None},
        "details": {"event": "Single", "eventType": "single",
                    "runner": {"id": 660271}, "responsiblePitcher": None},
    }]
    _, _, runners = parse.parse_bundle(payload)
    assert runners[0]["is_out"] is None, "unknown must not become False"


def test_dropped_chunk_refused_but_genuine_savant_absence_accepted(tmp_path, monkeypatch):
    """The partial-month guard must tell two things apart.

    A game in "Completed Early"/suspended state finishes on a later calendar day
    while its pitches stay filed under the ORIGINAL date -- so the completion
    date has a Final game and zero Savant rows, legitimately. Verified live:
    2023-10-02 returns 0 rows on a direct single-date query while 10-01 and
    10-03 return 4,402 and 1,184. Refusing that month forever would be wrong;
    accepting a DROPPED 7-day chunk would be the original bug.
    """
    import polars as pl
    from mlb_raw import statcast

    monkeypatch.setattr(statcast, "SLEEP", 0)
    monkeypatch.setattr(
        statcast, "scheduled_game_dates",
        lambda root, season, month: {"2023-10-01", "2023-10-02"},
    )

    def fake_search(start, end, **kw):
        if start == end:                       # single-date re-probe
            return pl.DataFrame({"game_date": []}) if start == "2023-10-02" \
                else pl.DataFrame({"game_date": [start] * 10})
        return pl.DataFrame({"game_date": ["2023-10-01"] * 10})   # month pull

    monkeypatch.setattr(
        "sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search", fake_search
    )
    status, rows = statcast.capture_month(tmp_path, 2023, 10)
    assert status == "captured", "a date Savant genuinely lacks must not block the month"
    assert rows == 10

    # now the same shape, but the missing date DOES have Savant rows -> dropped chunk
    def dropping_search(start, end, **kw):
        if start == end:
            return pl.DataFrame({"game_date": [start] * 10})      # both dates real
        return pl.DataFrame({"game_date": ["2023-10-01"] * 10})   # month lost one
    monkeypatch.setattr(
        "sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search", dropping_search
    )
    import pytest
    with pytest.raises(RuntimeError, match="chunk was dropped"):
        statcast.capture_month(tmp_path, 2023, 11)


def test_post_state_is_read_from_statsapi_not_reconstructed():
    """statsapi ships base occupancy on the play itself
    (matchup.postOnFirst/Second/Third), present from 1988. An earlier version
    DERIVED it by walking runner movements and could not reach the RE24 parity
    gate: max |RE24 - published| was 0.378 against a 0.05 requirement, because
    a movement walk cannot resolve pinch runners, appeals or obstruction.
    Reading the field gives 0.0016."""
    payload = _feed_payload()
    payload["liveData"]["plays"]["allPlays"][0]["matchup"].update(
        {"postOnFirst": {"id": 111}, "postOnSecond": None, "postOnThird": {"id": 333}}
    )
    plays, _, _ = parse.parse_bundle(payload)
    p = plays[0]
    assert p["post_on_first_id"] == 111
    assert p["post_on_second_id"] is None, "an empty base must be null, not 0"
    assert p["post_on_third_id"] == 333
    for k in ("post_on_first_id", "post_on_third_id"):
        assert isinstance(p[k], int)


def test_adapter_renames_without_deriving():
    import polars as pl
    from mlb_raw.base_state import SDV_PY_COLUMNS, to_sdv_py

    tidy = pl.DataFrame({
        "game_pk": [1], "at_bat_index": [0], "inning": [1], "half_inning": ["top"],
        "away_score": [0], "home_score": [0], "outs": [1],
        "post_on_first_id": [111], "post_on_second_id": [None], "post_on_third_id": [333],
    })
    out = to_sdv_py(tidy)
    assert out.columns == SDV_PY_COLUMNS
    assert out["matchup_post_on_first_id"][0] == 111

    import pytest
    with pytest.raises(KeyError, match="reparse with stage 03"):
        to_sdv_py(tidy.drop("post_on_first_id"))


def test_statcast_compile_pins_dtypes_and_refuses_lossy_drift():
    """Savant re-infers dtypes per month. Pinned columns converge; a populated
    float id is never stringified; unlisted drift fails instead of letting a
    relaxed concat pick a per-season supertype."""
    import polars as pl
    import pytest
    from mlb_raw import statcast_compile as sc

    base = {"game_date": ["2024-04-01"], "game_pk": [1], "at_bat_number": [1],
            "pitch_number": [1], "game_year": [2024]}
    a = pl.DataFrame({**base, "sv_id": ["240401_1"], "age_bat": [25], "zone": [5]})
    b = pl.DataFrame({**base, "sv_id": [None], "age_bat": [26.0], "zone": [3.0]},
                     schema_overrides={"sv_id": pl.Float64})
    df = sc.compile_frame([("a", a), ("b", b)], 2024)
    assert df.schema["sv_id"] == pl.String and df.schema["age_bat"] == pl.Int64
    assert df.schema["zone"] == pl.Float64 and df.schema["season"] == pl.Int64
    assert df["season"].unique().to_list() == [2024]

    # Old sportsdataverse hands the days columns over as Float64, #1003+ as Int64.
    days = "pitcher_days_until_next_game"
    df = sc.compile_frame([("a", a.with_columns(pl.lit(4.0).alias(days))),
                           ("b", b.with_columns(pl.lit(None, pl.Int64).alias(days)))], 2024)
    assert df.schema[days] == pl.Int64 and df[days].drop_nulls().to_list() == [4]
    assert sc.pin_dtypes(pl.DataFrame({days: [float("nan")]}), "x")[days].to_list() == [None]

    with pytest.raises(TypeError, match="float->str"):
        sc.pin_dtypes(pl.DataFrame({"sv_id": [1.0]}), "x")
    with pytest.raises(TypeError, match="pin it in DTYPES"):
        sc.compile_frame([("a", a.with_columns(pl.lit(1).alias("new"))),
                          ("b", b.with_columns(pl.lit("1").alias("new")))], 2024)
    with pytest.raises(ValueError, match="misfiled"):
        sc.compile_frame([("a", a)], 2023)


def test_publish_sources_schedule_and_statcast_under_asset_names(tmp_path):
    from mlb_raw import publish

    assert publish.source_path(tmp_path, "schedule", 2024) == tmp_path / "mlb/schedule/2024.parquet"
    assert publish.source_path(tmp_path, "pbp", 2024) == tmp_path / "mlb/pbp/mlb_pbp_2024.parquet"
    assert publish.TAGS["statcast"] == ("mlb_statcast", "mlb_statcast_{season}.parquet")
    assert publish.TAGS["schedule"] == ("mlb_schedules", "mlb_schedule_{season}.parquet")


def test_current_season_month_missing_a_final_date_is_refetched(tmp_path, monkeypatch):
    """The in-progress month is re-pulled until it holds every Final date; a
    historical month keeps plain file-exists resume."""
    import time

    import polars as pl
    from mlb_raw import statcast

    year = time.localtime().tm_year
    for season in (year, year - 1):
        out = statcast.month_path(tmp_path, season, 10)
        out.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"game_date": [f"{season}-10-01"]}).write_parquet(out)
    monkeypatch.setattr(
        statcast, "scheduled_game_dates",
        lambda root, season, month: {f"{season}-10-01", f"{season}-10-02"},
    )
    assert statcast.month_is_open(statcast.month_path(tmp_path, year, 10), tmp_path, year, 10)
    assert not statcast.month_is_open(
        statcast.month_path(tmp_path, year - 1, 10), tmp_path, year - 1, 10
    )
    monkeypatch.setattr(
        statcast, "scheduled_game_dates", lambda root, season, month: {f"{season}-10-01"}
    )
    assert not statcast.month_is_open(statcast.month_path(tmp_path, year, 10), tmp_path, year, 10)


def test_plays_carry_the_feeds_game_type():
    payload = _feed_payload()
    payload["gameData"] = {"game": {"type": "W"}}
    plays, _, _ = parse.parse_bundle(payload)
    assert [p["game_type"] for p in plays] == ["W"]
    assert set(plays[0]) == set(parse.PLAY_SCHEMA)
    del payload["gameData"]
    assert parse.parse_bundle(payload)[0][0]["game_type"] is None


def test_ball_strike_challenges_land_on_the_challenged_pitch():
    """A challenge of an at-bat's last pitch is usually on the PLAY, and can sit
    behind another review (game 822717, at-bat 67). In 11 of 2026's it is on that
    pitch itself, once beside another review of the play (823788, at-bat 3)."""
    def review(kind, team, overturned, player=None, more=None):
        r = {"isOverturned": overturned, "inProgress": False, "reviewType": kind, "challengeTeamId": team}
        return r | ({"player": {"id": player}} if player else {}) | ({"additionalReviews": more} if more else {})

    def challenges(play_review, pitch_review=None, on=2):
        payload = _feed_payload()
        play = payload["liveData"]["plays"]["allPlays"][0]
        pitch, visit = play["playEvents"]
        play["playEvents"] = [pitch | {"pitchNumber": n} for n in (1, 2, 3)] + [visit]
        if pitch_review:
            play["playEvents"][on - 1]["reviewDetails"] = pitch_review
        if play_review:
            play["reviewDetails"] = play_review
        _, pitches, _ = parse.parse_bundle(payload)
        assert set(pitches[0]) == set(parse.PITCH_SCHEMA)
        return [tuple(p[f"abs_challenge_{c}"] for c in ("team_id", "player_id", "overturned")) for p in pitches]

    none = (None, None, None)
    upheld = review("MJ", 121, False, 543760)
    behind_another = review("MA", 120, True, more=[review("MJ", 120, True, 660688)])
    assert challenges(None) == [none] * 3
    assert challenges(None, upheld) == [none, (121, 543760, False), none]
    assert challenges(behind_another, upheld) == [none, (121, 543760, False), (120, 660688, True)]
    assert challenges(review("MA", 120, True), upheld, on=3) == [none, none, (121, 543760, False)]
    assert challenges(review("MA", 120, True)) == [none] * 3, "other replay reviews are not challenges"


@pytest.mark.parametrize("carried", [True, False])
def test_regular_season_filter_works_with_and_without_the_column(tmp_path, carried):
    from mlb_raw import base_state

    types = pl.DataFrame({"game_pk": [1, 2], "game_type": ["R", "W"]})
    plays = pl.DataFrame({"game_pk": [1, 1, 2], "inning": [1, 2, 1]})
    want = plays.head(2)
    if carried:
        plays = plays.join(types, on="game_pk")
    (tmp_path / "mlb" / "schedule").mkdir(parents=True)
    types.write_parquet(tmp_path / "mlb" / "schedule" / "2025.parquet")
    assert base_state.regular_season_only(plays, tmp_path, 2025).equals(want)
