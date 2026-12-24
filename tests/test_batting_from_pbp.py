"""Batting lines from plays: which name fits which listed player, and what each play counts as."""

import polars as pl
import pytest
from ncaa_baseball_data_build import cli
from ncaa_baseball_data_build.batting_from_pbp import SEASONS, batting_from_pbp, initial, surname


@pytest.mark.parametrize(
    "wrote, last, first",
    [
        ("Leonard, Brooks", "leonard", "b"),
        ("Leonard,B", "leonard", "b"),
        ("B. Leonard", "leonard", "b"),
        ("Brooks Leonard Jr.", "leonard", "b"),
        ("LEONARD", "leonard", None),
        ("C.Den Beste", "beste", "c"),
        ("Núñez, José", "nunez", "j"),
        ("II,E Hanna", "hanna", "e"),
    ],
)
def test_names(wrote, last, first):
    got = pl.DataFrame({"n": [wrote]}).select(a=surname(pl.col("n")), b=initial(pl.col("n")))
    assert got.row(0) == (last, first)


def _players():
    rows = [
        ("7", "Al Smith", "SS"),
        ("8", "Bo Smith", "RF"),
        ("9", "Cy Jones", "C"),
        (None, "Home U", None),
    ]
    return pl.DataFrame(
        [
            {"contest_id": "1", "team_id": "50", "number": n, "name": m, "position": p}
            for n, m, p in rows
        ]
    )


def _plays(*rows):
    base = {
        "contest_id": "1",
        "game_date": "03/01/2018",
        "batting": "Home U",
        "sac_type": None,
        "rbi": 0,
    }
    schema = {"scoring_runners": pl.List(pl.String), "sac_type": pl.String}
    return pl.DataFrame(
        [base | {"scoring_runners": [], "description": ""} | r for r in rows],
        schema_overrides=schema,
    )


def test_counts_and_who_gets_a_row():
    plays = _plays(
        {
            "batter": "Smith, A",
            "play_type": "home_run",
            "rbi": 2,
            "scoring_runners": ["JONES", "Smith, A"],
        },
        {"batter": "Smith, A", "play_type": "walk"},
        {"batter": "Smith", "play_type": "single"},  # either Smith: no row gets it
        {"batter": "Pitching", "play_type": "unknown"},  # nobody
        {"batter": "JONES", "play_type": "flyout", "sac_type": "sacrifice_fly"},
        {"batter": "Jones, C", "play_type": "stolen_base"},
        {
            "batter": "C. Jones",
            "play_type": "out",
            "description": "C. Jones out at second, caught stealing.",
        },
    )
    got = {r["name"]: r for r in batting_from_pbp(plays, _players()).to_dicts()}
    assert set(got) == {"Al Smith", "Cy Jones"}
    want = {"pa": 2, "ab": 1, "h": 1, "hr": 1, "rbi": 2, "r": 1, "bb": 1, "k": 0, "sf": 0}
    assert {k: got["Al Smith"][k] for k in want} == want
    want = {"pa": 1, "ab": 0, "sf": 1, "sb": 1, "cs": 1, "r": 1, "h": 0}
    assert {k: got["Cy Jones"][k] for k in want} == want
    assert got["Cy Jones"]["team_id"] == "50" and got["Cy Jones"]["number"] == "9"


def test_only_seasons_without_official_numbers(tmp_path):
    assert SEASONS == (2013, 2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023)
    with pytest.raises(ValueError, match="official batting lines"):
        cli._batting_from_pbp(2024, tmp_path)


def test_a_listed_middle_name_does_not_hide_a_teammate():
    players = _players().with_columns(
        name=pl.col("name").replace({"Al Smith": "Al Henry Smith", "Bo Smith": "Walker Smith"})
    )
    plays = _plays(
        {"batter": "Smith, A.", "play_type": "strikeout"},
        {"batter": "A. Henry Smith", "play_type": "single"},
        {"batter": "SMITH", "play_type": "double"},  # either one: no row gets it
    )
    got = batting_from_pbp(plays, players).to_dicts()
    assert [(r["name"], r["ab"], r["h"], r["2b"]) for r in got] == [("Al Henry Smith", 2, 1, 0)]
