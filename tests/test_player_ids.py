"""Team and player ids read again from a saved page (``fixtures/ncaa_player_ids/README.md``)."""

from __future__ import annotations

import pathlib
import shutil

import polars as pl
import pytest
from ncaa_baseball_data_build import cli
from ncaa_baseball_data_build.batting_from_pbp import listed_players
from ncaa_baseball_data_build.builders import refresh_player_ids, with_new_team_ids

FIX = pathlib.Path(__file__).parent / "fixtures" / "ncaa_player_ids"
OTHER = "St. Francis (IN)"


@pytest.fixture
def old():
    return pl.read_parquet(FIX / "player_stats_2020.parquet")


@pytest.fixture
def new(old):
    return refresh_player_ids(old, FIX, workers=1)


def test_only_the_ids_change(old, new):
    assert new.columns == [*old.columns, "team", "player_id"]
    rest = [c for c in old.columns if c != "team_id"]
    assert new.select(rest).equals(old.select(rest))
    # The made-up ids are numbers of this one game; the NCAA team has its own, the other team has none.
    ids = dict(new.select("team", "team_id").unique().rows())
    assert len(ids) == 2 and ids.pop(OTHER) is None
    assert set(ids.values()).isdisjoint(old["team_id"])


def test_rows_the_page_does_not_give_are_refused(old):
    with pytest.raises(ValueError, match="other rows .*1833407"):
        refresh_player_ids(old.with_columns(name=pl.lit("Nobody")), FIX, workers=1)
    with pytest.raises(ValueError, match="1 games have no saved page"):
        refresh_player_ids(old.with_columns(contest_id=pl.lit("1")), FIX, workers=1)


def test_batting_lines_follow_their_team(old, new):
    lines = pl.read_parquet(FIX / "player_batting_2020.parquet")
    out = with_new_team_ids(lines, old, new)
    assert out.drop("team_id").equals(lines.drop("team_id"))
    team = dict(new.select("team", "team_id").unique().rows())
    assert {k: v for k, v in out.select("team", "team_id").unique().rows()}.items() <= team.items()
    with pytest.raises(ValueError, match="have a team the player stats lack"):
        with_new_team_ids(lines.with_columns(team_id=pl.lit("1")), old, new)


def test_a_second_run_changes_nothing(old, new):
    assert refresh_player_ids(new, FIX, workers=1).equals(new)
    lines = with_new_team_ids(pl.read_parquet(FIX / "player_batting_2020.parquet"), old, new)
    assert with_new_team_ids(lines, new, new).equals(lines)


def test_a_team_without_an_id_keeps_its_players(old, new):
    assert (
        listed_players(new)
        .select("contest_id", "team", "name")
        .equals(listed_players(old).select("contest_id", "team", "name"))
    )
    assert OTHER in listed_players(new)["team"]


def test_the_command_writes_both_files(tmp_path, old, new):
    for name, file in (
        ("player_stats", "player_stats"),
        ("player_batting_from_pbp", "player_batting"),
    ):
        out = tmp_path / "ncaa" / name / "parquet" / f"ncaa_baseball_{name}_2020.parquet"
        out.parent.mkdir(parents=True)
        shutil.copy(FIX / f"{file}_2020.parquet", out)
    raw = tmp_path / "ncaa" / "raw" / "2020"
    raw.mkdir(parents=True)
    shutil.copy(FIX / "1833407.json.gz", raw)
    assert (
        cli.main(["player-ids", "--season", "2020", "--base", str(tmp_path), "--workers", "1"]) == 0
    )
    built = pl.read_parquet(
        tmp_path / "ncaa/player_stats/parquet/ncaa_baseball_player_stats_2020.parquet"
    )
    assert built["team_id"].equals(new["team_id"])
