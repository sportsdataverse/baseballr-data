"""Stage 08: the transaction log, on rows copied from MLB's June 2026 answer."""

from __future__ import annotations

import datetime as dt

import polars as pl
import pytest
from mlb_raw import transactions as tx

PIT, MIN = {"id": 134, "name": "Pittsburgh Pirates"}, {"id": 142, "name": "Minnesota Twins"}
DAY = {"date": "2026-06-02", "effectiveDate": "2026-06-02"}
TRADE = {
    "id": 914968,
    **DAY,
    "typeCode": "TR",
    "typeDesc": "Trade",
    "description": "traded for cash.",
}
PLAYER = {
    **TRADE,
    "person": {"id": 664875, "fullName": "Justin Lawrence"},
    "fromTeam": PIT,
    "toTeam": MIN,
}
CASH = {**TRADE, "fromTeam": MIN, "toTeam": PIT}


def test_a_trade_keeps_a_row_per_side_and_exact_repeats_go() -> None:
    df = tx.parse({"transactions": [PLAYER, CASH, PLAYER]}, 2026)
    assert df.schema == pl.Schema(tx.SCHEMA)
    assert df["transaction_id"].to_list() == [914968, 914968]
    row = df.filter(player_id=664875).row(0, named=True)
    assert (row["from_team_id"], row["to_team_id"]) == (134, 142)
    assert row["transaction_date"] == dt.date(2026, 6, 2)
    assert row["resolution_date"] is None


def test_an_answer_that_lost_rows_does_not_replace_the_file(tmp_path) -> None:
    def rows(n):
        return lambda url: {"transactions": [{**PLAYER, "id": i} for i in range(n)]}

    assert tx.capture_season(tmp_path, 2027, rows(0)) == "2027: no transactions yet"
    assert not tx.path_for(tmp_path, 2027).exists()
    assert tx.capture_season(tmp_path, 2026, rows(20)) == "2026: 20 rows"
    assert tx.capture_season(tmp_path, 2026, rows(20)) == "2026: 20 rows, unchanged"
    with pytest.raises(ValueError, match="5 rows, the saved file 20"):
        tx.capture_season(tmp_path, 2026, rows(5))
    assert pl.read_parquet(tx.path_for(tmp_path, 2026)).height == 20
