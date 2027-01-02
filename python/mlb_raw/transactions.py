"""Stage 08 -- MLB transactions: one parquet per calendar year, majors and minors.

``/v1/transactions`` answers any date range in one request, so a run asks for whole
years and writes them again: a correction or a late row arrives with the next run and
there is nothing to merge. It covers the minor leagues too: options, recalls,
assignments, injured-list moves (``Status Change``), signings, releases, trades.

``transaction_id`` is NOT unique: a trade is one id with a row per player (and one per
side for cash or a player to be named).

Years before 2009 are thin at the source (18 rows in June 2001, 208 in June 2005,
5,718 in June 2009); before 2001 there is next to nothing.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import pathlib
import sys

import polars as pl

from . import transport

FLOOR = 2001
SCHEMA = {
    "season": pl.Int64,
    "transaction_id": pl.Int64,
    "transaction_date": pl.Date,
    "effective_date": pl.Date,
    "resolution_date": pl.Date,
    "type_code": pl.String,
    "type_desc": pl.String,
    "description": pl.String,
    "player_id": pl.Int64,
    "player_name": pl.String,
    "from_team_id": pl.Int64,
    "from_team_name": pl.String,
    "to_team_id": pl.Int64,
    "to_team_name": pl.String,
}


def path_for(root: pathlib.Path, season: int) -> pathlib.Path:
    return root / "mlb" / "transactions" / f"mlb_transactions_{season}.parquet"


def _date(value: "str | None") -> "dt.date | None":
    return dt.date.fromisoformat(value[:10]) if value else None


def parse(payload: dict, season: int) -> pl.DataFrame:
    """One row per row of the answer, exact repeats dropped, oldest first."""
    rows = []
    for t in payload["transactions"]:
        person, src, dst = (t.get(k) or {} for k in ("person", "fromTeam", "toTeam"))
        rows.append(
            {
                "season": season,
                "transaction_id": t["id"],
                "transaction_date": _date(t["date"]),
                "effective_date": _date(t.get("effectiveDate")),
                "resolution_date": _date(t.get("resolutionDate")),
                "type_code": t.get("typeCode"),
                "type_desc": t.get("typeDesc"),
                "description": t.get("description"),
                "player_id": person.get("id"),
                "player_name": person.get("fullName"),
                "from_team_id": src.get("id"),
                "from_team_name": src.get("name"),
                "to_team_id": dst.get("id"),
                "to_team_name": dst.get("name"),
            }
        )
    # Every column sorts, so the same answer always writes the same file.
    first = ["transaction_date", "transaction_id"]
    return (
        pl.DataFrame(rows, schema=SCHEMA, orient="row")
        .unique()
        .sort(*first, *(c for c in SCHEMA if c not in first))
    )


def capture_season(root: pathlib.Path, season: int, get=transport.get_json) -> str:
    url = f"{transport.STATSAPI}/v1/transactions?startDate={season}-01-01&endDate={season}-12-31"
    df = parse(get(url), season)
    out = path_for(root, season)
    had = pl.read_parquet(out) if out.exists() else None
    if df.is_empty() and had is None:
        return f"{season}: no transactions yet"
    # The log only grows, apart from a handful of withdrawn rows.
    if had is not None and df.height < 0.9 * had.height:
        raise ValueError(f"{season}: the answer has {df.height} rows, the saved file {had.height}")
    if had is not None and df.equals(had):
        return f"{season}: {df.height} rows, unchanged"
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    df.write_parquet(tmp)
    os.replace(tmp, out)
    return f"{season}: {df.height} rows"


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--season", type=int)
    ap.add_argument("--start", type=int)
    ap.add_argument("--end", type=int)
    ap.add_argument("--root", default=".")
    a = ap.parse_args(argv)
    if a.season:
        seasons = [a.season]
    elif a.start and a.end:
        seasons = list(range(min(a.start, a.end), max(a.start, a.end) + 1))
    else:
        ap.error("need --season, or --start and --end")
    rc = 0
    for season in seasons:
        if season < FLOOR:
            continue
        try:
            print(f"  {capture_season(pathlib.Path(a.root), season)}", flush=True)
        except Exception as exc:  # noqa: BLE001 - one year must not stop the others
            print(f"  {season}: FAILED {type(exc).__name__}: {exc}", flush=True)
            rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
