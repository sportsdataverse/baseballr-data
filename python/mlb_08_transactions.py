"""Stage 08 -- MLB and minor-league transactions, one parquet per calendar year.

Thin shim over :func:`mlb_raw.transactions.main`.
"""

from __future__ import annotations

import sys

from mlb_raw import transactions


def main(argv: "list[str] | None" = None) -> int:
    return transactions.main(list(sys.argv[1:] if argv is None else argv))


if __name__ == "__main__":
    raise SystemExit(main())
