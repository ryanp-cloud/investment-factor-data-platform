"""Compute point-in-time size and book-to-market from canonical prices and fundamentals."""

import argparse
import csv
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof


SIZE_VALUE_QUERY_PATH = SQL_ROOT / "factor_size_value.sql"


class SizeValueRow(NamedTuple):
    security_id: str
    price_date: date
    fiscal_period_end: date | None
    close_price: Decimal
    shares_outstanding: int | None
    book_equity_usd: Decimal | None
    market_cap_usd: Decimal | None
    book_to_market: float | None
    price_source_record_id: str
    fundamental_source_record_id: str | None
    asof_cutoff: datetime


def compute_size_value(database_path: Path, asof: datetime) -> list[SizeValueRow]:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    query = SIZE_VALUE_QUERY_PATH.read_text(encoding="utf-8")
    with duckdb.connect(str(database_path), read_only=True) as database:
        rows = database.execute(query, {"cutoff": asof.astimezone(timezone.utc)}).fetchall()
    return [SizeValueRow(*row) for row in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        rows = compute_size_value(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(SizeValueRow._fields)
    for row in rows:
        writer.writerow((*row[:-1], row.asof_cutoff.astimezone(timezone.utc).isoformat()))
