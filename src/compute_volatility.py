"""Compute point-in-time 63-trading-day volatility from canonical daily prices."""

import argparse
import csv
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import NamedTuple

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof


VOLATILITY_QUERY_PATH = SQL_ROOT / "factor_volatility_63d.sql"


class VolatilityRow(NamedTuple):
    security_id: str
    factor_date: date
    observation_count: int
    daily_volatility: float | None
    annualized_volatility_63d: float | None
    asof_cutoff: datetime


def compute_volatility(database_path: Path, asof: datetime) -> list[VolatilityRow]:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    query = VOLATILITY_QUERY_PATH.read_text(encoding="utf-8")
    with duckdb.connect(str(database_path), read_only=True) as database:
        rows = database.execute(query, {"cutoff": asof.astimezone(timezone.utc)}).fetchall()
    return [VolatilityRow(*row) for row in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        rows = compute_volatility(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(VolatilityRow._fields)
    for row in rows:
        writer.writerow((*row[:-1], row.asof_cutoff.astimezone(timezone.utc).isoformat()))
