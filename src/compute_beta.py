"""Compute point-in-time 63-trading-day beta against SYNTH-EW-50."""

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


BETA_QUERY_PATH = SQL_ROOT / "factor_beta_63d.sql"


class BetaRow(NamedTuple):
    security_id: str
    factor_date: date
    benchmark_id: str
    paired_observation_count: int
    beta_63d: float | None
    asof_cutoff: datetime


def compute_beta(database_path: Path, asof: datetime) -> list[BetaRow]:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    query = BETA_QUERY_PATH.read_text(encoding="utf-8")
    with duckdb.connect(str(database_path), read_only=True) as database:
        rows = database.execute(query, {"cutoff": asof.astimezone(timezone.utc)}).fetchall()
    return [BetaRow(*row) for row in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        rows = compute_beta(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(BetaRow._fields)
    for row in rows:
        writer.writerow((*row[:-1], row.asof_cutoff.astimezone(timezone.utc).isoformat()))
