"""Publish eligible FactSet fundamentals to the canonical quarterly history."""

import argparse
from datetime import datetime
from pathlib import Path

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions


SCHEMA_PATH = SQL_ROOT / "canonical_quarterly_fundamentals.sql"
ASOF_QUERY_PATH = SQL_ROOT / "canonical_fundamentals_asof.sql"


def publish_canonical_fundamentals(database_path: Path, asof: datetime) -> int:
    return publish_versions(
        database_path,
        asof,
        schema_path=SCHEMA_PATH,
        asof_query_path=ASOF_QUERY_PATH,
        staging_table="stg_factset_fundamentals",
        canonical_table="canonical_quarterly_fundamentals",
        date_column="fiscal_period_end",
        value_columns=("book_equity_usd", "shares_outstanding"),
        vendor="factset",
        record_label="fundamentals",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        inserted = publish_canonical_fundamentals(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")
    print(f"Published {inserted:,} new canonical fundamentals versions as of {args.asof.isoformat()}")
