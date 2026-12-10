"""Publish eligible Bloomberg prices to the canonical price history."""

import argparse
from datetime import datetime
from pathlib import Path

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions

SCHEMA_PATH = SQL_ROOT / "canonical_daily_prices.sql"
ASOF_QUERY_PATH = SQL_ROOT / "canonical_prices_asof.sql"


def publish_canonical_prices(database_path: Path, asof: datetime) -> int:
    return publish_versions(
        database_path,
        asof,
        schema_path=SCHEMA_PATH,
        asof_query_path=ASOF_QUERY_PATH,
        staging_table="stg_bloomberg_prices",
        canonical_table="canonical_daily_prices",
        date_column="trade_date",
        value_columns=("close_price", "adjusted_close_price"),
        vendor="bloomberg",
        record_label="price",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        inserted = publish_canonical_prices(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")
    print(f"Published {inserted:,} new canonical price versions as of {args.asof.isoformat()}")
