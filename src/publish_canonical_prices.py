"""Publish eligible Bloomberg prices to the canonical price history."""

import argparse
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = REPOSITORY_ROOT / "sql" / "canonical_daily_prices.sql"
ASOF_QUERY_PATH = REPOSITORY_ROOT / "sql" / "canonical_prices_asof.sql"
DEFAULT_DATABASE_PATH = REPOSITORY_ROOT / "data" / "staging.duckdb"


def parse_asof(value: str) -> datetime:
    if re.search(r"[.,][0-9]{7}", value):
        raise argparse.ArgumentTypeError("--asof supports at most six fractional digits")
    try:
        asof = datetime.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("--asof must be an ISO-8601 timestamp") from error
    if asof.utcoffset() is None:
        raise argparse.ArgumentTypeError("--asof requires an explicit UTC offset")
    return asof


def publish_canonical_prices(database_path: Path, asof: datetime) -> int:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    cutoff = asof.astimezone(timezone.utc)
    schema = SCHEMA_PATH.read_text(encoding="utf-8")
    asof_query = ASOF_QUERY_PATH.read_text(encoding="utf-8").rstrip().removesuffix(";")

    with duckdb.connect(str(database_path)) as database:
        # Closing the connection on an exception rolls back both DDL and inserts.
        database.begin()
        database.execute(schema)
        database.execute(
            f"""
            CREATE TEMP TABLE canonical_price_batch AS
            WITH previous_prices AS (
                {asof_query}
            )
            SELECT
                staged.security_id,
                staged.trade_date,
                $cutoff::TIMESTAMPTZ AS asof_timestamp,
                staged.close_price,
                staged.adjusted_close_price,
                staged.currency,
                'bloomberg' AS selected_vendor,
                staged.source_record_id,
                staged.available_at,
                previous.asof_timestamp AS previous_asof,
                ROW(
                    staged.close_price, staged.adjusted_close_price, staged.currency,
                    'bloomberg', staged.source_record_id, staged.available_at
                ) IS DISTINCT FROM ROW(
                    previous.close_price, previous.adjusted_close_price, previous.currency,
                    previous.selected_vendor, previous.source_record_id, previous.available_at
                ) AS is_changed
            FROM stg_bloomberg_prices AS staged
            LEFT JOIN previous_prices AS previous USING (security_id, trade_date)
            WHERE staged.available_at <= $cutoff::TIMESTAMPTZ
            """,
            {"cutoff": cutoff},
        )

        conflict = database.execute(
            """
            SELECT security_id, trade_date
            FROM canonical_price_batch
            WHERE is_changed AND previous_asof = asof_timestamp
            ORDER BY security_id, trade_date
            LIMIT 1
            """
        ).fetchone()
        if conflict is not None:
            security_id, trade_date = conflict
            raise ValueError(
                f"Conflicting canonical price for {security_id} on {trade_date} at {cutoff.isoformat()}"
            )

        inserted = database.execute(
            """
            INSERT INTO canonical_daily_prices BY NAME
            SELECT * EXCLUDE (previous_asof, is_changed)
            FROM canonical_price_batch
            WHERE is_changed
            """
        ).fetchone()[0]
        database.commit()
    return inserted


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
