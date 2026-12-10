"""Append validated staging observations to a canonical version history."""

import argparse
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
SQL_ROOT = REPOSITORY_ROOT / "sql"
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


def quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def publish_versions(
    database_path: Path,
    asof: datetime,
    *,
    schema_path: Path,
    asof_query_path: Path,
    staging_table: str,
    canonical_table: str,
    date_column: str,
    value_columns: tuple[str, ...],
    vendor: str,
    record_label: str,
    include_currency: bool = True,
) -> int:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    cutoff = asof.astimezone(timezone.utc)
    schema = schema_path.read_text(encoding="utf-8")
    asof_query = asof_query_path.read_text(encoding="utf-8").rstrip().removesuffix(";")
    staging = quote_identifier(staging_table)
    canonical = quote_identifier(canonical_table)
    period = quote_identifier(date_column)
    payload_columns = (*value_columns, "currency") if include_currency else value_columns
    staged_values = ", ".join(f"staged.{quote_identifier(column)}" for column in payload_columns)
    previous_values = ", ".join(f"previous.{quote_identifier(column)}" for column in payload_columns)

    with duckdb.connect(str(database_path)) as database:
        # Closing the connection on an exception rolls back both DDL and inserts.
        database.begin()
        database.execute(schema)
        database.execute(
            f"""
            CREATE TEMP TABLE canonical_batch AS
            WITH previous_versions AS (
                {asof_query}
            )
            SELECT
                staged.security_id,
                staged.{period},
                $cutoff::TIMESTAMPTZ AS asof_timestamp,
                {staged_values},
                $vendor::VARCHAR AS selected_vendor,
                staged.source_record_id,
                staged.available_at,
                previous.asof_timestamp AS previous_asof,
                ROW(
                    {staged_values}, $vendor::VARCHAR, staged.source_record_id, staged.available_at
                ) IS DISTINCT FROM ROW(
                    {previous_values}, previous.selected_vendor, previous.source_record_id, previous.available_at
                ) AS is_changed
            FROM {staging} AS staged
            LEFT JOIN previous_versions AS previous USING (security_id, {period})
            WHERE staged.available_at <= $cutoff::TIMESTAMPTZ
            """,
            {"cutoff": cutoff, "vendor": vendor},
        )

        conflict = database.execute(
            f"""
            SELECT security_id, {period}
            FROM canonical_batch
            WHERE is_changed AND previous_asof = asof_timestamp
            ORDER BY security_id, {period}
            LIMIT 1
            """
        ).fetchone()
        if conflict is not None:
            security_id, period_end = conflict
            raise ValueError(
                f"Conflicting canonical {record_label} for {security_id} on {period_end} at {cutoff.isoformat()}"
            )

        inserted = database.execute(
            f"""
            INSERT INTO {canonical} BY NAME
            SELECT * EXCLUDE (previous_asof, is_changed)
            FROM canonical_batch
            WHERE is_changed
            """
        ).fetchone()[0]
        database.commit()
    return inserted
