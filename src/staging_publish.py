"""Publish a validated vendor snapshot to a DuckDB staging table."""

from pathlib import Path

import duckdb
import polars as pl


def replace_snapshot(
    database_path: Path, table_name: str, create_table_sql: str, batch: pl.DataFrame
) -> None:
    table = '"' + table_name.replace('"', '""') + '"'
    with duckdb.connect(str(database_path)) as database:
        database.register("vendor_batch", batch.to_arrow())
        # Closing the connection on an exception rolls back the open transaction.
        database.begin()
        database.execute(create_table_sql)
        database.execute(f"DELETE FROM {table}")
        database.execute(f"INSERT INTO {table} BY NAME SELECT * FROM vendor_batch")
        database.commit()
