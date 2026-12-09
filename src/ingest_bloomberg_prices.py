"""Validate and publish the Bloomberg daily price snapshot to DuckDB staging."""

import argparse
from pathlib import Path

import duckdb
import polars as pl
from pycountry import currencies


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
PRICES_PATH = DATA_ROOT / "raw" / "bloomberg_prices.csv"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
DEFAULT_DATABASE_PATH = DATA_ROOT / "staging.duckdb"
EXPECTED_ROWS = 26_100
PRICE_COLUMNS = ("close_price", "adjusted_close_price")
PRICE_DTYPE = pl.Decimal(18, 6)
PRICE_PATTERN = r"^\+?(?:[0-9]{1,12}(?:\.[0-9]{1,6})?|\.[0-9]{1,6})$"
CURRENCY_CODES = sorted(currency.alpha_3 for currency in currencies if currency.alpha_3 not in {"XXX", "XTS"})
SOURCE_COLUMNS = (
    "source_record_id",
    "bloomberg_id",
    "trade_date",
    *PRICE_COLUMNS,
    "volume",
    "currency",
    "available_at",
)

CREATE_STAGING_TABLE = """
CREATE TABLE IF NOT EXISTS stg_bloomberg_prices (
    source_record_id VARCHAR PRIMARY KEY,
    bloomberg_id VARCHAR NOT NULL,
    security_id VARCHAR NOT NULL,
    trade_date DATE NOT NULL,
    close_price DECIMAL(18,6) NOT NULL CHECK (close_price > 0),
    adjusted_close_price DECIMAL(18,6) NOT NULL CHECK (adjusted_close_price > 0),
    volume BIGINT NOT NULL CHECK (volume > 0),
    currency VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    UNIQUE (security_id, trade_date)
)
"""


def nonblank(column: str) -> pl.Expr:
    return pl.col(column).str.strip_chars().str.len_chars() > 0


def validate_rows(frame: pl.DataFrame, source: str, checks: dict[str, pl.Expr]) -> None:
    failures = frame.select(
        (~valid.fill_null(False)).sum().alias(message) for message, valid in checks.items()
    ).row(0, named=True)
    if any(failures.values()):
        details = ", ".join(f"{message} ({count})" for message, count in failures.items() if count)
        raise ValueError(f"{source} validation failed. Invalid row counts: {details}")


def load_validated_prices(prices_path: Path, security_master_path: Path) -> pl.DataFrame:
    master = pl.read_csv(
        security_master_path, columns=["bloomberg_id", "security_id"], infer_schema=False
    )
    validate_rows(
        master,
        "Security master",
        {
            "blank bloomberg_id": nonblank("bloomberg_id"),
            "blank security_id": nonblank("security_id"),
            "duplicate bloomberg_id": ~pl.col("bloomberg_id").is_duplicated(),
        },
    )

    # Read text first to validate precision and avoid inferred floats or naive timestamps.
    prices = pl.read_csv(prices_path, columns=SOURCE_COLUMNS, infer_schema=False).with_columns(
        pl.col("trade_date").str.to_date("%Y-%m-%d", strict=False),
        *(
            pl.when(pl.col(column).str.contains(PRICE_PATTERN))
            .then(pl.col(column).cast(PRICE_DTYPE, strict=False))
            .alias(column)
            for column in PRICE_COLUMNS
        ),
        pl.col("volume").cast(pl.Int64, strict=False),
        pl.when(~pl.col("available_at").str.contains(r"\.[0-9]{7}"))
        .then(
            pl.col("available_at").str.to_datetime(
                format="%+", time_unit="us", time_zone="UTC", strict=False
            )
        )
        .alias("available_at"),
    )
    # Keep unmatched observations in the batch so validation can reject them.
    prices = prices.join(master, on="bloomberg_id", how="left", validate="m:1")
    validate_rows(
        prices,
        "Bloomberg prices",
        {
            "unmapped bloomberg_id": pl.col("security_id").is_not_null(),
            "blank source_record_id": nonblank("source_record_id"),
            "duplicate source_record_id": ~pl.col("source_record_id").is_duplicated(),
            "duplicate security_id/trade_date": ~pl.struct("security_id", "trade_date").is_duplicated(),
            "invalid trade_date": pl.col("trade_date").is_not_null(),
            "invalid close_price": pl.col("close_price") > 0,
            "invalid adjusted_close_price": pl.col("adjusted_close_price") > 0,
            "invalid volume": pl.col("volume") > 0,
            "invalid currency": pl.col("currency").is_in(CURRENCY_CODES),
            "invalid timezone-aware available_at": pl.col("available_at").is_not_null(),
        },
    )
    if prices.height != EXPECTED_ROWS:
        raise ValueError(f"Expected {EXPECTED_ROWS:,} Bloomberg observations, got {prices.height:,}")
    return prices


def ingest_bloomberg_prices(
    database_path: Path,
    prices_path: Path = PRICES_PATH,
    security_master_path: Path = SECURITY_MASTER_PATH,
) -> int:
    prices = load_validated_prices(prices_path, security_master_path)
    with duckdb.connect(str(database_path)) as database:
        database.register("bloomberg_batch", prices.to_arrow())
        # Closing the connection on an exception rolls back the open transaction.
        database.begin()
        database.execute(CREATE_STAGING_TABLE)
        database.execute("DELETE FROM stg_bloomberg_prices")
        database.execute("INSERT INTO stg_bloomberg_prices BY NAME SELECT * FROM bloomberg_batch")
        database.commit()
    return prices.height


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    args = parser.parse_args()
    row_count = ingest_bloomberg_prices(args.database)
    print(f"Published {row_count:,} observations to stg_bloomberg_prices in {args.database}")
