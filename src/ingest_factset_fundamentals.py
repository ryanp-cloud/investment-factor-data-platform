"""Validate and publish the FactSet quarterly fundamentals snapshot to DuckDB staging."""

import argparse
from pathlib import Path

import duckdb
import polars as pl

if __package__:
    from .staging_validation import CURRENCY_CODES, nonblank, parse_available_at, read_security_mapping, validate_rows
else:
    from staging_validation import CURRENCY_CODES, nonblank, parse_available_at, read_security_mapping, validate_rows


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
FUNDAMENTALS_PATH = DATA_ROOT / "raw" / "factset_fundamentals.csv"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
DEFAULT_DATABASE_PATH = DATA_ROOT / "staging.duckdb"
EXPECTED_ROWS = 500
EQUITY_DTYPE = pl.Decimal(20, 2)
EQUITY_PATTERN = r"^\+?(?:[0-9]{1,18}(?:\.[0-9]{1,2})?|\.[0-9]{1,2})$"
SOURCE_COLUMNS = (
    "source_record_id",
    "factset_id",
    "fiscal_period_end",
    "book_equity_usd",
    "shares_outstanding",
    "currency",
    "available_at",
)

CREATE_STAGING_TABLE = """
CREATE TABLE IF NOT EXISTS stg_factset_fundamentals (
    source_record_id VARCHAR PRIMARY KEY CHECK (regexp_matches(source_record_id, '[^[:space:]]')),
    factset_id VARCHAR NOT NULL CHECK (regexp_matches(factset_id, '[^[:space:]]')),
    security_id VARCHAR NOT NULL CHECK (regexp_matches(security_id, '[^[:space:]]')),
    fiscal_period_end DATE NOT NULL,
    book_equity_usd DECIMAL(20,2) NOT NULL CHECK (book_equity_usd > 0),
    shares_outstanding BIGINT NOT NULL CHECK (shares_outstanding > 0),
    currency VARCHAR NOT NULL CHECK (regexp_full_match(currency, '[A-Z]{3}')),
    available_at TIMESTAMPTZ NOT NULL,
    UNIQUE (security_id, fiscal_period_end),
    CHECK (CAST(available_at AT TIME ZONE 'UTC' AS DATE) > fiscal_period_end)
)
"""


def load_validated_fundamentals(
    fundamentals_path: Path, security_master_path: Path
) -> pl.DataFrame:
    master = read_security_mapping(security_master_path, "factset_id")

    # Read text first so casts cannot round source equity or infer a naive timestamp.
    fundamentals = pl.read_csv(
        fundamentals_path, columns=SOURCE_COLUMNS, infer_schema=False
    ).with_columns(
        pl.col("fiscal_period_end").str.to_date("%Y-%m-%d", strict=False),
        pl.when(pl.col("book_equity_usd").str.contains(EQUITY_PATTERN))
        .then(pl.col("book_equity_usd").cast(EQUITY_DTYPE, strict=False))
        .alias("book_equity_usd"),
        pl.col("shares_outstanding").cast(pl.Int64, strict=False),
        parse_available_at(),
    )
    # A left join keeps unmapped observations visible to validation.
    fundamentals = fundamentals.join(master, on="factset_id", how="left", validate="m:1")
    period_end = pl.col("fiscal_period_end")
    available_at = pl.col("available_at")
    validate_rows(
        fundamentals,
        "FactSet fundamentals",
        {
            "unmapped factset_id": pl.col("security_id").is_not_null(),
            "blank factset_id": nonblank("factset_id"),
            "blank source_record_id": nonblank("source_record_id"),
            "duplicate source_record_id": ~pl.col("source_record_id").is_duplicated(),
            "duplicate security_id/fiscal_period_end": ~pl.struct(
                "security_id", "fiscal_period_end"
            ).is_duplicated(),
            "invalid fiscal_period_end": period_end.is_not_null(),
            "invalid book_equity_usd": pl.col("book_equity_usd") > 0,
            "invalid shares_outstanding": pl.col("shares_outstanding") > 0,
            "invalid currency": pl.col("currency").is_in(CURRENCY_CODES),
            "invalid timezone-aware available_at": available_at.is_not_null(),
            "available_at must be later than fiscal_period_end": available_at.dt.date() > period_end,
        },
    )
    if fundamentals.height != EXPECTED_ROWS:
        raise ValueError(f"Expected {EXPECTED_ROWS:,} FactSet observations, got {fundamentals.height:,}")
    return fundamentals


def ingest_factset_fundamentals(
    database_path: Path,
    fundamentals_path: Path = FUNDAMENTALS_PATH,
    security_master_path: Path = SECURITY_MASTER_PATH,
) -> int:
    fundamentals = load_validated_fundamentals(fundamentals_path, security_master_path)
    with duckdb.connect(str(database_path)) as database:
        database.register("factset_batch", fundamentals.to_arrow())
        # Closing the connection on an exception rolls back the open transaction.
        database.begin()
        database.execute(CREATE_STAGING_TABLE)
        database.execute("DELETE FROM stg_factset_fundamentals")
        database.execute("INSERT INTO stg_factset_fundamentals BY NAME SELECT * FROM factset_batch")
        database.commit()
    return fundamentals.height


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    args = parser.parse_args()
    row_count = ingest_factset_fundamentals(args.database)
    print(f"Published {row_count:,} observations to stg_factset_fundamentals in {args.database}")
