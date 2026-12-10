"""Validate and publish the Barra monthly risk snapshot to DuckDB staging."""

import argparse
from pathlib import Path

import polars as pl

if __package__:
    from .generate_risk_exposures import month_end_weekdays
    from .staging_publish import replace_snapshot
    from .staging_validation import nonblank, parse_available_at, read_security_mapping, validate_rows
else:
    from generate_risk_exposures import month_end_weekdays
    from staging_publish import replace_snapshot
    from staging_validation import nonblank, parse_available_at, read_security_mapping, validate_rows


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
RISK_EXPOSURES_PATH = DATA_ROOT / "raw" / "barra_risk_exposures.csv"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
DEFAULT_DATABASE_PATH = DATA_ROOT / "staging.duckdb"
EXPECTED_ROWS = 1_200
EXPECTED_SECURITIES = 50
EXPECTED_DATES = 24
NUMERIC_COLUMNS = (
    "market_beta",
    "size_exposure",
    "value_exposure",
    "momentum_exposure",
    "volatility_exposure",
    "specific_risk_annualized",
)
SOURCE_COLUMNS = ("source_record_id", "barra_id", "risk_date", *NUMERIC_COLUMNS, "available_at")

CREATE_STAGING_TABLE = """
CREATE TABLE IF NOT EXISTS stg_barra_risk_exposures (
    source_record_id VARCHAR PRIMARY KEY CHECK (regexp_matches(source_record_id, '[^[:space:]]')),
    barra_id VARCHAR NOT NULL CHECK (regexp_matches(barra_id, '[^[:space:]]')),
    security_id VARCHAR NOT NULL CHECK (regexp_matches(security_id, '[^[:space:]]')),
    risk_date DATE NOT NULL,
    market_beta DOUBLE NOT NULL CHECK (isfinite(market_beta) AND market_beta > 0),
    size_exposure DOUBLE NOT NULL CHECK (isfinite(size_exposure)),
    value_exposure DOUBLE NOT NULL CHECK (isfinite(value_exposure)),
    momentum_exposure DOUBLE NOT NULL CHECK (isfinite(momentum_exposure)),
    volatility_exposure DOUBLE NOT NULL CHECK (isfinite(volatility_exposure)),
    specific_risk_annualized DOUBLE NOT NULL CHECK (
        isfinite(specific_risk_annualized) AND specific_risk_annualized > 0
    ),
    available_at TIMESTAMPTZ NOT NULL,
    UNIQUE (security_id, risk_date),
    CHECK (CAST(available_at AT TIME ZONE 'America/New_York' AS DATE) >= risk_date)
)
"""


def load_validated_risk_exposures(
    risk_exposures_path: Path, security_master_path: Path
) -> pl.DataFrame:
    master = read_security_mapping(security_master_path, "barra_id")
    exposures = pl.read_csv(
        risk_exposures_path, columns=SOURCE_COLUMNS, infer_schema=False
    ).with_columns(
        pl.col("risk_date").str.to_date("%Y-%m-%d", strict=False),
        pl.col(NUMERIC_COLUMNS).cast(pl.Float64, strict=False),
        parse_available_at(),
    )
    # Retain every input row so validation can identify missing mappings.
    exposures = exposures.join(master, on="barra_id", how="left", validate="m:1")
    risk_date = pl.col("risk_date")
    available_at = pl.col("available_at")
    new_york_available_date = available_at.dt.convert_time_zone("America/New_York").dt.date()
    validate_rows(
        exposures,
        "Barra risk exposures",
        {
            "unmapped barra_id": pl.col("security_id").is_not_null(),
            "blank barra_id": nonblank("barra_id"),
            "blank source_record_id": nonblank("source_record_id"),
            "duplicate source_record_id": ~pl.col("source_record_id").is_duplicated(),
            "duplicate security_id/risk_date": ~pl.struct("security_id", "risk_date").is_duplicated(),
            "invalid month-end risk_date": risk_date.is_in(list(month_end_weekdays())),
            **{
                f"invalid {column}": pl.col(column).is_finite()
                for column in NUMERIC_COLUMNS
            },
            "nonpositive market_beta": pl.col("market_beta") > 0,
            "nonpositive specific_risk_annualized": pl.col("specific_risk_annualized") > 0,
            "invalid timezone-aware available_at": available_at.is_not_null(),
            "available_at must be on or after risk_date": new_york_available_date >= risk_date,
        },
    )
    if exposures.height != EXPECTED_ROWS:
        raise ValueError(f"Expected {EXPECTED_ROWS:,} Barra observations, got {exposures.height:,}")
    security_count = exposures["security_id"].n_unique()
    date_count = exposures["risk_date"].n_unique()
    if (security_count, date_count) != (EXPECTED_SECURITIES, EXPECTED_DATES):
        raise ValueError(
            f"Expected {EXPECTED_SECURITIES} securities across {EXPECTED_DATES} monthly dates, "
            f"got {security_count} securities across {date_count} dates"
        )
    return exposures


def ingest_barra_risk_exposures(
    database_path: Path,
    risk_exposures_path: Path = RISK_EXPOSURES_PATH,
    security_master_path: Path = SECURITY_MASTER_PATH,
) -> int:
    exposures = load_validated_risk_exposures(risk_exposures_path, security_master_path)
    replace_snapshot(database_path, "stg_barra_risk_exposures", CREATE_STAGING_TABLE, exposures)
    return exposures.height


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    args = parser.parse_args()
    row_count = ingest_barra_risk_exposures(args.database)
    print(f"Published {row_count:,} observations to stg_barra_risk_exposures in {args.database}")
