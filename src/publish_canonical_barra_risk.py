"""Publish eligible Barra observations to the canonical monthly risk history."""

import argparse
from datetime import datetime
from pathlib import Path

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, SQL_ROOT, parse_asof, publish_versions


SCHEMA_PATH = SQL_ROOT / "canonical_monthly_risk_exposures.sql"
ASOF_QUERY_PATH = SQL_ROOT / "canonical_barra_risk_asof.sql"


def publish_canonical_barra_risk(database_path: Path, asof: datetime) -> int:
    return publish_versions(
        database_path,
        asof,
        schema_path=SCHEMA_PATH,
        asof_query_path=ASOF_QUERY_PATH,
        staging_table="stg_barra_risk_exposures",
        canonical_table="canonical_monthly_risk_exposures",
        date_column="risk_date",
        value_columns=(
            "market_beta",
            "size_exposure",
            "value_exposure",
            "momentum_exposure",
            "volatility_exposure",
            "specific_risk_annualized",
        ),
        vendor="barra",
        record_label="risk exposure",
        include_currency=False,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        inserted = publish_canonical_barra_risk(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")
    print(f"Published {inserted:,} new canonical risk versions as of {args.asof.isoformat()}")
