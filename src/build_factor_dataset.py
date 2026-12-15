"""Build one point-in-time factor row per eligible security."""

import argparse
import csv
import sys
from collections.abc import Mapping
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple, TypeVar

import duckdb

if __package__:
    from .canonical_publish import DEFAULT_DATABASE_PATH, parse_asof
    from .compute_beta import BetaRow, compute_beta
    from .compute_momentum import MomentumRow, compute_momentum
    from .compute_size_value import SizeValueRow, compute_size_value
    from .compute_volatility import VolatilityRow, compute_volatility
else:
    from canonical_publish import DEFAULT_DATABASE_PATH, parse_asof
    from compute_beta import BetaRow, compute_beta
    from compute_momentum import MomentumRow, compute_momentum
    from compute_size_value import SizeValueRow, compute_size_value
    from compute_volatility import VolatilityRow, compute_volatility


class UnifiedFactorRow(NamedTuple):
    security_id: str
    factor_date: date
    momentum_12_1: float | None
    annualized_volatility_63d: float | None
    beta_63d: float | None
    market_cap_usd: Decimal | None
    book_to_market: float | None
    fiscal_period_end: date | None
    price_source_record_id: str
    fundamental_source_record_id: str | None
    asof_cutoff: datetime


FactorRow = TypeVar("FactorRow", SizeValueRow, MomentumRow, VolatilityRow, BetaRow)


def _index_rows(name: str, rows: list[FactorRow], cutoff: datetime) -> dict[str, FactorRow]:
    indexed: dict[str, FactorRow] = {}
    for row in rows:
        security_id = row.security_id
        if security_id in indexed:
            raise ValueError(f"{name} returned duplicate security_id {security_id!r}")
        actual_cutoff = row.asof_cutoff
        if (
            not isinstance(actual_cutoff, datetime)
            or actual_cutoff.utcoffset() is None
            or actual_cutoff.astimezone(timezone.utc) != cutoff
        ):
            raise ValueError(
                f"{name} returned asof_cutoff {actual_cutoff} for {security_id}, "
                f"expected {cutoff.isoformat()}"
            )
        indexed[security_id] = row
    return indexed


def _validate_alignment(
    name: str,
    rows: Mapping[str, MomentumRow | VolatilityRow | BetaRow],
    prices: Mapping[str, SizeValueRow],
) -> None:
    missing = prices.keys() - rows.keys()
    unexpected = rows.keys() - prices.keys()
    if missing or unexpected:
        details = []
        if missing:
            details.append(f"missing security_id values {', '.join(sorted(missing))}")
        if unexpected:
            details.append(f"unexpected security_id values {', '.join(sorted(unexpected))}")
        raise ValueError(f"{name} differs from the eligible price universe ({' and '.join(details)})")

    for security_id, row in rows.items():
        price_date = prices[security_id].price_date
        if row.factor_date != price_date:
            raise ValueError(
                f"{name} returned factor_date {row.factor_date} for {security_id}, "
                f"expected price_date {price_date}"
            )


def build_factor_dataset(database_path: Path, asof: datetime) -> list[UnifiedFactorRow]:
    if asof.utcoffset() is None:
        raise ValueError("The as-of timestamp requires an explicit UTC offset")
    cutoff = asof.astimezone(timezone.utc)

    prices = _index_rows("size/value", compute_size_value(database_path, cutoff), cutoff)
    momentum = _index_rows("momentum", compute_momentum(database_path, cutoff), cutoff)
    volatility = _index_rows("volatility", compute_volatility(database_path, cutoff), cutoff)
    beta = _index_rows("beta", compute_beta(database_path, cutoff), cutoff)
    for name, rows in (("momentum", momentum), ("volatility", volatility), ("beta", beta)):
        _validate_alignment(name, rows, prices)

    return [
        UnifiedFactorRow(
            security_id=security_id,
            factor_date=price.price_date,
            momentum_12_1=momentum[security_id].momentum_12_1,
            annualized_volatility_63d=volatility[security_id].annualized_volatility_63d,
            beta_63d=beta[security_id].beta_63d,
            market_cap_usd=price.market_cap_usd,
            book_to_market=price.book_to_market,
            fiscal_period_end=price.fiscal_period_end,
            price_source_record_id=price.price_source_record_id,
            fundamental_source_record_id=price.fundamental_source_record_id,
            asof_cutoff=cutoff,
        )
        for security_id, price in sorted(prices.items())
    ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    args = parser.parse_args()
    try:
        rows = build_factor_dataset(args.database, args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(UnifiedFactorRow._fields)
    for row in rows:
        writer.writerow((*row[:-1], row.asof_cutoff.isoformat()))
