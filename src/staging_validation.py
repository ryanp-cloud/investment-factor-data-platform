"""Validation shared by the vendor staging loaders."""

from pathlib import Path

import polars as pl
from pycountry import currencies


CURRENCY_CODES = sorted(currency.alpha_3 for currency in currencies if currency.alpha_3 not in {"XXX", "XTS"})


def nonblank(column: str) -> pl.Expr:
    return pl.col(column).str.strip_chars().str.len_chars() > 0


def validate_rows(frame: pl.DataFrame, source: str, checks: dict[str, pl.Expr]) -> None:
    failures = frame.select(
        (~valid.fill_null(False)).sum().alias(message) for message, valid in checks.items()
    ).row(0, named=True)
    if any(failures.values()):
        details = ", ".join(f"{message} ({count})" for message, count in failures.items() if count)
        raise ValueError(f"{source} validation failed. Invalid row counts: {details}")


def read_security_mapping(path: Path, vendor_id: str) -> pl.DataFrame:
    master = pl.read_csv(path, columns=[vendor_id, "security_id"], infer_schema=False)
    validate_rows(
        master,
        "Security master",
        {
            f"blank {vendor_id}": nonblank(vendor_id),
            "blank security_id": nonblank("security_id"),
            f"duplicate {vendor_id}": ~pl.col(vendor_id).is_duplicated(),
        },
    )
    return master


def parse_available_at() -> pl.Expr:
    available_at = pl.col("available_at")
    # Require an explicit offset and preserve all fractional digits at microsecond precision.
    return (
        pl.when(~available_at.str.contains(r"\.[0-9]{7}"))
        .then(available_at.str.to_datetime(format="%+", time_unit="us", time_zone="UTC", strict=False))
        .alias("available_at")
    )
