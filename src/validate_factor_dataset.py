"""Validate unified point-in-time factor rows and report data quality."""

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from math import isfinite
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import duckdb

if __package__:
    from .build_factor_dataset import UnifiedFactorRow, build_factor_dataset
    from .canonical_publish import DEFAULT_DATABASE_PATH, parse_asof
else:
    from build_factor_dataset import UnifiedFactorRow, build_factor_dataset
    from canonical_publish import DEFAULT_DATABASE_PATH, parse_asof


FACTOR_FIELDS = (
    "momentum_12_1",
    "annualized_volatility_63d",
    "beta_63d",
    "market_cap_usd",
    "book_to_market",
)
NEW_YORK = ZoneInfo("America/New_York")
Severity = Literal["warning", "error"]
Status = Literal["PASS", "WARN", "FAIL"]


@dataclass(frozen=True)
class ValidationConfig:
    min_completeness_pct: float = 90.0
    max_price_age_days: int = 7
    max_fundamental_age_days: int = 150

    def __post_init__(self) -> None:
        if not 0 <= self.min_completeness_pct <= 100:
            raise ValueError("min_completeness_pct must be between 0 and 100")
        for field in ("max_price_age_days", "max_fundamental_age_days"):
            value = getattr(self, field)
            if type(value) is not int or value < 0:
                raise ValueError(f"{field} must be a nonnegative integer")


@dataclass(frozen=True)
class ValidationIssue:
    rule_id: str
    severity: Severity
    security_id: str | None
    field: str
    message: str


@dataclass(frozen=True)
class CompletenessMetric:
    present_count: int
    missing_count: int
    completeness_pct: float | None
    missing_pct: float | None


@dataclass(frozen=True)
class FreshnessMetric:
    measured_count: int
    max_age_days: int | None
    stale_count: int


@dataclass(frozen=True)
class ValidationReport:
    status: Status
    cutoff: datetime
    row_count: int
    completeness: dict[str, CompletenessMetric]
    freshness: dict[str, FreshnessMetric]
    issue_counts: dict[Severity, int]
    issues: tuple[ValidationIssue, ...]

    def to_json(self) -> str:
        payload = asdict(self)
        payload["cutoff"] = self.cutoff.isoformat()
        return json.dumps(payload, indent=2, sort_keys=True, allow_nan=False)


def _utc_instant(value: datetime) -> datetime | None:
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(timezone.utc)
    return None


def _nonblank(value: str | None) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _factor_value_error(field: str, value: Decimal | float | int) -> str | None:
    if isinstance(value, Decimal):
        finite = value.is_finite()
    elif isinstance(value, float):
        finite = isfinite(value)
    else:
        finite = type(value) is int
    if not finite:
        return f"Expected a finite numeric value, got {value}."
    if field in ("market_cap_usd", "book_to_market") and value <= 0:
        return f"Expected a positive value, got {value}."
    if field == "annualized_volatility_63d" and value < 0:
        return f"Expected a nonnegative value, got {value}."
    if field == "momentum_12_1" and value <= -1:
        return f"Expected a return greater than -1, got {value}."
    return None


def _validate_lineage(row: UnifiedFactorRow, security_id: str | None, issues: list[ValidationIssue]) -> None:
    if row.book_to_market is not None and row.market_cap_usd is None:
        issues.append(ValidationIssue(
            "missing_market_cap", "error", security_id, "book_to_market",
            "Book-to-market requires a market capitalization.",
        ))
    if row.factor_date is not None and not _nonblank(row.price_source_record_id):
        issues.append(ValidationIssue(
            "missing_lineage", "error", security_id, "price_source_record_id",
            "The selected price requires a source record ID.",
        ))
    has_fundamentals = any(
        value is not None for value in (row.fiscal_period_end, row.market_cap_usd, row.book_to_market)
    )
    if has_fundamentals and not _nonblank(row.fundamental_source_record_id):
        issues.append(ValidationIssue(
            "missing_lineage", "error", security_id, "fundamental_source_record_id",
            "The selected fundamentals require a source record ID.",
        ))


def _dated_input_ages(
    row: UnifiedFactorRow,
    security_id: str | None,
    market_date: date | None,
    issues: list[ValidationIssue],
) -> dict[str, int]:
    ages = {}
    factor_date = row.factor_date
    fiscal_period = row.fiscal_period_end
    valid_factor_date = type(factor_date) is date
    if not valid_factor_date:
        issues.append(ValidationIssue(
            "invalid_factor_date", "error", security_id, "factor_date", "Expected a calendar date.",
        ))
    elif market_date is not None:
        if factor_date > market_date:
            issues.append(ValidationIssue(
                "future_factor_date", "error", security_id, "factor_date",
                f"Factor date {factor_date} is after the New York cutoff date {market_date}.",
            ))
        else:
            ages["factor_date"] = (market_date - factor_date).days

    if fiscal_period is None:
        return ages
    if type(fiscal_period) is not date:
        issues.append(ValidationIssue(
            "invalid_fiscal_period", "error", security_id, "fiscal_period_end",
            "Expected a calendar date for the fiscal period end.",
        ))
    elif valid_factor_date and fiscal_period > factor_date:
        issues.append(ValidationIssue(
            "fiscal_period_after_factor_date", "error", security_id, "fiscal_period_end",
            f"Fiscal period end {fiscal_period} is after the factor date {factor_date}.",
        ))
    elif market_date is not None and fiscal_period <= market_date:
        ages["fiscal_period_end"] = (market_date - fiscal_period).days
    return ages


def validate_factor_dataset(
    rows: Sequence[UnifiedFactorRow],
    asof: datetime,
    config: ValidationConfig | None = None,
) -> ValidationReport:
    cutoff = _utc_instant(asof)
    if cutoff is None:
        raise ValueError("The requested as-of timestamp requires an explicit UTC offset")
    thresholds = config if config is not None else ValidationConfig()
    age_limits = {
        "factor_date": thresholds.max_price_age_days,
        "fiscal_period_end": thresholds.max_fundamental_age_days,
    }
    ages = {field: [] for field in age_limits}
    missing_counts = dict.fromkeys(FACTOR_FIELDS, 0)
    seen: set[tuple[str, datetime]] = set()
    duplicates: set[tuple[str, datetime]] = set()
    issues: list[ValidationIssue] = []

    for row in rows:
        security_id = row.security_id if _nonblank(row.security_id) else None
        if security_id is None:
            issues.append(ValidationIssue(
                "blank_security_id", "error", None, "security_id",
                "A nonblank security ID is required.",
            ))

        row_cutoff = _utc_instant(row.asof_cutoff)
        if row_cutoff is None:
            issues.append(ValidationIssue(
                "invalid_asof_cutoff", "error", security_id, "asof_cutoff",
                "The row cutoff requires an explicit UTC offset.",
            ))
        elif row_cutoff != cutoff:
            issues.append(ValidationIssue(
                "cutoff_mismatch", "error", security_id, "asof_cutoff",
                f"Row cutoff {row_cutoff.isoformat()} differs from the requested cutoff {cutoff.isoformat()}.",
            ))
        if security_id is not None and row_cutoff is not None:
            key = (security_id, row_cutoff)
            if key in seen:
                duplicates.add(key)
            seen.add(key)

        for field in FACTOR_FIELDS:
            value = getattr(row, field)
            if value is None:
                missing_counts[field] += 1
            else:
                message = _factor_value_error(field, value)
                if message is not None:
                    issues.append(ValidationIssue("invalid_factor_value", "error", security_id, field, message))
        _validate_lineage(row, security_id, issues)

        market_date = row_cutoff.astimezone(NEW_YORK).date() if row_cutoff is not None else None
        for field, age in _dated_input_ages(row, security_id, market_date, issues).items():
            ages[field].append(age)
            limit = age_limits[field]
            if age > limit:
                issues.append(ValidationIssue(
                    "stale_input", "warning", security_id, field,
                    f"The input is {age} calendar days old and exceeds the {limit}-day limit.",
                ))

    for security_id, row_cutoff in duplicates:
        issues.append(ValidationIssue(
            "duplicate_security_cutoff", "error", security_id, "security_id",
            f"Multiple rows share the cutoff {row_cutoff.isoformat()} for this security.",
        ))

    row_count = len(rows)
    if row_count == 0:
        issues.append(ValidationIssue(
            "empty_snapshot", "warning", None, "dataset",
            "No eligible securities at this cutoff. Check when the canonical data was published.",
        ))
    completeness = {}
    for field, missing in missing_counts.items():
        present = row_count - missing
        completeness_pct = present * 100 / row_count if row_count else None
        completeness[field] = CompletenessMetric(
            present, missing, completeness_pct, missing * 100 / row_count if row_count else None
        )
        if completeness_pct is not None and completeness_pct < thresholds.min_completeness_pct:
            issues.append(ValidationIssue(
                "low_completeness", "warning", None, field,
                f"{missing} of {row_count} rows are missing this factor. "
                f"Completeness is {completeness_pct:.6g}% with a {thresholds.min_completeness_pct:g}% warning threshold.",
            ))

    freshness = {
        field: FreshnessMetric(
            measured_count=len(values),
            max_age_days=max(values, default=None),
            stale_count=sum(age > age_limits[field] for age in values),
        )
        for field, values in ages.items()
    }
    issue_counts: dict[Severity, int] = {"error": 0, "warning": 0}
    for issue in issues:
        issue_counts[issue.severity] += 1
    status: Status = "PASS"
    if issue_counts["error"]:
        status = "FAIL"
    elif issue_counts["warning"]:
        status = "WARN"
    issues.sort(key=lambda issue: (issue.severity, issue.security_id or "", issue.field, issue.rule_id, issue.message))
    return ValidationReport(status, cutoff, row_count, completeness, freshness, issue_counts, tuple(issues))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE_PATH, help="DuckDB database path")
    parser.add_argument("--asof", type=parse_asof, required=True, help="ISO-8601 cutoff with a UTC offset")
    parser.add_argument("--format", choices=("json",), default="json", help="Report output format")
    args = parser.parse_args()
    try:
        report = validate_factor_dataset(build_factor_dataset(args.database, args.asof), args.asof)
    except (ValueError, duckdb.Error) as error:
        parser.exit(1, f"{error}\n")

    print(report.to_json())
    sys.exit(1 if report.status == "FAIL" else 0)
