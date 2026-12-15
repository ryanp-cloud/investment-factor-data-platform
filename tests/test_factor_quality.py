import json
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from src.build_factor_dataset import UnifiedFactorRow, build_factor_dataset
from src.ingest_bloomberg_prices import ingest_bloomberg_prices
from src.ingest_factset_fundamentals import ingest_factset_fundamentals
from src.publish_canonical_fundamentals import (
    SCHEMA_PATH as FUNDAMENTALS_SCHEMA_PATH,
    publish_canonical_fundamentals,
)
from src.publish_canonical_prices import SCHEMA_PATH as PRICE_SCHEMA_PATH, publish_canonical_prices
from src.validate_factor_dataset import (
    FACTOR_FIELDS,
    CompletenessMetric,
    FreshnessMetric,
    ValidationConfig,
    validate_factor_dataset,
)


FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
EQUIVALENT_CUTOFF = datetime.fromisoformat("2025-12-31T19:00:00-05:00")
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "validate_factor_dataset.py"
VALID_ROW = UnifiedFactorRow(
    security_id="US-EQ-0001",
    factor_date=date(2025, 12, 31),
    momentum_12_1=-0.1420289855072464,
    annualized_volatility_63d=0.35687552015127144,
    beta_63d=1.378016675400877,
    market_cap_usd=Decimal("79314726513.140000"),
    book_to_market=0.0834912600785798,
    fiscal_period_end=date(2025, 9, 30),
    price_source_record_id="SYNTH-BBG-0001-2025-12-31",
    fundamental_source_record_id="SYNTH-FDS-0001-2025-09-30",
    asof_cutoff=FULL_CUTOFF,
)


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("published-factor-quality") / "staging.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert ingest_factset_fundamentals(path) == 500
    assert publish_canonical_prices(path, FULL_CUTOFF) == 26_100
    assert publish_canonical_fundamentals(path, FULL_CUTOFF) == 450
    return path


def run_cli(database_path, *args):
    return subprocess.run(
        [sys.executable, str(CLI_PATH), "--database", str(database_path), *args],
        capture_output=True,
        text=True,
    )


def asof_args(cutoff):
    return ("--asof", cutoff.isoformat())


def test_full_dataset_passes_at_default_thresholds_and_preserves_decimal(published_database):
    rows = build_factor_dataset(published_database, FULL_CUTOFF)
    first = rows[0]
    report = validate_factor_dataset(rows, FULL_CUTOFF)

    assert report.status == "PASS"
    assert report.row_count == len(rows) == 50
    assert report.cutoff == FULL_CUTOFF
    assert report.issues == ()
    assert report.issue_counts == {"error": 0, "warning": 0}
    assert report.completeness == {field: CompletenessMetric(50, 0, 100.0, 0.0) for field in FACTOR_FIELDS}
    assert report.freshness == {
        "factor_date": FreshnessMetric(50, 0, 0),
        "fiscal_period_end": FreshnessMetric(50, 92, 0),
    }
    assert first.security_id == rows[0].security_id == "US-EQ-0001"
    assert rows[0].market_cap_usd.as_tuple() == Decimal("79314726513.140000").as_tuple()
    assert rows[0] == first


def test_duplicate_keys_compare_utc_instants():
    duplicate = VALID_ROW._replace(asof_cutoff=EQUIVALENT_CUTOFF)
    report = validate_factor_dataset([VALID_ROW, duplicate, duplicate], FULL_CUTOFF)

    assert report.status == "FAIL"
    assert report.issue_counts == {"error": 1, "warning": 0}
    issue, = report.issues
    assert issue.rule_id == "duplicate_security_cutoff"
    assert issue.security_id == VALID_ROW.security_id


@pytest.mark.parametrize("security_id", [None, "", " \t"])
def test_missing_or_blank_security_id_fails(security_id):
    report = validate_factor_dataset([VALID_ROW._replace(security_id=security_id)], FULL_CUTOFF)

    assert report.status == "FAIL"
    issue, = report.issues
    assert (issue.rule_id, issue.field, issue.security_id) == ("blank_security_id", "security_id", None)


def test_missing_factors_are_measured_against_configured_threshold():
    missing_fundamentals = {
        "market_cap_usd": None,
        "book_to_market": None,
        "fiscal_period_end": None,
        "fundamental_source_record_id": None,
    }
    rows = [
        VALID_ROW,
        VALID_ROW._replace(security_id="SEC-B", momentum_12_1=None),
        VALID_ROW._replace(
            security_id="SEC-C", momentum_12_1=None, annualized_volatility_63d=None, **missing_fundamentals
        ),
        VALID_ROW._replace(security_id="SEC-D", beta_63d=None, **missing_fundamentals),
    ]
    report = validate_factor_dataset(rows, FULL_CUTOFF)

    assert report.status == "WARN"
    assert report.issue_counts == {"warning": 5, "error": 0}
    assert {issue.rule_id for issue in report.issues} == {"low_completeness"}
    assert report.completeness == {
        "momentum_12_1": CompletenessMetric(2, 2, 50.0, 50.0),
        "annualized_volatility_63d": CompletenessMetric(3, 1, 75.0, 25.0),
        "beta_63d": CompletenessMetric(3, 1, 75.0, 25.0),
        "market_cap_usd": CompletenessMetric(2, 2, 50.0, 50.0),
        "book_to_market": CompletenessMetric(2, 2, 50.0, 50.0),
    }
    assert report.freshness["fiscal_period_end"] == FreshnessMetric(2, 92, 0)
    assert validate_factor_dataset(rows, FULL_CUTOFF, ValidationConfig(min_completeness_pct=50)).status == "PASS"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("market_cap_usd", Decimal("0")),
        ("market_cap_usd", Decimal("-0.000001")),
        ("market_cap_usd", Decimal("Infinity")),
        ("market_cap_usd", Decimal("sNaN")),
        ("book_to_market", 0.0),
        ("book_to_market", -0.01),
        ("book_to_market", float("inf")),
        ("annualized_volatility_63d", -0.01),
        ("annualized_volatility_63d", float("nan")),
        ("momentum_12_1", -1.0),
        ("momentum_12_1", -1.5),
        ("momentum_12_1", float("inf")),
        ("beta_63d", float("-inf")),
        ("beta_63d", float("nan")),
    ],
)
def test_invalid_present_values_fail_without_counting_as_missing(field, value):
    report = validate_factor_dataset([VALID_ROW._replace(**{field: value})], FULL_CUTOFF)

    assert report.status == "FAIL"
    issue, = report.issues
    assert (issue.rule_id, issue.field) == ("invalid_factor_value", field)
    assert report.completeness[field] == CompletenessMetric(1, 0, 100.0, 0.0)


def test_negative_beta_zero_volatility_and_precise_finite_decimals_are_valid():
    for amount in (Decimal("1e-1000"), Decimal("1e1000")):
        row = VALID_ROW._replace(beta_63d=-2.0, annualized_volatility_63d=0.0, market_cap_usd=amount)
        assert validate_factor_dataset([row], FULL_CUTOFF).status == "PASS"
        assert row.market_cap_usd.as_tuple() == amount.as_tuple()


def test_book_to_market_requires_market_cap():
    report = validate_factor_dataset([VALID_ROW._replace(market_cap_usd=None)], FULL_CUTOFF)

    assert report.status == "FAIL"
    assert report.issue_counts == {"error": 1, "warning": 1}
    assert "missing_market_cap" in {issue.rule_id for issue in report.issues}


def test_cutoffs_accept_equivalent_offsets_and_detect_different_instants():
    assert validate_factor_dataset([VALID_ROW], EQUIVALENT_CUTOFF).status == "PASS"
    later = VALID_ROW._replace(asof_cutoff=FULL_CUTOFF + timedelta(microseconds=1))
    report = validate_factor_dataset([VALID_ROW, later], FULL_CUTOFF)

    assert report.status == "FAIL"
    issue, = report.issues
    assert (issue.rule_id, issue.field) == ("cutoff_mismatch", "asof_cutoff")


def test_naive_cutoffs_are_invalid():
    naive = FULL_CUTOFF.replace(tzinfo=None)
    with pytest.raises(ValueError, match="explicit UTC offset"):
        validate_factor_dataset([VALID_ROW], naive)

    report = validate_factor_dataset([VALID_ROW._replace(asof_cutoff=naive)], FULL_CUTOFF)
    assert report.status == "FAIL"
    assert report.issues[0].rule_id == "invalid_asof_cutoff"


def test_future_factor_date_is_checked_in_new_york():
    report = validate_factor_dataset([VALID_ROW._replace(factor_date=date(2026, 1, 1))], FULL_CUTOFF)

    assert report.status == "FAIL"
    issue, = report.issues
    assert issue.rule_id == "future_factor_date"
    assert "New York cutoff date 2025-12-31" in issue.message
    assert report.freshness["factor_date"] == FreshnessMetric(0, None, 0)


def test_fiscal_period_cannot_be_after_the_factor_date():
    row = VALID_ROW._replace(fiscal_period_end=date(2025, 12, 31), factor_date=date(2025, 12, 30))
    report = validate_factor_dataset([row], FULL_CUTOFF)

    assert report.status == "FAIL"
    assert report.issues[0].rule_id == "fiscal_period_after_factor_date"
    assert validate_factor_dataset([row._replace(fiscal_period_end=row.factor_date)], FULL_CUTOFF).status == "PASS"


def test_missing_lineage_for_present_sources_is_a_failure():
    row = VALID_ROW._replace(price_source_record_id=" ", fundamental_source_record_id=None)
    report = validate_factor_dataset([row], FULL_CUTOFF)

    assert report.status == "FAIL"
    assert {(issue.rule_id, issue.field) for issue in report.issues} == {
        ("missing_lineage", "price_source_record_id"),
        ("missing_lineage", "fundamental_source_record_id"),
    }


def test_freshness_limits_warn_based_on_calendar_age_in_new_york():
    row = VALID_ROW._replace(factor_date=date(2025, 12, 26))
    strict = ValidationConfig(max_price_age_days=4, max_fundamental_age_days=91)
    report = validate_factor_dataset([row], FULL_CUTOFF, strict)

    assert report.status == "WARN"
    assert {issue.field for issue in report.issues} == {"factor_date", "fiscal_period_end"}
    assert report.freshness == {
        "factor_date": FreshnessMetric(1, 5, 1),
        "fiscal_period_end": FreshnessMetric(1, 92, 1),
    }
    at_limits = ValidationConfig(max_price_age_days=5, max_fundamental_age_days=92)
    assert validate_factor_dataset([row], FULL_CUTOFF, at_limits).status == "PASS"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("min_completeness_pct", -1),
        ("min_completeness_pct", 101),
        ("max_price_age_days", -1),
        ("max_fundamental_age_days", 1.5),
    ],
)
def test_invalid_thresholds_are_rejected(field, value):
    with pytest.raises(ValueError, match=field):
        ValidationConfig(**{field: value})


def test_empty_snapshot_warns_with_undefined_completeness():
    report = validate_factor_dataset([], FULL_CUTOFF)

    assert report.status == "WARN"
    assert report.row_count == 0
    assert report.issues[0].rule_id == "empty_snapshot"
    assert report.completeness == {field: CompletenessMetric(0, 0, None, None) for field in FACTOR_FIELDS}
    assert report.freshness == {
        "factor_date": FreshnessMetric(0, None, 0),
        "fiscal_period_end": FreshnessMetric(0, None, 0),
    }


def test_json_is_deterministic_across_row_order_and_offset_representations():
    rows = [
        VALID_ROW,
        VALID_ROW._replace(asof_cutoff=EQUIVALENT_CUTOFF, momentum_12_1=None),
        VALID_ROW._replace(security_id="SEC-STALE", factor_date=date(2025, 12, 1)),
    ]
    first = validate_factor_dataset(rows, FULL_CUTOFF).to_json()
    reversed_rows = validate_factor_dataset(list(reversed(rows)), EQUIVALENT_CUTOFF).to_json()

    assert first == reversed_rows
    assert json.loads(first)["cutoff"] == "2026-01-01T00:00:00+00:00"


def test_cli_pass_json_is_deterministic_and_database_is_read_only(published_database):
    original = published_database.read_bytes()
    first = run_cli(published_database, *asof_args(FULL_CUTOFF))
    equivalent = run_cli(published_database, *asof_args(EQUIVALENT_CUTOFF), "--format", "json")
    assert first.returncode == equivalent.returncode == 0
    assert first.stdout == equivalent.stdout
    assert first.stderr == equivalent.stderr == ""

    report = json.loads(first.stdout)
    assert report["status"] == "PASS"
    assert report["row_count"] == 50
    assert report["completeness"]["market_cap_usd"]["completeness_pct"] == 100.0
    assert published_database.read_bytes() == original


def test_cli_warn_for_empty_historical_cutoff_exits_zero(published_database):
    result = run_cli(published_database, *asof_args(FULL_CUTOFF - timedelta(microseconds=1)))

    assert result.returncode == 0
    assert result.stderr == ""
    report = json.loads(result.stdout)
    assert report["status"] == "WARN"
    assert report["row_count"] == 0
    assert report["completeness"]["momentum_12_1"]["completeness_pct"] is None


def test_cli_fails_with_structured_json_for_a_future_factor_date(tmp_path):
    path = tmp_path / "future-price.duckdb"
    with duckdb.connect(str(path)) as database:
        database.execute(PRICE_SCHEMA_PATH.read_text(encoding="utf-8"))
        database.execute(FUNDAMENTALS_SCHEMA_PATH.read_text(encoding="utf-8"))
        database.execute(
            """
            INSERT INTO canonical_daily_prices
            VALUES ('US-EQ-0001', ?, ?, 10, 10, 'USD', 'bloomberg', 'future-price', ?)
            """,
            [date(2026, 1, 1), FULL_CUTOFF, FULL_CUTOFF],
        )
    result = run_cli(path, *asof_args(FULL_CUTOFF))

    assert result.returncode == 1
    assert result.stderr == ""
    report = json.loads(result.stdout)
    assert report["status"] == "FAIL"
    assert any(issue["rule_id"] == "future_factor_date" for issue in report["issues"])


def test_cli_operational_errors_stay_on_stderr_and_do_not_create_a_database(tmp_path):
    path = tmp_path / "missing.duckdb"
    result = run_cli(path, *asof_args(FULL_CUTOFF))

    assert result.returncode == 1
    assert result.stdout == ""
    assert "read-only" in result.stderr
    assert not path.exists()


def test_cli_requires_an_explicit_timezone_aware_cutoff(tmp_path):
    path = tmp_path / "missing.duckdb"
    for args in ((), ("--asof", "2026-01-01T00:00:00")):
        result = run_cli(path, *args)
        assert result.returncode == 2
        assert "--asof" in result.stderr
        assert result.stdout == ""
