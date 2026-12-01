import csv
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from src.generate_fundamentals import OUTPUT_PATH, SECURITY_MASTER_PATH, write_fundamentals


@pytest.fixture(scope="module")
def generated_csv(tmp_path_factory):
    path = tmp_path_factory.mktemp("fundamentals") / "factset_fundamentals.csv"
    write_fundamentals(path)
    return path


@pytest.fixture(scope="module")
def observations(generated_csv):
    with generated_csv.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def test_observations_map_to_all_security_master_ids(observations):
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        master_ids = {row["factset_id"] for row in csv.DictReader(source)}

    assert len(master_ids) == 50
    assert {row["factset_id"] for row in observations} == master_ids


def test_observation_count_and_quarter_coverage(observations):
    expected_periods = {
        "2023-09-30", "2023-12-31",
        "2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31",
        "2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31",
    }
    periods_by_security = defaultdict(set)
    for row in observations:
        periods_by_security[row["factset_id"]].add(row["fiscal_period_end"])

    assert len(observations) == 500
    assert len(periods_by_security) == 50
    assert all(periods == expected_periods for periods in periods_by_security.values())


def test_security_quarter_records_and_source_record_ids_are_unique(observations):
    vendor_quarters = {(row["factset_id"], row["fiscal_period_end"]) for row in observations}
    source_record_ids = {row["source_record_id"] for row in observations}

    assert len(vendor_quarters) == len(observations)
    assert len(source_record_ids) == len(observations)
    assert all(source_record_ids)


def test_financial_fields_are_positive_and_evolve(observations):
    assert tuple(observations[0]) == (
        "source_record_id",
        "factset_id",
        "fiscal_period_end",
        "book_equity_usd",
        "shares_outstanding",
        "currency",
        "available_at",
    )

    equity_by_security = defaultdict(set)
    shares_by_security = defaultdict(set)
    for row in observations:
        equity = Decimal(row["book_equity_usd"])
        shares = int(row["shares_outstanding"])
        assert equity.is_finite() and equity > 0
        assert shares > 0
        assert row["currency"] == "USD"
        equity_by_security[row["factset_id"]].add(equity)
        shares_by_security[row["factset_id"]].add(shares)

    assert all(len(values) > 1 for values in equity_by_security.values())
    assert all(len(values) > 1 for values in shares_by_security.values())


def test_availability_is_45_calendar_days_after_quarter_end_at_21_utc(observations):
    for row in observations:
        fiscal_period_end = date.fromisoformat(row["fiscal_period_end"])
        available_at = datetime.fromisoformat(row["available_at"])
        assert available_at.utcoffset() == timedelta(0)
        assert available_at.date() == fiscal_period_end + timedelta(days=45)
        assert available_at.time() == time(21)


def test_prior_quarter_is_available_at_start_of_2024(observations):
    cutoff = datetime(2024, 1, 2, 21, tzinfo=timezone.utc)
    published = [row for row in observations if datetime.fromisoformat(row["available_at"]) <= cutoff]

    assert len(published) == 50
    assert len({row["factset_id"] for row in published}) == 50
    assert {row["fiscal_period_end"] for row in published} == {"2023-09-30"}


def test_export_is_reproducible(generated_csv, tmp_path):
    second = tmp_path / "factset_fundamentals.csv"
    write_fundamentals(second)

    assert generated_csv.read_bytes() == second.read_bytes()
    assert generated_csv.read_text(encoding="utf-8") == OUTPUT_PATH.read_text(encoding="utf-8")
