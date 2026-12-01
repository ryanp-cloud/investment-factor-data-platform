import csv
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from src.generate_market_prices import OUTPUT_PATH, SECURITY_MASTER_PATH, write_market_prices


@pytest.fixture(scope="module")
def generated_csv(tmp_path_factory):
    path = tmp_path_factory.mktemp("market-prices") / "bloomberg_prices.csv"
    write_market_prices(path)
    return path


@pytest.fixture(scope="module")
def observations(generated_csv):
    with generated_csv.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def test_observations_map_to_all_security_master_ids(observations):
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        master_ids = {row["bloomberg_id"] for row in csv.DictReader(source)}

    assert len(master_ids) == 50
    assert {row["bloomberg_id"] for row in observations} == master_ids


def test_vendor_date_observations_and_source_records_are_unique(observations):
    vendor_dates = {(row["bloomberg_id"], row["trade_date"]) for row in observations}
    source_record_ids = {row["source_record_id"] for row in observations}

    assert len(vendor_dates) == len(observations)
    assert len(source_record_ids) == len(observations)
    assert all(source_record_ids)


def test_price_and_volume_fields(observations):
    assert tuple(observations[0]) == (
        "source_record_id",
        "bloomberg_id",
        "trade_date",
        "close_price",
        "adjusted_close_price",
        "volume",
        "currency",
        "available_at",
    )

    for row in observations:
        close_price = Decimal(row["close_price"])
        assert close_price > 0
        assert Decimal(row["adjusted_close_price"]) == close_price
        assert int(row["volume"]) > 0
        assert row["currency"] == "USD"


def test_weekday_date_coverage_for_each_security(observations):
    start = date(2024, 1, 2)
    end = date(2025, 12, 31)
    expected_dates = {
        date.fromordinal(day)
        for day in range(start.toordinal(), end.toordinal() + 1)
        if date.fromordinal(day).weekday() < 5
    }
    dates_by_security = defaultdict(set)
    for row in observations:
        dates_by_security[row["bloomberg_id"]].add(date.fromisoformat(row["trade_date"]))

    assert len(expected_dates) == 522
    assert len(observations) == 26_100
    assert all(dates == expected_dates for dates in dates_by_security.values())


def test_availability_is_utc_after_market_close(observations):
    new_york = ZoneInfo("America/New_York")
    for row in observations:
        available_at = datetime.fromisoformat(row["available_at"])
        assert available_at.utcoffset() == timedelta(0)
        local_availability = available_at.astimezone(new_york)
        assert local_availability.date().isoformat() == row["trade_date"]
        assert local_availability.time() == time(16, 15)


def test_export_is_reproducible(generated_csv, tmp_path):
    second = tmp_path / "bloomberg_prices.csv"
    write_market_prices(second)

    assert generated_csv.read_bytes() == second.read_bytes()
    assert generated_csv.read_text(encoding="utf-8") == OUTPUT_PATH.read_text(encoding="utf-8")
