import csv
from calendar import Calendar
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from itertools import pairwise
from statistics import fmean, pstdev
from zoneinfo import ZoneInfo

import pytest

from src.generate_risk_exposures import OUTPUT_PATH, SECURITY_MASTER_PATH, write_risk_exposures


FACTOR_FIELDS = ("size_exposure", "value_exposure", "momentum_exposure", "volatility_exposure")


@pytest.fixture(scope="module")
def generated_csv(tmp_path_factory):
    path = tmp_path_factory.mktemp("risk-exposures") / "barra_risk_exposures.csv"
    write_risk_exposures(path)
    return path


@pytest.fixture(scope="module")
def observations(generated_csv):
    with generated_csv.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def test_observations_map_to_all_security_master_ids(observations):
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        master_ids = {row["barra_id"] for row in csv.DictReader(source)}

    assert len(master_ids) == 50
    assert {row["barra_id"] for row in observations} == master_ids


def test_security_month_observations_and_source_record_ids_are_unique(observations):
    security_months = {(row["barra_id"], row["risk_date"][:7]) for row in observations}
    source_record_ids = {row["source_record_id"] for row in observations}

    assert len(observations) == 1_200
    assert len(security_months) == len(observations)
    assert len(source_record_ids) == len(observations)
    assert all(source_record_ids)


def test_every_security_has_the_last_weekday_of_each_month(observations):
    calendar = Calendar()
    expected_dates = {
        max(
            day
            for day in calendar.itermonthdates(year, month)
            if day.month == month and day.weekday() < 5
        )
        for year in (2024, 2025)
        for month in range(1, 13)
    }
    dates_by_security = defaultdict(set)
    for row in observations:
        dates_by_security[row["barra_id"]].add(date.fromisoformat(row["risk_date"]))

    assert len(dates_by_security) == 50
    assert all(dates == expected_dates for dates in dates_by_security.values())


def test_numeric_fields_are_valid_and_style_exposures_are_standardized(observations):
    assert tuple(observations[0]) == (
        "source_record_id",
        "barra_id",
        "risk_date",
        "market_beta",
        *FACTOR_FIELDS,
        "specific_risk_annualized",
        "available_at",
    )

    rows_by_date = defaultdict(list)
    for row in observations:
        beta = Decimal(row["market_beta"])
        specific_risk = Decimal(row["specific_risk_annualized"])
        assert beta.is_finite() and 0 < beta < 3
        assert specific_risk.is_finite() and 0 < specific_risk < 1
        rows_by_date[row["risk_date"]].append(row)

    for rows in rows_by_date.values():
        for field in FACTOR_FIELDS:
            values = [Decimal(row[field]) for row in rows]
            assert all(value.is_finite() and abs(value) < 4 for value in values)
            assert fmean(values) == pytest.approx(0, abs=1e-6)
            assert float(pstdev(values)) == pytest.approx(1, abs=1e-6)


def test_risk_profiles_evolve_smoothly(observations):
    rows_by_security = defaultdict(list)
    for row in observations:
        rows_by_security[row["barra_id"]].append(row)

    limits = {
        "market_beta": Decimal("0.08"),
        "specific_risk_annualized": Decimal("0.02"),
        **{field: Decimal("0.75") for field in FACTOR_FIELDS},
    }
    for rows in rows_by_security.values():
        rows.sort(key=lambda row: row["risk_date"])
        for field, limit in limits.items():
            values = [Decimal(row[field]) for row in rows]
            assert len(set(values)) > 1
            assert all(abs(current - previous) <= limit for previous, current in pairwise(values))


def test_availability_is_utc_at_1630_new_york_time(observations):
    new_york = ZoneInfo("America/New_York")
    utc_times = set()
    for row in observations:
        available_at = datetime.fromisoformat(row["available_at"])
        assert available_at.utcoffset() == timedelta(0)
        utc_times.add(available_at.time())
        local = available_at.astimezone(new_york)
        assert local.date().isoformat() == row["risk_date"]
        assert local.time() == time(16, 30)

    assert utc_times == {time(20, 30), time(21, 30)}


def test_export_is_reproducible(generated_csv, tmp_path):
    second = tmp_path / "barra_risk_exposures.csv"
    write_risk_exposures(second)

    assert generated_csv.read_bytes() == second.read_bytes()
    assert generated_csv.read_text(encoding="utf-8") == OUTPUT_PATH.read_text(encoding="utf-8")
