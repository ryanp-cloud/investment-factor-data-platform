import csv
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from io import StringIO
from itertools import pairwise
from math import isfinite, sqrt
from pathlib import Path
from statistics import stdev

import duckdb
import pytest

from src.compute_volatility import compute_volatility
from src.ingest_bloomberg_prices import SECURITY_MASTER_PATH, ingest_bloomberg_prices
from src.publish_canonical_prices import ASOF_QUERY_PATH, SCHEMA_PATH, publish_canonical_prices


FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
FIRST_SECURITY = "US-EQ-0001"
OBSERVATION_START = date(2024, 1, 2)
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "compute_volatility.py"


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("volatility-published-prices") / "prices.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert publish_canonical_prices(path, FULL_CUTOFF) == 26_100
    return path


@pytest.fixture(scope="module")
def controlled_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("volatility-controlled-prices") / "prices.duckdb"
    series = {
        "SEC-EXACT": [100] * 63 + [125],
        "SEC-FLAT": [37] * 64,
        "SEC-LONG": [10] + [100] * 62 + [125, 100],
        "SEC-SHORT": [100] * 62 + [125],
        "SEC-SINGLE": [100],
    }
    with duckdb.connect(str(path)) as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        database.executemany(
            "INSERT INTO canonical_daily_prices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    security_id,
                    OBSERVATION_START + timedelta(days=2 * index),
                    FULL_CUTOFF,
                    10,
                    adjusted_close,
                    "USD",
                    "bloomberg",
                    f"{security_id}-{index}",
                    FULL_CUTOFF,
                )
                for security_id, prices in series.items()
                for index, adjusted_close in enumerate(prices)
            ],
        )
    return path


def latest_adjusted_prices(path, cutoff):
    asof_query = ASOF_QUERY_PATH.read_text(encoding="utf-8").rstrip().removesuffix(";")
    with duckdb.connect(str(path), read_only=True) as database:
        rows = database.execute(
            f"""
            SELECT trade_date, adjusted_close_price
            FROM ({asof_query})
            WHERE security_id = $security_id
            ORDER BY trade_date DESC
            LIMIT 64
            """,
            {"cutoff": cutoff, "security_id": FIRST_SECURITY},
        ).fetchall()
    return list(reversed(rows))


def sample_volatility(prices):
    return stdev(float(current / previous - 1) for previous, current in pairwise(prices))


def create_unconstrained_prices(database, count):
    # Exercise the query's safeguards independently of the canonical schema checks.
    database.execute(
        """
        CREATE TABLE canonical_daily_prices AS
        SELECT
            'SEC-EDGE' AS security_id,
            $start::DATE + observation::INTEGER AS trade_date,
            100::DECIMAL(18,6) AS adjusted_close_price,
            $baseline::TIMESTAMPTZ AS asof_timestamp,
            $baseline::TIMESTAMPTZ AS available_at
        FROM range($count) AS history(observation)
        """,
        {"start": OBSERVATION_START, "baseline": FULL_CUTOFF - timedelta(days=1), "count": count},
    )


def test_uses_simple_adjusted_returns_and_sample_standard_deviation(controlled_database):
    rows = {row.security_id: row for row in compute_volatility(controlled_database, FULL_CUTOFF)}
    row = rows["SEC-EXACT"]

    # For 62 zeros and one 25% return, the sample standard deviation is 0.25 / sqrt(63).
    assert row.observation_count == 63
    assert row.factor_date == OBSERVATION_START + timedelta(days=2 * 63)
    assert row.daily_volatility == pytest.approx(0.25 / sqrt(63))
    assert row.annualized_volatility_63d == pytest.approx(0.5)
    assert row.asof_cutoff == FULL_CUTOFF


def test_requires_64_prices_and_retains_securities_with_short_history(controlled_database):
    rows = {row.security_id: row for row in compute_volatility(controlled_database, FULL_CUTOFF)}

    assert rows["SEC-EXACT"].observation_count == 63
    assert rows["SEC-EXACT"].annualized_volatility_63d is not None
    assert rows["SEC-SHORT"].observation_count == 62
    assert rows["SEC-SHORT"].daily_volatility is None
    assert rows["SEC-SHORT"].annualized_volatility_63d is None
    assert rows["SEC-SINGLE"].observation_count == 0
    assert rows["SEC-SINGLE"].daily_volatility is None
    assert rows["SEC-SINGLE"].annualized_volatility_63d is None


def test_latest_63_returns_are_calculated_independently_per_security(controlled_database):
    results = compute_volatility(controlled_database, FULL_CUTOFF)
    rows = {row.security_id: row for row in results}
    rolling = rows["SEC-LONG"]
    # The earliest return was 900%. Only the later +25%, -20%, and 61 zero returns are in the window.
    expected_daily = stdev([0.0] * 61 + [0.25, -0.2])

    assert list(rows) == sorted(rows)
    assert rolling.factor_date == OBSERVATION_START + timedelta(days=2 * 64)
    assert rolling.observation_count == 63
    assert rolling.daily_volatility == pytest.approx(expected_daily)
    assert rolling.annualized_volatility_63d == pytest.approx(expected_daily * sqrt(252))
    assert rows["SEC-EXACT"].factor_date < rolling.factor_date
    assert rows["SEC-EXACT"].annualized_volatility_63d == pytest.approx(0.5)


def test_constant_returns_have_zero_volatility(controlled_database):
    row = next(row for row in compute_volatility(controlled_database, FULL_CUTOFF) if row.security_id == "SEC-FLAT")

    assert row.observation_count == 63
    assert row.daily_volatility == 0
    assert row.annualized_volatility_63d == 0


def test_missing_returns_in_latest_window_do_not_pull_in_older_returns(tmp_path):
    path = tmp_path / "missing-observations.duckdb"
    with duckdb.connect(str(path)) as database:
        create_unconstrained_prices(database, 70)
        database.execute(
            "UPDATE canonical_daily_prices SET adjusted_close_price = NULL WHERE trade_date = ?",
            [OBSERVATION_START + timedelta(days=60)],
        )

    row, = compute_volatility(path, FULL_CUTOFF)
    assert row.factor_date == OBSERVATION_START + timedelta(days=69)
    assert row.observation_count == 61
    assert row.daily_volatility is None
    assert row.annualized_volatility_63d is None


def test_full_fixture_returns_volatility_for_all_50_securities(published_database):
    rows = compute_volatility(published_database, FULL_CUTOFF)
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_ids = sorted(row["security_id"] for row in csv.DictReader(source))

    assert len(rows) == 50
    assert [row.security_id for row in rows] == expected_ids
    assert all(row.observation_count == 63 for row in rows)
    assert all(
        row.annualized_volatility_63d is not None and isfinite(row.annualized_volatility_63d)
        for row in rows
    )
    reference = latest_adjusted_prices(published_database, FULL_CUTOFF)
    assert len(reference) == 64
    assert reference[0][0] == date(2025, 10, 3)
    assert reference[-1][0] == date(2025, 12, 31)
    first = rows[0]
    assert first.security_id == FIRST_SECURITY
    assert first.factor_date == reference[-1][0]
    assert first.annualized_volatility_63d == pytest.approx(0.3568755201512714, abs=1e-12, rel=0)
    assert first.daily_volatility == pytest.approx(sample_volatility([price for _, price in reference]))


def test_later_canonical_revisions_do_not_change_earlier_results(tmp_path, published_database):
    path = tmp_path / "revised-prices.duckdb"
    shutil.copyfile(published_database, path)
    original = compute_volatility(path, FULL_CUTOFF)
    reference = latest_adjusted_prices(path, FULL_CUTOFF)
    release = FULL_CUTOFF + timedelta(hours=18)
    revision_cutoff = release + timedelta(hours=1)
    changes = {date(2025, 12, 2): Decimal("153.25"), date(2025, 12, 30): Decimal("180.50")}
    with duckdb.connect(str(path)) as database:
        database.executemany(
            """
            UPDATE stg_bloomberg_prices
            SET adjusted_close_price = ?, source_record_id = ?, available_at = ?
            WHERE security_id = ? AND trade_date = ?
            """,
            [
                (price, f"volatility-correction-{day}", release, FIRST_SECURITY, day)
                for day, price in changes.items()
            ],
        )
    assert publish_canonical_prices(path, revision_cutoff) == 2

    assert compute_volatility(path, FULL_CUTOFF) == original
    assert compute_volatility(path, release)[0][:-1] == original[0][:-1]
    revised = compute_volatility(path, revision_cutoff)[0]
    expected_daily = sample_volatility([changes.get(day, price) for day, price in reference])
    assert revised.factor_date == original[0].factor_date
    assert revised.observation_count == 63
    assert revised.daily_volatility == pytest.approx(expected_daily)
    assert revised.annualized_volatility_63d == pytest.approx(expected_daily * sqrt(252))


def test_future_source_availability_cannot_change_the_current_window(tmp_path):
    path = tmp_path / "source-availability.duckdb"
    later_availability = FULL_CUTOFF + timedelta(hours=1)
    with duckdb.connect(str(path)) as database:
        create_unconstrained_prices(database, 64)
        database.execute(
            "INSERT INTO canonical_daily_prices VALUES ('SEC-EDGE', ?, 125, ?, ?)",
            [OBSERVATION_START + timedelta(days=63), FULL_CUTOFF, later_availability],
        )

    before, = compute_volatility(path, FULL_CUTOFF)
    after, = compute_volatility(path, later_availability)
    assert before.observation_count == after.observation_count == 63
    assert before.annualized_volatility_63d == 0
    assert after.annualized_volatility_63d == pytest.approx(0.5)


def test_cutoff_uses_the_timezone_offset(published_database):
    before = datetime.fromisoformat("2025-12-31T18:59:59.999999-05:00")
    equivalent = datetime.fromisoformat("2025-12-31T19:00:00-05:00")

    assert compute_volatility(published_database, before) == []
    assert compute_volatility(published_database, equivalent) == compute_volatility(published_database, FULL_CUTOFF)


def test_cli_writes_csv_without_modifying_database(published_database):
    before = published_database.read_bytes()
    command = [sys.executable, str(CLI_PATH), "--database", str(published_database)]
    result = subprocess.run(
        [*command, "--asof", "2025-12-31T19:00:00-05:00"],
        check=True,
        capture_output=True,
        text=True,
    )
    rows = list(csv.DictReader(StringIO(result.stdout)))

    assert len(rows) == 50
    assert tuple(rows[0]) == (
        "security_id",
        "factor_date",
        "observation_count",
        "daily_volatility",
        "annualized_volatility_63d",
        "asof_cutoff",
    )
    assert rows[0]["security_id"] == FIRST_SECURITY
    assert rows[0]["observation_count"] == "63"
    assert rows[0]["asof_cutoff"] == "2026-01-01T00:00:00+00:00"
    assert float(rows[0]["annualized_volatility_63d"]) == pytest.approx(0.3568755201512714)
    assert published_database.read_bytes() == before


def test_cli_requires_an_explicit_timezone_aware_cutoff(published_database):
    command = [sys.executable, str(CLI_PATH), "--database", str(published_database)]
    for arguments in ([], ["--asof", "2026-01-01T00:00:00"]):
        result = subprocess.run([*command, *arguments], capture_output=True, text=True)
        assert result.returncode == 2
        assert "--asof" in result.stderr
        assert result.stdout == ""


def test_read_only_query_does_not_create_a_missing_database(tmp_path):
    path = tmp_path / "missing.duckdb"
    with pytest.raises(duckdb.IOException, match="read-only"):
        compute_volatility(path, FULL_CUTOFF)
    assert not path.exists()
