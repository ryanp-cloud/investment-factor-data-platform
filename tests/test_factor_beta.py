import csv
import shutil
import subprocess
import sys
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from io import StringIO
from math import isfinite
from pathlib import Path
from statistics import covariance, fmean, variance

import duckdb
import pytest

from src.compute_beta import compute_beta
from src.ingest_bloomberg_prices import SECURITY_MASTER_PATH, ingest_bloomberg_prices
from src.publish_canonical_prices import ASOF_QUERY_PATH, SCHEMA_PATH, publish_canonical_prices


FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
FIRST_SECURITY = "US-EQ-0001"
MEMBERS = tuple(f"US-EQ-{index:04d}" for index in range(1, 51))
OBSERVED_DATES = tuple(date(2024, 1, 2) + timedelta(days=2 * index) for index in range(65))
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "compute_beta.py"


def observed_cutoff(day):
    return datetime.combine(day, time(21, 30), tzinfo=timezone.utc)


def insert_prices(database, security_id, dates, adjusted_closes):
    database.executemany(
        "INSERT INTO canonical_daily_prices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                security_id,
                day,
                observed_cutoff(day),
                10,
                price,
                "USD",
                "bloomberg",
                f"{security_id}-{day}",
                observed_cutoff(day),
            )
            for day, price in zip(dates, adjusted_closes, strict=True)
        ],
    )


@pytest.fixture(scope="module")
def controlled_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("beta-controlled-prices") / "prices.duckdb"
    target = [50] + [100] * 62 + [150, 75]
    peers = [100] * 63 + [125, 100]
    with duckdb.connect(str(path)) as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        for security_id in MEMBERS:
            insert_prices(database, security_id, OBSERVED_DATES, target if security_id == FIRST_SECURITY else peers)
    return path


@pytest.fixture
def editable_database(tmp_path, controlled_database):
    path = tmp_path / "prices.duckdb"
    shutil.copyfile(controlled_database, path)
    return path


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("beta-published-prices") / "prices.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert publish_canonical_prices(path, FULL_CUTOFF) == 26_100
    return path


def daily_returns_from_canonical(path, cutoff):
    asof_query = ASOF_QUERY_PATH.read_text(encoding="utf-8").rstrip().removesuffix(";")
    with duckdb.connect(str(path), read_only=True) as database:
        prices = database.execute(
            f"""
            SELECT security_id, trade_date, adjusted_close_price
            FROM ({asof_query})
            ORDER BY security_id, trade_date
            """,
            {"cutoff": cutoff},
        ).fetchall()
    previous = {}
    returns = defaultdict(dict)
    for security_id, day, price in prices:
        day_returns = returns[day]
        if security_id in previous:
            day_returns[security_id] = float(price / previous[security_id] - 1)
        previous[security_id] = price
    return returns


def reference_beta(returns, days, security_id):
    stock = [returns[day][security_id] for day in days]
    benchmark = [fmean(returns[day][member] for member in MEMBERS) for day in days]
    return covariance(stock, benchmark) / variance(benchmark)


def test_beta_matches_sample_covariance_and_variance(controlled_database):
    rows = compute_beta(controlled_database, FULL_CUTOFF)
    # The target's 100% return on the first return date falls outside the latest window.
    target = [0.0] * 61 + [0.5, -0.5]
    peers = [0.0] * 61 + [0.25, -0.2]
    benchmark = [0.0] * 61 + [0.255, -0.206]
    benchmark_variance = variance(benchmark)

    assert [row.security_id for row in rows] == list(MEMBERS)
    assert all(row.benchmark_id == "SYNTH-EW-50" and row.paired_observation_count == 63 for row in rows)
    assert rows[0].factor_date == OBSERVED_DATES[-1]
    assert rows[0].beta_63d == pytest.approx(covariance(target, benchmark) / benchmark_variance)
    assert rows[1].beta_63d == pytest.approx(covariance(peers, benchmark) / benchmark_variance)


def test_beta_requires_63_paired_returns(controlled_database):
    shorter = compute_beta(controlled_database, observed_cutoff(OBSERVED_DATES[-3]))
    full = compute_beta(controlled_database, observed_cutoff(OBSERVED_DATES[-2]))

    assert len(shorter) == len(full) == 50
    assert all(row.paired_observation_count == 62 and row.beta_63d is None for row in shorter)
    assert all(row.paired_observation_count == 63 and row.beta_63d is not None for row in full)


def test_stock_returns_align_by_date_through_its_own_latest_session(editable_database):
    with duckdb.connect(str(editable_database)) as database:
        insert_prices(database, "US-EQ-0051", OBSERVED_DATES[:-1], [100] * 2 + [200] * 61 + [300])

    rows = compute_beta(editable_database, FULL_CUTOFF)
    extra = rows[-1]
    # On the extra stock's final date, the benchmark's last return is the +25.5% event.
    stock = [0.0, 1.0] + [0.0] * 60 + [0.5]
    benchmark = [0.02] + [0.0] * 61 + [0.255]

    assert len(rows) == 51
    assert extra.security_id == "US-EQ-0051"
    assert extra.factor_date == OBSERVED_DATES[-2]
    assert rows[0].factor_date == OBSERVED_DATES[-1]
    assert extra.paired_observation_count == 63
    assert extra.beta_63d == pytest.approx(covariance(stock, benchmark) / variance(benchmark))


def test_missing_constituent_stays_in_window_and_extra_stock_cannot_replace_it(editable_database):
    with duckdb.connect(str(editable_database)) as database:
        database.execute(
            "DELETE FROM canonical_daily_prices WHERE security_id = ? AND trade_date = ?",
            [MEMBERS[-1], OBSERVED_DATES[40]],
        )
        insert_prices(database, "US-EQ-0051", OBSERVED_DATES, [90] * len(OBSERVED_DATES))

    rows = compute_beta(editable_database, FULL_CUTOFF)

    assert [row.security_id for row in rows] == [*MEMBERS, "US-EQ-0051"]
    assert all(row.factor_date == OBSERVED_DATES[-1] for row in rows)
    assert all(row.paired_observation_count == 61 and row.beta_63d is None for row in rows)


def test_non_benchmark_stock_cannot_bridge_a_missing_market_session(editable_database):
    dates = OBSERVED_DATES[:40] + OBSERVED_DATES[41:]
    with duckdb.connect(str(editable_database)) as database:
        insert_prices(database, "US-EQ-0051", dates, [90] * 40 + [135] * (len(dates) - 40))

    rows = compute_beta(editable_database, FULL_CUTOFF)

    assert all(row.paired_observation_count == 63 and row.beta_63d is not None for row in rows[:-1])
    assert rows[-1].security_id == "US-EQ-0051"
    assert rows[-1].factor_date == OBSERVED_DATES[-1]
    assert rows[-1].paired_observation_count == 61
    assert rows[-1].beta_63d is None


def test_only_benchmark_constituents_define_market_sessions(controlled_database, editable_database):
    off_session_date = OBSERVED_DATES[40] + timedelta(days=1)
    with duckdb.connect(str(editable_database)) as database:
        insert_prices(database, "US-EQ-0051", [off_session_date], [90])

    rows = compute_beta(editable_database, FULL_CUTOFF)

    assert rows[:-1] == compute_beta(controlled_database, FULL_CUTOFF)
    assert rows[-1].security_id == "US-EQ-0051"
    assert rows[-1].factor_date == off_session_date
    assert rows[-1].paired_observation_count == 0
    assert rows[-1].beta_63d is None


def test_missing_latest_benchmark_stays_at_the_security_latest_date(editable_database):
    with duckdb.connect(str(editable_database)) as database:
        database.execute(
            "DELETE FROM canonical_daily_prices WHERE security_id = ? AND trade_date = ?",
            [MEMBERS[-1], OBSERVED_DATES[-1]],
        )

    rows = compute_beta(editable_database, FULL_CUTOFF)

    assert all(row.factor_date == OBSERVED_DATES[-1] for row in rows[:-1])
    assert all(row.paired_observation_count == 62 and row.beta_63d is None for row in rows[:-1])
    assert rows[-1].factor_date == OBSERVED_DATES[-2]
    assert rows[-1].paired_observation_count == 63
    assert rows[-1].beta_63d is not None


def test_zero_benchmark_variance_returns_null(editable_database):
    with duckdb.connect(str(editable_database)) as database:
        database.execute("UPDATE canonical_daily_prices SET adjusted_close_price = 100")

    rows = compute_beta(editable_database, FULL_CUTOFF)

    assert len(rows) == 50
    assert all(row.paired_observation_count == 63 and row.beta_63d is None for row in rows)


def test_future_source_availability_does_not_change_stock_or_benchmark(editable_database):
    original = compute_beta(editable_database, FULL_CUTOFF)
    available_later = FULL_CUTOFF + timedelta(hours=1)
    with duckdb.connect(str(editable_database)) as database:
        # Remove the schema constraint here to test the availability filter independently.
        database.execute("CREATE TABLE unconstrained_prices AS SELECT * FROM canonical_daily_prices")
        database.execute("DROP TABLE canonical_daily_prices")
        database.execute("ALTER TABLE unconstrained_prices RENAME TO canonical_daily_prices")
        database.execute(
            """
            INSERT INTO canonical_daily_prices
            SELECT * REPLACE (
                300 AS adjusted_close_price,
                ? AS asof_timestamp,
                ? AS available_at
            )
            FROM canonical_daily_prices
            WHERE security_id = ? AND trade_date = ?
            """,
            [FULL_CUTOFF, available_later, FIRST_SECURITY, OBSERVED_DATES[-1]],
        )

    assert compute_beta(editable_database, FULL_CUTOFF) == original
    later = compute_beta(editable_database, available_later)
    assert all(row.paired_observation_count == 63 for row in later)
    assert later[0].beta_63d != pytest.approx(original[0].beta_63d)
    assert later[1].beta_63d != pytest.approx(original[1].beta_63d)


def test_full_fixture_has_50_members_on_each_return_date_and_50_valid_betas(published_database):
    rows = compute_beta(published_database, FULL_CUTOFF)
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_ids = sorted(row["security_id"] for row in csv.DictReader(source))
    returns = daily_returns_from_canonical(published_database, FULL_CUTOFF)
    dates = sorted(returns)

    assert len(rows) == 50
    assert [row.security_id for row in rows] == expected_ids
    assert tuple(expected_ids) == MEMBERS
    assert all(row.benchmark_id == "SYNTH-EW-50" and row.paired_observation_count == 63 for row in rows)
    assert all(row.beta_63d is not None and isfinite(row.beta_63d) for row in rows)
    assert len(dates) == 522
    assert returns[dates[0]] == {}
    assert all(set(returns[day]) == set(expected_ids) for day in dates[1:])
    window = dates[-63:]
    assert window[0] == date(2025, 10, 6)
    assert window[-1] == date(2025, 12, 31)
    assert rows[0].security_id == FIRST_SECURITY
    assert rows[0].factor_date == window[-1]
    assert rows[0].beta_63d == pytest.approx(reference_beta(returns, window, FIRST_SECURITY), rel=1e-12)
    assert rows[0].beta_63d == pytest.approx(1.3780166754008758, rel=1e-12)


def test_later_price_corrections_preserve_earlier_betas(tmp_path, published_database):
    path = tmp_path / "revised-prices.duckdb"
    shutil.copyfile(published_database, path)
    original = compute_beta(path, FULL_CUTOFF)
    release = FULL_CUTOFF + timedelta(hours=18)
    revision_cutoff = release + timedelta(hours=1)
    with duckdb.connect(str(path)) as database:
        database.executemany(
            """
            UPDATE stg_bloomberg_prices
            SET adjusted_close_price = ?, source_record_id = ?, available_at = ?
            WHERE security_id = ? AND trade_date = ?
            """,
            [
                (Decimal("153.25"), "beta-correction-a", release, FIRST_SECURITY, date(2025, 12, 2)),
                (Decimal("180.50"), "beta-correction-b", release, FIRST_SECURITY, date(2025, 12, 30)),
            ],
        )
    assert publish_canonical_prices(path, revision_cutoff) == 2

    assert compute_beta(path, FULL_CUTOFF) == original
    assert [row[:-1] for row in compute_beta(path, release)] == [row[:-1] for row in original]
    revised = compute_beta(path, revision_cutoff)
    returns = daily_returns_from_canonical(path, revision_cutoff)
    window = sorted(returns)[-63:]
    assert all(row.paired_observation_count == 63 for row in revised)
    for row in revised[:2]:
        assert row.beta_63d == pytest.approx(reference_beta(returns, window, row.security_id), rel=1e-12)
    assert revised[0].beta_63d != pytest.approx(original[0].beta_63d)


def test_cutoff_respects_timezone_offsets(published_database):
    before = datetime.fromisoformat("2025-12-31T18:59:59.999999-05:00")
    equivalent = datetime.fromisoformat("2025-12-31T19:00:00-05:00")

    assert compute_beta(published_database, before) == []
    assert compute_beta(published_database, equivalent) == compute_beta(published_database, FULL_CUTOFF)


def test_cli_returns_csv_without_modifying_database(published_database):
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
        "benchmark_id",
        "paired_observation_count",
        "beta_63d",
        "asof_cutoff",
    )
    assert rows[0]["security_id"] == FIRST_SECURITY
    assert rows[0]["benchmark_id"] == "SYNTH-EW-50"
    assert rows[0]["paired_observation_count"] == "63"
    assert rows[0]["asof_cutoff"] == "2026-01-01T00:00:00+00:00"
    assert float(rows[0]["beta_63d"]) == pytest.approx(1.3780166754008758)
    assert published_database.read_bytes() == before


def test_cli_requires_a_timezone_aware_cutoff(published_database):
    command = [sys.executable, str(CLI_PATH), "--database", str(published_database)]
    for arguments in ([], ["--asof", "2026-01-01T00:00:00"]):
        result = subprocess.run([*command, *arguments], capture_output=True, text=True)
        assert result.returncode == 2
        assert "--asof" in result.stderr
        assert result.stdout == ""


def test_read_only_query_does_not_create_a_missing_database(tmp_path):
    path = tmp_path / "missing.duckdb"
    with pytest.raises(duckdb.IOException, match="read-only"):
        compute_beta(path, FULL_CUTOFF)
    assert not path.exists()
