import csv
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from io import StringIO
from pathlib import Path

import duckdb
import pytest

from src.compute_momentum import compute_momentum
from src.ingest_bloomberg_prices import SECURITY_MASTER_PATH, ingest_bloomberg_prices
from src.publish_canonical_prices import SCHEMA_PATH, publish_canonical_prices


FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
FIRST_SECURITY = "US-EQ-0001"
OBSERVATION_START = date(2023, 1, 2)
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "compute_momentum.py"


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("published-prices") / "prices.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert publish_canonical_prices(path, FULL_CUTOFF) == 26_100
    return path


@pytest.fixture
def irregular_price_history(tmp_path):
    path = tmp_path / "observations.duckdb"
    with duckdb.connect(str(path)) as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        for security_id, count in (("SEC-A", 253), ("SEC-B", 260), ("SEC-SHORT", 252), ("SEC-NEW", 1)):
            database.execute(
                """
                INSERT INTO canonical_daily_prices
                SELECT
                    $security_id,
                    $start::DATE + (2 * observation)::INTEGER,
                    $cutoff,
                    10,
                    100 + observation,
                    'USD',
                    'bloomberg',
                    $security_id || '-' || observation,
                    $cutoff
                FROM range($count) AS history(observation)
                """,
                {
                    "security_id": security_id,
                    "start": OBSERVATION_START,
                    "cutoff": FULL_CUTOFF,
                    "count": count,
                },
            )
    return path


def test_formula_uses_adjusted_prices_and_observation_offsets(irregular_price_history):
    rows = {row.security_id: row for row in compute_momentum(irregular_price_history, FULL_CUTOFF)}

    for security_id, latest, start, end in (("SEC-A", 252, 100, 331), ("SEC-B", 259, 107, 338)):
        row = rows[security_id]
        assert row.factor_date == OBSERVATION_START + timedelta(days=2 * latest)
        assert row.start_price == Decimal(start)
        assert row.end_price == Decimal(end)
        assert row.momentum_12_1 == pytest.approx(end / start - 1)
        assert row.asof_cutoff == FULL_CUTOFF


def test_short_histories_return_null_factors(irregular_price_history):
    rows = {row.security_id: row for row in compute_momentum(irregular_price_history, FULL_CUTOFF)}

    assert rows["SEC-SHORT"].start_price is None
    assert rows["SEC-SHORT"].end_price == Decimal("330.000000")
    assert rows["SEC-SHORT"].momentum_12_1 is None
    assert rows["SEC-NEW"].start_price is None
    assert rows["SEC-NEW"].end_price is None
    assert rows["SEC-NEW"].momentum_12_1 is None


def test_full_fixture_matches_all_50_securities_and_first_expected_row(published_database):
    rows = compute_momentum(published_database, FULL_CUTOFF)
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_ids = sorted(row["security_id"] for row in csv.DictReader(source))

    assert len(rows) == 50
    assert [row.security_id for row in rows] == expected_ids
    assert all(row.momentum_12_1 is not None for row in rows)
    first = rows[0]
    assert first.security_id == FIRST_SECURITY
    assert first.factor_date == date(2025, 12, 31)
    assert first.start_price == Decimal("172.500000")
    assert first.end_price == Decimal("148.000000")
    assert first.momentum_12_1 == pytest.approx(-0.1420289855072464, abs=1e-15, rel=0)
    assert first.asof_cutoff == FULL_CUTOFF


def test_prices_published_at_the_first_cutoff_are_invisible_earlier(published_database):
    assert compute_momentum(published_database, datetime(2024, 12, 31, tzinfo=timezone.utc)) == []
    assert compute_momentum(published_database, FULL_CUTOFF - timedelta(microseconds=1)) == []


def test_later_corrections_use_one_version_per_date_and_preserve_prior_factors(
    tmp_path, published_database
):
    path = tmp_path / "revised-prices.duckdb"
    shutil.copyfile(published_database, path)
    original = compute_momentum(path, FULL_CUTOFF)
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
                (Decimal("151.25"), "corrected-end-price", release, FIRST_SECURITY, date(2025, 12, 2)),
                (Decimal("140.00"), "corrected-recent-price", release, FIRST_SECURITY, date(2025, 12, 30)),
            ],
        )
    assert publish_canonical_prices(path, revision_cutoff) == 2

    assert compute_momentum(path, FULL_CUTOFF) == original
    assert compute_momentum(path, release)[0][:-1] == original[0][:-1]
    revised = compute_momentum(path, revision_cutoff)[0]
    assert revised.security_id == FIRST_SECURITY
    assert revised.factor_date == original[0].factor_date
    assert revised.start_price == original[0].start_price
    assert revised.end_price == Decimal("151.250000")
    assert revised.momentum_12_1 == pytest.approx(151.25 / 172.50 - 1)


def test_source_availability_filters_versions_before_ranking(tmp_path):
    path = tmp_path / "availability.duckdb"
    baseline = FULL_CUTOFF - timedelta(days=1)
    later_availability = FULL_CUTOFF + timedelta(hours=1)
    with duckdb.connect(str(path)) as database:
        # Use unconstrained test data to exercise the availability filter independently
        # of the production schema's available_at <= asof_timestamp constraint.
        database.execute(
            """
            CREATE TABLE canonical_daily_prices AS
            SELECT
                'SEC-EDGE' AS security_id,
                $start::DATE + observation::INTEGER AS trade_date,
                (100 + observation)::DECIMAL(18,6) AS adjusted_close_price,
                $baseline::TIMESTAMPTZ AS asof_timestamp,
                $baseline::TIMESTAMPTZ AS available_at
            FROM range(253) AS history(observation)
            """,
            {"start": OBSERVATION_START, "baseline": baseline},
        )
        database.execute(
            "INSERT INTO canonical_daily_prices VALUES ('SEC-EDGE', ?, 400, ?, ?)",
            [OBSERVATION_START + timedelta(days=231), FULL_CUTOFF, later_availability],
        )

    before, = compute_momentum(path, FULL_CUTOFF)
    after, = compute_momentum(path, later_availability)
    assert before.end_price == Decimal("331.000000")
    assert after.end_price == Decimal("400.000000")
    assert before.start_price == after.start_price == Decimal("100.000000")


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
    assert rows[0] == {
        "security_id": FIRST_SECURITY,
        "factor_date": "2025-12-31",
        "start_price": "172.500000",
        "end_price": "148.000000",
        "momentum_12_1": "-0.1420289855072464",
        "asof_cutoff": "2026-01-01T00:00:00+00:00",
    }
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
        compute_momentum(path, FULL_CUTOFF)
    assert not path.exists()
