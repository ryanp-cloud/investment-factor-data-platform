import csv
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from io import StringIO
from pathlib import Path

import duckdb
import pytest

from src.compute_size_value import compute_size_value
from src.ingest_bloomberg_prices import SECURITY_MASTER_PATH, ingest_bloomberg_prices
from src.ingest_factset_fundamentals import ingest_factset_fundamentals
from src.publish_canonical_fundamentals import (
    SCHEMA_PATH as FUNDAMENTALS_SCHEMA_PATH,
    publish_canonical_fundamentals,
)
from src.publish_canonical_prices import SCHEMA_PATH as PRICE_SCHEMA_PATH, publish_canonical_prices


JANUARY_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
Q4_RELEASE = datetime(2026, 2, 14, 21, tzinfo=timezone.utc)
FIRST_SECURITY = "US-EQ-0001"
Q3_END = date(2025, 9, 30)
Q4_END = date(2025, 12, 31)
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "compute_size_value.py"
BASE_PRICE = {
    "security_id": FIRST_SECURITY,
    "trade_date": Q4_END,
    "asof_timestamp": JANUARY_CUTOFF - timedelta(minutes=30),
    "close_price": Decimal("13.250001"),
    "adjusted_close_price": Decimal("700.00"),
    "currency": "USD",
    "selected_vendor": "bloomberg",
    "source_record_id": "price-original",
    "available_at": datetime(2025, 12, 31, 21, 15, tzinfo=timezone.utc),
}
BASE_FUNDAMENTALS = {
    "security_id": FIRST_SECURITY,
    "fiscal_period_end": Q3_END,
    "asof_timestamp": JANUARY_CUTOFF - timedelta(hours=1),
    "book_equity_usd": Decimal("61543.21"),
    "shares_outstanding": 1_234,
    "currency": "USD",
    "selected_vendor": "factset",
    "source_record_id": "fundamental-original",
    "available_at": datetime(2025, 11, 14, 21, tzinfo=timezone.utc),
}


def insert_price(database, **changes):
    database.execute(
        "INSERT INTO canonical_daily_prices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        list((BASE_PRICE | changes).values()),
    )


def insert_fundamentals(database, **changes):
    database.execute(
        "INSERT INTO canonical_quarterly_fundamentals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        list((BASE_FUNDAMENTALS | changes).values()),
    )


@pytest.fixture
def empty_database(tmp_path):
    path = tmp_path / "prices-and-fundamentals.duckdb"
    with duckdb.connect(str(path)) as database:
        database.execute(PRICE_SCHEMA_PATH.read_text(encoding="utf-8"))
        database.execute(FUNDAMENTALS_SCHEMA_PATH.read_text(encoding="utf-8"))
    return path


@pytest.fixture
def unchecked_database(empty_database):
    # Test eligibility and invalid inputs independently of the canonical schema checks.
    with duckdb.connect(str(empty_database)) as database:
        for table in ("canonical_daily_prices", "canonical_quarterly_fundamentals"):
            database.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM {table}")
    return empty_database


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("published-size-value") / "prices-and-fundamentals.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert ingest_factset_fundamentals(path) == 500
    assert publish_canonical_prices(path, JANUARY_CUTOFF) == 26_100
    assert publish_canonical_fundamentals(path, JANUARY_CUTOFF) == 450
    return path


def test_full_fixture_matches_50_securities_and_expected_first_row(published_database):
    rows = compute_size_value(published_database, JANUARY_CUTOFF)
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_ids = sorted(row["security_id"] for row in csv.DictReader(source))

    assert len(rows) == 50
    assert [row.security_id for row in rows] == expected_ids
    assert all(row.market_cap_usd is not None and row.book_to_market is not None for row in rows)
    first = rows[0]
    assert first.security_id == FIRST_SECURITY
    assert first.price_date == Q4_END
    assert first.fiscal_period_end == Q3_END
    assert first.close_price == Decimal("143.530000")
    assert first.shares_outstanding == 552_600_338
    assert first.book_equity_usd == Decimal("6622086459.37")
    assert first.market_cap_usd == Decimal("79314726513.140000")
    assert first.book_to_market == pytest.approx(0.0834912600785798, rel=1e-12)
    assert first.price_source_record_id == "SYNTH-BBG-0001-2025-12-31"
    assert first.fundamental_source_record_id == "SYNTH-FDS-0001-2025-09-30"
    assert first.asof_cutoff == JANUARY_CUTOFF


@pytest.mark.parametrize(
    ("close", "shares", "equity"),
    [
        (Decimal("13.250001"), 1_234, Decimal("61543.21")),
        (Decimal("999999999999.999999"), 9_223_372_036_854_775_807, Decimal("999999999999999999.99")),
    ],
)
def test_exact_market_cap_uses_unadjusted_close(empty_database, close, shares, equity):
    with duckdb.connect(str(empty_database)) as database:
        insert_price(database, close_price=close)
        insert_fundamentals(database, shares_outstanding=shares, book_equity_usd=equity)

    row, = compute_size_value(empty_database, JANUARY_CUTOFF)
    with localcontext() as context:
        context.prec = 50
        expected_market_cap = close * shares
        expected_ratio = float(equity / expected_market_cap)
    assert row.close_price == close
    assert row.market_cap_usd == expected_market_cap
    assert row.market_cap_usd.as_tuple().exponent == -6
    assert row.book_to_market == pytest.approx(expected_ratio, rel=1e-12, abs=0)


def test_latest_price_sets_an_upper_bound_on_fiscal_period(empty_database):
    with duckdb.connect(str(empty_database)) as database:
        insert_price(database, trade_date=date(2025, 8, 29), source_record_id="older-price")
        insert_price(database, trade_date=date(2025, 9, 15), source_record_id="latest-price")
        insert_fundamentals(database, fiscal_period_end=date(2025, 3, 31), source_record_id="older-quarter")
        insert_fundamentals(database, fiscal_period_end=date(2025, 6, 30), source_record_id="latest-usable-quarter")
        insert_fundamentals(database, source_record_id="quarter-after-price-date")

    row, = compute_size_value(empty_database, JANUARY_CUTOFF)
    assert row.price_date == date(2025, 9, 15)
    assert row.price_source_record_id == "latest-price"
    assert row.fiscal_period_end == date(2025, 6, 30)
    assert row.fundamental_source_record_id == "latest-usable-quarter"


def test_december_report_is_visible_only_from_its_eligible_publication(tmp_path, published_database):
    path = tmp_path / "quarterly-release.duckdb"
    shutil.copyfile(published_database, path)
    before_release = Q4_RELEASE - timedelta(microseconds=1)

    assert publish_canonical_fundamentals(path, before_release) == 0
    assert publish_canonical_fundamentals(path, Q4_RELEASE) == 50

    before = compute_size_value(path, before_release)
    after = compute_size_value(path, Q4_RELEASE)
    assert len(before) == len(after) == 50
    assert {row.fiscal_period_end for row in before} == {Q3_END}
    assert {row.fiscal_period_end for row in after} == {Q4_END}
    assert after[0].price_date == before[0].price_date
    assert after[0].fundamental_source_record_id == "SYNTH-FDS-0001-2025-12-31"


@pytest.mark.parametrize("dataset", ["price", "fundamental"])
@pytest.mark.parametrize("timestamp", ["asof_timestamp", "available_at"])
def test_either_timestamp_disqualifies_newer_versions_independently(unchecked_database, dataset, timestamp):
    later = JANUARY_CUTOFF + timedelta(hours=1)
    revision = {"asof_timestamp": JANUARY_CUTOFF, timestamp: later, "source_record_id": "revised"}
    with duckdb.connect(str(unchecked_database)) as database:
        insert_price(database)
        insert_fundamentals(database)
        if dataset == "price":
            insert_price(database, close_price=Decimal("24.20"), **revision)
        else:
            insert_fundamentals(database, book_equity_usd=Decimal("54234.56"), **revision)

    before, = compute_size_value(unchecked_database, JANUARY_CUTOFF)
    assert before.price_source_record_id == "price-original"
    assert before.fundamental_source_record_id == "fundamental-original"

    after, = compute_size_value(unchecked_database, later)
    assert after.price_source_record_id == ("revised" if dataset == "price" else "price-original")
    assert after.fundamental_source_record_id == ("revised" if dataset == "fundamental" else "fundamental-original")
    assert after.book_to_market != before.book_to_market


def test_later_canonical_restatement_preserves_earlier_values(tmp_path, published_database):
    path = tmp_path / "restated.duckdb"
    shutil.copyfile(published_database, path)
    original = compute_size_value(path, JANUARY_CUTOFF)
    release = JANUARY_CUTOFF + timedelta(days=1)
    publication = release + timedelta(hours=1)
    revised_equity = Decimal("6700000000.12")
    with duckdb.connect(str(path)) as database:
        database.execute(
            """
            UPDATE stg_factset_fundamentals
            SET book_equity_usd = ?, source_record_id = ?, available_at = ?
            WHERE security_id = ? AND fiscal_period_end = ?
            """,
            [revised_equity, "restated-q3-report", release, FIRST_SECURITY, Q3_END],
        )
    assert publish_canonical_fundamentals(path, publication) == 1

    assert compute_size_value(path, JANUARY_CUTOFF) == original
    assert [row[:-1] for row in compute_size_value(path, release)] == [row[:-1] for row in original]
    revised = compute_size_value(path, publication)[0]
    assert revised.price_source_record_id == original[0].price_source_record_id
    assert revised.fiscal_period_end == original[0].fiscal_period_end
    assert revised.fundamental_source_record_id == "restated-q3-report"
    assert revised.market_cap_usd == original[0].market_cap_usd
    assert revised.book_equity_usd == revised_equity
    assert revised.book_to_market == pytest.approx(float(revised_equity / revised.market_cap_usd))


def test_preserves_all_price_rows_with_missing_or_unusable_report_dates(empty_database):
    with duckdb.connect(str(empty_database)) as database:
        insert_price(database, security_id="SEC-Z", trade_date=date(2025, 8, 29))
        insert_price(database, security_id="SEC-A")
        insert_price(database, security_id="SEC-M")
        insert_fundamentals(database, security_id="SEC-A")
        insert_fundamentals(database, security_id="SEC-Z")
        insert_fundamentals(database, security_id="SEC-FUNDAMENTALS-ONLY")

    rows = compute_size_value(empty_database, JANUARY_CUTOFF)

    assert [row.security_id for row in rows] == ["SEC-A", "SEC-M", "SEC-Z"]
    assert rows[0].market_cap_usd is not None
    for row in rows[1:]:
        assert row.close_price == BASE_PRICE["close_price"]
        assert row.price_source_record_id == "price-original"
        assert row.fiscal_period_end is None
        assert row.shares_outstanding is None
        assert row.book_equity_usd is None
        assert row.fundamental_source_record_id is None
        assert row.market_cap_usd is None
        assert row.book_to_market is None


@pytest.mark.parametrize(
    ("price_changes", "fundamental_changes"),
    [
        ({"currency": "CAD"}, {}),
        ({}, {"currency": "EUR"}),
        ({"currency": "EUR"}, {"currency": "EUR"}),
        ({"close_price": Decimal("0")}, {}),
        ({"close_price": Decimal("-1")}, {}),
        ({}, {"shares_outstanding": 0}),
        ({}, {"shares_outstanding": -1}),
        ({}, {"book_equity_usd": Decimal("0")}),
        ({}, {"book_equity_usd": Decimal("-0.01")}),
    ],
)
def test_invalid_inputs_keep_lineage_with_null_factors(unchecked_database, price_changes, fundamental_changes):
    with duckdb.connect(str(unchecked_database)) as database:
        insert_price(database, **price_changes)
        insert_fundamentals(database, **fundamental_changes)

    row, = compute_size_value(unchecked_database, JANUARY_CUTOFF)
    assert row.price_source_record_id == "price-original"
    assert row.fundamental_source_record_id == "fundamental-original"
    assert row.market_cap_usd is None
    assert row.book_to_market is None


def test_timezone_offsets_and_unpublished_historical_cutoffs(published_database):
    before = datetime.fromisoformat("2025-12-31T18:59:59.999999-05:00")
    equivalent = datetime.fromisoformat("2025-12-31T19:00:00-05:00")

    assert compute_size_value(published_database, before) == []
    assert compute_size_value(published_database, equivalent) == compute_size_value(published_database, JANUARY_CUTOFF)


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
    first = rows[0]
    assert first["security_id"] == FIRST_SECURITY
    assert first["price_date"] == "2025-12-31"
    assert first["fiscal_period_end"] == "2025-09-30"
    assert first["market_cap_usd"] == "79314726513.140000"
    assert float(first["book_to_market"]) == pytest.approx(0.0834912600785798)
    assert first["asof_cutoff"] == "2026-01-01T00:00:00+00:00"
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
        compute_size_value(path, JANUARY_CUTOFF)
    assert not path.exists()
