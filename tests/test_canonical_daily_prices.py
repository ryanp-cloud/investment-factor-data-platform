from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest


SCHEMA_PATH = Path(__file__).resolve().parents[1] / "sql" / "canonical_daily_prices.sql"
ASOF_TIMESTAMP = datetime(2026, 1, 6, 0, 0, tzinfo=timezone.utc)
VALID_PRICE = {
    "security_id": "SEC-001",
    "trade_date": date(2026, 1, 5),
    "asof_timestamp": ASOF_TIMESTAMP,
    "close_price": Decimal("101.123456"),
    "adjusted_close_price": Decimal("99.654321"),
    "currency": "USD",
    "selected_vendor": "vendor_a",
    "source_record_id": "record-001",
    "available_at": ASOF_TIMESTAMP - timedelta(minutes=1),
}


@pytest.fixture
def connection():
    with duckdb.connect(":memory:") as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        yield database


def insert_price(connection, **overrides):
    connection.execute(
        """
        INSERT INTO canonical_daily_prices (
            security_id, trade_date, asof_timestamp, close_price, adjusted_close_price,
            currency, selected_vendor, source_record_id, available_at
        ) VALUES (
            $security_id, $trade_date, $asof_timestamp, $close_price, $adjusted_close_price,
            $currency, $selected_vendor, $source_record_id, $available_at
        )
        """,
        VALID_PRICE | overrides,
    )


def test_table_creation(connection):
    columns = connection.execute("DESCRIBE canonical_daily_prices").fetchall()

    assert [column[:3] for column in columns] == [
        ("security_id", "VARCHAR", "NO"),
        ("trade_date", "DATE", "NO"),
        ("asof_timestamp", "TIMESTAMP WITH TIME ZONE", "NO"),
        ("close_price", "DECIMAL(18,6)", "NO"),
        ("adjusted_close_price", "DECIMAL(18,6)", "NO"),
        ("currency", "VARCHAR", "NO"),
        ("selected_vendor", "VARCHAR", "NO"),
        ("source_record_id", "VARCHAR", "NO"),
        ("available_at", "TIMESTAMP WITH TIME ZONE", "NO"),
    ]
    assert [column[0] for column in columns if column[3] == "PRI"] == [
        "security_id",
        "trade_date",
        "asof_timestamp",
    ]


def test_valid_insertion(connection):
    insert_price(connection)

    row = connection.execute("SELECT * FROM canonical_daily_prices").fetchone()
    assert row == tuple(VALID_PRICE.values())


@pytest.mark.parametrize("column", ["close_price", "adjusted_close_price"])
@pytest.mark.parametrize("value", [Decimal("-0.000001"), Decimal("0")])
def test_rejects_nonpositive_prices(connection, column, value):
    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        insert_price(connection, **{column: value})


@pytest.mark.parametrize("column", ["security_id", "selected_vendor", "source_record_id"])
@pytest.mark.parametrize("value", ["", " \t"])
def test_rejects_blank_identifiers(connection, column, value):
    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        insert_price(connection, **{column: value})


@pytest.mark.parametrize("currency", ["US", "USDX", "US1", "usd"])
def test_rejects_malformed_currency(connection, currency):
    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        insert_price(connection, currency=currency)


def test_rejects_observation_available_after_asof_cutoff(connection):
    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        insert_price(connection, available_at=ASOF_TIMESTAMP + timedelta(microseconds=1))


def test_historical_correction_preserves_earlier_snapshot(connection):
    correction_cutoff = ASOF_TIMESTAMP + timedelta(days=1)
    corrected_price = Decimal("100.654321")
    insert_price(connection)
    insert_price(
        connection,
        asof_timestamp=correction_cutoff,
        adjusted_close_price=corrected_price,
        source_record_id="record-002",
        available_at=correction_cutoff,
    )

    rows = connection.execute(
        """
        SELECT asof_timestamp, adjusted_close_price, source_record_id
        FROM canonical_daily_prices
        ORDER BY asof_timestamp
        """
    ).fetchall()
    assert rows == [
        (ASOF_TIMESTAMP, VALID_PRICE["adjusted_close_price"], "record-001"),
        (correction_cutoff, corrected_price, "record-002"),
    ]
    with pytest.raises(duckdb.ConstraintException, match="Duplicate key"):
        insert_price(connection, source_record_id="record-003")
