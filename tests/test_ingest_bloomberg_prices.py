import csv
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb
import pytest

from src.ingest_bloomberg_prices import PRICES_PATH, SECURITY_MASTER_PATH, ingest_bloomberg_prices


@pytest.fixture
def staged_database(tmp_path):
    database_path = tmp_path / "staging.duckdb"
    assert ingest_bloomberg_prices(database_path) == 26_100
    return database_path


@pytest.fixture
def first_two_prices():
    with PRICES_PATH.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        return next(reader), next(reader)


def rewrite_prices(path, *, first_row_updates=None, skip_first=False):
    with (
        PRICES_PATH.open(encoding="utf-8", newline="") as source,
        path.open("w", encoding="utf-8", newline="") as target,
    ):
        reader = csv.DictReader(source)
        writer = csv.DictWriter(target, fieldnames=reader.fieldnames)
        writer.writeheader()
        first = next(reader)
        if not skip_first:
            first.update(first_row_updates or {})
            writer.writerow(first)
        writer.writerows(reader)
    return path


def staging_snapshot(database_path):
    with duckdb.connect(str(database_path), read_only=True) as database:
        return database.execute(
            "SELECT * FROM stg_bloomberg_prices ORDER BY source_record_id"
        ).fetchall()


def test_ingestion_publishes_full_typed_snapshot(staged_database, first_two_prices):
    raw, _ = first_two_prices
    with duckdb.connect(str(staged_database), read_only=True) as database:
        counts = database.execute(
            """
            SELECT count(*), count(DISTINCT security_id), count(DISTINCT trade_date)
            FROM stg_bloomberg_prices
            """
        ).fetchone()
        column_types = {
            column[0]: column[1]
            for column in database.execute("DESCRIBE stg_bloomberg_prices").fetchall()
        }
        row = database.execute(
            """
            SELECT bloomberg_id, trade_date, close_price, adjusted_close_price, volume, currency, available_at
            FROM stg_bloomberg_prices
            WHERE source_record_id = ?
            """,
            [raw["source_record_id"]],
        ).fetchone()
        assert database.execute("SHOW TABLES").fetchall() == [("stg_bloomberg_prices",)]

    assert counts == (26_100, 50, 522)
    assert column_types == {
        "source_record_id": "VARCHAR",
        "bloomberg_id": "VARCHAR",
        "security_id": "VARCHAR",
        "trade_date": "DATE",
        "close_price": "DECIMAL(18,6)",
        "adjusted_close_price": "DECIMAL(18,6)",
        "volume": "BIGINT",
        "currency": "VARCHAR",
        "available_at": "TIMESTAMP WITH TIME ZONE",
    }
    assert row == (
        raw["bloomberg_id"],
        date.fromisoformat(raw["trade_date"]),
        Decimal(raw["close_price"]),
        Decimal(raw["adjusted_close_price"]),
        int(raw["volume"]),
        raw["currency"],
        datetime.fromisoformat(raw["available_at"]),
    )


def test_ingestion_preserves_raw_ids_and_maps_every_security(staged_database):
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected = {(row["bloomberg_id"], row["security_id"]) for row in csv.DictReader(source)}
    with duckdb.connect(str(staged_database), read_only=True) as database:
        mapped = database.execute(
            "SELECT DISTINCT bloomberg_id, security_id FROM stg_bloomberg_prices"
        ).fetchall()

    assert set(mapped) == expected


@pytest.mark.parametrize(
    ("column", "message"),
    [
        ("source_record_id", "duplicate source_record_id"),
        ("trade_date", "duplicate security_id/trade_date"),
    ],
)
def test_ingestion_rejects_duplicates(tmp_path, first_two_prices, column, message):
    _, second = first_two_prices
    path = rewrite_prices(tmp_path / "prices.csv", first_row_updates={column: second[column]})
    database_path = tmp_path / "staging.duckdb"

    with pytest.raises(ValueError, match=message):
        ingest_bloomberg_prices(database_path, path)
    assert not database_path.exists()


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("close_price", "-1.25"),
        ("adjusted_close_price", "0"),
        ("close_price", "1.1234567"),
        ("adjusted_close_price", "1000000000000"),
        ("close_price", "NaN"),
        ("volume", "0"),
        ("volume", "1.5"),
        ("currency", "ZZZ"),
        ("available_at", "2024-01-02T21:15:00"),
        ("trade_date", "2024-02-30"),
    ],
)
def test_ingestion_rejects_invalid_values(tmp_path, column, value):
    path = rewrite_prices(tmp_path / "prices.csv", first_row_updates={column: value})
    database_path = tmp_path / "staging.duckdb"

    with pytest.raises(ValueError, match=f"invalid .*{column}"):
        ingest_bloomberg_prices(database_path, path)
    assert not database_path.exists()


def test_ingestion_rejects_incomplete_snapshot(tmp_path):
    path = rewrite_prices(tmp_path / "prices.csv", skip_first=True)

    with pytest.raises(ValueError, match="Expected 26,100 Bloomberg observations, got 26,099"):
        ingest_bloomberg_prices(tmp_path / "staging.duckdb", path)


def test_unmapped_vendor_id_leaves_existing_snapshot(staged_database, tmp_path):
    before = staging_snapshot(staged_database)
    path = rewrite_prices(
        tmp_path / "prices.csv", first_row_updates={"bloomberg_id": "SYNTH-BBG-UNKNOWN"}
    )

    with pytest.raises(ValueError, match="unmapped bloomberg_id"):
        ingest_bloomberg_prices(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_failed_insert_rolls_back_replacement(staged_database, tmp_path, first_two_prices):
    _, second = first_two_prices
    conflicting_id = second["source_record_id"].lower()
    with duckdb.connect(str(staged_database)) as database:
        # This constraint is stricter than feed validation and fails during the INSERT.
        database.execute(
            "CREATE UNIQUE INDEX lower_source_id ON stg_bloomberg_prices (lower(source_record_id))"
        )
    before = staging_snapshot(staged_database)
    path = rewrite_prices(
        tmp_path / "prices.csv",
        first_row_updates={"source_record_id": conflicting_id},
    )

    with pytest.raises(duckdb.ConstraintException, match=f'duplicate key "{conflicting_id}"'):
        ingest_bloomberg_prices(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_successful_ingestion_replaces_stale_rows(staged_database, tmp_path, first_two_prices):
    first, _ = first_two_prices
    revised_id = first["source_record_id"] + "-revised"
    path = rewrite_prices(
        tmp_path / "prices.csv",
        first_row_updates={
            "source_record_id": revised_id,
            "close_price": "210.123456",
            "available_at": "2024-01-02T16:16:00.123456-05:00",
        },
    )

    assert ingest_bloomberg_prices(staged_database, path) == 26_100
    with duckdb.connect(str(staged_database), read_only=True) as database:
        count = database.execute("SELECT count(*) FROM stg_bloomberg_prices").fetchone()
        records = database.execute(
            """
            SELECT source_record_id, close_price, available_at
            FROM stg_bloomberg_prices
            WHERE source_record_id IN (?, ?)
            """,
            [first["source_record_id"], revised_id],
        ).fetchall()

    assert count == (26_100,)
    assert records == [
        (revised_id, Decimal("210.123456"), datetime(2024, 1, 2, 21, 16, 0, 123456, timezone.utc)),
    ]


def test_repeated_ingestion_is_idempotent(staged_database):
    before = staging_snapshot(staged_database)

    assert ingest_bloomberg_prices(staged_database) == 26_100
    assert staging_snapshot(staged_database) == before
