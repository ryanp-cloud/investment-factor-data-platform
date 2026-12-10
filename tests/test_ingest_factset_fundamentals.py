import csv
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb
import pytest

from src.ingest_factset_fundamentals import (
    FUNDAMENTALS_PATH,
    SECURITY_MASTER_PATH,
    ingest_factset_fundamentals,
)


@pytest.fixture
def staged_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_factset_fundamentals(path) == 500
    return path


@pytest.fixture
def source_rows():
    with FUNDAMENTALS_PATH.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


@pytest.fixture
def master_rows():
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    return path


def staging_snapshot(database_path):
    with duckdb.connect(str(database_path), read_only=True) as database:
        return database.execute(
            "SELECT * FROM stg_factset_fundamentals ORDER BY source_record_id"
        ).fetchall()


def test_ingestion_publishes_full_typed_snapshot(staged_database, source_rows):
    raw = source_rows[0]
    with duckdb.connect(str(staged_database), read_only=True) as database:
        counts = database.execute(
            """
            SELECT count(*), count(DISTINCT security_id), count(DISTINCT fiscal_period_end)
            FROM stg_factset_fundamentals
            """
        ).fetchone()
        column_types = {
            column[0]: column[1]
            for column in database.execute("DESCRIBE stg_factset_fundamentals").fetchall()
        }
        row = database.execute(
            """
            SELECT factset_id, fiscal_period_end, book_equity_usd, shares_outstanding, currency, available_at
            FROM stg_factset_fundamentals
            WHERE source_record_id = ?
            """,
            [raw["source_record_id"]],
        ).fetchone()
        assert database.execute("SHOW TABLES").fetchall() == [("stg_factset_fundamentals",)]

    assert counts == (500, 50, 10)
    assert column_types == {
        "source_record_id": "VARCHAR",
        "factset_id": "VARCHAR",
        "security_id": "VARCHAR",
        "fiscal_period_end": "DATE",
        "book_equity_usd": "DECIMAL(20,2)",
        "shares_outstanding": "BIGINT",
        "currency": "VARCHAR",
        "available_at": "TIMESTAMP WITH TIME ZONE",
    }
    assert row == (
        raw["factset_id"],
        date.fromisoformat(raw["fiscal_period_end"]),
        Decimal(raw["book_equity_usd"]),
        int(raw["shares_outstanding"]),
        raw["currency"],
        datetime.fromisoformat(raw["available_at"]),
    )


def test_ingestion_preserves_factset_ids_and_maps_every_security(staged_database, master_rows):
    expected = {(row["factset_id"], row["security_id"]) for row in master_rows}
    with duckdb.connect(str(staged_database), read_only=True) as database:
        mapped = database.execute(
            "SELECT DISTINCT factset_id, security_id FROM stg_factset_fundamentals"
        ).fetchall()

    assert len(expected) == 50
    assert set(mapped) == expected


@pytest.mark.parametrize(
    ("column", "message"),
    [
        ("source_record_id", "duplicate source_record_id"),
        ("fiscal_period_end", "duplicate security_id/fiscal_period_end"),
    ],
)
def test_ingestion_rejects_duplicates(tmp_path, source_rows, column, message):
    source_rows[1][column] = source_rows[0][column]
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)

    with pytest.raises(ValueError, match=message):
        ingest_factset_fundamentals(tmp_path / "staging.duckdb", path)


def test_security_quarter_is_unique_after_vendor_mapping(tmp_path, master_rows):
    master_rows[1]["security_id"] = master_rows[0]["security_id"]
    master_path = write_csv(tmp_path / "security_master.csv", master_rows)

    with pytest.raises(ValueError, match="duplicate security_id/fiscal_period_end"):
        ingest_factset_fundamentals(tmp_path / "staging.duckdb", security_master_path=master_path)


@pytest.mark.parametrize(
    ("column", "value", "message"),
    [
        ("source_record_id", " \t", "blank source_record_id"),
        ("factset_id", "", "blank factset_id"),
        ("book_equity_usd", "-0.01", "invalid book_equity_usd"),
        ("book_equity_usd", "0", "invalid book_equity_usd"),
        ("book_equity_usd", "123.456", "invalid book_equity_usd"),
        ("book_equity_usd", "1000000000000000000.00", "invalid book_equity_usd"),
        ("shares_outstanding", "0", "invalid shares_outstanding"),
        ("shares_outstanding", "10.5", "invalid shares_outstanding"),
        ("shares_outstanding", "9223372036854775808", "invalid shares_outstanding"),
        ("currency", "ZZZ", "invalid currency"),
        ("fiscal_period_end", "2023-09-31", "invalid fiscal_period_end"),
    ],
)
def test_ingestion_rejects_bad_values(tmp_path, source_rows, column, value, message):
    source_rows[0][column] = value
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)
    database_path = tmp_path / "staging.duckdb"

    with pytest.raises(ValueError, match=message):
        ingest_factset_fundamentals(database_path, path)
    assert not database_path.exists()


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("2023-11-14T21:00:00", "invalid timezone-aware available_at"),
        ("2023-09-29T23:59:59Z", "available_at must be later than fiscal_period_end"),
        ("2023-09-30T23:59:59Z", "available_at must be later than fiscal_period_end"),
        ("2023-10-01T00:10:00+05:30", "available_at must be later than fiscal_period_end"),
    ],
)
def test_ingestion_rejects_invalid_availability(tmp_path, source_rows, value, message):
    source_rows[0]["available_at"] = value
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)

    with pytest.raises(ValueError, match=message):
        ingest_factset_fundamentals(tmp_path / "staging.duckdb", path)


def test_ingestion_requires_exactly_500_observations(tmp_path, source_rows):
    path = write_csv(tmp_path / "fundamentals.csv", source_rows[1:])

    with pytest.raises(ValueError, match="Expected 500 FactSet observations, got 499"):
        ingest_factset_fundamentals(tmp_path / "staging.duckdb", path)


def test_ingestion_rejects_blank_internal_id(tmp_path, master_rows):
    master_rows[0]["security_id"] = " \t"
    master_path = write_csv(tmp_path / "security_master.csv", master_rows)

    with pytest.raises(ValueError, match="blank security_id"):
        ingest_factset_fundamentals(tmp_path / "staging.duckdb", security_master_path=master_path)


def test_unmapped_vendor_id_preserves_existing_snapshot(staged_database, tmp_path, source_rows):
    before = staging_snapshot(staged_database)
    source_rows[0]["factset_id"] = "SYNTH-FDS-UNKNOWN"
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)

    with pytest.raises(ValueError, match="unmapped factset_id"):
        ingest_factset_fundamentals(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_failed_insert_rolls_back_replacement(staged_database, tmp_path, source_rows):
    with duckdb.connect(str(staged_database)) as database:
        # Distinct source IDs pass feed validation but can violate this index.
        database.execute(
            "CREATE UNIQUE INDEX lower_factset_source_id ON stg_factset_fundamentals (lower(source_record_id))"
        )
    before = staging_snapshot(staged_database)
    conflicting_id = source_rows[1]["source_record_id"].lower()
    source_rows[0]["source_record_id"] = conflicting_id
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)

    with pytest.raises(duckdb.ConstraintException, match=f'duplicate key "{conflicting_id}"'):
        ingest_factset_fundamentals(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_successful_ingestion_replaces_stale_rows(staged_database, tmp_path, source_rows):
    original_id = source_rows[0]["source_record_id"]
    revised_id = original_id + "-revised"
    source_rows[0].update(
        source_record_id=revised_id,
        book_equity_usd="999999999999999999.99",
        available_at="2023-09-30T20:16:00.123456-04:00",
    )
    path = write_csv(tmp_path / "fundamentals.csv", source_rows)

    assert ingest_factset_fundamentals(staged_database, path) == 500
    with duckdb.connect(str(staged_database), read_only=True) as database:
        count = database.execute("SELECT count(*) FROM stg_factset_fundamentals").fetchone()
        records = database.execute(
            """
            SELECT source_record_id, book_equity_usd, available_at
            FROM stg_factset_fundamentals
            WHERE source_record_id IN (?, ?)
            """,
            [original_id, revised_id],
        ).fetchall()

    assert count == (500,)
    assert records == [
        (
            revised_id,
            Decimal("999999999999999999.99"),
            datetime(2023, 10, 1, 0, 16, 0, 123456, timezone.utc),
        ),
    ]


def test_repeated_ingestion_is_idempotent(staged_database):
    before = staging_snapshot(staged_database)

    assert ingest_factset_fundamentals(staged_database) == 500
    assert staging_snapshot(staged_database) == before
