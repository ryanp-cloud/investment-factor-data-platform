import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import duckdb
import pytest

from src.ingest_barra_risk_exposures import ingest_barra_risk_exposures
from src.ingest_bloomberg_prices import ingest_bloomberg_prices
from src.ingest_factset_fundamentals import SECURITY_MASTER_PATH, ingest_factset_fundamentals
from src.publish_canonical_fundamentals import (
    ASOF_QUERY_PATH,
    SCHEMA_PATH,
    parse_asof,
    publish_canonical_fundamentals,
)
from src.publish_canonical_prices import publish_canonical_prices


FIRST_SECURITY = "US-EQ-0001"
FIRST_PERIOD_END = date(2023, 9, 30)
JANUARY_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
MARCH_CUTOFF = datetime(2026, 3, 1, tzinfo=timezone.utc)


@pytest.fixture
def staged_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_factset_fundamentals(path) == 500
    return path


def amend_staged_fundamentals(path, changes, *, security_id=FIRST_SECURITY):
    assignments = ", ".join(f"{column} = ?" for column in changes)
    with duckdb.connect(str(path)) as database:
        database.execute(
            f"""
            UPDATE stg_factset_fundamentals SET {assignments}
            WHERE security_id = ? AND fiscal_period_end = ?
            """,
            [*changes.values(), security_id, FIRST_PERIOD_END],
        )


def canonical_history(path):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            """
            SELECT * FROM canonical_quarterly_fundamentals
            ORDER BY security_id, fiscal_period_end, asof_timestamp
            """
        ).fetchall()


def fundamentals_asof(path, cutoff):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            ASOF_QUERY_PATH.read_text(encoding="utf-8"), {"cutoff": cutoff}
        ).fetchall()


def test_publication_respects_source_and_query_cutoffs(staged_database):
    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    assert fundamentals_asof(staged_database, JANUARY_CUTOFF - timedelta(microseconds=1)) == []

    january = fundamentals_asof(staged_database, JANUARY_CUTOFF)
    assert len(january) == 450
    assert len({row[0] for row in january}) == 50
    assert max(row[1] for row in january) == date(2025, 9, 30)
    assert all(row[-1] <= JANUARY_CUTOFF for row in january)

    assert publish_canonical_fundamentals(staged_database, MARCH_CUTOFF) == 50
    march = fundamentals_asof(staged_database, MARCH_CUTOFF)
    assert len(march) == len(canonical_history(staged_database)) == 500
    assert {row[1] for row in march if row[2] == MARCH_CUTOFF} == {date(2025, 12, 31)}
    assert set(fundamentals_asof(staged_database, JANUARY_CUTOFF)) == set(january)
    q4_release = datetime(2026, 2, 14, 21, tzinfo=timezone.utc)
    assert set(fundamentals_asof(staged_database, q4_release)) == set(january)


def test_full_publication_preserves_lineage_and_all_security_mappings(staged_database):
    assert publish_canonical_fundamentals(staged_database, MARCH_CUTOFF) == 500
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_mappings = {(row["security_id"], row["factset_id"]) for row in csv.DictReader(source)}

    with duckdb.connect(str(staged_database), read_only=True) as database:
        exact_matches = database.execute(
            """
            SELECT count(*)
            FROM canonical_quarterly_fundamentals AS canonical
            JOIN stg_factset_fundamentals AS staged USING (security_id, fiscal_period_end)
            WHERE canonical.asof_timestamp = ?
              AND canonical.selected_vendor = 'factset'
              AND canonical.book_equity_usd = staged.book_equity_usd
              AND canonical.shares_outstanding = staged.shares_outstanding
              AND canonical.currency = staged.currency
              AND canonical.source_record_id = staged.source_record_id
              AND canonical.available_at = staged.available_at
            """,
            [MARCH_CUTOFF],
        ).fetchone()
        mapped = database.execute(
            """
            SELECT DISTINCT canonical.security_id, staged.factset_id
            FROM canonical_quarterly_fundamentals AS canonical
            JOIN stg_factset_fundamentals AS staged USING (source_record_id)
            """
        ).fetchall()

    assert exact_matches == (500,)
    assert len(expected_mappings) == 50
    assert set(mapped) == expected_mappings


def test_publication_retains_exact_decimal_and_bigint_values(staged_database):
    equity = Decimal("999999999999999999.99")
    shares = 9_223_372_036_854_775_807
    amend_staged_fundamentals(staged_database, {"book_equity_usd": equity, "shares_outstanding": shares})

    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    with duckdb.connect(str(staged_database), read_only=True) as database:
        columns = database.execute("DESCRIBE canonical_quarterly_fundamentals").fetchall()
        stored = database.execute(
            """
            SELECT book_equity_usd, shares_outstanding
            FROM canonical_quarterly_fundamentals
            WHERE security_id = ? AND fiscal_period_end = ?
            """,
            [FIRST_SECURITY, FIRST_PERIOD_END],
        ).fetchone()

    assert {column[0]: column[1] for column in columns} == {
        "security_id": "VARCHAR",
        "fiscal_period_end": "DATE",
        "asof_timestamp": "TIMESTAMP WITH TIME ZONE",
        "book_equity_usd": "DECIMAL(20,2)",
        "shares_outstanding": "BIGINT",
        "currency": "VARCHAR",
        "selected_vendor": "VARCHAR",
        "source_record_id": "VARCHAR",
        "available_at": "TIMESTAMP WITH TIME ZONE",
    }
    assert stored == (equity, shares)


def test_identical_reruns_are_idempotent(staged_database):
    assert publish_canonical_fundamentals(staged_database, MARCH_CUTOFF) == 500
    initial = canonical_history(staged_database)

    equivalent_cutoff = parse_asof("2026-02-28T19:00:00-05:00")
    assert publish_canonical_fundamentals(staged_database, equivalent_cutoff) == 0
    assert publish_canonical_fundamentals(staged_database, MARCH_CUTOFF + timedelta(days=1)) == 0
    assert canonical_history(staged_database) == initial


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("book_equity_usd", Decimal("5400012345.67")),
        ("shares_outstanding", 560_000_001),
        ("currency", "CAD"),
        ("source_record_id", "synthetic-conflicting-factset-record"),
        ("available_at", datetime(2023, 11, 14, 20, 59, 59, tzinfo=timezone.utc)),
    ],
)
def test_same_cutoff_conflicts_preserve_committed_history(staged_database, column, value):
    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    initial = canonical_history(staged_database)
    amend_staged_fundamentals(staged_database, {column: value})

    with pytest.raises(ValueError, match="Conflicting canonical fundamentals for US-EQ-0001 on 2023-09-30"):
        publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF)

    assert canonical_history(staged_database) == initial


@pytest.mark.parametrize("value_changes", [{}, {"book_equity_usd": Decimal("5400012345.67")}])
def test_later_restatements_preserve_historical_asof_results(staged_database, value_changes):
    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    original = canonical_history(staged_database)[0]
    release = datetime(2026, 1, 5, 21, tzinfo=timezone.utc)
    restatement_cutoff = datetime(2026, 1, 6, tzinfo=timezone.utc)
    amend_staged_fundamentals(
        staged_database,
        {
            **value_changes,
            "source_record_id": "synthetic-factset-restatement",
            "available_at": release,
        },
    )

    assert publish_canonical_fundamentals(staged_database, release - timedelta(microseconds=1)) == 0
    assert publish_canonical_fundamentals(staged_database, restatement_cutoff) == 1
    assert publish_canonical_fundamentals(staged_database, restatement_cutoff + timedelta(hours=1)) == 0

    restated = (
        FIRST_SECURITY,
        FIRST_PERIOD_END,
        restatement_cutoff,
        value_changes.get("book_equity_usd", original[3]),
        original[4],
        original[5],
        "factset",
        "synthetic-factset-restatement",
        release,
    )
    key = (FIRST_SECURITY, FIRST_PERIOD_END)
    history = canonical_history(staged_database)
    assert len(history) == 451
    assert [row for row in history if row[:2] == key] == [original, restated]
    assert [row for row in fundamentals_asof(staged_database, release) if row[:2] == key] == [original]
    assert [row for row in fundamentals_asof(staged_database, restatement_cutoff) if row[:2] == key] == [restated]


def test_missing_staging_rolls_back_canonical_table_creation(tmp_path):
    path = tmp_path / "empty.duckdb"
    with pytest.raises(duckdb.CatalogException, match="stg_factset_fundamentals"):
        publish_canonical_fundamentals(path, JANUARY_CUTOFF)
    with duckdb.connect(str(path), read_only=True) as database:
        assert database.execute("SHOW TABLES").fetchall() == []


def test_failed_insert_rolls_back_other_changes_in_the_batch(staged_database):
    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    initial = canonical_history(staged_database)
    with duckdb.connect(str(staged_database)) as database:
        # A case-insensitive lineage index forces an insert-time failure after validation.
        database.execute(
            """
            CREATE UNIQUE INDEX lower_canonical_factset_source
            ON canonical_quarterly_fundamentals (lower(source_record_id))
            """
        )
    conflicting_id = initial[0][7].lower()
    amend_staged_fundamentals(staged_database, {"source_record_id": conflicting_id})
    amend_staged_fundamentals(
        staged_database,
        {"source_record_id": "synthetic-valid-restatement", "shares_outstanding": 560_000_001},
        security_id="US-EQ-0002",
    )

    with pytest.raises(duckdb.ConstraintException, match=f"(?i)duplicate key.*{conflicting_id}"):
        publish_canonical_fundamentals(staged_database, MARCH_CUTOFF)

    assert canonical_history(staged_database) == initial
    assert len(fundamentals_asof(staged_database, MARCH_CUTOFF)) == 450


def test_publication_preserves_bloomberg_canonical_and_all_staging_tables(staged_database):
    assert ingest_bloomberg_prices(staged_database) == 26_100
    assert ingest_barra_risk_exposures(staged_database) == 1_200
    assert publish_canonical_prices(staged_database, JANUARY_CUTOFF) == 26_100
    existing_tables = (
        "canonical_daily_prices",
        "stg_bloomberg_prices",
        "stg_factset_fundamentals",
        "stg_barra_risk_exposures",
    )

    with duckdb.connect(str(staged_database), read_only=True) as database:
        before = {
            table: database.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()
            for table in existing_tables
        }

    assert publish_canonical_fundamentals(staged_database, JANUARY_CUTOFF) == 450
    assert publish_canonical_fundamentals(staged_database, MARCH_CUTOFF) == 50

    with duckdb.connect(str(staged_database), read_only=True) as database:
        assert {name for (name,) in database.execute("SHOW TABLES").fetchall()} == {
            *existing_tables,
            "canonical_quarterly_fundamentals",
        }
        for table, rows in before.items():
            assert database.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() == rows


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("security_id", " \t"),
        ("selected_vendor", ""),
        ("source_record_id", " "),
        ("book_equity_usd", Decimal("0.00")),
        ("shares_outstanding", -1),
        ("currency", "USDX"),
        ("available_at", JANUARY_CUTOFF + timedelta(microseconds=1)),
    ],
)
def test_schema_rejects_invalid_canonical_records(column, value):
    record = {
        "security_id": FIRST_SECURITY,
        "fiscal_period_end": FIRST_PERIOD_END,
        "asof_timestamp": JANUARY_CUTOFF,
        "book_equity_usd": Decimal("5423456789.01"),
        "shares_outstanding": 500_000_000,
        "currency": "USD",
        "selected_vendor": "factset",
        "source_record_id": "synthetic-factset-record",
        "available_at": JANUARY_CUTOFF,
    }
    record[column] = value
    with duckdb.connect() as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
            database.execute(
                "INSERT INTO canonical_quarterly_fundamentals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                list(record.values()),
            )
