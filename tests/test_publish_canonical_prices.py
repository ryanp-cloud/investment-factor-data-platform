import argparse
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import duckdb
import pytest

from src.ingest_bloomberg_prices import ingest_bloomberg_prices
from src.publish_canonical_prices import ASOF_QUERY_PATH, parse_asof, publish_canonical_prices


FIRST_SECURITY = "US-EQ-0001"
FIRST_TRADE_DATE = date(2024, 1, 2)
FIRST_CUTOFF = datetime(2024, 1, 2, 21, 15, tzinfo=timezone.utc)
FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def staged_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    return path


def amend_staged_price(path, changes, *, security_id=FIRST_SECURITY):
    assignments = ", ".join(f"{column} = ?" for column in changes)
    with duckdb.connect(str(path)) as database:
        database.execute(
            f"UPDATE stg_bloomberg_prices SET {assignments} WHERE security_id = ? AND trade_date = ?",
            [*changes.values(), security_id, FIRST_TRADE_DATE],
        )


def canonical_history(path):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            "SELECT * FROM canonical_daily_prices ORDER BY security_id, trade_date, asof_timestamp"
        ).fetchall()


def prices_asof(path, cutoff):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            ASOF_QUERY_PATH.read_text(encoding="utf-8"), {"cutoff": cutoff}
        ).fetchall()


def test_complete_publication_preserves_all_staged_prices_and_lineage(staged_database):
    assert publish_canonical_prices(staged_database, FULL_CUTOFF) == 26_100
    with duckdb.connect(str(staged_database), read_only=True) as database:
        counts = database.execute(
            """
            SELECT count(*), count(DISTINCT security_id), count(DISTINCT trade_date)
            FROM canonical_daily_prices
            """
        ).fetchone()
        exact_matches = database.execute(
            """
            SELECT count(*)
            FROM canonical_daily_prices AS canonical
            JOIN stg_bloomberg_prices AS staged USING (security_id, trade_date)
            WHERE canonical.asof_timestamp = ?
              AND canonical.selected_vendor = 'bloomberg'
              AND canonical.close_price = staged.close_price
              AND canonical.adjusted_close_price = staged.adjusted_close_price
              AND canonical.currency = staged.currency
              AND canonical.source_record_id = staged.source_record_id
              AND canonical.available_at = staged.available_at
            """,
            [FULL_CUTOFF],
        ).fetchone()

    assert counts == (26_100, 50, 522)
    assert exact_matches == (26_100,)


def test_earlier_publication_excludes_future_observations(staged_database):
    before_first_prices = FIRST_CUTOFF - timedelta(microseconds=1)
    assert publish_canonical_prices(staged_database, before_first_prices) == 0
    assert prices_asof(staged_database, before_first_prices) == []
    assert publish_canonical_prices(staged_database, FIRST_CUTOFF) == 50

    earliest_prices = prices_asof(staged_database, FIRST_CUTOFF)
    assert len(earliest_prices) == 50
    assert all(row[1] == FIRST_TRADE_DATE for row in earliest_prices)
    assert all(row[-1] == FIRST_CUTOFF for row in earliest_prices)

    assert publish_canonical_prices(staged_database, FULL_CUTOFF) == 26_050
    assert len(prices_asof(staged_database, FULL_CUTOFF)) == 26_100
    assert set(prices_asof(staged_database, FIRST_CUTOFF)) == set(earliest_prices)


def test_publication_retains_six_decimal_places_and_source_metadata(staged_database):
    changes = {
        "close_price": Decimal("999999999999.999999"),
        "adjusted_close_price": Decimal("150.123456"),
        "currency": "CAD",
        "source_record_id": "synthetic-six-decimal-quote",
        "available_at": datetime.fromisoformat("2024-01-02T16:14:59.123456-05:00"),
    }
    amend_staged_price(staged_database, changes)
    assert publish_canonical_prices(staged_database, FIRST_CUTOFF) == 50
    row = next(row for row in prices_asof(staged_database, FIRST_CUTOFF) if row[0] == FIRST_SECURITY)

    assert row == (
        FIRST_SECURITY,
        FIRST_TRADE_DATE,
        FIRST_CUTOFF,
        changes["close_price"],
        changes["adjusted_close_price"],
        changes["currency"],
        "bloomberg",
        changes["source_record_id"],
        changes["available_at"],
    )


def test_repeating_same_cutoff_is_idempotent(staged_database):
    assert publish_canonical_prices(staged_database, FULL_CUTOFF) == 26_100
    original = canonical_history(staged_database)

    equivalent_cutoff = parse_asof("2025-12-31T19:00:00-05:00")
    assert publish_canonical_prices(staged_database, equivalent_cutoff) == 0
    assert canonical_history(staged_database) == original


@pytest.mark.parametrize(
    ("column", "changed_value"),
    [
        ("close_price", Decimal("205.987654")),
        ("adjusted_close_price", Decimal("204.321987")),
        ("currency", "CAD"),
        ("source_record_id", "synthetic-conflicting-quote"),
        ("available_at", FIRST_CUTOFF - timedelta(seconds=1)),
    ],
)
def test_same_cutoff_conflicts_preserve_committed_history(staged_database, column, changed_value):
    assert publish_canonical_prices(staged_database, FIRST_CUTOFF) == 50
    original = canonical_history(staged_database)
    amend_staged_price(staged_database, {column: changed_value})

    with pytest.raises(ValueError, match="Conflicting canonical price for US-EQ-0001 on 2024-01-02"):
        publish_canonical_prices(staged_database, FIRST_CUTOFF)

    assert canonical_history(staged_database) == original


@pytest.mark.parametrize("price_changes", [{}, {"adjusted_close_price": Decimal("206.012345")}])
def test_later_corrections_preserve_original_asof_results(staged_database, price_changes):
    assert publish_canonical_prices(staged_database, FIRST_CUTOFF) == 50
    original = canonical_history(staged_database)[0]
    correction_available = datetime(2024, 1, 3, 14, 15, tzinfo=timezone.utc)
    correction_cutoff = datetime(2024, 1, 3, 15, tzinfo=timezone.utc)
    amend_staged_price(
        staged_database,
        {
            **price_changes,
            "source_record_id": "synthetic-corrected-quote",
            "available_at": correction_available,
        },
    )

    assert publish_canonical_prices(staged_database, correction_available - timedelta(microseconds=1)) == 0
    assert publish_canonical_prices(staged_database, correction_cutoff) == 1
    assert publish_canonical_prices(staged_database, correction_cutoff + timedelta(hours=1)) == 0

    corrected = (
        FIRST_SECURITY,
        FIRST_TRADE_DATE,
        correction_cutoff,
        original[3],
        price_changes.get("adjusted_close_price", original[4]),
        original[5],
        "bloomberg",
        "synthetic-corrected-quote",
        correction_available,
    )
    assert len(canonical_history(staged_database)) == 51
    assert [
        row for row in canonical_history(staged_database) if row[0] == FIRST_SECURITY
    ] == [original, corrected]
    assert [
        row for row in prices_asof(staged_database, correction_available) if row[0] == FIRST_SECURITY
    ] == [original]
    assert [
        row for row in prices_asof(staged_database, correction_cutoff) if row[0] == FIRST_SECURITY
    ] == [corrected]


def test_failed_first_publication_rolls_back_table_creation(staged_database):
    # Staging permits this value at the SQL layer, but the canonical schema rejects it.
    amend_staged_price(staged_database, {"currency": "bad"})
    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        publish_canonical_prices(staged_database, FIRST_CUTOFF)

    with duckdb.connect(str(staged_database), read_only=True) as database:
        assert database.execute("SHOW TABLES").fetchall() == [("stg_bloomberg_prices",)]


def test_failed_insert_rolls_back_valid_changes_in_same_batch(staged_database):
    assert publish_canonical_prices(staged_database, FIRST_CUTOFF) == 50
    original = canonical_history(staged_database)
    amend_staged_price(staged_database, {"close_price": Decimal("205.987654")})
    amend_staged_price(staged_database, {"currency": "bad"}, security_id="US-EQ-0002")

    with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
        publish_canonical_prices(staged_database, FIRST_CUTOFF + timedelta(hours=1))

    assert canonical_history(staged_database) == original


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("2026-01-01T00:00:00", "explicit UTC offset"),
        ("not-a-timestamp", "ISO-8601 timestamp"),
        ("2026-01-01T00:00:00.1234567Z", "six fractional digits"),
    ],
)
def test_cutoff_requires_a_representable_timezone_aware_timestamp(value, message):
    with pytest.raises(argparse.ArgumentTypeError, match=message):
        parse_asof(value)
