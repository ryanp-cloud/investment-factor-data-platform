from datetime import date, datetime, timedelta, timezone

import duckdb
import pytest

from src.ingest_barra_risk_exposures import ingest_barra_risk_exposures
from src.ingest_bloomberg_prices import ingest_bloomberg_prices
from src.ingest_factset_fundamentals import ingest_factset_fundamentals
from src.publish_canonical_barra_risk import (
    ASOF_QUERY_PATH,
    SCHEMA_PATH,
    parse_asof,
    publish_canonical_barra_risk,
)
from src.publish_canonical_fundamentals import publish_canonical_fundamentals
from src.publish_canonical_prices import publish_canonical_prices


FIRST_SECURITY = "US-EQ-0001"
FIRST_RISK_DATE = date(2024, 1, 31)
FIRST_RELEASE = datetime(2024, 1, 31, 21, 30, tzinfo=timezone.utc)
FIRST_YEAR_CUTOFF = datetime(2025, 1, 1, tzinfo=timezone.utc)
FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
VALID_RECORD = {
    "security_id": FIRST_SECURITY,
    "risk_date": FIRST_RISK_DATE,
    "asof_timestamp": FIRST_RELEASE,
    "market_beta": 0.669215,
    "size_exposure": 0.821073,
    "value_exposure": 1.503074,
    "momentum_exposure": -1.964491,
    "volatility_exposure": 0.368699,
    "specific_risk_annualized": 0.175747,
    "selected_vendor": "barra",
    "source_record_id": "SYNTH-BARRA-0001-2024-01-31",
    "available_at": FIRST_RELEASE,
}


@pytest.fixture
def staged_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_barra_risk_exposures(path) == 1_200
    return path


def amend_staged_risk(path, changes, *, security_id=FIRST_SECURITY):
    assignments = ", ".join(f"{column} = ?" for column in changes)
    with duckdb.connect(str(path)) as database:
        database.execute(
            f"UPDATE stg_barra_risk_exposures SET {assignments} WHERE security_id = ? AND risk_date = ?",
            [*changes.values(), security_id, FIRST_RISK_DATE],
        )


def canonical_history(path):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            """
            SELECT * FROM canonical_monthly_risk_exposures
            ORDER BY security_id, risk_date, asof_timestamp
            """
        ).fetchall()


def risk_asof(path, cutoff):
    with duckdb.connect(str(path), read_only=True) as database:
        return database.execute(
            ASOF_QUERY_PATH.read_text(encoding="utf-8"), {"cutoff": cutoff}
        ).fetchall()


def insert_canonical_risk(database, **changes):
    database.execute(
        "INSERT INTO canonical_monthly_risk_exposures VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        list((VALID_RECORD | changes).values()),
    )


def test_release_cutoffs_control_publication_and_historical_visibility(staged_database):
    cutoffs = (
        (FIRST_RELEASE - timedelta(microseconds=1), 0, 0),
        (FIRST_RELEASE, 50, 50),
        (FIRST_YEAR_CUTOFF, 550, 600),
        (FULL_CUTOFF, 600, 1_200),
    )
    for cutoff, added, _ in cutoffs:
        assert publish_canonical_barra_risk(staged_database, cutoff) == added

    for cutoff, _, visible in cutoffs:
        rows = risk_asof(staged_database, cutoff)
        assert len(rows) == visible
        assert all(row[2] <= cutoff and row[-1] <= cutoff for row in rows)
    assert len(canonical_history(staged_database)) == 1_200


def test_publication_keeps_all_six_double_values_and_lineage(staged_database):
    precise_values = {
        "market_beta": 1.1234567890123457,
        "size_exposure": -0.12345678901234567,
        "value_exposure": -0.23456789012345678,
        "momentum_exposure": -0.34567890123456789,
        "volatility_exposure": -0.45678901234567891,
        "specific_risk_annualized": 0.23456789012345678,
    }
    amend_staged_risk(staged_database, precise_values)
    assert publish_canonical_barra_risk(staged_database, FULL_CUTOFF) == 1_200

    with duckdb.connect(str(staged_database), read_only=True) as database:
        columns = database.execute("DESCRIBE canonical_monthly_risk_exposures").fetchall()
        matched_counts = database.execute(
            """
            SELECT count(*), count(DISTINCT canonical.security_id), count(DISTINCT canonical.risk_date)
            FROM canonical_monthly_risk_exposures AS canonical
            JOIN stg_barra_risk_exposures AS staged USING (security_id, risk_date)
            WHERE canonical.asof_timestamp = ?
              AND canonical.selected_vendor = 'barra'
              AND canonical.source_record_id = staged.source_record_id
              AND canonical.available_at = staged.available_at
              AND canonical.market_beta = staged.market_beta
              AND canonical.size_exposure = staged.size_exposure
              AND canonical.value_exposure = staged.value_exposure
              AND canonical.momentum_exposure = staged.momentum_exposure
              AND canonical.volatility_exposure = staged.volatility_exposure
              AND canonical.specific_risk_annualized = staged.specific_risk_annualized
            """,
            [FULL_CUTOFF],
        ).fetchone()
        stored_values = database.execute(
            """
            SELECT market_beta, size_exposure, value_exposure, momentum_exposure,
                   volatility_exposure, specific_risk_annualized
            FROM canonical_monthly_risk_exposures
            WHERE security_id = ? AND risk_date = ?
            """,
            [FIRST_SECURITY, FIRST_RISK_DATE],
        ).fetchone()

    assert matched_counts == (1_200, 50, 24)
    assert stored_values == tuple(precise_values.values())
    assert {column[0]: column[1] for column in columns} == {
        "security_id": "VARCHAR",
        "risk_date": "DATE",
        "asof_timestamp": "TIMESTAMP WITH TIME ZONE",
        **dict.fromkeys(precise_values, "DOUBLE"),
        "selected_vendor": "VARCHAR",
        "source_record_id": "VARCHAR",
        "available_at": "TIMESTAMP WITH TIME ZONE",
    }


def test_same_cutoff_rerun_and_later_unchanged_cutoff_append_zero(staged_database):
    assert publish_canonical_barra_risk(staged_database, FULL_CUTOFF) == 1_200
    initial = canonical_history(staged_database)

    equivalent_cutoff = parse_asof("2025-12-31T19:00:00-05:00")
    assert publish_canonical_barra_risk(staged_database, equivalent_cutoff) == 0
    assert publish_canonical_barra_risk(staged_database, FULL_CUTOFF + timedelta(days=1)) == 0
    assert canonical_history(staged_database) == initial


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("market_beta", 1.201),
        ("size_exposure", -0.5),
        ("specific_risk_annualized", 0.212345),
        ("source_record_id", "synthetic-conflicting-barra-record"),
        ("available_at", FIRST_RELEASE - timedelta(microseconds=1)),
    ],
)
def test_same_cutoff_conflicts_preserve_committed_history(staged_database, column, value):
    assert publish_canonical_barra_risk(staged_database, FIRST_RELEASE) == 50
    initial = canonical_history(staged_database)
    amend_staged_risk(staged_database, {column: value})

    with pytest.raises(ValueError, match="Conflicting canonical risk exposure for US-EQ-0001 on 2024-01-31"):
        publish_canonical_barra_risk(staged_database, FIRST_RELEASE)

    assert canonical_history(staged_database) == initial


@pytest.mark.parametrize("value_changes", [{}, {"momentum_exposure": -0.9876543210987654}])
def test_later_corrections_preserve_earlier_results(staged_database, value_changes):
    assert publish_canonical_barra_risk(staged_database, FIRST_RELEASE) == 50
    original = canonical_history(staged_database)[0]
    release = datetime(2024, 2, 1, 14, tzinfo=timezone.utc)
    correction_cutoff = release + timedelta(hours=1)
    corrections = {
        **value_changes,
        "source_record_id": "synthetic-barra-correction",
        "available_at": release,
    }
    amend_staged_risk(staged_database, corrections)

    assert publish_canonical_barra_risk(staged_database, release - timedelta(microseconds=1)) == 0
    assert publish_canonical_barra_risk(staged_database, correction_cutoff) == 1
    assert publish_canonical_barra_risk(staged_database, correction_cutoff + timedelta(hours=1)) == 0

    revised_fields = dict(zip(VALID_RECORD, original, strict=True))
    revised_fields.update(corrections, asof_timestamp=correction_cutoff)
    revised = tuple(revised_fields.values())
    key = (FIRST_SECURITY, FIRST_RISK_DATE)
    history = canonical_history(staged_database)
    assert len(history) == 51
    assert [row for row in history if row[:2] == key] == [original, revised]
    assert [row for row in risk_asof(staged_database, release) if row[:2] == key] == [original]
    assert [row for row in risk_asof(staged_database, correction_cutoff) if row[:2] == key] == [revised]


def test_same_new_york_risk_date_survives_utc_date_rollover(staged_database):
    same_market_day = datetime.fromisoformat("2024-01-31T23:55:00-05:00")
    amend_staged_risk(staged_database, {"available_at": same_market_day})

    assert publish_canonical_barra_risk(staged_database, same_market_day) == 50
    row = next(row for row in risk_asof(staged_database, same_market_day) if row[0] == FIRST_SECURITY)

    assert row[1] == FIRST_RISK_DATE
    assert row[-1] == datetime(2024, 2, 1, 4, 55, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("risk_date", "local_midnight"),
    [
        (FIRST_RISK_DATE, datetime(2024, 1, 31, 5, tzinfo=timezone.utc)),
        (date(2024, 7, 31), datetime(2024, 7, 31, 4, tzinfo=timezone.utc)),
    ],
)
def test_schema_uses_new_york_midnight_in_winter_and_summer(risk_date, local_midnight):
    with duckdb.connect() as database:
        database.execute("SET TimeZone = 'America/Los_Angeles'")
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        insert_canonical_risk(
            database, risk_date=risk_date, asof_timestamp=local_midnight, available_at=local_midnight
        )
        with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
            database.execute(
                "UPDATE canonical_monthly_risk_exposures SET available_at = ?",
                [local_midnight - timedelta(microseconds=1)],
            )


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("market_beta", float("nan")),
        ("market_beta", 0.0),
        ("size_exposure", float("inf")),
        ("value_exposure", float("-inf")),
        ("momentum_exposure", float("nan")),
        ("volatility_exposure", float("inf")),
        ("specific_risk_annualized", float("-inf")),
        ("specific_risk_annualized", -0.01),
        ("security_id", " \t"),
        ("selected_vendor", ""),
        ("source_record_id", " "),
        ("available_at", FIRST_RELEASE + timedelta(microseconds=1)),
    ],
)
def test_schema_rejects_invalid_canonical_risk_records(column, value):
    with duckdb.connect() as database:
        database.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
        with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
            insert_canonical_risk(database, **{column: value})


def test_naive_cutoff_is_rejected_before_opening_the_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    with pytest.raises(ValueError, match="explicit UTC offset"):
        publish_canonical_barra_risk(path, datetime(2024, 1, 31, 21, 30))
    assert not path.exists()


def test_failed_insert_rolls_back_all_other_changes(staged_database):
    assert publish_canonical_barra_risk(staged_database, FIRST_RELEASE) == 50
    initial = canonical_history(staged_database)
    with duckdb.connect(str(staged_database)) as database:
        # The lineage index forces an insert failure after the publisher accepts the staged batch.
        database.execute(
            """
            CREATE UNIQUE INDEX lower_canonical_barra_source
            ON canonical_monthly_risk_exposures (lower(source_record_id))
            """
        )
    conflicting_id = VALID_RECORD["source_record_id"].lower()
    amend_staged_risk(staged_database, {"source_record_id": conflicting_id})
    amend_staged_risk(
        staged_database,
        {"source_record_id": "synthetic-valid-risk-correction", "momentum_exposure": -0.125},
        security_id="US-EQ-0002",
    )

    with pytest.raises(duckdb.ConstraintException, match=f"(?i)duplicate key.*{conflicting_id}"):
        publish_canonical_barra_risk(staged_database, FULL_CUTOFF)

    assert canonical_history(staged_database) == initial


def test_publication_preserves_other_canonical_tables_and_all_staging(staged_database):
    assert ingest_bloomberg_prices(staged_database) == 26_100
    assert ingest_factset_fundamentals(staged_database) == 500
    assert publish_canonical_prices(staged_database, FULL_CUTOFF) == 26_100
    facts_cutoff = datetime(2026, 3, 1, tzinfo=timezone.utc)
    assert publish_canonical_fundamentals(staged_database, facts_cutoff) == 500
    existing_tables = (
        "canonical_daily_prices",
        "canonical_quarterly_fundamentals",
        "stg_barra_risk_exposures",
        "stg_bloomberg_prices",
        "stg_factset_fundamentals",
    )
    with duckdb.connect(str(staged_database), read_only=True) as database:
        before = {
            table: database.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()
            for table in existing_tables
        }

    assert publish_canonical_barra_risk(staged_database, FULL_CUTOFF) == 1_200
    assert publish_canonical_prices(staged_database, FULL_CUTOFF) == 0
    assert publish_canonical_fundamentals(staged_database, facts_cutoff) == 0

    with duckdb.connect(str(staged_database), read_only=True) as database:
        assert {name for (name,) in database.execute("SHOW TABLES").fetchall()} == {
            *existing_tables,
            "canonical_monthly_risk_exposures",
        }
        for table, rows in before.items():
            assert database.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() == rows
