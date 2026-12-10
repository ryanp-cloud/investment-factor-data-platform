import csv
from datetime import date, datetime, timezone

import duckdb
import pytest

from src.ingest_barra_risk_exposures import (
    RISK_EXPOSURES_PATH,
    SECURITY_MASTER_PATH,
    ingest_barra_risk_exposures,
)


@pytest.fixture
def staged_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_barra_risk_exposures(path) == 1_200
    return path


@pytest.fixture
def source_rows():
    with RISK_EXPOSURES_PATH.open(encoding="utf-8", newline="") as source:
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
            "SELECT * FROM stg_barra_risk_exposures ORDER BY source_record_id"
        ).fetchall()


def test_ingestion_publishes_full_typed_snapshot(staged_database, source_rows):
    raw = source_rows[0]
    numeric_columns = (
        "market_beta",
        "size_exposure",
        "value_exposure",
        "momentum_exposure",
        "volatility_exposure",
        "specific_risk_annualized",
    )
    with duckdb.connect(str(staged_database), read_only=True) as database:
        counts = database.execute(
            """
            SELECT count(*), count(DISTINCT security_id), count(DISTINCT risk_date)
            FROM stg_barra_risk_exposures
            """
        ).fetchone()
        column_types = {
            column[0]: column[1]
            for column in database.execute("DESCRIBE stg_barra_risk_exposures").fetchall()
        }
        row = database.execute(
            """
            SELECT barra_id, risk_date, market_beta, size_exposure, value_exposure,
                   momentum_exposure, volatility_exposure, specific_risk_annualized, available_at
            FROM stg_barra_risk_exposures
            WHERE source_record_id = ?
            """,
            [raw["source_record_id"]],
        ).fetchone()
        assert database.execute("SHOW TABLES").fetchall() == [("stg_barra_risk_exposures",)]

    assert counts == (1_200, 50, 24)
    assert column_types == {
        "source_record_id": "VARCHAR",
        "barra_id": "VARCHAR",
        "security_id": "VARCHAR",
        "risk_date": "DATE",
        **dict.fromkeys(numeric_columns, "DOUBLE"),
        "available_at": "TIMESTAMP WITH TIME ZONE",
    }
    assert row == (
        raw["barra_id"],
        date.fromisoformat(raw["risk_date"]),
        *(float(raw[column]) for column in numeric_columns),
        datetime.fromisoformat(raw["available_at"]),
    )


def test_ingestion_maps_all_50_barra_ids(staged_database, master_rows):
    expected = {(row["barra_id"], row["security_id"]) for row in master_rows}
    with duckdb.connect(str(staged_database), read_only=True) as database:
        mapped = database.execute(
            "SELECT DISTINCT barra_id, security_id FROM stg_barra_risk_exposures"
        ).fetchall()

    assert len(expected) == 50
    assert set(mapped) == expected


def test_ingestion_preserves_negative_style_exposures(staged_database):
    with duckdb.connect(str(staged_database), read_only=True) as database:
        minima = database.execute(
            """
            SELECT min(size_exposure), min(value_exposure),
                   min(momentum_exposure), min(volatility_exposure)
            FROM stg_barra_risk_exposures
            """
        ).fetchone()

    assert all(value < 0 for value in minima)


@pytest.mark.parametrize(
    ("column", "message"),
    [
        ("source_record_id", "duplicate source_record_id"),
        ("risk_date", "duplicate security_id/risk_date"),
    ],
)
def test_ingestion_rejects_duplicates(tmp_path, source_rows, column, message):
    first = source_rows[0]
    later = next(row for row in source_rows[1:] if row["barra_id"] == first["barra_id"])
    later[column] = first[column]
    path = write_csv(tmp_path / "risk.csv", source_rows)

    with pytest.raises(ValueError, match=message):
        ingest_barra_risk_exposures(tmp_path / "staging.duckdb", path)


@pytest.mark.parametrize(
    ("column", "value", "message"),
    [
        ("source_record_id", " \t", "blank source_record_id"),
        ("barra_id", "", "blank barra_id"),
        ("risk_date", "2024-01-32", "invalid month-end risk_date"),
        ("risk_date", "2024-01-30", "invalid month-end risk_date"),
        ("market_beta", "NaN", "invalid market_beta"),
        ("size_exposure", "Inf", "invalid size_exposure"),
        ("value_exposure", "-Inf", "invalid value_exposure"),
        ("momentum_exposure", "NaN", "invalid momentum_exposure"),
        ("volatility_exposure", "1e999", "invalid volatility_exposure"),
        ("specific_risk_annualized", "Inf", "invalid specific_risk_annualized"),
        ("market_beta", "0", "nonpositive market_beta"),
        ("specific_risk_annualized", "-0.01", "nonpositive specific_risk_annualized"),
        ("available_at", "2024-01-31T21:30:00", "invalid timezone-aware available_at"),
        ("available_at", "2024-01-30T23:59:59Z", "available_at must be on or after risk_date"),
        ("available_at", "2024-01-30T19:00:00-05:00", "available_at must be on or after risk_date"),
        ("available_at", "2024-01-31T04:59:59Z", "available_at must be on or after risk_date"),
    ],
)
def test_ingestion_rejects_bad_values(tmp_path, source_rows, column, value, message):
    source_rows[0][column] = value
    path = write_csv(tmp_path / "risk.csv", source_rows)
    database_path = tmp_path / "staging.duckdb"

    with pytest.raises(ValueError, match=message):
        ingest_barra_risk_exposures(database_path, path)
    assert not database_path.exists()


def test_ingestion_requires_exactly_1200_observations(tmp_path, source_rows):
    path = write_csv(tmp_path / "risk.csv", source_rows[1:])

    with pytest.raises(ValueError, match="Expected 1,200 Barra observations, got 1,199"):
        ingest_barra_risk_exposures(tmp_path / "staging.duckdb", path)


def test_ingestion_requires_exactly_50_securities(tmp_path, source_rows, master_rows):
    extra_id = "SYNTH-BARRA-EXTRA"
    master_rows.append({**master_rows[0], "barra_id": extra_id, "security_id": "US-EQ-EXTRA"})
    source_rows[0]["barra_id"] = extra_id
    master_path = write_csv(tmp_path / "security_master.csv", master_rows)
    path = write_csv(tmp_path / "risk.csv", source_rows)

    with pytest.raises(ValueError, match="got 51 securities across 24 dates"):
        ingest_barra_risk_exposures(tmp_path / "staging.duckdb", path, master_path)


def test_unmapped_barra_id_preserves_existing_snapshot(staged_database, tmp_path, source_rows):
    before = staging_snapshot(staged_database)
    source_rows[0]["barra_id"] = "SYNTH-BARRA-UNKNOWN"
    path = write_csv(tmp_path / "risk.csv", source_rows)

    with pytest.raises(ValueError, match="unmapped barra_id"):
        ingest_barra_risk_exposures(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_failed_insert_rolls_back_replacement(staged_database, tmp_path, source_rows):
    with duckdb.connect(str(staged_database)) as database:
        # Distinct source IDs pass feed validation but can violate this index.
        database.execute(
            "CREATE UNIQUE INDEX lower_barra_source_id ON stg_barra_risk_exposures (lower(source_record_id))"
        )
    before = staging_snapshot(staged_database)
    conflicting_id = source_rows[1]["source_record_id"].lower()
    source_rows[0]["source_record_id"] = conflicting_id
    path = write_csv(tmp_path / "risk.csv", source_rows)

    with pytest.raises(duckdb.ConstraintException, match=f'duplicate key "{conflicting_id}"'):
        ingest_barra_risk_exposures(staged_database, path)
    assert staging_snapshot(staged_database) == before


def test_replacement_allows_same_day_availability(staged_database, tmp_path, source_rows):
    original_id = source_rows[0]["source_record_id"]
    revised_id = original_id + "-revised"
    source_rows[0].update(
        source_record_id=revised_id,
        momentum_exposure="-1.25",
        available_at="2024-01-31T16:30:00-05:00",
    )
    path = write_csv(tmp_path / "risk.csv", source_rows)

    assert ingest_barra_risk_exposures(staged_database, path) == 1_200
    with duckdb.connect(str(staged_database), read_only=True) as database:
        records = database.execute(
            """
            SELECT source_record_id, momentum_exposure, available_at
            FROM stg_barra_risk_exposures
            WHERE source_record_id IN (?, ?)
            """,
            [original_id, revised_id],
        ).fetchall()

    assert records == [(revised_id, -1.25, datetime(2024, 1, 31, 21, 30, tzinfo=timezone.utc))]


def test_staging_constraint_rejects_previous_new_york_date(staged_database, source_rows):
    available_at = datetime.fromisoformat("2024-01-30T19:00:00-05:00")
    with duckdb.connect(str(staged_database)) as database:
        with pytest.raises(duckdb.ConstraintException, match="CHECK constraint failed"):
            database.execute(
                "UPDATE stg_barra_risk_exposures SET available_at = ? WHERE source_record_id = ?",
                [available_at, source_rows[0]["source_record_id"]],
            )


def test_repeated_ingestion_is_idempotent(staged_database):
    before = staging_snapshot(staged_database)

    assert ingest_barra_risk_exposures(staged_database) == 1_200
    assert staging_snapshot(staged_database) == before
