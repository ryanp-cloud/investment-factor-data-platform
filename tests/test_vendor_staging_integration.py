import duckdb

from src.ingest_barra_risk_exposures import ingest_barra_risk_exposures
from src.ingest_bloomberg_prices import ingest_bloomberg_prices
from src.ingest_factset_fundamentals import ingest_factset_fundamentals


def other_vendor_snapshots(database):
    return (
        database.execute("SELECT * FROM stg_bloomberg_prices ORDER BY source_record_id").fetchall(),
        database.execute("SELECT * FROM stg_factset_fundamentals ORDER BY source_record_id").fetchall(),
    )


def test_three_vendor_loaders_share_one_database(tmp_path):
    path = tmp_path / "staging.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert ingest_factset_fundamentals(path) == 500
    assert ingest_barra_risk_exposures(path) == 1_200

    with duckdb.connect(str(path)) as database:
        assert database.execute("SHOW TABLES").fetchall() == [
            ("stg_barra_risk_exposures",),
            ("stg_bloomberg_prices",),
            ("stg_factset_fundamentals",),
        ]
        # Retain a distinct committed value in each table to catch accidental reloading.
        database.execute(
            """
            UPDATE stg_bloomberg_prices SET volume = volume + 1
            WHERE source_record_id = (SELECT min(source_record_id) FROM stg_bloomberg_prices)
            """
        )
        database.execute(
            """
            UPDATE stg_factset_fundamentals SET shares_outstanding = shares_outstanding + 1
            WHERE source_record_id = (SELECT min(source_record_id) FROM stg_factset_fundamentals)
            """
        )
        before = other_vendor_snapshots(database)
        assert tuple(map(len, before)) == (26_100, 500)
        assert database.execute("SELECT count(*) FROM stg_barra_risk_exposures").fetchone() == (1_200,)

    assert ingest_barra_risk_exposures(path) == 1_200

    with duckdb.connect(str(path), read_only=True) as database:
        assert other_vendor_snapshots(database) == before
        assert database.execute("SELECT count(*) FROM stg_barra_risk_exposures").fetchone() == (1_200,)
