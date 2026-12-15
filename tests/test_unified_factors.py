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

import src.build_factor_dataset as unified
from src.compute_beta import BetaRow, compute_beta
from src.compute_momentum import MomentumRow, compute_momentum
from src.compute_size_value import SizeValueRow, compute_size_value
from src.compute_volatility import VolatilityRow, compute_volatility
from src.ingest_bloomberg_prices import SECURITY_MASTER_PATH, ingest_bloomberg_prices
from src.ingest_factset_fundamentals import ingest_factset_fundamentals
from src.publish_canonical_fundamentals import (
    SCHEMA_PATH as FUNDAMENTALS_SCHEMA_PATH,
    publish_canonical_fundamentals,
)
from src.publish_canonical_prices import SCHEMA_PATH as PRICE_SCHEMA_PATH, publish_canonical_prices


FULL_CUTOFF = datetime(2026, 1, 1, tzinfo=timezone.utc)
FIRST_SECURITY = "US-EQ-0001"
PRICE_DATE = date(2025, 12, 31)
FISCAL_PERIOD = date(2025, 9, 30)
CLI_PATH = Path(__file__).resolve().parents[1] / "src" / "build_factor_dataset.py"
READER_LABELS = {
    "compute_size_value": "size/value",
    "compute_momentum": "momentum",
    "compute_volatility": "volatility",
    "compute_beta": "beta",
}


@pytest.fixture(scope="module")
def published_database(tmp_path_factory):
    path = tmp_path_factory.mktemp("published-unified-factors") / "staging.duckdb"
    assert ingest_bloomberg_prices(path) == 26_100
    assert ingest_factset_fundamentals(path) == 500
    assert publish_canonical_prices(path, FULL_CUTOFF) == 26_100
    assert publish_canonical_fundamentals(path, FULL_CUTOFF) == 450
    return path


@pytest.fixture
def stub_factors(monkeypatch):
    rows = {
        "compute_size_value": [
            SizeValueRow(
                security, PRICE_DATE, FISCAL_PERIOD, Decimal("123.45"), 10, Decimal("500.00"),
                Decimal(cap), ratio, f"{security}-price", f"{security}-fundamentals", FULL_CUTOFF,
            )
            for security, cap, ratio in (("SEC-B", "1000.345678", 0.2), ("SEC-A", "1234.500000", 0.4))
        ],
        "compute_momentum": [
            MomentumRow(security, PRICE_DATE, None, None, value, FULL_CUTOFF)
            for security, value in (("SEC-A", 0.25), ("SEC-B", None))
        ],
        "compute_volatility": [
            VolatilityRow(security, PRICE_DATE, 63, value / 16, value, FULL_CUTOFF)
            for security, value in (("SEC-B", 0.75), ("SEC-A", 0.5))
        ],
        "compute_beta": [
            BetaRow(security, PRICE_DATE, "SYNTH-EW-50", 63, value, FULL_CUTOFF)
            for security, value in (("SEC-A", 0.9), ("SEC-B", 1.2))
        ],
    }
    calls = []
    for name in rows:
        def read(database_path, cutoff, reader=name):
            calls.append((reader, database_path, cutoff))
            return rows[reader]

        monkeypatch.setattr(unified, name, read)
    return rows, calls


def test_joins_by_security_id_and_uses_one_cutoff_for_all_readers(tmp_path, stub_factors):
    _, calls = stub_factors
    path = tmp_path / "staging.duckdb"
    equivalent_cutoff = datetime.fromisoformat("2025-12-31T19:00:00-05:00")

    first, second = unified.build_factor_dataset(path, equivalent_cutoff)

    assert len(calls) == 4
    assert set(calls) == {(name, path, FULL_CUTOFF) for name in READER_LABELS}
    assert (first.security_id, second.security_id) == ("SEC-A", "SEC-B")
    assert first[2:7] == (0.25, 0.5, 0.9, Decimal("1234.500000"), 0.4)
    assert second[2:7] == (None, 0.75, 1.2, Decimal("1000.345678"), 0.2)
    assert second.market_cap_usd.as_tuple().exponent == -6
    assert first.asof_cutoff == second.asof_cutoff == FULL_CUTOFF


@pytest.mark.parametrize("reader", tuple(READER_LABELS))
def test_duplicate_securities_raise_errors(tmp_path, stub_factors, reader):
    rows, _ = stub_factors
    duplicate = rows[reader][0]
    rows[reader].append(duplicate)

    with pytest.raises(ValueError, match=f"{READER_LABELS[reader]} returned duplicate security_id '{duplicate.security_id}'"):
        unified.build_factor_dataset(tmp_path / "staging.duckdb", FULL_CUTOFF)


@pytest.mark.parametrize("reader", tuple(READER_LABELS))
def test_factor_cutoff_mismatches_raise_errors(tmp_path, stub_factors, reader):
    rows, _ = stub_factors
    rows[reader][0] = rows[reader][0]._replace(asof_cutoff=FULL_CUTOFF + timedelta(microseconds=1))

    with pytest.raises(ValueError, match=f"{READER_LABELS[reader]} returned asof_cutoff.*expected 2026-01-01"):
        unified.build_factor_dataset(tmp_path / "staging.duckdb", FULL_CUTOFF)


@pytest.mark.parametrize("reader", ["compute_momentum", "compute_volatility", "compute_beta"])
def test_inconsistent_factor_dates_raise_errors(tmp_path, stub_factors, reader):
    rows, _ = stub_factors
    rows[reader][0] = rows[reader][0]._replace(factor_date=PRICE_DATE - timedelta(days=1))

    with pytest.raises(ValueError, match=f"{READER_LABELS[reader]} returned factor_date 2025-12-30.*price_date 2025-12-31"):
        unified.build_factor_dataset(tmp_path / "staging.duckdb", FULL_CUTOFF)


def test_missing_and_unexpected_securities_raise_errors(tmp_path, stub_factors):
    rows, _ = stub_factors
    rows["compute_beta"][0] = rows["compute_beta"][0]._replace(security_id="SEC-EXTRA")

    with pytest.raises(ValueError, match="beta.*missing security_id values SEC-A.*unexpected security_id values SEC-EXTRA"):
        unified.build_factor_dataset(tmp_path / "staging.duckdb", FULL_CUTOFF)


def test_full_dataset_exactly_matches_individual_factors(published_database):
    results = unified.build_factor_dataset(published_database, FULL_CUTOFF)
    prices = {row.security_id: row for row in compute_size_value(published_database, FULL_CUTOFF)}
    momentum = {row.security_id: row for row in compute_momentum(published_database, FULL_CUTOFF)}
    volatility = {row.security_id: row for row in compute_volatility(published_database, FULL_CUTOFF)}
    beta = {row.security_id: row for row in compute_beta(published_database, FULL_CUTOFF)}
    with SECURITY_MASTER_PATH.open(encoding="utf-8", newline="") as source:
        expected_ids = sorted(row["security_id"] for row in csv.DictReader(source))

    assert len(results) == 50
    assert [row.security_id for row in results] == expected_ids
    for row in results:
        security = row.security_id
        price = prices[security]
        assert row.factor_date == price.price_date
        assert row.momentum_12_1 == momentum[security].momentum_12_1
        assert row.annualized_volatility_63d == volatility[security].annualized_volatility_63d
        assert row.beta_63d == beta[security].beta_63d
        assert row.market_cap_usd == price.market_cap_usd
        assert row.book_to_market == price.book_to_market
        assert row.fiscal_period_end == price.fiscal_period_end
        assert row.price_source_record_id == price.price_source_record_id
        assert row.fundamental_source_record_id == price.fundamental_source_record_id
        assert row.asof_cutoff == FULL_CUTOFF

    first = results[0]
    assert first.security_id == FIRST_SECURITY
    assert first.factor_date == PRICE_DATE
    assert first.momentum_12_1 == pytest.approx(-0.1420289855072464)
    assert first.annualized_volatility_63d == pytest.approx(0.35687552015127144)
    assert first.beta_63d == pytest.approx(1.378016675400877)
    assert first.market_cap_usd == Decimal("79314726513.140000")
    assert first.book_to_market == pytest.approx(0.0834912600785798)
    assert first.fiscal_period_end == FISCAL_PERIOD


def test_preserves_price_universe_with_missing_fundamentals_and_short_history(tmp_path):
    path = tmp_path / "short-history.duckdb"
    with duckdb.connect(str(path)) as database:
        database.execute(PRICE_SCHEMA_PATH.read_text(encoding="utf-8"))
        database.execute(FUNDAMENTALS_SCHEMA_PATH.read_text(encoding="utf-8"))
        database.executemany(
            """
            INSERT INTO canonical_daily_prices
            VALUES (?, ?, ?, 10, 10, 'USD', 'bloomberg', ?, ?)
            """,
            [
                (security, PRICE_DATE, FULL_CUTOFF, f"{security}-price", FULL_CUTOFF)
                for security in ("US-EQ-0002", FIRST_SECURITY)
            ],
        )
        database.execute(
            """
            INSERT INTO canonical_quarterly_fundamentals
            VALUES ('US-EQ-0002', ?, ?, 150, 20, 'USD', 'factset', 'matched-report', ?)
            """,
            [FISCAL_PERIOD, FULL_CUTOFF, FULL_CUTOFF],
        )

    no_fundamentals, matched = unified.build_factor_dataset(path, FULL_CUTOFF)

    assert (no_fundamentals.security_id, matched.security_id) == (FIRST_SECURITY, "US-EQ-0002")
    assert no_fundamentals[2:8] == (None, None, None, None, None, None)
    assert no_fundamentals.fundamental_source_record_id is None
    assert no_fundamentals.price_source_record_id == f"{FIRST_SECURITY}-price"
    assert matched[2:5] == (None, None, None)
    assert matched.market_cap_usd == Decimal("200.000000")
    assert matched.book_to_market == 0.75


def test_missing_report_keeps_available_price_factors(tmp_path, published_database):
    path = tmp_path / "missing-report.duckdb"
    shutil.copyfile(published_database, path)
    original = unified.build_factor_dataset(path, FULL_CUTOFF)[0]
    with duckdb.connect(str(path)) as database:
        database.execute("DELETE FROM canonical_quarterly_fundamentals WHERE security_id = ?", [FIRST_SECURITY])

    rows = unified.build_factor_dataset(path, FULL_CUTOFF)

    assert len(rows) == 50
    assert rows[0][:5] == original[:5]
    assert rows[0][5:8] == (None, None, None)
    assert rows[0].price_source_record_id == original.price_source_record_id
    assert rows[0].fundamental_source_record_id is None


def test_future_prices_and_fundamentals_are_excluded(tmp_path, published_database):
    path = tmp_path / "quarterly-release.duckdb"
    shutil.copyfile(published_database, path)
    source_release = datetime(2026, 2, 14, 21, tzinfo=timezone.utc)
    publication_cutoff = source_release + timedelta(hours=1)
    assert publish_canonical_fundamentals(path, publication_cutoff) == 50

    assert unified.build_factor_dataset(path, FULL_CUTOFF - timedelta(microseconds=1)) == []
    assert {row.fiscal_period_end for row in unified.build_factor_dataset(path, FULL_CUTOFF)} == {FISCAL_PERIOD}
    assert {row.fiscal_period_end for row in unified.build_factor_dataset(path, source_release)} == {FISCAL_PERIOD}
    assert {row.fiscal_period_end for row in unified.build_factor_dataset(path, publication_cutoff)} == {PRICE_DATE}


def test_price_corrections_and_fundamental_restatements_preserve_prior_snapshots(tmp_path, published_database):
    path = tmp_path / "restated.duckdb"
    shutil.copyfile(published_database, path)
    original = unified.build_factor_dataset(path, FULL_CUTOFF)
    release = FULL_CUTOFF + timedelta(hours=18)
    publication = release + timedelta(hours=1)
    with duckdb.connect(str(path)) as database:
        database.executemany(
            """
            UPDATE stg_bloomberg_prices
            SET close_price = ?, adjusted_close_price = ?, source_record_id = ?, available_at = ?
            WHERE security_id = ? AND trade_date = ?
            """,
            [
                (Decimal("144.50"), Decimal("155"), "revised-latest-price", release, FIRST_SECURITY, PRICE_DATE),
                (Decimal("151.25"), Decimal("151.25"), "revised-momentum-price", release, FIRST_SECURITY, date(2025, 12, 2)),
            ],
        )
        database.execute(
            """
            UPDATE stg_factset_fundamentals
            SET book_equity_usd = ?, source_record_id = ?, available_at = ?
            WHERE security_id = ? AND fiscal_period_end = ?
            """,
            [Decimal("6700000000.12"), "restated-q3-report", release, FIRST_SECURITY, FISCAL_PERIOD],
        )
    assert publish_canonical_prices(path, publication) == 2
    assert publish_canonical_fundamentals(path, publication) == 1

    assert unified.build_factor_dataset(path, FULL_CUTOFF) == original
    assert [row[:-1] for row in unified.build_factor_dataset(path, release)] == [row[:-1] for row in original]
    revised = unified.build_factor_dataset(path, publication)[0]
    expected_cap = Decimal("144.50") * 552_600_338
    assert revised.factor_date == original[0].factor_date
    assert revised.momentum_12_1 == pytest.approx(151.25 / 172.50 - 1)
    assert revised.annualized_volatility_63d != pytest.approx(original[0].annualized_volatility_63d)
    assert revised.beta_63d != pytest.approx(original[0].beta_63d)
    assert revised.market_cap_usd == expected_cap
    assert revised.book_to_market == pytest.approx(float(Decimal("6700000000.12") / expected_cap))
    assert revised.price_source_record_id == "revised-latest-price"
    assert revised.fundamental_source_record_id == "restated-q3-report"


def test_cli_writes_sorted_csv_without_modifying_database(published_database):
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
    ids = [row["security_id"] for row in rows]
    assert ids == sorted(set(ids))
    assert tuple(rows[0]) == unified.UnifiedFactorRow._fields
    assert rows[0]["market_cap_usd"] == "79314726513.140000"
    assert rows[0]["asof_cutoff"] == "2026-01-01T00:00:00+00:00"
    assert published_database.read_bytes() == before


def test_cli_requires_an_explicit_timezone_aware_cutoff(published_database):
    command = [sys.executable, str(CLI_PATH), "--database", str(published_database)]
    for arguments in ([], ["--asof", "2026-01-01T00:00:00"]):
        result = subprocess.run([*command, *arguments], capture_output=True, text=True)
        assert result.returncode == 2
        assert "--asof" in result.stderr
        assert result.stdout == ""


def test_read_only_readers_do_not_create_a_missing_database(tmp_path):
    path = tmp_path / "missing.duckdb"
    with pytest.raises(duckdb.IOException, match="read-only"):
        unified.build_factor_dataset(path, FULL_CUTOFF)
    assert not path.exists()
