import csv
from pathlib import Path

import pytest

from src.generate_security_master import (
    SECTORS,
    generate_security_master,
    validate_security_master,
    write_security_master,
)


REFERENCE_CSV = Path(__file__).resolve().parents[1] / "data" / "reference" / "security_master.csv"


def test_export_has_50_unique_securities(tmp_path):
    output = tmp_path / "reference" / "security_master.csv"
    write_security_master(output)
    with output.open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))

    assert len(rows) == 50
    for field in ("security_id", "bloomberg_id", "factset_id", "barra_id", "ticker", "company_name"):
        assert len({row[field] for row in rows}) == 50, field


def test_generated_rows_have_complete_synthetic_fields():
    required_fields = {
        "security_id",
        "bloomberg_id",
        "factset_id",
        "barra_id",
        "ticker",
        "company_name",
        "sector",
        "country_code",
    }
    for row in generate_security_master():
        assert row.keys() == required_fields
        assert all(value.strip() for value in row.values())
        assert row["country_code"] == "US"
        assert row["sector"] in SECTORS
        assert row["bloomberg_id"].startswith("SYNTH-BBG-")
        assert row["factset_id"].startswith("SYNTH-FDS-")
        assert row["barra_id"].startswith("SYNTH-BARRA-")


def test_export_is_reproducible(tmp_path):
    first = tmp_path / "first.csv"
    second = tmp_path / "second.csv"
    write_security_master(first)
    write_security_master(second)

    assert first.read_bytes() == second.read_bytes()
    assert first.read_text(encoding="utf-8") == REFERENCE_CSV.read_text(encoding="utf-8")


def test_validation_rejects_duplicate_ids():
    rows = generate_security_master()
    rows[0]["security_id"] = rows[1]["security_id"]

    with pytest.raises(ValueError, match="Duplicate security_id"):
        validate_security_master(rows)


def test_validation_rejects_blank_required_fields():
    rows = generate_security_master()
    rows[0]["company_name"] = " "

    with pytest.raises(ValueError, match="missing or blank company_name"):
        validate_security_master(rows)


@pytest.mark.parametrize("field", ["bloomberg_id", "factset_id", "barra_id"])
def test_validation_rejects_unmarked_vendor_ids(field):
    rows = generate_security_master()
    rows[0][field] = "UNMARKED-0001"

    with pytest.raises(ValueError, match=f"non-synthetic {field}"):
        validate_security_master(rows)
