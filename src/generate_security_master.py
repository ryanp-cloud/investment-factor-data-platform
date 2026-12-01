"""Generate data/reference/security_master.csv with fictional U.S. equities."""

import csv
import random
import re
from itertools import product
from pathlib import Path
from string import ascii_uppercase
from tempfile import TemporaryDirectory


SECURITY_COUNT = 50
RANDOM_SEED = 42
OUTPUT_PATH = Path(__file__).resolve().parents[1] / "data" / "reference" / "security_master.csv"

# Each feed has its own synthetic namespace. IDs are generated from a local counter.
VENDOR_PREFIXES = {
    "bloomberg_id": "SYNTH-BBG-",
    "factset_id": "SYNTH-FDS-",
    "barra_id": "SYNTH-BARRA-",
}
UNIQUE_FIELDS = ("security_id", *VENDOR_PREFIXES, "ticker", "company_name")
FIELDNAMES = (*UNIQUE_FIELDS, "sector", "country_code")
SECTORS = (
    "Communication Services",
    "Consumer Discretionary",
    "Consumer Staples",
    "Energy",
    "Financials",
    "Health Care",
    "Industrials",
    "Information Technology",
    "Materials",
    "Real Estate",
    "Utilities",
)
NAME_STARTS = (
    "Alder", "Bluefen", "Copperleaf", "Driftvale", "Evermere", "Fernwick", "Glenforge", "Ironbrook",
)
NAME_ENDS = ("Beacon", "Crest", "Field", "Forge", "Harbor", "Meridian", "Peak", "Works")


def generate_security_master() -> list[dict[str, str]]:
    # Start a fresh RNG each time so callers cannot affect the fixture's contents.
    rng = random.Random(RANDOM_SEED)
    ticker_pool = ["ZZ" + "".join(letters) for letters in product(ascii_uppercase, repeat=3)]
    name_pool = [f"Synthetic {start} {end} Corp." for start, end in product(NAME_STARTS, NAME_ENDS)]
    tickers = rng.sample(ticker_pool, SECURITY_COUNT)
    names = rng.sample(name_pool, SECURITY_COUNT)

    rows = []
    for number, (ticker, name) in enumerate(zip(tickers, names), start=1):
        rows.append(
            {
                "security_id": f"US-EQ-{number:04d}",
                **{field: f"{prefix}{number:04d}" for field, prefix in VENDOR_PREFIXES.items()},
                "ticker": ticker,
                "company_name": name,
                "sector": rng.choice(SECTORS),
                "country_code": "US",
            }
        )
    return rows


def validate_security_master(rows: list[dict[str, str]]) -> None:
    if len(rows) != SECURITY_COUNT:
        raise ValueError(f"Expected {SECURITY_COUNT} securities, got {len(rows)}")

    for number, row in enumerate(rows, start=1):
        for field in FIELDNAMES:
            if not row.get(field, "").strip():
                raise ValueError(f"Row {number} has a missing or blank {field}")
        # Require the full reserved format so external vendor IDs cannot enter the CSV.
        for field, prefix in VENDOR_PREFIXES.items():
            if not re.fullmatch(rf"{prefix}[0-9]{{4}}", row[field]):
                raise ValueError(f"Row {number} has a non-synthetic {field}")
        if row["sector"] not in SECTORS or row["country_code"] != "US":
            raise ValueError(f"Row {number} must have a valid sector and US country code")

    for field in UNIQUE_FIELDS:
        if len({row[field] for row in rows}) != len(rows):
            raise ValueError(f"Duplicate {field}")


def write_security_master(path: Path = OUTPUT_PATH) -> None:
    rows = generate_security_master()
    validate_security_master(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Replace the target only after the complete CSV has been written and closed.
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary_path = Path(directory) / path.name
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=FIELDNAMES, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        temporary_path.replace(path)


if __name__ == "__main__":
    write_security_master()
