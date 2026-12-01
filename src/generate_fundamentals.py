"""Export synthetic FactSet-style quarterly fundamentals from the security master."""

import csv
import random
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
OUTPUT_PATH = DATA_ROOT / "raw" / "factset_fundamentals.csv"
FIRST_PERIOD_END = date(2023, 9, 30)
LAST_PERIOD_END = date(2025, 12, 31)
QUARTER_ENDS = ((3, 31), (6, 30), (9, 30), (12, 31))
PUBLICATION_LAG = timedelta(days=45)
PUBLICATION_TIME = time(21, tzinfo=timezone.utc)
RANDOM_SEED = 20230930
FIELDNAMES = (
    "source_record_id",
    "factset_id",
    "fiscal_period_end",
    "book_equity_usd",
    "shares_outstanding",
    "currency",
    "available_at",
)


def read_factset_ids(path: Path) -> list[str]:
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        if "factset_id" not in (reader.fieldnames or []):
            raise ValueError(f"{path} is missing the factset_id column")
        factset_ids = [row["factset_id"] for row in reader]

    if not factset_ids or any(not identifier or not identifier.strip() for identifier in factset_ids):
        raise ValueError(f"{path} must contain nonblank FactSet IDs")
    if len(set(factset_ids)) != len(factset_ids):
        raise ValueError(f"{path} contains duplicate FactSet IDs")
    return sorted(factset_ids)


def generate_fundamentals(factset_ids: list[str]) -> Iterator[dict[str, str | int]]:
    rng = random.Random(RANDOM_SEED)
    periods = []
    for year in range(FIRST_PERIOD_END.year, LAST_PERIOD_END.year + 1):
        for month, day in QUARTER_ENDS:
            period_end = date(year, month, day)
            if FIRST_PERIOD_END <= period_end <= LAST_PERIOD_END:
                available_at = datetime.combine(period_end + PUBLICATION_LAG, PUBLICATION_TIME)
                periods.append((period_end.isoformat(), available_at.isoformat()))

    for factset_id in factset_ids:
        # Initialize equity from shares and a book value per share of $5 to $60.
        shares = rng.randint(20_000_000, 1_000_000_000)
        equity_cents = shares * rng.randint(500, 6_000)
        equity_trend_bps = rng.randint(-100, 300)

        for fiscal_period_end, available_at in periods:
            dollars, cents = divmod(equity_cents, 100)
            yield {
                "source_record_id": f"{factset_id}-{fiscal_period_end}",
                "factset_id": factset_id,
                "fiscal_period_end": fiscal_period_end,
                "book_equity_usd": f"{dollars}.{cents:02d}",
                "shares_outstanding": shares,
                "currency": "USD",
                "available_at": available_at,
            }

            # Equity follows a company-specific trend. Share count moves within a narrower band.
            # Whole cents and basis points keep rounding deterministic.
            equity_change_bps = equity_trend_bps + rng.randint(-250, 250)
            shares_change_bps = rng.randint(-75, 75)
            equity_cents = equity_cents * (10_000 + equity_change_bps) // 10_000
            shares = shares * (10_000 + shares_change_bps) // 10_000


def write_fundamentals(
    path: Path = OUTPUT_PATH, security_master_path: Path = SECURITY_MASTER_PATH
) -> None:
    factset_ids = read_factset_ids(security_master_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary_path = Path(directory) / path.name
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=FIELDNAMES, lineterminator="\n")
            writer.writeheader()
            writer.writerows(generate_fundamentals(factset_ids))
        temporary_path.replace(path)


if __name__ == "__main__":
    write_fundamentals()
