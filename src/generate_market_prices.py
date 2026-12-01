"""Export synthetic Bloomberg-style daily prices from the security master."""

import csv
import random
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from math import exp
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
OUTPUT_PATH = DATA_ROOT / "raw" / "bloomberg_prices.csv"
START_DATE = date(2024, 1, 2)
END_DATE = date(2025, 12, 31)
RANDOM_SEED = 42
MARKET_CLOSE = time(16)
PUBLICATION_DELAY = timedelta(minutes=15)
FIELDNAMES = (
    "source_record_id",
    "bloomberg_id",
    "trade_date",
    "close_price",
    "adjusted_close_price",
    "volume",
    "currency",
    "available_at",
)


def read_bloomberg_ids(path: Path) -> list[str]:
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        if "bloomberg_id" not in (reader.fieldnames or []):
            raise ValueError(f"{path} is missing the bloomberg_id column")
        bloomberg_ids = [row["bloomberg_id"] for row in reader]

    if not bloomberg_ids or any(not identifier or not identifier.strip() for identifier in bloomberg_ids):
        raise ValueError(f"{path} must contain nonblank Bloomberg IDs")
    if len(set(bloomberg_ids)) != len(bloomberg_ids):
        raise ValueError(f"{path} contains duplicate Bloomberg IDs")
    return sorted(bloomberg_ids)


def generate_market_prices(bloomberg_ids: list[str]) -> Iterator[dict[str, str | int]]:
    rng = random.Random(RANDOM_SEED)
    new_york = ZoneInfo("America/New_York")
    sessions = []

    # The synthetic market uses a full session on every weekday.
    for offset in range((END_DATE - START_DATE).days + 1):
        trade_date = START_DATE + timedelta(days=offset)
        if trade_date.weekday() >= 5:
            continue
        close_at = datetime.combine(trade_date, MARKET_CLOSE, tzinfo=new_york)
        available_at = (close_at + PUBLICATION_DELAY).astimezone(timezone.utc)
        market_return = rng.gauss(0.0002, 0.009)
        sessions.append((trade_date.isoformat(), available_at.isoformat(), market_return))

    for bloomberg_id in bloomberg_ids:
        price = rng.uniform(20, 300)
        volatility = rng.uniform(0.008, 0.027)
        typical_volume = rng.randint(200_000, 3_000_000)
        for trade_date, available_at, market_return in sessions:
            # Log returns combine a common market move with a security-specific shock.
            log_return = market_return + rng.gauss(0, volatility)
            price = max(0.01, price * exp(log_return))
            close_price = f"{price:.2f}"
            volume = max(1, round(typical_volume * rng.lognormvariate(0, 0.35)))
            yield {
                "source_record_id": f"{bloomberg_id}-{trade_date}",
                "bloomberg_id": bloomberg_id,
                "trade_date": trade_date,
                "close_price": close_price,
                # Corporate actions are outside the simulation, so both fields use the close.
                "adjusted_close_price": close_price,
                "volume": volume,
                "currency": "USD",
                "available_at": available_at,
            }


def write_market_prices(
    path: Path = OUTPUT_PATH, security_master_path: Path = SECURITY_MASTER_PATH
) -> None:
    bloomberg_ids = read_bloomberg_ids(security_master_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary_path = Path(directory) / path.name
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=FIELDNAMES, lineterminator="\n")
            writer.writeheader()
            writer.writerows(generate_market_prices(bloomberg_ids))
        temporary_path.replace(path)


if __name__ == "__main__":
    write_market_prices()
