"""Export synthetic Barra-style monthly risk exposures from the security master."""

import csv
import random
from calendar import monthrange
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from statistics import fmean, pstdev
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo


DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
SECURITY_MASTER_PATH = DATA_ROOT / "reference" / "security_master.csv"
OUTPUT_PATH = DATA_ROOT / "raw" / "barra_risk_exposures.csv"
YEARS = (2024, 2025)
PUBLICATION_TIME = time(16, 30)
RANDOM_SEED = 20240131
FACTOR_FIELDS = ("size_exposure", "value_exposure", "momentum_exposure", "volatility_exposure")
FIELDNAMES = (
    "source_record_id",
    "barra_id",
    "risk_date",
    "market_beta",
    *FACTOR_FIELDS,
    "specific_risk_annualized",
    "available_at",
)


def read_barra_ids(path: Path) -> list[str]:
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        if "barra_id" not in (reader.fieldnames or []):
            raise ValueError(f"{path} is missing the barra_id column")
        barra_ids = [row["barra_id"] for row in reader]

    if len(barra_ids) < 2 or any(not identifier or not identifier.strip() for identifier in barra_ids):
        raise ValueError(f"{path} must contain at least two nonblank Barra IDs")
    if len(set(barra_ids)) != len(barra_ids):
        raise ValueError(f"{path} contains duplicate Barra IDs")
    return sorted(barra_ids)


def month_end_weekdays() -> Iterator[date]:
    for year in YEARS:
        for month in range(1, 13):
            risk_date = date(year, month, monthrange(year, month)[1])
            while risk_date.weekday() >= 5:
                risk_date -= timedelta(days=1)
            yield risk_date


def generate_risk_exposures(barra_ids: list[str]) -> Iterator[dict[str, str]]:
    rng = random.Random(RANDOM_SEED)
    new_york = ZoneInfo("America/New_York")
    betas = [rng.uniform(0.55, 1.55) for _ in barra_ids]
    specific_risks = [rng.uniform(0.12, 0.44) for _ in barra_ids]
    factor_levels = {field: [rng.gauss(0, 1) for _ in barra_ids] for field in FACTOR_FIELDS}

    for risk_date in month_end_weekdays():
        published_at = datetime.combine(risk_date, PUBLICATION_TIME, tzinfo=new_york)
        available_at = published_at.astimezone(timezone.utc).isoformat()
        risk_date_text = risk_date.isoformat()

        # Each factor has zero mean and unit population standard deviation in the snapshot.
        exposures = {}
        for field, levels in factor_levels.items():
            center = fmean(levels)
            scale = pstdev(levels)
            exposures[field] = [(level - center) / scale for level in levels]

        for index, barra_id in enumerate(barra_ids):
            yield {
                "source_record_id": f"{barra_id}-{risk_date_text}",
                "barra_id": barra_id,
                "risk_date": risk_date_text,
                "market_beta": f"{betas[index]:.6f}",
                **{field: f"{values[index]:.6f}" for field, values in exposures.items()},
                "specific_risk_annualized": f"{specific_risks[index]:.6f}",
                "available_at": available_at,
            }

        # Carry levels forward with small shocks and mean reversion. Beta and specific
        # risk revert toward positive baselines, with bounded shocks that keep both positive.
        betas = [1.0 + 0.95 * (beta - 1.0) + rng.uniform(-0.035, 0.035) for beta in betas]
        specific_risks = [
            0.28 + 0.95 * (risk - 0.28) + rng.uniform(-0.009, 0.009) for risk in specific_risks
        ]
        factor_levels = {
            field: [0.97 * level + rng.uniform(-0.21, 0.21) for level in levels]
            for field, levels in factor_levels.items()
        }


def write_risk_exposures(
    path: Path = OUTPUT_PATH, security_master_path: Path = SECURITY_MASTER_PATH
) -> None:
    barra_ids = read_barra_ids(security_master_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary_path = Path(directory) / path.name
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=FIELDNAMES, lineterminator="\n")
            writer.writeheader()
            writer.writerows(generate_risk_exposures(barra_ids))
        temporary_path.replace(path)


if __name__ == "__main__":
    write_risk_exposures()
