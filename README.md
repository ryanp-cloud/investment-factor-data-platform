# investment-factor-data-platform
Production-style investment factor data platform using Python, Polars, SQL, DuckDB, Docker, and Azure, with AI-assisted development and automated data quality controls.

## Canonical daily prices

Run `sql/canonical_daily_prices.sql` in DuckDB to create `canonical_daily_prices`. Each row records the selected vendor observation for one security and trading date at a given as-of cutoff. `selected_vendor` and `source_record_id` identify the source of both prices. Currency codes use three uppercase ASCII letters.

`trade_date` is the market session date, `available_at` is when that exact source observation first became usable by the platform, and `asof_timestamp` is the cutoff used to select it. DuckDB rejects observations that became available after their cutoff. Record both timestamps with an explicit UTC offset.

When a vendor corrects a historical price, append a row for the same security and trade date at a later as-of cutoff. Preserve the original row and record the corrected version's own availability and source identifiers. This lets a backtest reproduce the price it could have used at the time, including when an adjusted price was revised later.

After installing the pinned dependencies, stage Bloomberg prices and publish them with an explicit timezone-aware ISO-8601 cutoff.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

The publisher uses the existing schema and includes staged observations available at or before the cutoff. It appends new or changed versions in one transaction and skips rows identical to the latest canonical version visible at that cutoff. A price or lineage conflict at the exact cutoff aborts the transaction. Prior versions remain available for historical queries.

For a point-in-time read, execute `sql/canonical_prices_asof.sql` with a timezone-aware `$cutoff` parameter. It selects the latest canonical version per security and trade date whose publication cutoff and source availability are both at or before the query cutoff.

## Canonical quarterly fundamentals

From the repository root, install the pinned dependencies, stage FactSet fundamentals, and publish at explicit timezone-aware cutoffs.

```sh
python -m pip install -r requirements.txt
python src/ingest_factset_fundamentals.py --database data/staging.duckdb
python src/publish_canonical_fundamentals.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/publish_canonical_fundamentals.py --database data/staging.duckdb --asof 2026-03-01T00:00:00+00:00
```

On a fresh database, the January run publishes 450 rows. The March run appends 50 rows for the December 2025 quarter, bringing the visible total to 500. Each row preserves the FactSet source record ID, availability instant, exact book equity, and whole-share count. Restatements append a new version, identical reruns append zero rows, and conflicts at the same cutoff abort the transaction.

For a point-in-time read, pass a timezone-aware `$cutoff` to `sql/canonical_fundamentals_asof.sql`. It returns the latest version per security and fiscal period end when both the publication cutoff and source availability are at or before the query cutoff.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/canonical_fundamentals_asof.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## Canonical monthly risk exposures

From the repository root, install the pinned dependencies, stage Barra risk exposures, and publish with explicit timezone-aware cutoffs.

```sh
python -m pip install -r requirements.txt
python src/ingest_barra_risk_exposures.py --database data/staging.duckdb
python src/publish_canonical_barra_risk.py --database data/staging.duckdb --asof 2024-01-31T21:30:00+00:00
python src/publish_canonical_barra_risk.py --database data/staging.duckdb --asof 2025-01-01T00:00:00+00:00
python src/publish_canonical_barra_risk.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

These cutoffs yield 50, 600, and 1,200 visible rows, respectively. The publisher copies all six model values as doubles and preserves the source record ID and availability instant. The schema uses the New York market calendar date for `risk_date` and checks that the source was available on or after that date in New York. Later corrections append versions, identical observations are skipped, and same-cutoff conflicts roll back the transaction.

Bind a timezone-aware `$cutoff` to `sql/canonical_barra_risk_asof.sql` to retrieve the latest eligible version per security and risk date. The query filters both the publication cutoff and source availability.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/canonical_barra_risk_asof.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2025-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## 12-1 momentum

Stage and publish the canonical Bloomberg prices before running the read-only factor query.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/compute_momentum.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

The query selects the latest eligible canonical version for each security and trade date. Both its publication cutoff and source availability must be at or before the requested cutoff. For each security, `factor_date` is the latest eligible trade date. The factor divides the adjusted close 21 observations earlier by the adjusted close 252 observations earlier and subtracts 1. A security with fewer than 253 eligible observations has a NULL factor, shown as an empty CSV field.

On a database first published at `2026-01-01T00:00:00+00:00`, earlier canonical cutoffs return zero rows. A 2024 factor snapshot requires canonical versions visible at the requested 2024 cutoff and enough eligible price history.

The CLI writes CSV to stdout. For `US-EQ-0001`, the start price is from January 13, 2025, and the end price is from December 2, 2025.

```csv
security_id,factor_date,start_price,end_price,momentum_12_1,asof_cutoff
US-EQ-0001,2025-12-31,172.500000,148.000000,-0.1420289855072464,2026-01-01T00:00:00+00:00
```

To execute the same SQL from Python, bind a timezone-aware cutoff.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/factor_momentum_12_1.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## 63-trading-day historical volatility

Stage and publish the canonical Bloomberg prices before running the read-only volatility query.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/compute_volatility.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

For each security and trade date, the query selects the latest canonical price whose publication cutoff and source availability are at or before the requested cutoff. It computes simple returns from consecutive eligible adjusted closes and reports sample standard deviation over the latest 63 return positions. Annualized volatility is daily volatility multiplied by `SQRT(252)`.

`factor_date` is the latest eligible trade date for that security. `observation_count` counts non-null returns in the window. Both volatility fields are NULL unless all 63 returns are present, which requires at least 64 eligible prices. The CLI writes CSV to stdout with empty fields for NULLs. A cutoff before the first canonical publication returns zero rows.

At the example cutoff, `US-EQ-0001` uses adjusted closes from October 3 through December 31, 2025, and has annualized sample volatility of approximately `0.35687552` (35.6876%).

```csv
security_id,factor_date,observation_count,daily_volatility,annualized_volatility_63d,asof_cutoff
US-EQ-0001,2025-12-31,63,0.02248104465064486,0.35687552015127144,2026-01-01T00:00:00+00:00
```

To execute the same SQL from Python, bind a timezone-aware cutoff.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/factor_volatility_63d.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## 63-trading-day synthetic market beta

Stage and publish the canonical Bloomberg prices before running the read-only beta query.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/compute_beta.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

`SYNTH-EW-50` is the arithmetic mean of the daily simple returns of the 50 fixed synthetic securities, `US-EQ-0001` through `US-EQ-0050`. Each constituent has weight 1/50 for each day's return, which assumes daily rebalancing with no transaction costs. Each constituent's own return contributes to its benchmark, creating self-inclusion bias in the covariance. Fixed membership also limits the benchmark to this synthetic universe.

The query selects the latest eligible canonical price per security and date. Both canonical publication and source availability must be at or before the cutoff. The market calendar is the union of eligible trade dates for the 50 benchmark members. A simple return uses adjusted closes from consecutive market sessions, so weekends and holidays with no benchmark observations fall outside the calendar. The query pairs stock and benchmark returns by session and divides sample covariance by sample benchmark variance.

A session needs all 50 constituent returns to have a benchmark return. A missing constituent close invalidates the benchmark return for that session and the following session. The window is the latest 63 market sessions through each security's `factor_date`, which is its latest eligible trade date. Missing pairs stay in the window and reduce `paired_observation_count`. Beta is NULL if there are fewer than 63 valid pairs or benchmark variance is zero or NULL. The CLI writes NULL as an empty CSV field.

At the example cutoff, `US-EQ-0001` uses 63 paired return dates from October 6 through December 31, 2025, and has beta of approximately `1.3780166754`. For a cutoff before the first canonical publication, the query returns zero rows.

```csv
security_id,factor_date,benchmark_id,paired_observation_count,beta_63d,asof_cutoff
US-EQ-0001,2025-12-31,SYNTH-EW-50,63,1.378016675400877,2026-01-01T00:00:00+00:00
```

To execute the same SQL from Python, bind a timezone-aware cutoff.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/factor_beta_63d.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## Point-in-time size and valuation

Stage and publish both vendors before running the read-only size and value query.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/ingest_factset_fundamentals.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/publish_canonical_fundamentals.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/compute_size_value.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

The query selects the latest eligible version of each price and quarterly report. Both canonical publication and source availability must be at or before the cutoff. For each security, it uses the latest eligible trade date and the latest eligible fiscal period ending on or before that date. The December 2025 report first becomes available on February 14, 2026, at 21:00 UTC. A query can use it once an eligible canonical publication exists.

Market cap multiplies the unadjusted close by reported shares outstanding using exact decimal arithmetic. Book-to-market divides USD book equity by market cap and returns a floating-point ratio. Both factors require positive inputs and USD currencies for the selected price and report. Missing fundamentals or invalid inputs leave the price row visible with NULL factors, shown as empty CSV fields. Source record IDs identify the selected inputs.

`price_date` is the trading date of the selected close. `asof_cutoff` is the time at which the system selects both inputs, so a report published after the price date can be eligible by the cutoff. Stale closing prices and quarterly share counts can limit the reliability of these valuations. Historical backtests require canonical records published by their historical cutoffs.

```csv
security_id,price_date,fiscal_period_end,close_price,shares_outstanding,book_equity_usd,market_cap_usd,book_to_market,price_source_record_id,fundamental_source_record_id,asof_cutoff
US-EQ-0001,2025-12-31,2025-09-30,143.530000,552600338,6622086459.37,79314726513.140000,0.0834912600785798,SYNTH-BBG-0001-2025-12-31,SYNTH-FDS-0001-2025-09-30,2026-01-01T00:00:00+00:00
```

Use `sql/factor_size_value.sql` directly by binding a timezone-aware cutoff.

```python
from datetime import datetime
from pathlib import Path

import duckdb

query = Path("sql/factor_size_value.sql").read_text(encoding="utf-8")
cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
with duckdb.connect("data/staging.duckdb", read_only=True) as database:
    rows = database.execute(query, {"cutoff": cutoff}).fetchall()
```

## Unified point-in-time factor dataset

Stage both vendors and publish their canonical records before building the dataset.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
python src/ingest_factset_fundamentals.py --database data/staging.duckdb
python src/publish_canonical_prices.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/publish_canonical_fundamentals.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
python src/build_factor_dataset.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00
```

`build_factor_dataset(database_path, asof)` calls the existing momentum, volatility, beta, and size/value readers with the same timezone-aware cutoff. It joins their results in memory by `security_id` and returns one named tuple per security in the size/value price universe. Each reader applies its canonical publication and source-availability rules independently. The builder checks for duplicate or unexpected security IDs, cutoff mismatches, and factor dates that differ from the selected price date.

Insufficient history or missing fundamentals leave individual fields NULL. CSV output uses empty fields for NULLs and sorts by security ID.

| Column | Meaning |
| --- | --- |
| `security_id` | Internal security identifier |
| `factor_date` | Latest eligible price date |
| `momentum_12_1` | Adjusted-close 12-1 momentum |
| `annualized_volatility_63d` | Annualized sample volatility over 63 returns |
| `beta_63d` | Beta against `SYNTH-EW-50` over 63 paired sessions |
| `market_cap_usd` | Exact decimal market capitalization in USD |
| `book_to_market` | USD book equity divided by market capitalization |
| `fiscal_period_end` | Selected fundamentals period ending on or before the price date |
| `price_source_record_id` | Source record ID for the selected price |
| `fundamental_source_record_id` | Source record ID for the selected fundamentals |
| `asof_cutoff` | Requested cutoff, represented in UTC |

```csv
security_id,factor_date,momentum_12_1,annualized_volatility_63d,beta_63d,market_cap_usd,book_to_market,fiscal_period_end,price_source_record_id,fundamental_source_record_id,asof_cutoff
US-EQ-0001,2025-12-31,-0.1420289855072464,0.35687552015127144,1.378016675400877,79314726513.140000,0.0834912600785798,2025-09-30,SYNTH-BBG-0001-2025-12-31,SYNTH-FDS-0001-2025-09-30,2026-01-01T00:00:00+00:00
```

The first canonical publication determines how far back the dataset can be queried. A database first published on January 1, 2026, returns zero securities at earlier cutoffs. Valuations still depend on the age of the selected price and reported shares, and beta retains the synthetic benchmark's fixed membership and self-inclusion assumptions. The four readers open separate read-only connections, so run the builder against stable canonical data for a consistent cross-factor result.

## Unified factor data quality

After staging and publishing as shown above, validate the same point-in-time dataset with the JSON CLI.

```sh
python src/validate_factor_dataset.py --database data/staging.duckdb --asof 2026-01-01T00:00:00+00:00 --format json
```

`validate_factor_dataset(rows, asof, config=None)` checks the unified rows in memory. It measures non-null completeness for all five factors and validates unique security/cutoff keys, numeric ranges, date ordering, and source record IDs. Negative finite beta and zero volatility are valid. Completeness counts populated values independently of their validity. The validator leaves the original factor values, including decimal market capitalization, intact.

- **PASS** means the snapshot has no validation issues. The CLI exits zero.
- **WARN** means coverage fell below its threshold, an input exceeded its age limit, or the cutoff has zero eligible securities. The CLI exits zero. An empty report uses JSON `null` for completeness percentages.
- **FAIL** means at least one structural error was found. The CLI writes the report and exits nonzero. Input and database errors appear on stderr.

Default warnings apply below 90% completeness for any factor, above seven calendar days for the price date, or above 150 calendar days for the fiscal period end. Equality at a threshold is allowed. To override the thresholds in Python, pass a `ValidationConfig` object.

```python
from datetime import datetime
from pathlib import Path

from src.build_factor_dataset import build_factor_dataset
from src.validate_factor_dataset import ValidationConfig, validate_factor_dataset

cutoff = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
rows = build_factor_dataset(Path("data/staging.duckdb"), cutoff)
config = ValidationConfig(min_completeness_pct=80, max_price_age_days=10, max_fundamental_age_days=160)
print(validate_factor_dataset(rows, cutoff, config).to_json())
```

The standard 50-security fixture produces this report.

```json
{
  "completeness": {
    "annualized_volatility_63d": {"completeness_pct": 100.0, "missing_count": 0, "missing_pct": 0.0, "present_count": 50},
    "beta_63d": {"completeness_pct": 100.0, "missing_count": 0, "missing_pct": 0.0, "present_count": 50},
    "book_to_market": {"completeness_pct": 100.0, "missing_count": 0, "missing_pct": 0.0, "present_count": 50},
    "market_cap_usd": {"completeness_pct": 100.0, "missing_count": 0, "missing_pct": 0.0, "present_count": 50},
    "momentum_12_1": {"completeness_pct": 100.0, "missing_count": 0, "missing_pct": 0.0, "present_count": 50}
  },
  "cutoff": "2026-01-01T00:00:00+00:00",
  "freshness": {
    "factor_date": {"max_age_days": 0, "measured_count": 50, "stale_count": 0},
    "fiscal_period_end": {"max_age_days": 92, "measured_count": 50, "stale_count": 0}
  },
  "issue_counts": {"error": 0, "warning": 0},
  "issues": [],
  "row_count": 50,
  "status": "PASS"
}
```

Freshness is measured in calendar days against the New York date of the row cutoff. A fiscal age measures time since the period end. Source-release eligibility is enforced by the upstream readers. Weekends, holidays, and ordinary quarterly reporting lags can increase measured ages, so freshness thresholds produce warnings. Field coverage uses the observed snapshot rows as its denominator.

## Synthetic Bloomberg daily prices

Run `python src/generate_market_prices.py` to regenerate `data/raw/bloomberg_prices.csv` from the existing security master. The generator uses a fixed seed and writes one USD observation per security per weekday from January 2, 2024, through December 31, 2025. The simplified calendar includes exchange holidays that fall on weekdays.

Prices combine a shared market move with security-specific daily returns. Both price fields carry the same simulated close because the generator omits corporate actions. Each observation becomes available 15 minutes after the simulated 4 p.m. New York close. The CSV records that time in UTC, accounting for daylight saving time.

## Synthetic FactSet quarterly fundamentals

Run `python src/generate_fundamentals.py` to regenerate `data/raw/factset_fundamentals.csv` from the existing security master. The fixed-seed generator writes ten calendar-quarter observations per FactSet ID, from 2023 Q3 through 2025 Q4. It starts from a simulated book value per share and applies small quarterly changes to book equity and shares outstanding.

The simplified publication schedule sets `available_at` to 21:00 UTC exactly 45 calendar days after each period end. The fixture uses a fixed lag for all issuers. Actual filing schedules depend on the issuer and applicable filing requirements.

Filter on `available_at` before selecting the latest quarter for a point-in-time calculation. The September 2023 data is available when 2024 begins. The December 2023 data becomes available on February 14, 2024, at 21:00 UTC.

## Synthetic Barra monthly risk exposures

Run `python src/generate_risk_exposures.py` to regenerate `data/raw/barra_risk_exposures.csv`. These simulated vendor estimates use the Barra IDs in the security master and are generated independently of the price and fundamentals datasets.

Each security has one snapshot on the last weekday of each month from January 2024 through December 2025. The simplified calendar includes weekday exchange holidays. Each snapshot becomes available at 16:30 New York time, recorded in UTC with daylight saving time applied.

Risk profiles evolve through small monthly changes. Size, value, momentum, and volatility exposures are standardized across securities within each monthly snapshot. Market beta is unitless, and specific risk is an annualized volatility expressed as a decimal fraction, so `0.20` represents 20%.

## Bloomberg price staging

From the repository root, install the pinned dependencies and run the ingestion pipeline.

```sh
python -m pip install -r requirements.txt
python src/ingest_bloomberg_prices.py --database data/staging.duckdb
```

The loader reads the checked-in Bloomberg CSV and security master with Polars. It requires all 26,100 observations and validates vendor mappings, unique record IDs and security-date pairs, positive prices and whole-share volumes, ISO 4217 currency codes, and availability timestamps with explicit offsets. Prices allow up to 12 integral digits and six fractional digits, matching `DECIMAL(18,6)`.

DuckDB stores the full snapshot in `stg_bloomberg_prices`, including the Bloomberg ID, internal security ID, and source record ID. Availability is stored as a `TIMESTAMPTZ` representing the source instant. A successful run replaces all staging rows in one transaction. Validation and database write failures preserve the last committed snapshot, and rerunning identical inputs yields the same rows.

## FactSet fundamentals staging

From the repository root, use the pinned dependencies to load the FactSet snapshot.

```sh
python -m pip install -r requirements.txt
python src/ingest_factset_fundamentals.py --database data/staging.duckdb
```

Polars validates all 500 observations against the security master. The loader requires nonblank identifiers, unique source records and security-quarter pairs, positive book equity and whole-share counts, and ISO 4217 currencies. The UTC date of each timezone-aware availability timestamp must fall after its fiscal period end.

The `stg_factset_fundamentals` table retains the source record ID, FactSet ID, internal security ID, and source availability instant. DuckDB stores book equity as `DECIMAL(20,2)`, shares as `BIGINT`, quarter ends as `DATE`, and availability as `TIMESTAMPTZ`. Each successful run replaces the full staging snapshot in one transaction. A failed run preserves the previous commit, and identical inputs produce identical staging rows.

## Barra risk exposures staging

From the repository root, use the pinned dependencies to load the Barra snapshot.

```sh
python -m pip install -r requirements.txt
python src/ingest_barra_risk_exposures.py --database data/staging.duckdb
```

Polars validates all 1,200 observations and maps the Barra IDs to 50 internal securities over 24 last-weekday monthly dates. The loader requires finite model values, positive market beta and specific risk, and unique source IDs and security-date pairs. Standardized style exposures can be positive, zero, or negative. The New York calendar date of each timezone-aware availability timestamp must be on or after its risk date.

DuckDB stores the vendor and internal identifiers, risk date, source availability instant, and double-precision model values in `stg_barra_risk_exposures`. All three staging loaders can use the same database file. Each replaces its own snapshot in a single transaction, so failures preserve the previous snapshot and identical reruns produce the same rows.

## Tests

```sh
python -m pip install -r requirements.txt pytest==9.2.0
python -m pytest
```
