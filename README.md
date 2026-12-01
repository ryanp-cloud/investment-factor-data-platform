# investment-factor-data-platform
Production-style investment factor data platform using Python, Polars, SQL, DuckDB, Docker, and Azure, with AI-assisted development and automated data quality controls.

## Canonical daily prices

Run `sql/canonical_daily_prices.sql` in DuckDB to create `canonical_daily_prices`. Each row records the selected vendor observation for one security and trading date at a given as-of cutoff. `selected_vendor` and `source_record_id` identify the source of both prices. Currency codes use three uppercase ASCII letters.

`trade_date` is the market session date, `available_at` is when that exact source observation first became usable by the platform, and `asof_timestamp` is the cutoff used to select it. DuckDB rejects observations that became available after their cutoff. Record both timestamps with an explicit UTC offset.

When a vendor corrects a historical price, append a row for the same security and trade date at a later as-of cutoff. Preserve the original row and record the corrected version's own availability and source identifiers. This lets a backtest reproduce the price it could have used at the time, including when an adjusted price was revised later.

For a point-in-time read, bind `$cutoff` to a timezone-aware timestamp and take the latest eligible row per security and trade date.

```sql
SELECT *
FROM canonical_daily_prices
WHERE asof_timestamp <= $cutoff
QUALIFY row_number() OVER (
    PARTITION BY security_id, trade_date
    ORDER BY asof_timestamp DESC
) = 1;
```

## Tests

```sh
python -m pip install duckdb pytest
python -m pytest
```
