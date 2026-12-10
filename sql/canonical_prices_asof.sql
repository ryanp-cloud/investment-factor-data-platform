-- Bind $cutoff to the requested timezone-aware timestamp.
SELECT *
FROM canonical_daily_prices
WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
  AND available_at <= $cutoff::TIMESTAMPTZ
QUALIFY row_number() OVER (
    PARTITION BY security_id, trade_date
    ORDER BY asof_timestamp DESC
) = 1;
