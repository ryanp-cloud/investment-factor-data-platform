-- Bind $cutoff to the requested timezone-aware timestamp.
SELECT *
FROM canonical_quarterly_fundamentals
WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
  AND available_at <= $cutoff::TIMESTAMPTZ
QUALIFY row_number() OVER (
    PARTITION BY security_id, fiscal_period_end
    ORDER BY asof_timestamp DESC
) = 1;
