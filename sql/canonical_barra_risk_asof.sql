-- Bind $cutoff to the requested timezone-aware timestamp.
SELECT *
FROM canonical_monthly_risk_exposures
WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
  AND available_at <= $cutoff::TIMESTAMPTZ
QUALIFY row_number() OVER (
    PARTITION BY security_id, risk_date
    ORDER BY asof_timestamp DESC
) = 1;
