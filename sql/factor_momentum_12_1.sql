-- Bind $cutoff to a timezone-aware timestamp.
WITH eligible_prices AS (
    -- Use the same version selection as canonical_prices_asof.sql before counting observations.
    SELECT security_id, trade_date, adjusted_close_price
    FROM canonical_daily_prices
    WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
      AND available_at <= $cutoff::TIMESTAMPTZ
    QUALIFY row_number() OVER (
        PARTITION BY security_id, trade_date
        ORDER BY asof_timestamp DESC
    ) = 1
),
lagged_prices AS (
    SELECT
        security_id,
        trade_date,
        lag(adjusted_close_price, 252) OVER price_history AS start_price,
        lag(adjusted_close_price, 21) OVER price_history AS end_price
    FROM eligible_prices
    WINDOW price_history AS (PARTITION BY security_id ORDER BY trade_date)
)
SELECT
    security_id,
    trade_date AS factor_date,
    start_price,
    end_price,
    end_price / start_price - 1 AS momentum_12_1,
    $cutoff::TIMESTAMPTZ AS asof_cutoff
FROM lagged_prices
QUALIFY row_number() OVER (
    PARTITION BY security_id
    ORDER BY trade_date DESC
) = 1
ORDER BY security_id;
