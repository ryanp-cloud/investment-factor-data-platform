-- Bind $cutoff to a timezone-aware timestamp.
WITH eligible_prices AS (
    -- Select the same eligible versions as canonical_prices_asof.sql before calculating returns.
    SELECT security_id, trade_date, adjusted_close_price
    FROM canonical_daily_prices
    WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
      AND available_at <= $cutoff::TIMESTAMPTZ
    QUALIFY row_number() OVER (
        PARTITION BY security_id, trade_date
        ORDER BY asof_timestamp DESC
    ) = 1
),
daily_returns AS (
    SELECT
        security_id,
        trade_date,
        adjusted_close_price / lag(adjusted_close_price, 1) OVER (
            PARTITION BY security_id ORDER BY trade_date
        ) - 1 AS daily_return
    FROM eligible_prices
),
rolling_volatility AS (
    SELECT
        security_id,
        trade_date,
        count(daily_return) OVER return_window AS observation_count,
        stddev_samp(daily_return) OVER return_window AS sample_volatility
    FROM daily_returns
    WINDOW return_window AS (
        PARTITION BY security_id
        ORDER BY trade_date
        ROWS BETWEEN 62 PRECEDING AND CURRENT ROW
    )
)
SELECT
    security_id,
    trade_date AS factor_date,
    observation_count,
    CASE WHEN observation_count = 63 THEN sample_volatility END AS daily_volatility,
    CASE WHEN observation_count = 63 THEN sample_volatility * sqrt(252) END AS annualized_volatility_63d,
    $cutoff::TIMESTAMPTZ AS asof_cutoff
FROM rolling_volatility
QUALIFY row_number() OVER (
    PARTITION BY security_id
    ORDER BY trade_date DESC
) = 1
ORDER BY security_id;
