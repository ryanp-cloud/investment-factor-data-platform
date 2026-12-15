-- Bind $cutoff to a timezone-aware timestamp.
WITH benchmark_universe AS (
    -- The fixed synthetic security master uses US-EQ-0001 through US-EQ-0050.
    SELECT 'US-EQ-' || lpad(security_number::VARCHAR, 4, '0') AS security_id
    FROM range(1, 51) AS constituents(security_number)
),
eligible_prices AS (
    SELECT security_id, trade_date, adjusted_close_price
    FROM canonical_daily_prices
    WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
      AND available_at <= $cutoff::TIMESTAMPTZ
    QUALIFY row_number() OVER (
        PARTITION BY security_id, trade_date
        ORDER BY asof_timestamp DESC
    ) = 1
),
market_sessions AS (
    SELECT
        price.trade_date,
        lag(price.trade_date) OVER (ORDER BY price.trade_date) AS previous_session_date
    FROM eligible_prices AS price
    JOIN benchmark_universe USING (security_id)
    GROUP BY price.trade_date
),
daily_returns AS (
    SELECT
        price.security_id,
        price.trade_date,
        CASE
            WHEN lag(price.trade_date) OVER stock_history = session.previous_session_date
            THEN price.adjusted_close_price / lag(price.adjusted_close_price) OVER stock_history - 1
        END AS daily_return
    FROM eligible_prices AS price
    JOIN market_sessions AS session USING (trade_date)
    WINDOW stock_history AS (PARTITION BY price.security_id ORDER BY price.trade_date)
),
daily_benchmark AS (
    -- Retain market sessions with an incomplete benchmark.
    SELECT
        stock.trade_date,
        count(stock.daily_return) FILTER (WHERE constituent.security_id IS NOT NULL) AS constituent_count,
        avg(stock.daily_return ORDER BY stock.security_id)
            FILTER (WHERE constituent.security_id IS NOT NULL) AS equal_weight_return
    FROM daily_returns AS stock
    LEFT JOIN benchmark_universe AS constituent USING (security_id)
    GROUP BY stock.trade_date
),
security_dates AS (
    SELECT security_id, min(trade_date) AS first_date, max(trade_date) AS factor_date
    FROM eligible_prices
    GROUP BY security_id
),
trailing_pairs AS (
    -- Select the window before checking for missing stock or benchmark returns.
    SELECT
        security.security_id,
        security.factor_date,
        benchmark.trade_date,
        stock.daily_return AS stock_return,
        CASE WHEN benchmark.constituent_count = 50 THEN benchmark.equal_weight_return END AS benchmark_return
    FROM security_dates AS security
    LEFT JOIN daily_benchmark AS benchmark
        ON benchmark.trade_date BETWEEN security.first_date AND security.factor_date
    LEFT JOIN daily_returns AS stock
        ON stock.security_id = security.security_id AND stock.trade_date = benchmark.trade_date
    QUALIFY row_number() OVER (
        PARTITION BY security.security_id
        ORDER BY benchmark.trade_date DESC
    ) <= 63
),
beta_statistics AS (
    SELECT
        security_id,
        factor_date,
        count(stock_return) FILTER (WHERE benchmark_return IS NOT NULL) AS paired_observation_count,
        covar_samp(stock_return, benchmark_return ORDER BY trade_date) AS sample_covariance,
        var_samp(benchmark_return ORDER BY trade_date)
            FILTER (WHERE stock_return IS NOT NULL) AS benchmark_variance
    FROM trailing_pairs
    GROUP BY security_id, factor_date
)
SELECT
    security_id,
    factor_date,
    'SYNTH-EW-50' AS benchmark_id,
    paired_observation_count,
    CASE WHEN paired_observation_count = 63 AND benchmark_variance > 0
        THEN sample_covariance / benchmark_variance
    END AS beta_63d,
    $cutoff::TIMESTAMPTZ AS asof_cutoff
FROM beta_statistics
ORDER BY security_id;
