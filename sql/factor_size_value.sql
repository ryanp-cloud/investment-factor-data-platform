-- Bind $cutoff to a timezone-aware timestamp.
WITH eligible_prices AS (
    SELECT security_id, trade_date, close_price, currency, source_record_id
    FROM canonical_daily_prices
    WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
      AND available_at <= $cutoff::TIMESTAMPTZ
    QUALIFY row_number() OVER (
        PARTITION BY security_id, trade_date
        ORDER BY asof_timestamp DESC
    ) = 1
),
latest_prices AS (
    SELECT *
    FROM eligible_prices
    QUALIFY row_number() OVER (
        PARTITION BY security_id
        ORDER BY trade_date DESC
    ) = 1
),
eligible_fundamentals AS (
    SELECT security_id, fiscal_period_end, shares_outstanding, book_equity_usd, currency, source_record_id
    FROM canonical_quarterly_fundamentals
    WHERE asof_timestamp <= $cutoff::TIMESTAMPTZ
      AND available_at <= $cutoff::TIMESTAMPTZ
    QUALIFY row_number() OVER (
        PARTITION BY security_id, fiscal_period_end
        ORDER BY asof_timestamp DESC
    ) = 1
),
selected_inputs AS (
    SELECT
        price.security_id,
        price.trade_date AS price_date,
        fundamental.fiscal_period_end,
        price.close_price,
        fundamental.shares_outstanding,
        fundamental.book_equity_usd,
        price.currency AS price_currency,
        fundamental.currency AS fundamental_currency,
        price.source_record_id AS price_source_record_id,
        fundamental.source_record_id AS fundamental_source_record_id
    FROM latest_prices AS price
    LEFT JOIN eligible_fundamentals AS fundamental
        ON price.security_id = fundamental.security_id
        AND fundamental.fiscal_period_end <= price.trade_date
    QUALIFY row_number() OVER (
        PARTITION BY price.security_id
        ORDER BY fundamental.fiscal_period_end DESC NULLS LAST
    ) = 1
),
capitalizations AS (
    SELECT *,
        CASE WHEN close_price > 0
            AND shares_outstanding > 0
            AND book_equity_usd > 0
            AND price_currency = 'USD'
            AND fundamental_currency = 'USD'
        THEN close_price * shares_outstanding::DECIMAL(19,0)
        END AS market_cap_usd
    FROM selected_inputs
)
SELECT
    security_id,
    price_date,
    fiscal_period_end,
    close_price,
    shares_outstanding,
    book_equity_usd,
    market_cap_usd,
    book_equity_usd / nullif(market_cap_usd, 0) AS book_to_market,
    price_source_record_id,
    fundamental_source_record_id,
    $cutoff::TIMESTAMPTZ AS asof_cutoff
FROM capitalizations
ORDER BY security_id;
