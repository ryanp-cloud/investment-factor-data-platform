CREATE TABLE IF NOT EXISTS canonical_quarterly_fundamentals (
    security_id VARCHAR NOT NULL,
    fiscal_period_end DATE NOT NULL,
    asof_timestamp TIMESTAMPTZ NOT NULL,
    book_equity_usd DECIMAL(20,2) NOT NULL,
    shares_outstanding BIGINT NOT NULL,
    currency VARCHAR(3) NOT NULL,
    selected_vendor VARCHAR NOT NULL,
    source_record_id VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,

    -- Restatements get a new cutoff and leave the original observation visible in history.
    PRIMARY KEY (security_id, fiscal_period_end, asof_timestamp),
    CHECK (book_equity_usd > 0),
    CHECK (shares_outstanding > 0),
    CHECK (regexp_matches(security_id, '[^[:space:]]')),
    CHECK (regexp_matches(selected_vendor, '[^[:space:]]')),
    CHECK (regexp_matches(source_record_id, '[^[:space:]]')),
    CHECK (regexp_full_match(currency, '[A-Z]{3}')),
    CHECK (available_at <= asof_timestamp)
);
