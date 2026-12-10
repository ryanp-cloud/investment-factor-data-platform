CREATE TABLE IF NOT EXISTS canonical_monthly_risk_exposures (
    security_id VARCHAR NOT NULL,
    risk_date DATE NOT NULL,
    asof_timestamp TIMESTAMPTZ NOT NULL,
    market_beta DOUBLE NOT NULL,
    size_exposure DOUBLE NOT NULL,
    value_exposure DOUBLE NOT NULL,
    momentum_exposure DOUBLE NOT NULL,
    volatility_exposure DOUBLE NOT NULL,
    specific_risk_annualized DOUBLE NOT NULL,
    selected_vendor VARCHAR NOT NULL,
    source_record_id VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (security_id, risk_date, asof_timestamp),
    CHECK (isfinite(market_beta) AND market_beta > 0),
    CHECK (isfinite(size_exposure)),
    CHECK (isfinite(value_exposure)),
    CHECK (isfinite(momentum_exposure)),
    CHECK (isfinite(volatility_exposure)),
    CHECK (isfinite(specific_risk_annualized) AND specific_risk_annualized > 0),
    CHECK (regexp_matches(security_id, '[^[:space:]]')),
    CHECK (regexp_matches(selected_vendor, '[^[:space:]]')),
    CHECK (regexp_matches(source_record_id, '[^[:space:]]')),
    CHECK (available_at <= asof_timestamp),
    -- Compare source availability to the New York market calendar date.
    CHECK (CAST(available_at AT TIME ZONE 'America/New_York' AS DATE) >= risk_date)
);
