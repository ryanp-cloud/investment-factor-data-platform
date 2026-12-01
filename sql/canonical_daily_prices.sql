CREATE TABLE IF NOT EXISTS canonical_daily_prices (
    security_id VARCHAR NOT NULL,
    trade_date DATE NOT NULL,
    asof_timestamp TIMESTAMPTZ NOT NULL,
    close_price DECIMAL(18,6) NOT NULL,
    adjusted_close_price DECIMAL(18,6) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    selected_vendor VARCHAR NOT NULL,
    source_record_id VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,

    -- Append historical corrections at a later cutoff to preserve earlier snapshots.
    PRIMARY KEY (security_id, trade_date, asof_timestamp),
    CHECK (close_price > 0),
    CHECK (adjusted_close_price > 0),
    CHECK (regexp_matches(security_id, '[^[:space:]]')),
    CHECK (regexp_matches(selected_vendor, '[^[:space:]]')),
    CHECK (regexp_matches(source_record_id, '[^[:space:]]')),
    -- DuckDB accepts VARCHAR(3) but leaves length enforcement to this check.
    CHECK (regexp_full_match(currency, '[A-Z]{3}')),
    -- The selected source version must have been usable by the as-of cutoff.
    CHECK (available_at <= asof_timestamp)
);
