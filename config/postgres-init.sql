DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'finnhub_market') THEN
        CREATE DATABASE finnhub_market;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'coingecko_market') THEN
        CREATE DATABASE coingecko_market;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'nse_market') THEN
        CREATE DATABASE nse_market;
    END IF;
END $$;

\connect finnhub_market

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT NOT NULL,
    category TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL DEFAULT '',
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, exchange, symbol)
);

CREATE TABLE IF NOT EXISTS market_ticks (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL,
    event_time BIGINT NOT NULL,
    ingest_time BIGINT NOT NULL,
    sequence BIGINT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    size DOUBLE PRECISION NOT NULL,
    bid DOUBLE PRECISION NOT NULL,
    ask DOUBLE PRECISION NOT NULL,
    quality TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS latest_prices (
    symbol TEXT PRIMARY KEY,
    exchange TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL,
    event_time BIGINT NOT NULL,
    ingest_time BIGINT NOT NULL,
    sequence BIGINT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    size DOUBLE PRECISION NOT NULL,
    bid DOUBLE PRECISION NOT NULL,
    ask DOUBLE PRECISION NOT NULL,
    quality TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_data_dims
    ON market_data(provider, category, endpoint, exchange, symbol);
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_market_ticks_exchange_symbol_event_time ON market_ticks(exchange, symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_source_event_type_time ON market_ticks(source, event_type, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_created_at ON market_ticks(created_at DESC);

CREATE INDEX IF NOT EXISTS idx_latest_prices_source ON latest_prices(source);
CREATE INDEX IF NOT EXISTS idx_latest_prices_updated_at ON latest_prices(updated_at DESC);
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';

-- Engine/analytics tables (Postgres mirrors of ClickHouse datasets).
CREATE TABLE IF NOT EXISTS fundamentals_timeseries (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    concept TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    fiscal_year INTEGER,
    fiscal_period TEXT,
    end_date DATE,
    filed_date DATE,
    form TEXT,
    taxonomy TEXT,
    unit TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fundamental_factors (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    shares_outstanding DOUBLE PRECISION,
    revenue DOUBLE PRECISION,
    net_income DOUBLE PRECISION,
    assets DOUBLE PRECISION,
    liabilities DOUBLE PRECISION,
    equity DOUBLE PRECISION,
    eps DOUBLE PRECISION,
    book_value_per_share DOUBLE PRECISION,
    price DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    sector TEXT,
    industry TEXT,
    country TEXT,
    pe DOUBLE PRECISION,
    pb DOUBLE PRECISION,
    roe DOUBLE PRECISION,
    roa DOUBLE PRECISION,
    debt_to_equity DOUBLE PRECISION,
    revenue_growth DOUBLE PRECISION,
    eps_growth DOUBLE PRECISION,
    profit_margin DOUBLE PRECISION,
    asset_turnover DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(symbol, as_of_date)
);

CREATE TABLE IF NOT EXISTS factor_timeseries (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    as_of_date DATE,
    shares_outstanding DOUBLE PRECISION,
    revenue DOUBLE PRECISION,
    net_income DOUBLE PRECISION,
    assets DOUBLE PRECISION,
    liabilities DOUBLE PRECISION,
    equity DOUBLE PRECISION,
    eps DOUBLE PRECISION,
    book_value_per_share DOUBLE PRECISION,
    price DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    pe DOUBLE PRECISION,
    pb DOUBLE PRECISION,
    roe DOUBLE PRECISION,
    roa DOUBLE PRECISION,
    debt_to_equity DOUBLE PRECISION,
    revenue_growth DOUBLE PRECISION,
    eps_growth DOUBLE PRECISION,
    profit_margin DOUBLE PRECISION,
    asset_turnover DOUBLE PRECISION,
    update_source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS factor_deltas (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    as_of_date DATE,
    field TEXT NOT NULL,
    old_value DOUBLE PRECISION,
    new_value DOUBLE PRECISION,
    update_source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS factor_snapshot (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    date DATE NOT NULL,
    pe DOUBLE PRECISION,
    pb DOUBLE PRECISION,
    roe DOUBLE PRECISION,
    price DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    sector TEXT,
    industry TEXT,
    country TEXT,
    debt_to_equity DOUBLE PRECISION,
    profit_margin DOUBLE PRECISION,
    revenue_growth DOUBLE PRECISION,
    earnings_momentum DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(symbol, date)
);

CREATE TABLE IF NOT EXISTS factor_rank_snapshot (
    id BIGSERIAL PRIMARY KEY,
    date DATE NOT NULL,
    symbol TEXT NOT NULL,
    factor_name TEXT NOT NULL,
    factor_value DOUBLE PRECISION,
    factor_rank INTEGER,
    market_cap DOUBLE PRECISION,
    forward_return_1d DOUBLE PRECISION,
    forward_return_5d DOUBLE PRECISION,
    forward_return_21d DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS symbol_master (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL UNIQUE,
    name TEXT,
    type TEXT,
    exchange TEXT,
    country TEXT,
    sector TEXT,
    industry TEXT,
    market_cap DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS nasdaq_earnings_calendar (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    date DATE NOT NULL,
    name TEXT,
    hour TEXT,
    time_classification TEXT,
    eps_estimate DOUBLE PRECISION,
    number_of_estimates INTEGER,
    last_year_eps DOUBLE PRECISION,
    fiscal_quarter_ending TEXT,
    revenue_estimate DOUBLE PRECISION,
    market_cap TEXT,
    market_cap_value DOUBLE PRECISION,
    source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS nasdaq_stock_earnings (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    period TEXT NOT NULL,
    report_date DATE,
    eps_actual DOUBLE PRECISION,
    eps_estimate DOUBLE PRECISION,
    surprise DOUBLE PRECISION,
    surprise_percent DOUBLE PRECISION,
    number_of_estimates INTEGER,
    previous_quarter_eps DOUBLE PRECISION,
    year_ago_eps DOUBLE PRECISION,
    source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS nasdaq_earnings_estimate (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    period TEXT NOT NULL,
    eps_actual DOUBLE PRECISION,
    eps_avg DOUBLE PRECISION,
    eps_low DOUBLE PRECISION,
    eps_high DOUBLE PRECISION,
    revenue_avg DOUBLE PRECISION,
    revenue_low DOUBLE PRECISION,
    revenue_high DOUBLE PRECISION,
    number_of_estimates INTEGER,
    confidence_score DOUBLE PRECISION,
    estimate_source TEXT,
    coverage TEXT,
    source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS earnings_analytics (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL UNIQUE,
    volatility DOUBLE PRECISION,
    mean_surprise DOUBLE PRECISION,
    std_surprise DOUBLE PRECISION,
    samples INTEGER,
    beat_rate DOUBLE PRECISION,
    earnings_momentum DOUBLE PRECISION,
    confidence DOUBLE PRECISION,
    earnings_edge DOUBLE PRECISION,
    earnings_drift DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS latest_market_cap (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL UNIQUE,
    market_cap TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS macro_data (
    id BIGSERIAL PRIMARY KEY,
    date DATE NOT NULL,
    series TEXT NOT NULL,
    value DOUBLE PRECISION,
    units TEXT,
    source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS macro_features_daily (
    id BIGSERIAL PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    gdp_growth DOUBLE PRECISION,
    inflation_yoy DOUBLE PRECISION,
    unemployment DOUBLE PRECISION,
    yield_spread DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS macro_signals_daily (
    id BIGSERIAL PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    yield_spread DOUBLE PRECISION,
    inflation_yoy_percent DOUBLE PRECISION,
    real_interest_rate DOUBLE PRECISION,
    recession_indicator SMALLINT,
    macro_momentum DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS asset_factors_daily (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    date DATE NOT NULL,
    pe DOUBLE PRECISION,
    pb DOUBLE PRECISION,
    roe DOUBLE PRECISION,
    price DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    earnings_momentum DOUBLE PRECISION,
    macro_regime TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(symbol, date)
);

CREATE TABLE IF NOT EXISTS daily_prices (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    d DATE NOT NULL,
    close_price DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(symbol, d)
);

CREATE TABLE IF NOT EXISTS daily_returns (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    d DATE NOT NULL,
    r DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(symbol, d)
);

-- USD currency tagging for all US engine analytics tables.
ALTER TABLE fundamentals_timeseries ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE fundamentals_timeseries ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE fundamental_factors ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE fundamental_factors ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE factor_timeseries ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE factor_timeseries ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE factor_deltas ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE factor_deltas ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE factor_snapshot ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE factor_snapshot ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE factor_rank_snapshot ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE factor_rank_snapshot ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE symbol_master ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE symbol_master ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE nasdaq_stock_earnings ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE nasdaq_stock_earnings ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE nasdaq_earnings_estimate ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE nasdaq_earnings_estimate ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE earnings_analytics ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE earnings_analytics ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE latest_market_cap ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE latest_market_cap ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE macro_data ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE macro_data ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE macro_features_daily ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE macro_features_daily ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE macro_signals_daily ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE macro_signals_daily ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE asset_factors_daily ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE asset_factors_daily ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE daily_prices ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE daily_prices ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';
ALTER TABLE daily_returns ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE daily_returns ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';

\connect coingecko_market

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT NOT NULL,
    category TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL DEFAULT '',
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, exchange, symbol)
);

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_data_dims
    ON market_data(provider, category, endpoint, exchange, symbol);
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';

\connect nse_market

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT NOT NULL,
    category TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL DEFAULT '',
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, exchange, symbol)
);

CREATE TABLE IF NOT EXISTS market_ticks (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL,
    event_time BIGINT NOT NULL,
    ingest_time BIGINT NOT NULL,
    sequence BIGINT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    size DOUBLE PRECISION NOT NULL,
    bid DOUBLE PRECISION NOT NULL,
    ask DOUBLE PRECISION NOT NULL,
    quality TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS latest_prices (
    symbol TEXT PRIMARY KEY,
    exchange TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    currency TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL,
    event_time BIGINT NOT NULL,
    ingest_time BIGINT NOT NULL,
    sequence BIGINT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    size DOUBLE PRECISION NOT NULL,
    bid DOUBLE PRECISION NOT NULL,
    ask DOUBLE PRECISION NOT NULL,
    quality TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_data_dims
    ON market_data(provider, category, endpoint, exchange, symbol);
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_market_ticks_exchange_symbol_event_time ON market_ticks(exchange, symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_source_event_type_time ON market_ticks(source, event_type, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_created_at ON market_ticks(created_at DESC);

CREATE INDEX IF NOT EXISTS idx_latest_prices_source ON latest_prices(source);
CREATE INDEX IF NOT EXISTS idx_latest_prices_updated_at ON latest_prices(updated_at DESC);
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
