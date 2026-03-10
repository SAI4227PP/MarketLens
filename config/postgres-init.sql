DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'market_data') THEN
        CREATE DATABASE market_data;
    END IF;
END $$;

\connect market_data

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

-- Security master + fundamentals (Mongo schema mirror).
CREATE TABLE IF NOT EXISTS exchanges (
    id BIGSERIAL PRIMARY KEY,
    exchange_id TEXT NOT NULL UNIQUE,
    name TEXT,
    country TEXT,
    mic TEXT,
    timezone TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instruments (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    symbol TEXT NOT NULL,
    name TEXT,
    exchange TEXT,
    market TEXT,
    country TEXT,
    asset_class TEXT,
    security_type TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instrument_identifiers (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    exchange_ticker TEXT,
    bloomberg_ticker TEXT,
    cusip TEXT,
    figi TEXT,
    isin TEXT,
    reuters_ticker TEXT,
    sedol TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fundamentals (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    name TEXT,
    ticker TEXT,
    country TEXT,
    currency TEXT,
    exchange TEXT,
    sector TEXT,
    ipo_date DATE,
    logo TEXT,
    phone TEXT,
    website TEXT,
    shares_outstanding DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    profile JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS financial_statements (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_date DATE NOT NULL,
    period TEXT NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    income_statement JSONB NOT NULL DEFAULT '[]'::jsonb,
    balance_sheet JSONB NOT NULL DEFAULT '[]'::jsonb,
    cash_flow JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_financial_statements_income_statement_array CHECK (jsonb_typeof(income_statement) = 'array'),
    CONSTRAINT chk_financial_statements_balance_sheet_array CHECK (jsonb_typeof(balance_sheet) = 'array'),
    CONSTRAINT chk_financial_statements_cash_flow_array CHECK (jsonb_typeof(cash_flow) = 'array'),
    UNIQUE(instrument_id, report_date)
);

UPDATE financial_statements SET income_statement = '[]'::jsonb WHERE income_statement IS NULL;
UPDATE financial_statements SET balance_sheet = '[]'::jsonb WHERE balance_sheet IS NULL;
UPDATE financial_statements SET cash_flow = '[]'::jsonb WHERE cash_flow IS NULL;
UPDATE financial_statements SET period = '' WHERE period IS NULL;
UPDATE financial_statements SET year = 0 WHERE year IS NULL;
UPDATE financial_statements SET quarter = 0 WHERE quarter IS NULL;

ALTER TABLE financial_statements ALTER COLUMN period SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN year SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN quarter SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET DEFAULT '[]'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET DEFAULT '[]'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET DEFAULT '[]'::jsonb;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_income_statement_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_income_statement_array
            CHECK (jsonb_typeof(income_statement) = 'array');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_balance_sheet_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_balance_sheet_array
            CHECK (jsonb_typeof(balance_sheet) = 'array');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_cash_flow_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_cash_flow_array
            CHECK (jsonb_typeof(cash_flow) = 'array');
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS earnings (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    period TEXT NOT NULL,
    actual_eps DOUBLE PRECISION,
    estimate_eps DOUBLE PRECISION,
    surprise DOUBLE PRECISION,
    surprise_percent DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(instrument_id, period)
);

CREATE TABLE IF NOT EXISTS ratios (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    date TIMESTAMPTZ NOT NULL,
    metrics JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(instrument_id, date)
);

CREATE INDEX IF NOT EXISTS idx_exchanges_exchange_id ON exchanges(exchange_id);
CREATE INDEX IF NOT EXISTS idx_instruments_symbol ON instruments(symbol);
CREATE INDEX IF NOT EXISTS idx_instruments_exchange ON instruments(exchange);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_instrument_id ON instrument_identifiers(instrument_id);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_exchange_ticker ON instrument_identifiers(exchange_ticker);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_figi ON instrument_identifiers(figi);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_figi ON instrument_identifiers(figi);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_bloomberg ON instrument_identifiers(bloomberg_ticker);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_reuters ON instrument_identifiers(reuters_ticker);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_sedol ON instrument_identifiers(sedol);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_instrument_identifiers_instrument'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT fk_instrument_identifiers_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_fundamentals_instrument'
    ) THEN
        ALTER TABLE fundamentals
            ADD CONSTRAINT fk_fundamentals_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_financial_statements_instrument'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT fk_financial_statements_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_earnings_instrument'
    ) THEN
        ALTER TABLE earnings
            ADD CONSTRAINT fk_earnings_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_ratios_instrument'
    ) THEN
        ALTER TABLE ratios
            ADD CONSTRAINT fk_ratios_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS idx_fundamentals_instrument_id ON fundamentals(instrument_id);
CREATE INDEX IF NOT EXISTS idx_fundamentals_symbol_suffix ON fundamentals ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_fundamentals_ticker ON fundamentals(ticker);
CREATE INDEX IF NOT EXISTS idx_fundamentals_exchange ON fundamentals(exchange);
CREATE INDEX IF NOT EXISTS idx_fundamentals_country ON fundamentals(country);
CREATE INDEX IF NOT EXISTS idx_financial_statements_instrument_id ON financial_statements(instrument_id);
CREATE INDEX IF NOT EXISTS idx_financial_statements_symbol_suffix ON financial_statements ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_instrument_id ON earnings(instrument_id);
CREATE INDEX IF NOT EXISTS idx_earnings_symbol_suffix ON earnings ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_updated_at ON earnings(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_ratios_instrument_id ON ratios(instrument_id);
CREATE INDEX IF NOT EXISTS idx_ratios_symbol_suffix ON ratios ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_ratios_date ON ratios(date DESC);

CREATE TABLE IF NOT EXISTS prices_intraday (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    bar_time TIMESTAMP NOT NULL,
    interval VARCHAR(10) NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    trades_count INTEGER NOT NULL DEFAULT 0,
    vwap NUMERIC(18,6),
    bid NUMERIC(18,6),
    ask NUMERIC(18,6),
    exchange VARCHAR(20),
    currency VARCHAR(10),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (instrument_id, bar_time, interval)
);

CREATE TABLE IF NOT EXISTS prices_daily (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    adjusted_close NUMERIC(18,6),
    volume BIGINT NOT NULL DEFAULT 0,
    trades_count INTEGER NOT NULL DEFAULT 0,
    vwap NUMERIC(18,6),
    exchange VARCHAR(20),
    currency VARCHAR(10),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (instrument_id, trade_date)
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_prices_intraday_instrument'
    ) THEN
        ALTER TABLE prices_intraday
            ADD CONSTRAINT fk_prices_intraday_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_prices_daily_instrument'
    ) THEN
        ALTER TABLE prices_daily
            ADD CONSTRAINT fk_prices_daily_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_data_dims
    ON market_data(provider, category, endpoint, exchange, symbol);
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_prices_intraday_instrument_time ON prices_intraday(instrument_id, bar_time DESC);
CREATE INDEX IF NOT EXISTS idx_prices_intraday_interval ON prices_intraday(interval);
CREATE INDEX IF NOT EXISTS idx_prices_daily_instrument_date ON prices_daily(instrument_id, trade_date DESC);

\connect market_data

-- Universal book + fundamentals in default runtime DB.
CREATE TABLE IF NOT EXISTS exchanges (
    id BIGSERIAL PRIMARY KEY,
    exchange_id TEXT NOT NULL UNIQUE,
    name TEXT,
    country TEXT,
    mic TEXT,
    timezone TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instruments (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    symbol TEXT NOT NULL,
    name TEXT,
    exchange TEXT,
    market TEXT,
    country TEXT,
    asset_class TEXT,
    security_type TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instrument_identifiers (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    exchange_ticker TEXT,
    bloomberg_ticker TEXT,
    cusip TEXT,
    figi TEXT,
    isin TEXT,
    reuters_ticker TEXT,
    sedol TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fundamentals (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL UNIQUE,
    name TEXT,
    ticker TEXT,
    country TEXT,
    currency TEXT,
    exchange TEXT,
    sector TEXT,
    ipo_date DATE,
    logo TEXT,
    phone TEXT,
    website TEXT,
    shares_outstanding DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    profile JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS financial_statements (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_date DATE NOT NULL,
    period TEXT NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    income_statement JSONB NOT NULL DEFAULT '[]'::jsonb,
    balance_sheet JSONB NOT NULL DEFAULT '[]'::jsonb,
    cash_flow JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_financial_statements_income_statement_array CHECK (jsonb_typeof(income_statement) = 'array'),
    CONSTRAINT chk_financial_statements_balance_sheet_array CHECK (jsonb_typeof(balance_sheet) = 'array'),
    CONSTRAINT chk_financial_statements_cash_flow_array CHECK (jsonb_typeof(cash_flow) = 'array'),
    UNIQUE(instrument_id, report_date)
);

UPDATE financial_statements SET income_statement = '[]'::jsonb WHERE income_statement IS NULL;
UPDATE financial_statements SET balance_sheet = '[]'::jsonb WHERE balance_sheet IS NULL;
UPDATE financial_statements SET cash_flow = '[]'::jsonb WHERE cash_flow IS NULL;
UPDATE financial_statements SET period = '' WHERE period IS NULL;
UPDATE financial_statements SET year = 0 WHERE year IS NULL;
UPDATE financial_statements SET quarter = 0 WHERE quarter IS NULL;

ALTER TABLE financial_statements ALTER COLUMN period SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN year SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN quarter SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET DEFAULT '[]'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET DEFAULT '[]'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET DEFAULT '[]'::jsonb;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_income_statement_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_income_statement_array
            CHECK (jsonb_typeof(income_statement) = 'array');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_balance_sheet_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_balance_sheet_array
            CHECK (jsonb_typeof(balance_sheet) = 'array');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_cash_flow_array'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_cash_flow_array
            CHECK (jsonb_typeof(cash_flow) = 'array');
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS earnings (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    period TEXT NOT NULL,
    actual_eps DOUBLE PRECISION,
    estimate_eps DOUBLE PRECISION,
    surprise DOUBLE PRECISION,
    surprise_percent DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(instrument_id, period)
);

CREATE TABLE IF NOT EXISTS ratios (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    date TIMESTAMPTZ NOT NULL,
    metrics JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(instrument_id, date)
);

CREATE INDEX IF NOT EXISTS idx_exchanges_exchange_id ON exchanges(exchange_id);
CREATE INDEX IF NOT EXISTS idx_exchanges_mic ON exchanges(mic);
CREATE INDEX IF NOT EXISTS idx_exchanges_name ON exchanges(name);
CREATE INDEX IF NOT EXISTS idx_exchanges_exchange_id_norm ON exchanges ((upper(trim(exchange_id))));
CREATE INDEX IF NOT EXISTS idx_exchanges_mic_norm ON exchanges ((upper(trim(mic))));
CREATE INDEX IF NOT EXISTS idx_exchanges_name_norm ON exchanges ((upper(trim(name))));

CREATE INDEX IF NOT EXISTS idx_instruments_symbol ON instruments(symbol);
CREATE INDEX IF NOT EXISTS idx_instruments_exchange ON instruments(exchange);
CREATE INDEX IF NOT EXISTS idx_instruments_active_exchange_symbol ON instruments(active, exchange, symbol);
CREATE INDEX IF NOT EXISTS idx_instruments_exchange_norm ON instruments ((upper(trim(exchange)))) WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_updated_at ON instruments(updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_instrument_id ON instrument_identifiers(instrument_id);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_exchange_ticker ON instrument_identifiers(exchange_ticker);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_exchange_ticker_norm ON instrument_identifiers ((upper(trim(exchange_ticker))));
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_figi ON instrument_identifiers(figi);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_figi ON instrument_identifiers(figi);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_bloomberg ON instrument_identifiers(bloomberg_ticker);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_reuters ON instrument_identifiers(reuters_ticker);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_sedol ON instrument_identifiers(sedol);

CREATE INDEX IF NOT EXISTS idx_fundamentals_instrument_id ON fundamentals(instrument_id);
CREATE INDEX IF NOT EXISTS idx_fundamentals_symbol_suffix ON fundamentals ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_fundamentals_ticker ON fundamentals(ticker);
CREATE INDEX IF NOT EXISTS idx_fundamentals_exchange ON fundamentals(exchange);
CREATE INDEX IF NOT EXISTS idx_fundamentals_market_cap ON fundamentals(market_cap DESC);
CREATE INDEX IF NOT EXISTS idx_financial_statements_instrument_id ON financial_statements(instrument_id);
CREATE INDEX IF NOT EXISTS idx_financial_statements_symbol_suffix ON financial_statements ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_instrument_id ON earnings(instrument_id);
CREATE INDEX IF NOT EXISTS idx_earnings_symbol_suffix ON earnings ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_updated_at ON earnings(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_ratios_instrument_id ON ratios(instrument_id);
CREATE INDEX IF NOT EXISTS idx_ratios_symbol_suffix ON ratios ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_ratios_date ON ratios(date DESC);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_instrument_identifiers_instrument'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT fk_instrument_identifiers_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_fundamentals_instrument'
    ) THEN
        ALTER TABLE fundamentals
            ADD CONSTRAINT fk_fundamentals_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_financial_statements_instrument'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT fk_financial_statements_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_earnings_instrument'
    ) THEN
        ALTER TABLE earnings
            ADD CONSTRAINT fk_earnings_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_ratios_instrument'
    ) THEN
        ALTER TABLE ratios
            ADD CONSTRAINT fk_ratios_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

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
ALTER TABLE daily_returns ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE daily_returns ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT 'NASDAQ';

-- Security master/fundamentals column expansion (profile fields).
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS name TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS ticker TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS country TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS currency TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS exchange TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS sector TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS ipo_date DATE;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS logo TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS phone TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS website TEXT;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS shares_outstanding DOUBLE PRECISION;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS market_cap DOUBLE PRECISION;

-- Security master identifier expansion.
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS bloomberg_ticker TEXT;
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS cusip TEXT;
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS figi TEXT;
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS isin TEXT;
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS reuters_ticker TEXT;
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS sedol TEXT;
