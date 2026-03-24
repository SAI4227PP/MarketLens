SELECT 'CREATE DATABASE market_data'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'market_data')
\gexec

\connect market_data

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider VARCHAR(64) NOT NULL,
    category VARCHAR(64) NOT NULL,
    endpoint TEXT NOT NULL,
    exchange VARCHAR(16) NOT NULL DEFAULT '',
    currency VARCHAR(8) NOT NULL DEFAULT '',
    symbol VARCHAR(32) NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, exchange, symbol)
);
-- NOTE: market_data is intended as raw ingestion/debug staging.
-- Avoid using this payload table for latency-sensitive production query paths.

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
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    symbol VARCHAR(32) NOT NULL,
    name TEXT,
    exchange_id VARCHAR(32),
    -- Denormalized cache/display field; source of truth is exchange_id -> exchanges.exchange_id.
    exchange VARCHAR(16),
    market TEXT,
    country TEXT,
    asset_class TEXT,
    security_type TEXT,
    popularity_score INTEGER NOT NULL DEFAULT 0,
    last_price DOUBLE PRECISION,
    last_updated TIMESTAMPTZ,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instrument_identifiers (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    exchange_ticker VARCHAR(32),
    bse_code VARCHAR(16),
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
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    name TEXT,
    ticker VARCHAR(32),
    country TEXT,
    currency VARCHAR(8),
    exchange VARCHAR(16),
    sector TEXT,
    ipo_date DATE,
    logo TEXT,
    phone TEXT,
    website TEXT,
    shares_outstanding DOUBLE PRECISION,
    market_cap DOUBLE PRECISION,
    profile JSONB NOT NULL,
    advance_decline JSONB,
    bond_liquidity JSONB,
    bond_market JSONB,
    bond_specification JSONB,
    etf_classification JSONB,
    etf_liquidity JSONB,
    etf_market JSONB,
    etf_range JSONB,
    etf_tracking JSONB,
    index_constituents JSONB,
    index_liquidity JSONB,
    index_market JSONB,
    index_market_cap JSONB,
    index_performance JSONB,
    index_proximity JSONB,
    index_range JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS financial_statements (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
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
    instrument_id VARCHAR(64) NOT NULL,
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
    instrument_id VARCHAR(64) NOT NULL,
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
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_active ON instruments(symbol, active);
CREATE INDEX IF NOT EXISTS idx_instruments_exchange ON instruments(exchange);
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_exchange ON instruments(symbol, exchange);
CREATE INDEX IF NOT EXISTS idx_active_symbol ON instruments(symbol) WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_active_search
    ON instruments (symbol, popularity_score DESC)
    WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_exchange_id ON instruments(exchange_id);
CREATE INDEX IF NOT EXISTS idx_instruments_active_exchange_symbol ON instruments(active, exchange, symbol);
CREATE INDEX IF NOT EXISTS idx_instruments_exchange_norm ON instruments ((upper(trim(exchange)))) WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_updated_at ON instruments(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_sync ON instruments(instrument_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_last_price ON instruments(last_price);
CREATE INDEX IF NOT EXISTS idx_instruments_active_popularity ON instruments(popularity_score DESC, symbol) WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_search_rank
    ON instruments (popularity_score DESC, last_price DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_search_cover
    ON instruments (popularity_score DESC, last_price DESC, symbol, name);
CREATE INDEX IF NOT EXISTS idx_instruments_search
    ON instruments USING gin (to_tsvector('english', coalesce(name, '') || ' ' || coalesce(symbol, '')));
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_prefix
    ON instruments (symbol text_pattern_ops);
CREATE INDEX IF NOT EXISTS idx_symbol_lower ON instruments (LOWER(symbol));
CREATE INDEX IF NOT EXISTS idx_name_lower ON instruments (LOWER(name));
CREATE INDEX IF NOT EXISTS idx_symbol_trgm ON instruments USING gin (symbol gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_name_trgm ON instruments USING gin (name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_instrument_id ON instrument_identifiers(instrument_id);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_exchange_ticker ON instrument_identifiers(exchange_ticker);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_exchange_ticker_norm ON instrument_identifiers ((upper(trim(exchange_ticker))));
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_bse_code ON instrument_identifiers(bse_code);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_figi ON instrument_identifiers(figi);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_bse_code
    ON instrument_identifiers(bse_code)
    WHERE bse_code IS NOT NULL;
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
        WHERE conname = 'fk_instruments_exchange'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT fk_instruments_exchange
            FOREIGN KEY (exchange_id)
            REFERENCES exchanges(exchange_id)
            ON UPDATE CASCADE
            ON DELETE SET NULL;
    END IF;
END $$;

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
CREATE INDEX IF NOT EXISTS idx_fundamentals_market_cap ON fundamentals(market_cap DESC);
CREATE INDEX IF NOT EXISTS idx_fundamentals_updated_at ON fundamentals(updated_at DESC);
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
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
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
    exchange VARCHAR(16),
    currency VARCHAR(8),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, interval)
);

CREATE TABLE IF NOT EXISTS prices_daily (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    trade_date DATE NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    adjusted_close NUMERIC(18,6),
    volume BIGINT NOT NULL DEFAULT 0,
    trades_count INTEGER NOT NULL DEFAULT 0,
    vwap NUMERIC(18,6),
    exchange VARCHAR(16),
    currency VARCHAR(8),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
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
CREATE INDEX IF NOT EXISTS idx_market_data_payload_gin ON market_data USING gin (payload);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_market_data_payload_object_or_array'
    ) THEN
        ALTER TABLE market_data
            ADD CONSTRAINT chk_market_data_payload_object_or_array
            CHECK (jsonb_typeof(payload) IN ('object', 'array'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_profile_object'
    ) THEN
        ALTER TABLE fundamentals
            ADD CONSTRAINT chk_fundamentals_profile_object
            CHECK (jsonb_typeof(profile) = 'object');
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_prices_intraday_instrument_time ON prices_intraday(instrument_id, bar_time DESC);
CREATE INDEX IF NOT EXISTS idx_prices_intraday_interval ON prices_intraday(interval);
CREATE INDEX IF NOT EXISTS idx_prices_daily_instrument_date ON prices_daily(instrument_id, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_prices_intraday_brin ON prices_intraday USING brin (bar_time);
CREATE INDEX IF NOT EXISTS idx_prices_daily_brin ON prices_daily USING brin (trade_date);
CREATE INDEX IF NOT EXISTS idx_fundamentals_profile_gin ON fundamentals USING gin (profile);
-- Keep only the table unique constraint on (instrument_id, interval).
DROP INDEX IF EXISTS idx_prices_intraday_instrument_interval;

CREATE OR REPLACE FUNCTION cleanup_old_price_partitions(retention_months INTEGER DEFAULT 36)
RETURNS VOID AS $$
DECLARE
    part RECORD;
    cutoff DATE := date_trunc('month', CURRENT_DATE - make_interval(months => retention_months))::date;
    part_month DATE;
    suffix TEXT;
BEGIN
    FOR part IN
        SELECT child.relname AS part_name
        FROM pg_inherits
        JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
        JOIN pg_class child ON child.oid = pg_inherits.inhrelid
        WHERE parent.relname IN ('prices_intraday', 'prices_daily')
    LOOP
        IF part.part_name ~ '^prices_(intraday|daily)_[0-9]{4}_[0-9]{2}$' THEN
            suffix := substring(part.part_name FROM '([0-9]{4}_[0-9]{2})$');
            part_month := to_date(suffix, 'YYYY_MM');
            IF part_month < cutoff THEN
                EXECUTE format('DROP TABLE IF EXISTS %I', part.part_name);
            END IF;
        END IF;
    END LOOP;
END;
$$ LANGUAGE plpgsql;
-- Schedule externally (example):
-- 0 2 * * * psql -d market_data -c "SELECT cleanup_old_price_partitions(36);"

CREATE OR REPLACE FUNCTION cleanup_market_data(retention_days INTEGER DEFAULT 7)
RETURNS BIGINT AS $$
DECLARE
    deleted_rows BIGINT := 0;
BEGIN
    DELETE FROM market_data
    WHERE fetched_at < NOW() - make_interval(days => retention_days);

    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    RETURN deleted_rows;
END;
$$ LANGUAGE plpgsql;
-- Schedule externally (example):
-- 15 2 * * * psql -d market_data -c "SELECT cleanup_market_data(7);"

-- Future scaling tune (optional, not enabled by default):
-- ALTER TABLE prices_intraday SET (autovacuum_vacuum_scale_factor = 0.01);

-- Runtime architecture note:
-- - Redis: live prices / real-time cache path.
-- - PostgreSQL: durable storage + fallback queries.
-- - ClickHouse: heavy analytics/time-series scans.

CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_update_market_data ON market_data;
CREATE TRIGGER trg_update_market_data
BEFORE UPDATE ON market_data
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_exchanges ON exchanges;
CREATE TRIGGER trg_update_exchanges
BEFORE UPDATE ON exchanges
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_instruments ON instruments;
CREATE TRIGGER trg_update_instruments
BEFORE UPDATE ON instruments
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_instrument_identifiers ON instrument_identifiers;
CREATE TRIGGER trg_update_instrument_identifiers
BEFORE UPDATE ON instrument_identifiers
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_fundamentals ON fundamentals;
CREATE TRIGGER trg_update_fundamentals
BEFORE UPDATE ON fundamentals
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_financial_statements ON financial_statements;
CREATE TRIGGER trg_update_financial_statements
BEFORE UPDATE ON financial_statements
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_earnings ON earnings;
CREATE TRIGGER trg_update_earnings
BEFORE UPDATE ON earnings
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_ratios ON ratios;
CREATE TRIGGER trg_update_ratios
BEFORE UPDATE ON ratios
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_prices_daily ON prices_daily;
CREATE TRIGGER trg_update_prices_daily
BEFORE UPDATE ON prices_daily
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

-- Engine/analytics tables (Postgres mirrors of ClickHouse datasets).
-- OLTP vs Analytics split:
-- - PostgreSQL: app queries, security master, fundamentals/search.
-- - ClickHouse: heavy analytics/time-series.
-- Keep this mirror ON for compatibility. Set to 0 for strict OLTP-only Postgres bootstrap.
-- Default only if not provided via `psql -v enable_pg_analytics_mirror=...`.
\if :{?enable_pg_analytics_mirror}
\else
\set enable_pg_analytics_mirror 1
\endif
\if :enable_pg_analytics_mirror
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

CREATE TABLE IF NOT EXISTS corporate_actions (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    sector TEXT,
    event_type TEXT NOT NULL,
    event_category TEXT NOT NULL,
    date DATE NOT NULL,
    event_timestamp BIGINT NOT NULL,
    event_time TEXT NOT NULL DEFAULT 'UNKNOWN',
    headline TEXT,
    short_title TEXT,
    display_date TEXT,
    event_group TEXT,
    description TEXT,
    ex_date DATE,
    record_date DATE,
    value DOUBLE PRECISION,
    currency TEXT,
    is_important BOOLEAN NOT NULL DEFAULT FALSE,
    importance_score INTEGER NOT NULL DEFAULT 0,
    is_upcoming BOOLEAN NOT NULL DEFAULT FALSE,
    days_to_event INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL,
    raw_type TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_corporate_actions_symbol_date
    ON corporate_actions(symbol, date);
CREATE INDEX IF NOT EXISTS idx_corporate_actions_event_timestamp
    ON corporate_actions(event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_act_full
    ON corporate_actions(exchange, date, symbol);

CREATE TABLE IF NOT EXISTS corporate_announcements (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    sector TEXT,
    event_type TEXT NOT NULL,
    event_category TEXT NOT NULL,
    date DATE NOT NULL,
    event_timestamp BIGINT NOT NULL,
    event_time TEXT NOT NULL,
    headline TEXT,
    short_title TEXT,
    display_date TEXT,
    event_group TEXT,
    description TEXT,
    attachment_text TEXT,
    attachment_url TEXT,
    is_important BOOLEAN NOT NULL DEFAULT FALSE,
    importance_score INTEGER NOT NULL DEFAULT 0,
    is_upcoming BOOLEAN NOT NULL DEFAULT FALSE,
    days_to_event INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL,
    raw_type TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_corporate_announcements_symbol_date
    ON corporate_announcements(symbol, date);
CREATE INDEX IF NOT EXISTS idx_corporate_announcements_event_timestamp
    ON corporate_announcements(event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_ann_full
    ON corporate_announcements(exchange, date, symbol);

ALTER TABLE corporate_announcements
    ADD COLUMN IF NOT EXISTS attachment_text TEXT;

ALTER TABLE corporate_announcements
    ADD COLUMN IF NOT EXISTS attachment_url TEXT;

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

-- Legacy cleanup: table removed from Postgres path (market cap is sourced from fundamentals).
DROP TABLE IF EXISTS latest_market_cap CASCADE;
\endif

-- Columns for fundamentals and instrument_identifiers are defined in CREATE TABLE above.
ALTER TABLE instrument_identifiers ADD COLUMN IF NOT EXISTS bse_code VARCHAR(16);

-- India/ETF/Index fundamentals payload compatibility (kept optional).
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS advance_decline JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS bond_liquidity JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS bond_market JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS bond_specification JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS etf_classification JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS etf_liquidity JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS etf_market JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS etf_range JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS etf_tracking JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_constituents JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_liquidity JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_market JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_market_cap JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_performance JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_proximity JSONB;
ALTER TABLE fundamentals ADD COLUMN IF NOT EXISTS index_range JSONB;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_advance_decline_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_advance_decline_object
            CHECK (advance_decline IS NULL OR jsonb_typeof(advance_decline) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_bond_liquidity_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_bond_liquidity_object
            CHECK (bond_liquidity IS NULL OR jsonb_typeof(bond_liquidity) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_bond_market_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_bond_market_object
            CHECK (bond_market IS NULL OR jsonb_typeof(bond_market) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_bond_specification_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_bond_specification_object
            CHECK (bond_specification IS NULL OR jsonb_typeof(bond_specification) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_etf_classification_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_etf_classification_object
            CHECK (etf_classification IS NULL OR jsonb_typeof(etf_classification) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_etf_liquidity_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_etf_liquidity_object
            CHECK (etf_liquidity IS NULL OR jsonb_typeof(etf_liquidity) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_etf_market_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_etf_market_object
            CHECK (etf_market IS NULL OR jsonb_typeof(etf_market) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_etf_range_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_etf_range_object
            CHECK (etf_range IS NULL OR jsonb_typeof(etf_range) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_etf_tracking_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_etf_tracking_object
            CHECK (etf_tracking IS NULL OR jsonb_typeof(etf_tracking) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_constituents_array') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_constituents_array
            CHECK (index_constituents IS NULL OR jsonb_typeof(index_constituents) = 'array');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_liquidity_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_liquidity_object
            CHECK (index_liquidity IS NULL OR jsonb_typeof(index_liquidity) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_market_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_market_object
            CHECK (index_market IS NULL OR jsonb_typeof(index_market) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_market_cap_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_market_cap_object
            CHECK (index_market_cap IS NULL OR jsonb_typeof(index_market_cap) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_performance_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_performance_object
            CHECK (index_performance IS NULL OR jsonb_typeof(index_performance) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_proximity_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_proximity_object
            CHECK (index_proximity IS NULL OR jsonb_typeof(index_proximity) = 'object');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_index_range_object') THEN
        ALTER TABLE fundamentals ADD CONSTRAINT chk_fundamentals_index_range_object
            CHECK (index_range IS NULL OR jsonb_typeof(index_range) = 'object');
    END IF;
END $$;
