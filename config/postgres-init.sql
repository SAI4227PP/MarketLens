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
    _id TEXT PRIMARY KEY,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    country TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    currency TEXT NOT NULL,
    exchange_id TEXT NOT NULL UNIQUE,
    full_name TEXT NOT NULL,
    mic TEXT NOT NULL,
    name TEXT NOT NULL,
    segments JSONB NOT NULL DEFAULT '[]'::jsonb,
    session_format TEXT NOT NULL,
    sessions JSONB NOT NULL,
    timezone TEXT NOT NULL,
    weekmask TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS segments (
    _id TEXT PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    exchange TEXT NOT NULL,
    segment_id TEXT NOT NULL UNIQUE,
    type TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instruments (
    _id TEXT PRIMARY KEY,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    asset_class TEXT NOT NULL,
    country TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    market TEXT NOT NULL,
    name TEXT NOT NULL,
    security_type TEXT NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS instrument_identifiers (
    _id TEXT PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    listings JSONB NOT NULL DEFAULT '[]'::jsonb,
    name TEXT NOT NULL,
    isin TEXT,
    cusip TEXT,
    figi_exchange_level TEXT,
    figi_country_composite TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Final canonical fundamentals snapshot table (TradingView-style, non-duplicative)
CREATE TABLE IF NOT EXISTS fundamentals_meta (
    id BIGSERIAL PRIMARY KEY,
    _id TEXT NOT NULL,
    instrument_id VARCHAR(64) NOT NULL UNIQUE,
    asset_class TEXT CHECK (asset_class IN ('EQUITY', 'ETF')),
    company_name TEXT,
    short_name TEXT,
    description TEXT,
    business_summary TEXT,
    business_description TEXT,
    sector TEXT,
    industry TEXT,
    country_code TEXT,
    ceo TEXT,
    website TEXT,
    headquarters TEXT,
    founded_year INTEGER,
    ipo_date DATE,
    quote_exchange TEXT,
    market_cap NUMERIC(24,6),
    dividend_yield NUMERIC(18,6),
    beta_1y NUMERIC(18,6),
    shares_outstanding NUMERIC(24,6),
    all_time_high NUMERIC(18,6),
    all_time_low NUMERIC(18,6),
    is_tradable BOOLEAN,
    provider_id TEXT,
    source_id TEXT,
    fundamentals_last_update_at TIMESTAMPTZ,
    fund_info JSONB,
    fund_profile JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_fundamentals_meta_instrument
        FOREIGN KEY (instrument_id)
        REFERENCES instruments(instrument_id)
        ON UPDATE CASCADE
        ON DELETE CASCADE
);

ALTER TABLE fundamentals_meta
ADD COLUMN IF NOT EXISTS company_name TEXT,
ADD COLUMN IF NOT EXISTS short_name TEXT,
ADD COLUMN IF NOT EXISTS description TEXT,
ADD COLUMN IF NOT EXISTS business_summary TEXT,
ADD COLUMN IF NOT EXISTS business_description TEXT,
ADD COLUMN IF NOT EXISTS sector TEXT,
ADD COLUMN IF NOT EXISTS industry TEXT,
ADD COLUMN IF NOT EXISTS country_code TEXT,
ADD COLUMN IF NOT EXISTS ceo TEXT,
ADD COLUMN IF NOT EXISTS website TEXT,
ADD COLUMN IF NOT EXISTS headquarters TEXT,
ADD COLUMN IF NOT EXISTS founded_year INTEGER,
ADD COLUMN IF NOT EXISTS ipo_date DATE,
ADD COLUMN IF NOT EXISTS quote_exchange TEXT,
ADD COLUMN IF NOT EXISTS market_cap NUMERIC(24,6),
ADD COLUMN IF NOT EXISTS dividend_yield NUMERIC(18,6),
ADD COLUMN IF NOT EXISTS beta_1y NUMERIC(18,6),
ADD COLUMN IF NOT EXISTS shares_outstanding NUMERIC(24,6),
ADD COLUMN IF NOT EXISTS all_time_high NUMERIC(18,6),
ADD COLUMN IF NOT EXISTS all_time_low NUMERIC(18,6),
ADD COLUMN IF NOT EXISTS is_tradable BOOLEAN,
ADD COLUMN IF NOT EXISTS provider_id TEXT,
ADD COLUMN IF NOT EXISTS source_id TEXT,
ADD COLUMN IF NOT EXISTS fundamentals_last_update_at TIMESTAMPTZ,
ADD COLUMN IF NOT EXISTS fund_info JSONB,
ADD COLUMN IF NOT EXISTS fund_profile JSONB;

DROP INDEX IF EXISTS idx_fundamentals_meta_classification_gin;
DROP INDEX IF EXISTS idx_fundamentals_meta_key_stats_gin;
DROP INDEX IF EXISTS idx_fundamentals_meta_fund_info_gin;
DROP INDEX IF EXISTS idx_fundamentals_meta_fund_profile_gin;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_classification_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_classification_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_company_profile_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_company_profile_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_index_membership_string_or_array') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_index_membership_string_or_array;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_key_stats_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_key_stats_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_trading_info_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_trading_info_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_charts_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_charts_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_identifiers_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_identifiers_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_liquidity_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_liquidity_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_performance_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_performance_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_portfolio_analysis_object_or_null') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_portfolio_analysis_object_or_null;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_price_info_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_price_info_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_technical_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_technical_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_company_profile_extra_object') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_company_profile_extra_object;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_raw_provider_payload_object_or_array') THEN
        ALTER TABLE fundamentals_meta DROP CONSTRAINT chk_fundamentals_meta_raw_provider_payload_object_or_array;
    END IF;
END $$;

ALTER TABLE fundamentals_meta
DROP COLUMN IF EXISTS classification,
DROP COLUMN IF EXISTS company_profile,
DROP COLUMN IF EXISTS index_membership,
DROP COLUMN IF EXISTS key_stats,
DROP COLUMN IF EXISTS last_update_time,
DROP COLUMN IF EXISTS trading_info,
DROP COLUMN IF EXISTS charts,
DROP COLUMN IF EXISTS identifiers,
DROP COLUMN IF EXISTS liquidity,
DROP COLUMN IF EXISTS performance,
DROP COLUMN IF EXISTS portfolio_analysis,
DROP COLUMN IF EXISTS price_info,
DROP COLUMN IF EXISTS technical,
DROP COLUMN IF EXISTS short_description,
DROP COLUMN IF EXISTS listing_exchange,
DROP COLUMN IF EXISTS currency_code,
DROP COLUMN IF EXISTS timezone,
DROP COLUMN IF EXISTS isin,
DROP COLUMN IF EXISTS cusip,
DROP COLUMN IF EXISTS figi_exchange_level,
DROP COLUMN IF EXISTS figi_country_composite,
DROP COLUMN IF EXISTS cfi_code,
DROP COLUMN IF EXISTS enterprise_value,
DROP COLUMN IF EXISTS total_revenue_fy,
DROP COLUMN IF EXISTS total_revenue,
DROP COLUMN IF EXISTS average_volume,
DROP COLUMN IF EXISTS pe_ratio,
DROP COLUMN IF EXISTS week_52_high,
DROP COLUMN IF EXISTS week_52_low,
DROP COLUMN IF EXISTS eps_fq,
DROP COLUMN IF EXISTS pe_ratio_ttm,
DROP COLUMN IF EXISTS shares_outstanding_current,
DROP COLUMN IF EXISTS all_time_high_day,
DROP COLUMN IF EXISTS all_time_low_day,
DROP COLUMN IF EXISTS source_name,
DROP COLUMN IF EXISTS source_url,
DROP COLUMN IF EXISTS eps_ttm,
DROP COLUMN IF EXISTS eps_forecast_next_fq,
DROP COLUMN IF EXISTS next_earnings_date,
DROP COLUMN IF EXISTS last_earnings_date,
DROP COLUMN IF EXISTS company_profile_extra,
DROP COLUMN IF EXISTS raw_provider_payload;

CREATE TABLE IF NOT EXISTS instrument_index_membership (
    instrument_id VARCHAR(64) NOT NULL,
    index_code TEXT NOT NULL,
    index_name TEXT,
    as_of_date DATE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (instrument_id, index_code)
);

CREATE TABLE IF NOT EXISTS instrument_profile_snapshot (
    instrument_id VARCHAR(64) PRIMARY KEY,
    company_name TEXT,
    symbol TEXT,
    asset_class TEXT,
    listing_exchange TEXT,
    quote_exchange TEXT,
    sector TEXT,
    industry TEXT,
    ceo TEXT,
    website TEXT,
    headquarters TEXT,
    founded_year INTEGER,
    ipo_date DATE,
    market_cap NUMERIC(24,6),
    pe_ratio_ttm NUMERIC(18,6),
    dividend_yield NUMERIC(18,6),
    beta_1y NUMERIC(18,6),
    business_description TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- De-duplicate earnings fields: keep these only in earnings_meta + canonical views.
ALTER TABLE instrument_profile_snapshot
DROP COLUMN IF EXISTS eps_ttm,
DROP COLUMN IF EXISTS next_earnings_date,
DROP COLUMN IF EXISTS week_52_high,
DROP COLUMN IF EXISTS week_52_low;

CREATE TABLE IF NOT EXISTS financial_statements (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    report_date DATE NOT NULL,
    period TEXT NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    income_statement JSONB NOT NULL DEFAULT '{}'::jsonb,
    balance_sheet JSONB NOT NULL DEFAULT '{}'::jsonb,
    cash_flow JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_financial_statements_income_statement_object CHECK (jsonb_typeof(income_statement) = 'object'),
    CONSTRAINT chk_financial_statements_balance_sheet_object CHECK (jsonb_typeof(balance_sheet) = 'object'),
    CONSTRAINT chk_financial_statements_cash_flow_object CHECK (jsonb_typeof(cash_flow) = 'object'),
    UNIQUE(instrument_id, report_date)
);

UPDATE financial_statements
SET income_statement = CASE
    WHEN income_statement IS NULL THEN '{}'::jsonb
    WHEN jsonb_typeof(income_statement) = 'object' THEN income_statement
    WHEN jsonb_typeof(income_statement) = 'array' THEN COALESCE(
        (SELECT elem FROM jsonb_array_elements(income_statement) elem WHERE jsonb_typeof(elem) = 'object' LIMIT 1),
        '{}'::jsonb
    )
    ELSE '{}'::jsonb
END;
UPDATE financial_statements
SET balance_sheet = CASE
    WHEN balance_sheet IS NULL THEN '{}'::jsonb
    WHEN jsonb_typeof(balance_sheet) = 'object' THEN balance_sheet
    WHEN jsonb_typeof(balance_sheet) = 'array' THEN COALESCE(
        (SELECT elem FROM jsonb_array_elements(balance_sheet) elem WHERE jsonb_typeof(elem) = 'object' LIMIT 1),
        '{}'::jsonb
    )
    ELSE '{}'::jsonb
END;
UPDATE financial_statements
SET cash_flow = CASE
    WHEN cash_flow IS NULL THEN '{}'::jsonb
    WHEN jsonb_typeof(cash_flow) = 'object' THEN cash_flow
    WHEN jsonb_typeof(cash_flow) = 'array' THEN COALESCE(
        (SELECT elem FROM jsonb_array_elements(cash_flow) elem WHERE jsonb_typeof(elem) = 'object' LIMIT 1),
        '{}'::jsonb
    )
    ELSE '{}'::jsonb
END;
UPDATE financial_statements SET period = '' WHERE period IS NULL;
UPDATE financial_statements SET year = 0 WHERE year IS NULL;
UPDATE financial_statements SET quarter = 0 WHERE quarter IS NULL;

ALTER TABLE financial_statements ALTER COLUMN period SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN year SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN quarter SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET NOT NULL;
ALTER TABLE financial_statements ALTER COLUMN income_statement SET DEFAULT '{}'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN balance_sheet SET DEFAULT '{}'::jsonb;
ALTER TABLE financial_statements ALTER COLUMN cash_flow SET DEFAULT '{}'::jsonb;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_income_statement_array'
    ) THEN
        ALTER TABLE financial_statements
            DROP CONSTRAINT chk_financial_statements_income_statement_array;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_balance_sheet_array'
    ) THEN
        ALTER TABLE financial_statements
            DROP CONSTRAINT chk_financial_statements_balance_sheet_array;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_cash_flow_array'
    ) THEN
        ALTER TABLE financial_statements
            DROP CONSTRAINT chk_financial_statements_cash_flow_array;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_income_statement_object'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_income_statement_object
            CHECK (jsonb_typeof(income_statement) = 'object');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_fundamentals_meta_instrument'
    ) THEN
        ALTER TABLE fundamentals_meta
            ADD CONSTRAINT fk_fundamentals_meta_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_balance_sheet_object'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_balance_sheet_object
            CHECK (jsonb_typeof(balance_sheet) = 'object');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_financial_statements_cash_flow_object'
    ) THEN
        ALTER TABLE financial_statements
            ADD CONSTRAINT chk_financial_statements_cash_flow_object
            CHECK (jsonb_typeof(cash_flow) = 'object');
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS earnings_history (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    fiscal_period TEXT NOT NULL,
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,
    report_date DATE,
    report_time TEXT,
    actual_eps NUMERIC(18,6),
    estimate_eps NUMERIC(18,6),
    surprise NUMERIC(18,6),
    surprise_percent NUMERIC(18,6),
    revenue_actual NUMERIC(24,6),
    revenue_estimate NUMERIC(24,6),
    number_of_estimates INTEGER,
    source TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, fiscal_period, report_date)
);

CREATE TABLE IF NOT EXISTS earnings_meta (
    instrument_id VARCHAR(64) PRIMARY KEY,
    next_earnings_date DATE,
    next_report_time TEXT,
    next_fiscal_period TEXT,
    total_revenue NUMERIC(24,6),
    eps_ttm NUMERIC(18,6),
    eps_fq NUMERIC(18,6),
    eps_forecast_next_fq NUMERIC(18,6),
    revenue_forecast_next_fq NUMERIC(24,6),
    earnings_availability SMALLINT,
    last_earnings_date DATE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE earnings_meta
ADD COLUMN IF NOT EXISTS total_revenue NUMERIC(24,6),
ADD COLUMN IF NOT EXISTS eps_ttm NUMERIC(18,6),
ADD COLUMN IF NOT EXISTS eps_fq NUMERIC(18,6);

DO $$
BEGIN
    IF to_regclass('public.earnings') IS NOT NULL THEN
        INSERT INTO earnings_history (
            instrument_id,
            fiscal_period,
            actual_eps,
            estimate_eps,
            surprise,
            surprise_percent,
            updated_at
        )
        SELECT
            e.instrument_id,
            e.period,
            e.actual_eps::numeric(18,6),
            e.estimate_eps::numeric(18,6),
            e.surprise::numeric(18,6),
            e.surprise_percent::numeric(18,6),
            COALESCE(e.updated_at, NOW())
        FROM earnings e
        ON CONFLICT (instrument_id, fiscal_period, report_date) DO NOTHING;

        DROP TABLE earnings;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS valuation_quality_snapshot_daily (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    as_of_date DATE NOT NULL,
    pe NUMERIC(18,6),
    pb NUMERIC(18,6),
    ps NUMERIC(18,6),
    ev_ebitda NUMERIC(18,6),
    roe NUMERIC(18,6),
    roa NUMERIC(18,6),
    debt_to_equity NUMERIC(18,6),
    current_ratio NUMERIC(18,6),
    quick_ratio NUMERIC(18,6),
    gross_margin NUMERIC(18,6),
    operating_margin NUMERIC(18,6),
    net_margin NUMERIC(18,6),
    revenue_growth NUMERIC(18,6),
    eps_growth NUMERIC(18,6),
    dividend_yield NUMERIC(18,6),
    extras JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, as_of_date)
);

DO $$
BEGIN
    IF to_regclass('public.ratios') IS NOT NULL THEN
        INSERT INTO valuation_quality_snapshot_daily (
            instrument_id,
            as_of_date,
            pe,
            pb,
            ps,
            ev_ebitda,
            roe,
            roa,
            debt_to_equity,
            current_ratio,
            quick_ratio,
            gross_margin,
            operating_margin,
            net_margin,
            revenue_growth,
            eps_growth,
            dividend_yield,
            extras,
            updated_at
        )
        SELECT DISTINCT ON (r.instrument_id, (r.date AT TIME ZONE 'UTC')::date)
            r.instrument_id,
            (r.date AT TIME ZONE 'UTC')::date AS as_of_date,
            NULLIF(r.metrics->>'pe', '')::numeric(18,6),
            NULLIF(r.metrics->>'pb', '')::numeric(18,6),
            NULLIF(r.metrics->>'ps', '')::numeric(18,6),
            NULLIF(r.metrics->>'ev_ebitda', '')::numeric(18,6),
            NULLIF(r.metrics->>'roe', '')::numeric(18,6),
            NULLIF(r.metrics->>'roa', '')::numeric(18,6),
            NULLIF(r.metrics->>'debt_to_equity', '')::numeric(18,6),
            NULLIF(r.metrics->>'current_ratio', '')::numeric(18,6),
            NULLIF(r.metrics->>'quick_ratio', '')::numeric(18,6),
            NULLIF(r.metrics->>'gross_margin', '')::numeric(18,6),
            NULLIF(r.metrics->>'operating_margin', '')::numeric(18,6),
            NULLIF(r.metrics->>'net_margin', '')::numeric(18,6),
            NULLIF(r.metrics->>'revenue_growth', '')::numeric(18,6),
            NULLIF(r.metrics->>'eps_growth', '')::numeric(18,6),
            NULLIF(r.metrics->>'dividend_yield', '')::numeric(18,6),
            COALESCE(r.metrics, '{}'::jsonb) - ARRAY[
                'pe',
                'pb',
                'ps',
                'ev_ebitda',
                'roe',
                'roa',
                'debt_to_equity',
                'current_ratio',
                'quick_ratio',
                'gross_margin',
                'operating_margin',
                'net_margin',
                'revenue_growth',
                'eps_growth',
                'dividend_yield'
            ]::text[],
            COALESCE(r.updated_at, NOW())
        FROM ratios r
        ORDER BY r.instrument_id, (r.date AT TIME ZONE 'UTC')::date, r.updated_at DESC
        ON CONFLICT (instrument_id, as_of_date) DO NOTHING;

        DROP TABLE ratios;
    END IF;
END $$;

-- Legacy safety: ratios is deprecated and must not exist after bootstrap/migration.
DROP TABLE IF EXISTS ratios;

CREATE INDEX IF NOT EXISTS idx_exchanges_exchange_id ON exchanges(exchange_id);
CREATE INDEX IF NOT EXISTS idx_exchanges_active ON exchanges(active);
CREATE INDEX IF NOT EXISTS idx_exchanges_mic ON exchanges(mic);
CREATE INDEX IF NOT EXISTS idx_exchanges_name ON exchanges(name);
CREATE INDEX IF NOT EXISTS idx_exchanges_exchange_id_norm ON exchanges ((upper(trim(exchange_id))));
CREATE INDEX IF NOT EXISTS idx_exchanges_mic_norm ON exchanges ((upper(trim(mic))));
CREATE INDEX IF NOT EXISTS idx_exchanges_name_norm ON exchanges ((upper(trim(name))));
CREATE INDEX IF NOT EXISTS idx_exchanges_segments_gin ON exchanges USING gin (segments);
CREATE INDEX IF NOT EXISTS idx_exchanges_sessions_gin ON exchanges USING gin (sessions);
CREATE INDEX IF NOT EXISTS idx_exchanges_updated_at ON exchanges(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_segments_segment_id ON segments(segment_id);
CREATE INDEX IF NOT EXISTS idx_segments_exchange ON segments(exchange);
CREATE INDEX IF NOT EXISTS idx_segments_type ON segments(type);
CREATE INDEX IF NOT EXISTS idx_segments_updated_at ON segments(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_symbol ON instruments(symbol);
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_active ON instruments(symbol, active);
CREATE INDEX IF NOT EXISTS idx_active_symbol ON instruments(symbol) WHERE active = TRUE;
CREATE INDEX IF NOT EXISTS idx_instruments_asset_class ON instruments(asset_class);
CREATE INDEX IF NOT EXISTS idx_instruments_market ON instruments(market);
CREATE INDEX IF NOT EXISTS idx_instruments_country ON instruments(country);
CREATE INDEX IF NOT EXISTS idx_instruments_updated_at ON instruments(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_sync ON instruments(instrument_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_instruments_search
    ON instruments USING gin (to_tsvector('english', coalesce(name, '') || ' ' || coalesce(symbol, '')));
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_prefix
    ON instruments (symbol text_pattern_ops);
CREATE INDEX IF NOT EXISTS idx_symbol_lower ON instruments (LOWER(symbol));
CREATE INDEX IF NOT EXISTS idx_name_lower ON instruments (LOWER(name));
CREATE INDEX IF NOT EXISTS idx_symbol_trgm ON instruments USING gin (symbol gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_name_trgm ON instruments USING gin (name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_instrument_id ON instrument_identifiers(instrument_id);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_isin ON instrument_identifiers(isin);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_cusip ON instrument_identifiers(cusip);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_figi_exchange_level ON instrument_identifiers(figi_exchange_level);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_figi_country_composite ON instrument_identifiers(figi_country_composite);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_name ON instrument_identifiers(name);
CREATE INDEX IF NOT EXISTS idx_instrument_identifiers_listings_gin ON instrument_identifiers USING gin (listings);
CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_identifiers_isin ON instrument_identifiers(isin);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_segments_exchange'
    ) THEN
        ALTER TABLE segments
            ADD CONSTRAINT fk_segments_exchange
            FOREIGN KEY (exchange)
            REFERENCES exchanges(exchange_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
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
        WHERE conname = 'fk_earnings_history_instrument'
    ) THEN
        ALTER TABLE earnings_history
            ADD CONSTRAINT fk_earnings_history_instrument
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
        WHERE conname = 'fk_earnings_meta_instrument'
    ) THEN
        ALTER TABLE earnings_meta
            ADD CONSTRAINT fk_earnings_meta_instrument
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
        WHERE conname = 'fk_instrument_index_membership_instrument'
    ) THEN
        ALTER TABLE instrument_index_membership
            ADD CONSTRAINT fk_instrument_index_membership_instrument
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
        WHERE conname = 'fk_instrument_profile_snapshot_instrument'
    ) THEN
        ALTER TABLE instrument_profile_snapshot
            ADD CONSTRAINT fk_instrument_profile_snapshot_instrument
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
        WHERE conname = 'fk_valuation_quality_snapshot_daily_instrument'
    ) THEN
        ALTER TABLE valuation_quality_snapshot_daily
            ADD CONSTRAINT fk_valuation_quality_snapshot_daily_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_instrument_id ON fundamentals_meta(instrument_id);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_asset_class ON fundamentals_meta(asset_class);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_updated_at ON fundamentals_meta(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_financial_statements_instrument_id ON financial_statements(instrument_id);
CREATE INDEX IF NOT EXISTS idx_financial_statements_symbol_suffix ON financial_statements ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_history_instrument_id ON earnings_history(instrument_id);
CREATE INDEX IF NOT EXISTS idx_earnings_history_symbol_suffix ON earnings_history ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_earnings_history_report_date ON earnings_history(report_date DESC);
CREATE INDEX IF NOT EXISTS idx_earnings_history_updated_at ON earnings_history(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_earnings_meta_next_earnings_date ON earnings_meta(next_earnings_date DESC);
CREATE INDEX IF NOT EXISTS idx_earnings_meta_updated_at ON earnings_meta(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_valuation_quality_snapshot_daily_instrument_id ON valuation_quality_snapshot_daily(instrument_id);
CREATE INDEX IF NOT EXISTS idx_valuation_quality_snapshot_daily_symbol_suffix ON valuation_quality_snapshot_daily ((upper(split_part(instrument_id, ':', 2))));
CREATE INDEX IF NOT EXISTS idx_valuation_quality_snapshot_daily_as_of_date ON valuation_quality_snapshot_daily(as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_company_name ON fundamentals_meta(company_name);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_short_name ON fundamentals_meta(short_name);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_sector ON fundamentals_meta(sector);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_industry ON fundamentals_meta(industry);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_market_cap ON fundamentals_meta(market_cap DESC);
CREATE INDEX IF NOT EXISTS idx_fundamentals_meta_fundamentals_last_update_at ON fundamentals_meta(fundamentals_last_update_at DESC);
CREATE INDEX IF NOT EXISTS idx_instrument_index_membership_index_code ON instrument_index_membership(index_code);
CREATE INDEX IF NOT EXISTS idx_instrument_index_membership_as_of_date ON instrument_index_membership(as_of_date DESC);
DROP INDEX IF EXISTS idx_instrument_profile_snapshot_next_earnings_date;
CREATE INDEX IF NOT EXISTS idx_instrument_profile_snapshot_sector ON instrument_profile_snapshot(sector);
CREATE INDEX IF NOT EXISTS idx_instrument_profile_snapshot_industry ON instrument_profile_snapshot(industry);
CREATE INDEX IF NOT EXISTS idx_instrument_profile_snapshot_market_cap ON instrument_profile_snapshot(market_cap DESC);

-- Market-data model split:
-- 1) live_snapshot      -> latest state per instrument
-- 2) daily_candles      -> one bar per trade day
-- 3) intraday_candles   -> one bar per interval start
CREATE TABLE IF NOT EXISTS live_snapshot (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    segment VARCHAR(32) NOT NULL DEFAULT 'EQUITY',
    trading_status VARCHAR(32) NOT NULL DEFAULT 'Active',
    prices JSONB NOT NULL DEFAULT '{}'::jsonb,
    change_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    range_52_week JSONB NOT NULL DEFAULT '{}'::jsonb,
    day_range JSONB NOT NULL DEFAULT '{}'::jsonb,
    circuit_limits JSONB NOT NULL DEFAULT '{}'::jsonb,
    market_depth JSONB NOT NULL DEFAULT '{}'::jsonb,
    pre_open JSONB NOT NULL DEFAULT '{}'::jsonb,
    feed_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id)
);

CREATE TABLE IF NOT EXISTS daily_candles (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    trade_date DATE NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    previous_close NUMERIC(18,6),
    volume BIGINT,
    turnover NUMERIC(20,4),
    vwap NUMERIC(18,6),
    change_abs NUMERIC(18,6),
    change_pct NUMERIC(18,6),
    range_52_week_high NUMERIC(18,6),
    range_52_week_low NUMERIC(18,6),
    source JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, trade_date)
);

CREATE TABLE IF NOT EXISTS intraday_candles (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    interval VARCHAR(10) NOT NULL,
    candle_start TIMESTAMPTZ NOT NULL,
    candle_end TIMESTAMPTZ NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    volume BIGINT,
    turnover NUMERIC(20,4),
    vwap NUMERIC(18,6),
    is_closed BOOLEAN NOT NULL DEFAULT TRUE,
    source JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, interval, candle_start)
);

-- Strict canonical model: remove legacy price tables/views.
DROP VIEW IF EXISTS prices_daily;
DROP VIEW IF EXISTS prices_intraday;
DROP TABLE IF EXISTS prices_daily CASCADE;
DROP TABLE IF EXISTS prices_intraday CASCADE;
DROP TABLE IF EXISTS prices_daily_legacy CASCADE;
DROP TABLE IF EXISTS prices_intraday_legacy CASCADE;

-- Normalize existing environments that may already have exchange in canonical tables.
ALTER TABLE live_snapshot DROP COLUMN IF EXISTS exchange;
ALTER TABLE daily_candles DROP COLUMN IF EXISTS exchange;
ALTER TABLE intraday_candles DROP COLUMN IF EXISTS exchange;

DROP INDEX IF EXISTS live_snapshot_exchange_instrument_id_key;
DROP INDEX IF EXISTS daily_candles_exchange_instrument_id_trade_date_key;
DROP INDEX IF EXISTS intraday_candles_exchange_instrument_id_interval_candle_start_key;
CREATE UNIQUE INDEX IF NOT EXISTS uq_live_snapshot_instrument_id ON live_snapshot(instrument_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_daily_candles_instrument_date ON daily_candles(instrument_id, trade_date);
CREATE UNIQUE INDEX IF NOT EXISTS uq_intraday_candles_instr_interval_start ON intraday_candles(instrument_id, interval, candle_start);

-- Canonical instrument view: fundamentals + earnings + latest live price.
CREATE OR REPLACE VIEW instrument_canonical_view AS
SELECT
    fm.instrument_id,
    COALESCE(fm.short_name, i.symbol) AS symbol,
    fm.company_name,
    fm.asset_class,
    fm.quote_exchange,
    fm.sector,
    fm.industry,
    fm.country_code,
    fm.website,
    fm.founded_year,
    fm.ipo_date,
    fm.market_cap,
    em.total_revenue AS total_revenue,
    vq.pe AS pe_ratio,
    fm.dividend_yield,
    fm.beta_1y,
    fm.shares_outstanding,
    ls.range_52_week ->> 'high' AS week_52_high,
    ls.range_52_week ->> 'low' AS week_52_low,
    fm.all_time_high,
    fm.all_time_low,
    fm.is_tradable,
    em.next_earnings_date,
    em.last_earnings_date,
    em.eps_ttm,
    em.eps_fq,
    em.eps_forecast_next_fq,
    em.earnings_availability,
    ls.prices ->> 'lastPrice' AS last_price,
    ls.prices ->> 'previousClose' AS previous_close,
    GREATEST(
        COALESCE(fm.updated_at, 'epoch'::timestamptz),
        COALESCE(em.updated_at, 'epoch'::timestamptz),
        COALESCE(ls.updated_at, 'epoch'::timestamptz)
    ) AS updated_at
FROM fundamentals_meta fm
LEFT JOIN instruments i ON i.instrument_id = fm.instrument_id
LEFT JOIN earnings_meta em ON em.instrument_id = fm.instrument_id
LEFT JOIN LATERAL (
    SELECT q.pe
    FROM valuation_quality_snapshot_daily q
    WHERE q.instrument_id = fm.instrument_id
    ORDER BY q.as_of_date DESC, q.updated_at DESC
    LIMIT 1
) vq ON TRUE
LEFT JOIN live_snapshot ls ON ls.instrument_id = fm.instrument_id;

-- Optional cached form for fast scans; refresh after ingestion batches.
CREATE MATERIALIZED VIEW IF NOT EXISTS instrument_canonical_mv AS
SELECT * FROM instrument_canonical_view
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS uq_instrument_canonical_mv_instrument_id
    ON instrument_canonical_mv(instrument_id);

CREATE INDEX IF NOT EXISTS idx_instrument_canonical_mv_symbol
    ON instrument_canonical_mv(symbol);

CREATE INDEX IF NOT EXISTS idx_instrument_canonical_mv_next_earnings_date
    ON instrument_canonical_mv(next_earnings_date DESC);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_live_snapshot_instrument'
    ) THEN
        ALTER TABLE live_snapshot
            ADD CONSTRAINT fk_live_snapshot_instrument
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
        WHERE conname = 'fk_daily_candles_instrument'
    ) THEN
        ALTER TABLE daily_candles
            ADD CONSTRAINT fk_daily_candles_instrument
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
        WHERE conname = 'fk_intraday_candles_instrument'
    ) THEN
        ALTER TABLE intraday_candles
            ADD CONSTRAINT fk_intraday_candles_instrument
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
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_segments_array'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_segments_array
            CHECK (jsonb_typeof(segments) = 'array');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_id_objectid_hex24'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_id_objectid_hex24
            CHECK (_id ~ '^[0-9a-fA-F]{24}$');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_segments_items_string'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_segments_items_string
            CHECK (
                jsonb_typeof(segments) = 'array'
                AND NOT jsonb_path_exists(segments, '$[*] ? (@.type() != "string")')
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_object'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_sessions_object
            CHECK (jsonb_typeof(sessions) = 'object');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_required_keys'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_sessions_required_keys
            CHECK (sessions ? 'post' AND sessions ? 'pre' AND sessions ? 'regular');
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_post_null'
    ) THEN
        ALTER TABLE exchanges
            DROP CONSTRAINT chk_exchanges_sessions_post_null;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_post_string_or_null'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_sessions_post_string_or_null
            CHECK (jsonb_typeof(sessions -> 'post') IN ('string', 'null'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_pre_string_or_null'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_sessions_pre_string_or_null
            CHECK (jsonb_typeof(sessions -> 'pre') IN ('string', 'null'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_exchanges_sessions_regular_string'
    ) THEN
        ALTER TABLE exchanges
            ADD CONSTRAINT chk_exchanges_sessions_regular_string
            CHECK (jsonb_typeof(sessions -> 'regular') = 'string');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_listings_array'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_listings_array
            CHECK (jsonb_typeof(listings) = 'array');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_isin_string_or_null'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_isin_string_or_null
            CHECK (isin IS NULL OR length(trim(isin)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_listings_items_object'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_listings_items_object
            CHECK (NOT jsonb_path_exists(listings, '$[*] ? (@.type() != "object")'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_listings_required_keys'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_listings_required_keys
            CHECK (
                NOT jsonb_path_exists(
                    listings,
                    '$[*] ? (!exists(@.active) || !exists(@.exchange) || !exists(@.segment) || !exists(@.symbol) || !exists(@.trading_symbol))'
                )
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_listings_field_types'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_listings_field_types
            CHECK (
                NOT jsonb_path_exists(
                    listings,
                    '$[*] ? (@.active.type() != "boolean" || @.exchange.type() != "string" || @.segment.type() != "string" || @.symbol.type() != "string" || @.trading_symbol.type() != "string")'
                )
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instrument_identifiers_listings_optional_types'
    ) THEN
        ALTER TABLE instrument_identifiers
            ADD CONSTRAINT chk_instrument_identifiers_listings_optional_types
            CHECK (
                NOT jsonb_path_exists(
                    listings,
                    '$[*] ? ((exists(@.bse_code) && @.bse_code.type() != "string") || (exists(@.group) && @.group.type() != "string"))'
                )
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_id_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_id_non_empty
            CHECK (length(trim(_id)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_instrument_id_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_instrument_id_non_empty
            CHECK (length(trim(instrument_id)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_asset_class_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_asset_class_non_empty
            CHECK (length(trim(asset_class)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_country_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_country_non_empty
            CHECK (length(trim(country)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_market_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_market_non_empty
            CHECK (length(trim(market)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_name_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_name_non_empty
            CHECK (length(trim(name)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_security_type_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_security_type_non_empty
            CHECK (length(trim(security_type)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_instruments_symbol_non_empty'
    ) THEN
        ALTER TABLE instruments
            ADD CONSTRAINT chk_instruments_symbol_non_empty
            CHECK (length(trim(symbol)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_segments_id_objectid_hex24'
    ) THEN
        ALTER TABLE segments
            ADD CONSTRAINT chk_segments_id_objectid_hex24
            CHECK (_id ~ '^[0-9a-fA-F]{24}$');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_segments_exchange_non_empty'
    ) THEN
        ALTER TABLE segments
            ADD CONSTRAINT chk_segments_exchange_non_empty
            CHECK (length(trim(exchange)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_segments_segment_id_non_empty'
    ) THEN
        ALTER TABLE segments
            ADD CONSTRAINT chk_segments_segment_id_non_empty
            CHECK (length(trim(segment_id)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_segments_type_non_empty'
    ) THEN
        ALTER TABLE segments
            ADD CONSTRAINT chk_segments_type_non_empty
            CHECK (length(trim(type)) > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_fund_info_object'
    ) THEN
        ALTER TABLE fundamentals_meta
            ADD CONSTRAINT chk_fundamentals_meta_fund_info_object
            CHECK (fund_info IS NULL OR jsonb_typeof(fund_info) = 'object');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_fundamentals_meta_fund_profile_object'
    ) THEN
        ALTER TABLE fundamentals_meta
            ADD CONSTRAINT chk_fundamentals_meta_fund_profile_object
            CHECK (fund_profile IS NULL OR jsonb_typeof(fund_profile) = 'object');
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_live_snapshot_symbol ON live_snapshot(symbol);
CREATE INDEX IF NOT EXISTS idx_daily_candles_instrument_date ON daily_candles(instrument_id, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_daily_candles_symbol_date ON daily_candles(symbol, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_intraday_candles_instr_interval_time ON intraday_candles(instrument_id, interval, candle_start DESC);
CREATE INDEX IF NOT EXISTS idx_intraday_candles_symbol_interval_time ON intraday_candles(symbol, interval, candle_start DESC);
CREATE INDEX IF NOT EXISTS idx_intraday_candles_brin ON intraday_candles USING brin (candle_start);
CREATE INDEX IF NOT EXISTS idx_daily_candles_brin ON daily_candles USING brin (trade_date);

CREATE OR REPLACE FUNCTION cleanup_old_candle_partitions(retention_months INTEGER DEFAULT 36)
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
        WHERE parent.relname IN ('intraday_candles', 'daily_candles')
    LOOP
        IF part.part_name ~ '^(intraday_candles|daily_candles)_[0-9]{4}_[0-9]{2}$' THEN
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
-- 0 2 * * * psql -d market_data -c "SELECT cleanup_old_candle_partitions(36);"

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
-- ALTER TABLE intraday_candles SET (autovacuum_vacuum_scale_factor = 0.01);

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

DROP TRIGGER IF EXISTS trg_update_segments ON segments;
CREATE TRIGGER trg_update_segments
BEFORE UPDATE ON segments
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

DROP TRIGGER IF EXISTS trg_update_fundamentals_meta ON fundamentals_meta;
CREATE TRIGGER trg_update_fundamentals_meta
BEFORE UPDATE ON fundamentals_meta
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_instrument_index_membership ON instrument_index_membership;
CREATE TRIGGER trg_update_instrument_index_membership
BEFORE UPDATE ON instrument_index_membership
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_instrument_profile_snapshot ON instrument_profile_snapshot;
CREATE TRIGGER trg_update_instrument_profile_snapshot
BEFORE UPDATE ON instrument_profile_snapshot
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_financial_statements ON financial_statements;
CREATE TRIGGER trg_update_financial_statements
BEFORE UPDATE ON financial_statements
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_earnings_history ON earnings_history;
CREATE TRIGGER trg_update_earnings_history
BEFORE UPDATE ON earnings_history
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_earnings_meta ON earnings_meta;
CREATE TRIGGER trg_update_earnings_meta
BEFORE UPDATE ON earnings_meta
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_valuation_quality_snapshot_daily ON valuation_quality_snapshot_daily;
CREATE TRIGGER trg_update_valuation_quality_snapshot_daily
BEFORE UPDATE ON valuation_quality_snapshot_daily
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_live_snapshot ON live_snapshot;
CREATE TRIGGER trg_update_live_snapshot
BEFORE UPDATE ON live_snapshot
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_daily_candles ON daily_candles;
CREATE TRIGGER trg_update_daily_candles
BEFORE UPDATE ON daily_candles
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();

DROP TRIGGER IF EXISTS trg_update_intraday_candles ON intraday_candles;
CREATE TRIGGER trg_update_intraday_candles
BEFORE UPDATE ON intraday_candles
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

-- Legacy cleanup: keep only fundamentals_meta in Postgres schema.
DROP TABLE IF EXISTS fundamentals CASCADE;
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
    instrument_id VARCHAR(64),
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
    instrument_id VARCHAR(64),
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

ALTER TABLE corporate_announcements
    ADD COLUMN IF NOT EXISTS instrument_id VARCHAR(64);

ALTER TABLE corporate_actions
    ADD COLUMN IF NOT EXISTS instrument_id VARCHAR(64);

CREATE INDEX IF NOT EXISTS idx_corporate_announcements_instrument_id
    ON corporate_announcements(instrument_id);

CREATE INDEX IF NOT EXISTS idx_corporate_actions_instrument_id
    ON corporate_actions(instrument_id);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_corporate_announcements_instrument'
    ) THEN
        ALTER TABLE corporate_announcements
            ADD CONSTRAINT fk_corporate_announcements_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE SET NULL;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_corporate_actions_instrument'
    ) THEN
        ALTER TABLE corporate_actions
            ADD CONSTRAINT fk_corporate_actions_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE SET NULL;
    END IF;
END $$;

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

\endif

