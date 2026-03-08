DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'finnhub_market') THEN
        CREATE DATABASE finnhub_market;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'coingecko_market') THEN
        CREATE DATABASE coingecko_market;
    END IF;
END $$;

\connect finnhub_market

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT NOT NULL,
    category TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, symbol)
);

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);

\connect coingecko_market

CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT NOT NULL,
    category TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, symbol)
);

CREATE INDEX IF NOT EXISTS idx_market_data_category ON market_data(category);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol ON market_data(symbol);
CREATE INDEX IF NOT EXISTS idx_market_data_fetched_at ON market_data(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_payload_hash ON market_data(payload_hash);
