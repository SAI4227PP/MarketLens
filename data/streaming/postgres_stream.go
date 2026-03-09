package streaming

import (
	"context"
	"fmt"
	"marketlens/data/connectors"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStream struct {
	pool *pgxpool.Pool
}

func NewPostgresStream(ctx context.Context, dsn string) (*PostgresStream, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &PostgresStream{pool: pool}, nil
}

func (p *PostgresStream) Setup(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return nil
	}
	const ddl = `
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

CREATE INDEX IF NOT EXISTS idx_market_ticks_exchange_symbol_event_time ON market_ticks(exchange, symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_source_event_type_time ON market_ticks(source, event_type, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_market_ticks_created_at ON market_ticks(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_latest_prices_source ON latest_prices(source);
CREATE INDEX IF NOT EXISTS idx_latest_prices_updated_at ON latest_prices(updated_at DESC);
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE latest_prices ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
`
	_, err := p.pool.Exec(ctx, ddl)
	return err
}

func (p *PostgresStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if p == nil || p.pool == nil {
		return nil
	}
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	if exchange == "" {
		exchange = defaultExchangeForSource(source)
	}
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	if currency == "" {
		currency = defaultCurrencyForSource(source)
	}
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	if symbol == "" || source == "" || eventType == "" {
		return nil
	}

	if _, err := p.pool.Exec(ctx, `
INSERT INTO market_ticks (symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, quality)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
`, symbol, exchange, source, currency, eventType, evt.EventTime, evt.IngestTime, evt.Sequence, evt.Price, evt.Size, evt.Bid, evt.Ask, evt.Quality); err != nil {
		return fmt.Errorf("postgres tick insert failed: %w", err)
	}

	// Mirror Redis latest-price behavior: only trade events update latest cache.
	if eventType != "t" || evt.Price <= 0 {
		return nil
	}

	_, err := p.pool.Exec(ctx, `
INSERT INTO latest_prices (symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, quality, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
ON CONFLICT (symbol)
DO UPDATE SET
    exchange = EXCLUDED.exchange,
    source = EXCLUDED.source,
    currency = EXCLUDED.currency,
    event_type = EXCLUDED.event_type,
    event_time = EXCLUDED.event_time,
    ingest_time = EXCLUDED.ingest_time,
    sequence = EXCLUDED.sequence,
    price = EXCLUDED.price,
    size = EXCLUDED.size,
    bid = EXCLUDED.bid,
    ask = EXCLUDED.ask,
    quality = EXCLUDED.quality,
    updated_at = NOW()
WHERE latest_prices.event_time <= EXCLUDED.event_time
`, symbol, exchange, source, currency, eventType, evt.EventTime, evt.IngestTime, evt.Sequence, evt.Price, evt.Size, evt.Bid, evt.Ask, evt.Quality)
	if err != nil {
		return fmt.Errorf("postgres latest price upsert failed: %w", err)
	}
	return nil
}

func defaultCurrencyForSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "INR"
	case "finnhub", "alpaca", "nasdaq", "sec", "economic":
		return "USD"
	default:
		return ""
	}
}

func defaultExchangeForSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "finnhub", "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func (p *PostgresStream) Close() error {
	if p == nil || p.pool == nil {
		return nil
	}
	p.pool.Close()
	return nil
}
