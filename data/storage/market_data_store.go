package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type MarketDataRecord struct {
	Provider string
	Category string
	Endpoint string
	Symbol   string
	Payload  []byte
	Fetched  time.Time
}

type RecordStore interface {
	Save(ctx context.Context, record MarketDataRecord) error
	Close() error
}

type CompositeStore struct {
	stores []RecordStore
}

func NewCompositeStore(stores ...RecordStore) *CompositeStore {
	return &CompositeStore{stores: stores}
}

func (c *CompositeStore) Save(ctx context.Context, record MarketDataRecord) error {
	for _, s := range c.stores {
		if err := s.Save(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

func (c *CompositeStore) Close() error {
	for _, s := range c.stores {
		_ = s.Close()
	}
	return nil
}

type RedisRecordStore struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisRecordStore(addr string, ttl time.Duration) *RedisRecordStore {
	return &RedisRecordStore{
		client: redis.NewClient(&redis.Options{Addr: addr}),
		ttl:    ttl,
	}
}

func (r *RedisRecordStore) Save(ctx context.Context, record MarketDataRecord) error {
	key := fmt.Sprintf(
		"market:%s:%s:%s:%s",
		record.Provider,
		record.Category,
		record.Endpoint,
		record.Symbol,
	)

	if record.Fetched.IsZero() {
		record.Fetched = time.Now().UTC()
	}
	payloadHash := hashPayload(record.Payload)

	// Deduplicate writes: if latest cached payload hash matches, skip rewrite.
	if existing, err := r.client.Get(ctx, key).Result(); err == nil && existing != "" {
		var prev map[string]any
		if json.Unmarshal([]byte(existing), &prev) == nil {
			if h, ok := prev["payloadHash"].(string); ok && h == payloadHash {
				return nil
			}
		}
	}

	packed := map[string]any{
		"provider":    record.Provider,
		"category":    record.Category,
		"endpoint":    record.Endpoint,
		"symbol":      record.Symbol,
		"payload":     string(record.Payload),
		"payloadHash": payloadHash,
		"fetchedAt":   record.Fetched.UTC().Format(time.RFC3339Nano),
	}

	raw, err := json.Marshal(packed)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, key, raw, r.ttl).Err()
}

func (r *RedisRecordStore) Close() error {
	return r.client.Close()
}

type PostgresRecordStore struct {
	pool *pgxpool.Pool
}

func NewPostgresRecordStore(ctx context.Context, dsn string) (*PostgresRecordStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &PostgresRecordStore{pool: pool}, nil
}

func (p *PostgresRecordStore) Setup(ctx context.Context) error {
	const query = `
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

ALTER TABLE market_data
    ADD COLUMN IF NOT EXISTS payload_hash TEXT NOT NULL DEFAULT '';
`
	_, err := p.pool.Exec(ctx, query)
	return err
}

func (p *PostgresRecordStore) Save(ctx context.Context, record MarketDataRecord) error {
	if record.Fetched.IsZero() {
		record.Fetched = time.Now().UTC()
	}
	const query = `
INSERT INTO market_data (provider, category, endpoint, symbol, payload, payload_hash, fetched_at, updated_at)
VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, NOW())
ON CONFLICT (provider, category, endpoint, symbol)
DO UPDATE SET
    payload = EXCLUDED.payload,
    payload_hash = EXCLUDED.payload_hash,
    fetched_at = EXCLUDED.fetched_at,
    updated_at = NOW()
WHERE market_data.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
`
	payloadHash := hashPayload(record.Payload)
	_, err := p.pool.Exec(
		ctx,
		query,
		record.Provider,
		record.Category,
		record.Endpoint,
		record.Symbol,
		string(record.Payload),
		payloadHash,
		record.Fetched.UTC(),
	)
	return err
}

func (p *PostgresRecordStore) Exec(ctx context.Context, query string, args ...any) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("postgres store is not initialized")
	}
	_, err := p.pool.Exec(ctx, query, args...)
	return err
}

func (p *PostgresRecordStore) Close() error {
	p.pool.Close()
	return nil
}

func hashPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
