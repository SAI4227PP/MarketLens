package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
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
    exchange TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL DEFAULT '',
    symbol TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL DEFAULT '',
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(provider, category, endpoint, exchange, symbol)
);

ALTER TABLE market_data
    ADD COLUMN IF NOT EXISTS payload_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data
    ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT '';
ALTER TABLE market_data
    ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_data_dims
    ON market_data(provider, category, endpoint, exchange, symbol);
`
	_, err := p.pool.Exec(ctx, query)
	return err
}

func (p *PostgresRecordStore) Save(ctx context.Context, record MarketDataRecord) error {
	if record.Fetched.IsZero() {
		record.Fetched = time.Now().UTC()
	}
	exchange, currency, symbol := normalizeRecordDimensions(record)
	const query = `
INSERT INTO market_data (provider, category, endpoint, exchange, currency, symbol, payload, payload_hash, fetched_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, NOW())
ON CONFLICT (provider, category, endpoint, exchange, symbol)
DO UPDATE SET
    currency = EXCLUDED.currency,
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
		exchange,
		currency,
		symbol,
		string(record.Payload),
		payloadHash,
		record.Fetched.UTC(),
	)
	return err
}

func (p *PostgresRecordStore) FetchFundamentalsProfile(ctx context.Context, symbol string) (map[string]any, bool, error) {
	if p == nil || p.pool == nil {
		return nil, false, errors.New("postgres store is not configured")
	}
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}

	const query = `
SELECT
    id,
    instrument_id,
    COALESCE(name, '') AS name,
    COALESCE(ticker, '') AS ticker,
    COALESCE(country, '') AS country,
    COALESCE(currency, '') AS currency,
    COALESCE(exchange, '') AS exchange,
    COALESCE(sector, '') AS sector,
    ipo_date,
    COALESCE(logo, '') AS logo,
    COALESCE(phone, '') AS phone,
    COALESCE(website, '') AS website,
    COALESCE(shares_outstanding, 0) AS shares_outstanding,
    COALESCE(market_cap, 0) AS market_cap,
    profile,
    updated_at,
    index_market,
    index_range,
    index_performance,
    index_liquidity,
    index_market_cap,
    index_proximity,
    advance_decline,
    index_constituents,
    etf_market,
    etf_range,
    etf_tracking,
    etf_liquidity,
    etf_classification,
    bond_market,
    bond_liquidity,
    bond_specification
FROM fundamentals
WHERE upper(ticker) = upper($1)
   OR upper(instrument_id) = upper($1)
   OR upper(split_part(instrument_id, ':', 2)) = upper($1)
ORDER BY updated_at DESC
LIMIT 1;
`
	var (
		id               int64
		instrumentID     string
		name             string
		ticker           string
		country          string
		currency         string
		exchange         string
		sector           string
		ipoDate          *time.Time
		logo             string
		phone            string
		website          string
		sharesOutstanding float64
		marketCap        float64
		profileRaw       []byte
		updatedAt        time.Time
		indexMarketRaw   []byte
		indexRangeRaw    []byte
		indexPerfRaw     []byte
		indexLiqRaw      []byte
		indexMCapRaw     []byte
		indexProxRaw     []byte
		advDeclRaw       []byte
		constituentsRaw  []byte
		etfMarketRaw     []byte
		etfRangeRaw      []byte
		etfTrackingRaw   []byte
		etfLiquidityRaw  []byte
		etfClassRaw      []byte
		bondMarketRaw    []byte
		bondLiquidityRaw []byte
		bondSpecRaw      []byte
	)
	err := p.pool.QueryRow(ctx, query, symbol).Scan(
		&id,
		&instrumentID,
		&name,
		&ticker,
		&country,
		&currency,
		&exchange,
		&sector,
		&ipoDate,
		&logo,
		&phone,
		&website,
		&sharesOutstanding,
		&marketCap,
		&profileRaw,
		&updatedAt,
		&indexMarketRaw,
		&indexRangeRaw,
		&indexPerfRaw,
		&indexLiqRaw,
		&indexMCapRaw,
		&indexProxRaw,
		&advDeclRaw,
		&constituentsRaw,
		&etfMarketRaw,
		&etfRangeRaw,
		&etfTrackingRaw,
		&etfLiquidityRaw,
		&etfClassRaw,
		&bondMarketRaw,
		&bondLiquidityRaw,
		&bondSpecRaw,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	decodeJSON := func(raw []byte) any {
		if len(raw) == 0 {
			return nil
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil
		}
		return v
	}
	profile := decodeJSON(profileRaw)

	var ipoDateStr any = nil
	if ipoDate != nil {
		ipoDateStr = ipoDate.Format("2006-01-02")
	}

	out := map[string]any{
		"id":                 id,
		"instrument_id":      instrumentID,
		"name":               name,
		"ticker":             ticker,
		"country":            country,
		"currency":           currency,
		"exchange":           exchange,
		"sector":             sector,
		"ipo_date":           ipoDateStr,
		"logo":               logo,
		"phone":              phone,
		"website":            website,
		"shares_outstanding": sharesOutstanding,
		"market_cap":         marketCap,
		"profile":            profile,
		"updated_at":         updatedAt.UTC().Format(time.RFC3339Nano),
		"index_market":       decodeJSON(indexMarketRaw),
		"index_range":        decodeJSON(indexRangeRaw),
		"index_performance":  decodeJSON(indexPerfRaw),
		"index_liquidity":    decodeJSON(indexLiqRaw),
		"index_market_cap":   decodeJSON(indexMCapRaw),
		"index_proximity":    decodeJSON(indexProxRaw),
		"advance_decline":    decodeJSON(advDeclRaw),
		"index_constituents": decodeJSON(constituentsRaw),
		"etf_market":         decodeJSON(etfMarketRaw),
		"etf_range":          decodeJSON(etfRangeRaw),
		"etf_tracking":       decodeJSON(etfTrackingRaw),
		"etf_liquidity":      decodeJSON(etfLiquidityRaw),
		"etf_classification": decodeJSON(etfClassRaw),
		"bond_market":        decodeJSON(bondMarketRaw),
		"bond_liquidity":     decodeJSON(bondLiquidityRaw),
		"bond_specification": decodeJSON(bondSpecRaw),
	}
	return out, true, nil
}

func (p *PostgresRecordStore) FetchFinancialStatements(ctx context.Context, symbol, from, to string, limit int) ([]map[string]any, bool, error) {
	return p.FetchFinancialStatementsPage(ctx, symbol, from, to, limit, 0)
}

func (p *PostgresRecordStore) FetchFinancialStatementsPage(ctx context.Context, symbol, from, to string, limit, offset int) ([]map[string]any, bool, error) {
	if p == nil || p.pool == nil {
		return nil, false, errors.New("postgres store is not configured")
	}
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 5000 {
		limit = 5000
	}
	if offset < 0 {
		offset = 0
	}
	var (
		params []any
		conds  []string
	)
	params = append(params, symbol)
	conds = append(conds, "(upper(instrument_id) = upper($1) OR upper(split_part(instrument_id, ':', 2)) = upper($1))")
	if strings.TrimSpace(from) != "" {
		fromDate, err := time.Parse("2006-01-02", strings.TrimSpace(from))
		if err != nil {
			return nil, false, fmt.Errorf("invalid from date")
		}
		params = append(params, fromDate)
		conds = append(conds, fmt.Sprintf("report_date >= $%d", len(params)))
	}
	if strings.TrimSpace(to) != "" {
		toDate, err := time.Parse("2006-01-02", strings.TrimSpace(to))
		if err != nil {
			return nil, false, fmt.Errorf("invalid to date")
		}
		params = append(params, toDate)
		conds = append(conds, fmt.Sprintf("report_date <= $%d", len(params)))
	}
	params = append(params, limit)
	params = append(params, offset)

	query := fmt.Sprintf(`
SELECT
    instrument_id,
    report_date,
    period,
    year,
    quarter,
    income_statement,
    balance_sheet,
    cash_flow,
    updated_at
FROM financial_statements
WHERE %s
ORDER BY report_date DESC NULLS LAST, updated_at DESC
LIMIT $%d OFFSET $%d`, strings.Join(conds, " AND "), len(params)-1, len(params))

	rows, err := p.pool.Query(ctx, query, params...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var (
			instrumentID string
			reportDate   *time.Time
			period       string
			year         *int32
			quarter      *int16
			icRaw        []byte
			bsRaw        []byte
			cfRaw        []byte
			updatedAt    time.Time
		)
		if err := rows.Scan(&instrumentID, &reportDate, &period, &year, &quarter, &icRaw, &bsRaw, &cfRaw, &updatedAt); err != nil {
			return nil, false, err
		}
		ic := make([]map[string]any, 0)
		bs := make([]map[string]any, 0)
		cf := make([]map[string]any, 0)
		if len(icRaw) > 0 {
			_ = json.Unmarshal(icRaw, &ic)
		}
		if len(bsRaw) > 0 {
			_ = json.Unmarshal(bsRaw, &bs)
		}
		if len(cfRaw) > 0 {
			_ = json.Unmarshal(cfRaw, &cf)
		}
		row := map[string]any{
			"instrument_id": instrumentID,
			"period":        period,
			"updated_at":    updatedAt.UTC().Format(time.RFC3339Nano),
		}
		if reportDate != nil {
			row["report_date"] = reportDate.Format("2006-01-02")
		} else {
			row["report_date"] = ""
		}
		if year != nil {
			row["year"] = int(*year)
		}
		if quarter != nil {
			row["quarter"] = int(*quarter)
		}
		row["income_statement"] = ic
		row["balance_sheet"] = bs
		row["cash_flow"] = cf
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, false, rows.Err()
	}
	if len(out) == 0 {
		return nil, false, nil
	}
	return out, true, nil
}

func (p *PostgresRecordStore) FetchEarnings(ctx context.Context, symbol string, limit int) ([]map[string]any, bool, error) {
	return p.FetchEarningsPage(ctx, symbol, limit, 0)
}

func (p *PostgresRecordStore) FetchEarningsPage(ctx context.Context, symbol string, limit, offset int) ([]map[string]any, bool, error) {
	if p == nil || p.pool == nil {
		return nil, false, errors.New("postgres store is not configured")
	}
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	if limit <= 0 {
		limit = 40
	}
	if limit > 5000 {
		limit = 5000
	}
	if offset < 0 {
		offset = 0
	}
	const query = `
SELECT instrument_id, period, actual_eps, estimate_eps, surprise, surprise_percent, updated_at
FROM earnings
WHERE upper(instrument_id) = upper($1)
   OR upper(split_part(instrument_id, ':', 2)) = upper($1)
ORDER BY updated_at DESC, period DESC
LIMIT $2 OFFSET $3;
`
	rows, err := p.pool.Query(ctx, query, symbol, limit, offset)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var (
			instrumentID    string
			period          string
			actualEPS       *float64
			estimateEPS     *float64
			surprise        *float64
			surprisePercent *float64
			updatedAt       time.Time
		)
		if err := rows.Scan(&instrumentID, &period, &actualEPS, &estimateEPS, &surprise, &surprisePercent, &updatedAt); err != nil {
			return nil, false, err
		}
		row := map[string]any{
			"instrument_id":    instrumentID,
			"period":           period,
			"actual_eps":       valueOrNil(actualEPS),
			"estimate_eps":     valueOrNil(estimateEPS),
			"surprise":         valueOrNil(surprise),
			"surprise_percent": valueOrNil(surprisePercent),
			"updated_at":       updatedAt.UTC().Format(time.RFC3339Nano),
		}
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, false, rows.Err()
	}
	if len(out) == 0 {
		return nil, false, nil
	}
	return out, true, nil
}

func (p *PostgresRecordStore) FetchRatiosLatest(ctx context.Context, symbol string) (map[string]any, bool, error) {
	rows, ok, err := p.FetchRatios(ctx, symbol, 1, 0)
	if err != nil || !ok {
		return nil, ok, err
	}
	return rows[0], true, nil
}

func (p *PostgresRecordStore) FetchRatios(ctx context.Context, symbol string, limit, offset int) ([]map[string]any, bool, error) {
	if p == nil || p.pool == nil {
		return nil, false, errors.New("postgres store is not configured")
	}
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 5000 {
		limit = 5000
	}
	if offset < 0 {
		offset = 0
	}
	const query = `
SELECT instrument_id, date, metrics, updated_at
FROM ratios
WHERE upper(instrument_id) = upper($1)
   OR upper(split_part(instrument_id, ':', 2)) = upper($1)
ORDER BY date DESC NULLS LAST, updated_at DESC
LIMIT $2 OFFSET $3;
`
	rows, err := p.pool.Query(ctx, query, symbol, limit, offset)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var (
			instrumentID string
			date         *time.Time
			metricsRaw   []byte
			updatedAt    time.Time
		)
		if err := rows.Scan(&instrumentID, &date, &metricsRaw, &updatedAt); err != nil {
			return nil, false, err
		}
		metrics := map[string]any{}
		if len(metricsRaw) > 0 {
			_ = json.Unmarshal(metricsRaw, &metrics)
		}
		var dateStr any = nil
		if date != nil {
			dateStr = date.Format(time.RFC3339Nano)
		}
		row := map[string]any{
			"instrument_id": instrumentID,
			"date":          dateStr,
			"metrics":       metrics,
			"updated_at":    updatedAt.UTC().Format(time.RFC3339Nano),
		}
		if date != nil {
			row["date"] = date.Format(time.RFC3339Nano)
		}
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, false, rows.Err()
	}
	if len(out) == 0 {
		return nil, false, nil
	}
	return out, true, nil
}

func valueOrZero(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

func valueOrNil(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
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



