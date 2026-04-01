package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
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

	const baseSelect = `
SELECT
    fm.instrument_id,
    upper(trim(coalesce(i.symbol, ''))) AS ticker,
    upper(trim(coalesce(i.country, ''))) AS country,
    coalesce(i.name, '') AS instrument_name,
    upper(trim(coalesce(i.market, ''))) AS market,
    upper(trim(coalesce(fm.asset_class, ''))) AS asset_class,
    coalesce(ii.isin, '') AS isin,
    coalesce(ii.listings, '[]'::jsonb) AS listings,
    fm.business_summary,
    fm.classification,
    fm.company_profile,
    fm.index_membership,
    fm.key_stats,
    fm.trading_info,
    fm.charts,
    fm.description,
    fm.fund_info,
    fm.fund_profile,
    fm.identifiers,
    fm.liquidity,
    fm.performance,
    fm.portfolio_analysis,
    fm.price_info,
    fm.technical,
    fm.updated_at
FROM fundamentals_meta fm
JOIN instruments i
    ON i.instrument_id = fm.instrument_id
LEFT JOIN instrument_identifiers ii
    ON ii.instrument_id = fm.instrument_id
`
	const queryByInstrumentID = baseSelect + `
WHERE fm.instrument_id = $1
ORDER BY fm.updated_at DESC
LIMIT 1;
`
	const queryBySymbol = baseSelect + `
WHERE i.symbol = $1
ORDER BY fm.updated_at DESC
LIMIT 1;
`

	var (
		instrumentID      string
		ticker            string
		country           string
		instrumentName    string
		market            string
		assetClass        string
		isin              string
		listingsRaw       []byte
		businessSummary   *string
		classificationRaw []byte
		companyProfileRaw []byte
		indexMemberRaw    []byte
		keyStatsRaw       []byte
		tradingInfoRaw    []byte
		chartsRaw         []byte
		description       *string
		fundInfoRaw       []byte
		fundProfileRaw    []byte
		identifiersRaw    []byte
		liquidityRaw      []byte
		performanceRaw    []byte
		portfolioRaw      []byte
		priceInfoRaw      []byte
		technicalRaw      []byte
		updatedAt         time.Time
	)

	runLookup := func(query, key string) error {
		return p.pool.QueryRow(ctx, query, key).Scan(
			&instrumentID,
			&ticker,
			&country,
			&instrumentName,
			&market,
			&assetClass,
			&isin,
			&listingsRaw,
			&businessSummary,
			&classificationRaw,
			&companyProfileRaw,
			&indexMemberRaw,
			&keyStatsRaw,
			&tradingInfoRaw,
			&chartsRaw,
			&description,
			&fundInfoRaw,
			&fundProfileRaw,
			&identifiersRaw,
			&liquidityRaw,
			&performanceRaw,
			&portfolioRaw,
			&priceInfoRaw,
			&technicalRaw,
			&updatedAt,
		)
	}

	lookup := strings.ToUpper(symbol)
	lookupSuffix := lookup
	if parts := strings.SplitN(lookup, ":", 2); len(parts) == 2 {
		lookupSuffix = strings.TrimSpace(parts[1])
	}
	lookupKeys := make([]string, 0, 2)
	lookupKeys = append(lookupKeys, lookup)
	if lookupSuffix != "" && lookupSuffix != lookup {
		lookupKeys = append(lookupKeys, lookupSuffix)
	}

	found := false
	for _, key := range lookupKeys {
		if key == "" {
			continue
		}
		err := runLookup(queryByInstrumentID, key)
		if err == nil {
			found = true
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, false, err
		}

		err = runLookup(queryBySymbol, key)
		if err == nil {
			found = true
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, false, err
		}
	}
	if !found {
		return nil, false, nil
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
	asMap := func(v any) map[string]any {
		m, _ := v.(map[string]any)
		if m == nil {
			return map[string]any{}
		}
		return m
	}
	asString := func(v any) string {
		if s, ok := v.(string); ok {
			return strings.TrimSpace(s)
		}
		return ""
	}
	asFloat := func(v any) float64 {
		switch n := v.(type) {
		case float64:
			return n
		case float32:
			return float64(n)
		case int:
			return float64(n)
		case int32:
			return float64(n)
		case int64:
			return float64(n)
		case json.Number:
			f, err := n.Float64()
			if err == nil {
				return f
			}
			return 0
		case string:
			f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
			if err == nil {
				return f
			}
			return 0
		default:
			return 0
		}
	}
	normalizeExchange := func(v string) string {
		up := strings.ToUpper(strings.TrimSpace(v))
		switch up {
		case "XNSE", "NSE_EQ":
			return "NSE"
		case "XBOM", "BSE_EQ":
			return "BSE"
		default:
			return up
		}
	}
	pickPrimaryExchange := func(listings any) string {
		arr, ok := listings.([]any)
		if !ok {
			return ""
		}
		for pass := 0; pass < 2; pass++ {
			for _, item := range arr {
				row, ok := item.(map[string]any)
				if !ok {
					continue
				}
				active := true
				if v, ok := row["active"].(bool); ok {
					active = v
				}
				if pass == 0 && !active {
					continue
				}
				ex := normalizeExchange(asString(row["exchange"]))
				if ex == "" {
					ex = normalizeExchange(asString(row["segment"]))
				}
				if ex == "" {
					tsym := asString(row["trading_symbol"])
					if parts := strings.SplitN(tsym, ":", 2); len(parts) == 2 {
						ex = normalizeExchange(parts[0])
					}
				}
				if ex != "" {
					return ex
				}
			}
		}
		return ""
	}

	classification := asMap(decodeJSON(classificationRaw))
	companyProfile := asMap(decodeJSON(companyProfileRaw))
	indexMembership := decodeJSON(indexMemberRaw)
	keyStats := asMap(decodeJSON(keyStatsRaw))
	tradingInfo := asMap(decodeJSON(tradingInfoRaw))
	charts := decodeJSON(chartsRaw)
	fundInfo := asMap(decodeJSON(fundInfoRaw))
	fundProfile := asMap(decodeJSON(fundProfileRaw))
	identifiers := asMap(decodeJSON(identifiersRaw))
	liquidity := decodeJSON(liquidityRaw)
	performance := decodeJSON(performanceRaw)
	portfolio := decodeJSON(portfolioRaw)
	priceInfo := decodeJSON(priceInfoRaw)
	technical := decodeJSON(technicalRaw)
	listings := decodeJSON(listingsRaw)

	name := asString(companyProfile["name"])
	if strings.EqualFold(assetClass, "ETF") {
		if v := asString(fundInfo["name"]); v != "" {
			name = v
		}
	}
	if name == "" {
		name = strings.TrimSpace(instrumentName)
	}
	rowTicker := asString(companyProfile["symbol"])
	if strings.EqualFold(assetClass, "ETF") {
		if v := asString(fundInfo["symbol"]); v != "" {
			rowTicker = v
		}
	}
	if rowTicker == "" {
		rowTicker = strings.TrimSpace(ticker)
	}
	sector := asString(classification["sector"])
	if sector == "" {
		sector = asString(classification["category"])
	}
	website := asString(companyProfile["website"])
	if website == "" {
		website = asString(fundProfile["home_page"])
	}
	ipoDate := asString(companyProfile["ipo_date"])
	if ipoDate == "" {
		ipoDate = asString(companyProfile["listing_date"])
	}
	if ipoDate == "" {
		ipoDate = asString(fundInfo["listing_date"])
	}

	sharesOutstanding := asFloat(companyProfile["shares_outstanding"])
	marketCap := asFloat(keyStats["market_cap"])
	if strings.EqualFold(assetClass, "ETF") && marketCap == 0 {
		marketCap = asFloat(keyStats["aum"])
	}

	exchange := pickPrimaryExchange(listings)
	if strings.TrimSpace(exchange) == "" {
		exchange = normalizeExchange(market)
	}

	currency := asString(companyProfile["currency"])
	if currency == "" {
		currency = asString(fundInfo["currency"])
	}
	if strings.TrimSpace(currency) == "" {
		if strings.EqualFold(strings.TrimSpace(exchange), "NSE") || strings.EqualFold(strings.TrimSpace(exchange), "BSE") || strings.EqualFold(strings.TrimSpace(country), "IN") {
			currency = "INR"
		}
	}

	profile := map[string]any{
		"asset_class":        strings.TrimSpace(assetClass),
		"classification":     classification,
		"company_profile":    companyProfile,
		"index_membership":   indexMembership,
		"key_stats":          keyStats,
		"trading_info":       tradingInfo,
		"fund_info":          fundInfo,
		"fund_profile":       fundProfile,
		"identifiers":        identifiers,
		"charts":             charts,
		"liquidity":          liquidity,
		"performance":        performance,
		"portfolio_analysis": portfolio,
		"price_info":         priceInfo,
		"technical":          technical,
		"listings":           listings,
		"description": strings.TrimSpace(func() string {
			if description == nil {
				return ""
			}
			return *description
		}()),
		"business_summary": strings.TrimSpace(func() string {
			if businessSummary == nil {
				return ""
			}
			return *businessSummary
		}()),
	}

	out := map[string]any{
		"instrument_id":      instrumentID,
		"isin":               strings.TrimSpace(isin),
		"asset_class":        strings.TrimSpace(assetClass),
		"name":               name,
		"ticker":             rowTicker,
		"country":            country,
		"currency":           currency,
		"exchange":           exchange,
		"sector":             sector,
		"ipo_date":           ipoDate,
		"logo":               "",
		"phone":              "",
		"website":            website,
		"shares_outstanding": sharesOutstanding,
		"market_cap":         marketCap,
		"profile":            profile,
		"updated_at":         updatedAt.UTC().Format(time.RFC3339Nano),
		"classification":     classification,
		"company_profile":    companyProfile,
		"listings":           listings,
		"key_stats":          keyStats,
		"fund_info":          fundInfo,
		"fund_profile":       fundProfile,
		"trading_info":       tradingInfo,
		"index_membership":   indexMembership,
		"etf_classification": classification,
		"etf_market":         keyStats,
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



