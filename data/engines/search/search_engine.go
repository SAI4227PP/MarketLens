package searchengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type SearchEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	PostgresDSN        string
	RequestTimeout     time.Duration
}

type InstrumentsIntradayFilter struct {
	InstrumentID string
	Symbol       string
	Exchange     string
	Country      string
	Query        string
	Interval     string
	Limit        int
	ActiveOnly   bool
}

type SearchEngine struct {
	cfg    SearchEngineConfig
	client *http.Client
}

func NewSearchEngineWithConfig(cfg SearchEngineConfig) *SearchEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &SearchEngine{
		cfg: cfg,
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}
}

func (s *SearchEngine) Search(ctx context.Context, rawQuery string, limit int) (map[string]any, error) {
	q := strings.TrimSpace(rawQuery)
	if q == "" {
		return nil, errors.New("q is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	// Search is sourced from PostgreSQL security-master tables only.
	rows, err := s.searchSecurityMasterPostgres(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres search failed: %w", err)
	}
	return map[string]any{
		"source":  "postgres",
		"query":   q,
		"count":   len(rows),
		"results": rows,
	}, nil
}

func (s *SearchEngine) InstrumentsIntraday(ctx context.Context, filter InstrumentsIntradayFilter) (map[string]any, error) {
	rows, err := s.fetchInstrumentsIntradayPostgres(ctx, filter)
	if err != nil {
		return nil, err
	}

	interval := strings.TrimSpace(filter.Interval)
	if interval == "" {
		interval = "any"
	}

	return map[string]any{
		"source":     "postgres",
		"count":      len(rows),
		"interval":   interval,
		"exchange":   strings.TrimSpace(filter.Exchange),
		"country":    strings.TrimSpace(filter.Country),
		"q":          strings.TrimSpace(filter.Query),
		"activeOnly": filter.ActiveOnly,
		"results":    rows,
	}, nil
}

func (s *SearchEngine) fetchInstrumentsIntradayPostgres(ctx context.Context, filter InstrumentsIntradayFilter) ([]map[string]any, error) {
	dsn := strings.TrimSpace(s.cfg.PostgresDSN)
	if dsn == "" {
		return nil, errors.New("postgres dsn is not configured")
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres connect failed: %w", err)
	}
	defer pool.Close()

	limit := filter.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}

	instrumentID := strings.TrimSpace(filter.InstrumentID)
	symbol := strings.TrimSpace(filter.Symbol)
	exchange := strings.TrimSpace(filter.Exchange)
	country := strings.TrimSpace(filter.Country)
	query := strings.TrimSpace(filter.Query)
	interval := strings.TrimSpace(filter.Interval)

	sql := `SELECT
	i.instrument_id,
	i.symbol,
	COALESCE(i.name, '') AS name,
	COALESCE(i.exchange, '') AS exchange,
	COALESCE(i.market, '') AS market,
	COALESCE(i.country, '') AS country,
	COALESCE(i.asset_class, '') AS asset_class,
	COALESCE(i.security_type, '') AS security_type,
	i.active,
	i.updated_at,
	p.bar_time,
	COALESCE(p.interval, '') AS interval,
	p.open::double precision,
	p.high::double precision,
	p.low::double precision,
	p.close::double precision,
	COALESCE(p.volume, 0) AS volume,
	COALESCE(p.trades_count, 0) AS trades_count,
	p.vwap::double precision,
	p.bid::double precision,
	p.ask::double precision,
	COALESCE(p.exchange, '') AS price_exchange,
	COALESCE(p.currency, '') AS price_currency
FROM instruments i
LEFT JOIN LATERAL (
	SELECT p.*
	FROM prices_intraday p
	WHERE p.instrument_id = i.instrument_id
	  AND ($1 = '' OR p.interval = $1)
	ORDER BY p.bar_time DESC
	LIMIT 1
) p ON TRUE
WHERE ($2 = '' OR upper(i.instrument_id) = upper($2))
	AND ($3 = '' OR upper(i.symbol) = upper($3))
	AND (
		$4 = ''
		OR (position(',' in $4) > 0 AND upper(i.exchange) = ANY(regexp_split_to_array(upper($4), '\\s*,\\s*')))
		OR (position(',' in $4) = 0 AND i.exchange ILIKE '%' || $4 || '%')
	)
	AND (
		$5 = ''
		OR (position(',' in $5) > 0 AND upper(i.country) = ANY(regexp_split_to_array(upper($5), '\\s*,\\s*')))
		OR (position(',' in $5) = 0 AND i.country ILIKE '%' || $5 || '%')
	)
	AND (
		$6 = ''
		OR i.symbol ILIKE '%' || $6 || '%'
		OR COALESCE(i.name, '') ILIKE '%' || $6 || '%'
		OR i.instrument_id ILIKE '%' || $6 || '%'
		OR COALESCE(i.exchange, '') ILIKE '%' || $6 || '%'
		OR COALESCE(i.country, '') ILIKE '%' || $6 || '%'
	)
	AND (NOT $7 OR i.active = TRUE)
ORDER BY COALESCE(p.bar_time, i.updated_at) DESC, i.popularity_score DESC, i.symbol ASC
LIMIT $8`

	rows, err := pool.Query(ctx, sql, interval, instrumentID, symbol, exchange, country, query, filter.ActiveOnly, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres query failed: %w", err)
	}
	defer rows.Close()

	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var (
			rowInstrumentID string
			rowSymbol       string
			rowName         string
			rowExchange     string
			rowMarket       string
			rowCountry      string
			rowAssetClass   string
			rowSecurityType string
			rowActive       bool
			rowUpdatedAt    time.Time
			barTime         *time.Time
			rowInterval     string
			open            *float64
			high            *float64
			low             *float64
			closePrice      *float64
			volume          int64
			tradesCount     int32
			vwap            *float64
			bid             *float64
			ask             *float64
			priceExchange   string
			priceCurrency   string
		)

		if err := rows.Scan(
			&rowInstrumentID,
			&rowSymbol,
			&rowName,
			&rowExchange,
			&rowMarket,
			&rowCountry,
			&rowAssetClass,
			&rowSecurityType,
			&rowActive,
			&rowUpdatedAt,
			&barTime,
			&rowInterval,
			&open,
			&high,
			&low,
			&closePrice,
			&volume,
			&tradesCount,
			&vwap,
			&bid,
			&ask,
			&priceExchange,
			&priceCurrency,
		); err != nil {
			return nil, fmt.Errorf("postgres scan failed: %w", err)
		}

		var barTimeValue any
		if barTime != nil {
			barTimeValue = barTime.UTC().Format(time.RFC3339)
		}

		out = append(out, map[string]any{
			"instrument_id": rowInstrumentID,
			"symbol":        rowSymbol,
			"name":          rowName,
			"exchange":      rowExchange,
			"market":        rowMarket,
			"country":       rowCountry,
			"asset_class":   rowAssetClass,
			"security_type": rowSecurityType,
			"active":        rowActive,
			"updated_at":    rowUpdatedAt.UTC().Format(time.RFC3339),
			"price": map[string]any{
				"bar_time":     barTimeValue,
				"interval":     rowInterval,
				"open":         open,
				"high":         high,
				"low":          low,
				"close":        closePrice,
				"volume":       volume,
				"trades_count": tradesCount,
				"vwap":         vwap,
				"bid":          bid,
				"ask":          ask,
				"exchange":     priceExchange,
				"currency":     priceCurrency,
			},
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres rows error: %w", err)
	}

	return out, nil
}

func (s *SearchEngine) searchSecurityMaster(ctx context.Context, q string, limit int) ([]map[string]any, error) {
	query := fmt.Sprintf(`SELECT
symbol,
name,
type,
exchange,
currency,
country,
sector,
industry,
market_cap
FROM (
    SELECT
        i.symbol AS symbol,
        ifNull(f.name, i.name) AS name,
        ifNull(i.asset_class, '') AS type,
        i.exchange AS exchange,
        i.active AS active,
        ifNull(f.currency, '') AS currency,
        ifNull(i.country, ifNull(f.country, '')) AS country,
        ifNull(f.sector, '') AS sector,
        '' AS industry,
        ifNull(f.market_cap, 0) AS market_cap,
        ifNull(ii.exchange_ticker, '') AS exchange_ticker,
        ifNull(ii.bloomberg_ticker, '') AS bloomberg_ticker,
        ifNull(ii.cusip, '') AS cusip,
        ifNull(ii.figi, '') AS figi,
        ifNull(ii.isin, '') AS isin,
        ifNull(ii.reuters_ticker, '') AS reuters_ticker,
        ifNull(ii.sedol, '') AS sedol,
        i.instrument_id AS instrument_id
    FROM %s.instruments AS i
    LEFT JOIN %s.fundamentals AS f
    ON f.instrument_id = i.instrument_id
    LEFT JOIN %s.instrument_identifiers AS ii
    ON ii.instrument_id = i.instrument_id
)
WHERE
active = 1
AND (
symbol ILIKE concat('%%', {q:String}, '%%')
OR name ILIKE concat('%%', {q:String}, '%%')
OR upperUTF8(exchange_ticker) = upperUTF8({q:String})
OR upperUTF8(bloomberg_ticker) = upperUTF8({q:String})
OR upperUTF8(cusip) = upperUTF8({q:String})
OR upperUTF8(figi) = upperUTF8({q:String})
OR upperUTF8(isin) = upperUTF8({q:String})
OR upperUTF8(reuters_ticker) = upperUTF8({q:String})
OR upperUTF8(sedol) = upperUTF8({q:String})
OR upperUTF8(instrument_id) = upperUTF8({q:String})
)
ORDER BY
if(lowerUTF8(symbol) = lowerUTF8({q:String}), 0, 1),
if(startsWith(lowerUTF8(symbol), lowerUTF8({q:String})), 0, 1),
if(startsWith(lowerUTF8(name), lowerUTF8({q:String})), 0, 1),
market_cap DESC,
symbol ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase)

	return s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"q":     q,
		"limit": strconv.FormatInt(int64(limit), 10),
	}, limit)
}

func (s *SearchEngine) searchSecurityMasterPostgres(ctx context.Context, q string, limit int) ([]map[string]any, error) {
	dsn := strings.TrimSpace(s.cfg.PostgresDSN)
	if dsn == "" {
		return nil, errors.New("postgres dsn is not configured")
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres connect failed: %w", err)
	}
	defer pool.Close()

	sql := `SELECT
	i.symbol,
	COALESCE(f.name, i.name) AS name,
	COALESCE(i.asset_class, '') AS type,
	COALESCE(i.exchange, '') AS exchange,
	COALESCE(f.currency, '') AS currency,
	COALESCE(i.country, f.country, '') AS country,
	COALESCE(f.sector, '') AS sector,
	'' AS industry,
	COALESCE(f.market_cap, 0) AS market_cap,
	to_jsonb(i) AS instrument,
	CASE WHEN ii.instrument_id IS NULL THEN NULL ELSE to_jsonb(ii) END AS instrument_identifiers,
	CASE WHEN ex.exchange_id IS NULL THEN NULL ELSE to_jsonb(ex) END AS exchange_record
FROM instruments i
LEFT JOIN fundamentals f ON f.instrument_id = i.instrument_id
LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
LEFT JOIN LATERAL (
	SELECT e.*
	FROM exchanges e
	WHERE e.exchange_id = COALESCE(NULLIF(i.exchange_id, ''), NULLIF(i.exchange, ''))
	LIMIT 1
) ex ON TRUE
WHERE i.active = TRUE
AND (
	i.symbol ILIKE '%' || $1 || '%'
	OR COALESCE(f.name, i.name) ILIKE '%' || $1 || '%'
	OR UPPER(COALESCE(ii.exchange_ticker, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.bloomberg_ticker, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.cusip, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.figi, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.isin, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.reuters_ticker, '')) = UPPER($1)
	OR UPPER(COALESCE(ii.sedol, '')) = UPPER($1)
	OR UPPER(i.instrument_id) = UPPER($1)
)
ORDER BY
	CASE WHEN LOWER(i.symbol) = LOWER($1) THEN 0 ELSE 1 END,
	CASE WHEN LOWER(i.symbol) LIKE LOWER($1) || '%' THEN 0 ELSE 1 END,
	CASE WHEN LOWER(COALESCE(f.name, i.name)) LIKE LOWER($1) || '%' THEN 0 ELSE 1 END,
	COALESCE(f.market_cap, 0) DESC,
	i.symbol ASC
LIMIT $2`

	rows, err := pool.Query(ctx, sql, q, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres query failed: %w", err)
	}
	defer rows.Close()

	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var (
			symbol             string
			name               string
			typeName           string
			exchange           string
			currency           string
			country            string
			sector             string
			industry           string
			marketCap          float64
			instrumentJSON     []byte
			identifiersJSON    []byte
			exchangeRecordJSON []byte
		)
		if err := rows.Scan(
			&symbol,
			&name,
			&typeName,
			&exchange,
			&currency,
			&country,
			&sector,
			&industry,
			&marketCap,
			&instrumentJSON,
			&identifiersJSON,
			&exchangeRecordJSON,
		); err != nil {
			return nil, fmt.Errorf("postgres scan failed: %w", err)
		}

		instrument, err := decodeJSONMap(instrumentJSON)
		if err != nil {
			return nil, fmt.Errorf("postgres instrument decode failed: %w", err)
		}
		identifiers, err := decodeJSONMap(identifiersJSON)
		if err != nil {
			return nil, fmt.Errorf("postgres identifiers decode failed: %w", err)
		}
		exchangeRecord, err := decodeJSONMap(exchangeRecordJSON)
		if err != nil {
			return nil, fmt.Errorf("postgres exchange decode failed: %w", err)
		}

		out = append(out, map[string]any{
			"symbol":                 symbol,
			"name":                   name,
			"type":                   typeName,
			"exchange":               exchange,
			"currency":               currency,
			"country":                country,
			"sector":                 sector,
			"industry":               industry,
			"market_cap":             marketCap,
			"instrument":             instrument,
			"instrument_identifiers": identifiers,
			"exchange_record":        exchangeRecord,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres rows error: %w", err)
	}
	return out, nil
}

func decodeJSONMap(raw []byte) (map[string]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *SearchEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(s.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("query", query)
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	req.URL.RawQuery = q.Encode()

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}

	dec := json.NewDecoder(resp.Body)
	if expectedRows <= 0 {
		expectedRows = 20
	}
	rows := make([]map[string]any, 0, expectedRows)
	for {
		row := map[string]any{}
		if err := dec.Decode(&row); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

