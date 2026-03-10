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
)

type SearchEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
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
		cfg:    cfg,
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

	// Universal master search path:
	// instruments + fundamentals + instrument_identifiers
	rows, err := s.searchSecurityMaster(ctx, q, limit)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"source":  "clickhouse",
		"query":   q,
		"count":   len(rows),
		"results": rows,
	}, nil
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
