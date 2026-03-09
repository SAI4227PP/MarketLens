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
		cfg.ClickHouseDatabase = "finnhub_market"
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
FROM %s.symbol_master
WHERE
symbol ILIKE concat('%%', {q:String}, '%%')
OR name ILIKE concat('%%', {q:String}, '%%')
ORDER BY
if(lowerUTF8(symbol) = lowerUTF8({q:String}), 0, 1),
if(startsWith(lowerUTF8(symbol), lowerUTF8({q:String})), 0, 1),
if(startsWith(lowerUTF8(name), lowerUTF8({q:String})), 0, 1),
market_cap DESC,
symbol ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase)

	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"q":     q,
		"limit": strconv.FormatInt(int64(limit), 10),
	}, limit)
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
