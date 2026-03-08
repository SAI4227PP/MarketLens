package storage

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type ClickHouseRecordStore struct {
	endpoint  string
	database  string
	restTable string
	client    *http.Client
}

type ClickHouseTick struct {
	Symbol     string  `json:"symbol"`
	Source     string  `json:"source"`
	EventType  string  `json:"event_type"`
	EventTime  int64   `json:"event_time"`
	IngestTime int64   `json:"ingest_time"`
	Sequence   int64   `json:"sequence"`
	Price      float64 `json:"price"`
	Size       float64 `json:"size"`
	Bid        float64 `json:"bid"`
	Ask        float64 `json:"ask"`
	Quality    string  `json:"quality"`
}

func NewClickHouseRecordStore(endpoint, database, restTable string) *ClickHouseRecordStore {
	if endpoint == "" {
		endpoint = "http://localhost:8123"
	}
	if database == "" {
		database = "marketlens"
	}
	if restTable == "" {
		restTable = "rest_data"
	}
	return &ClickHouseRecordStore{
		endpoint:  strings.TrimRight(endpoint, "/"),
		database:  database,
		restTable: restTable,
		client:    &http.Client{Timeout: 15 * time.Second},
	}
}

func (c *ClickHouseRecordStore) Setup(ctx context.Context) error {
	queries := []string{
		fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
provider String,
category String,
endpoint String,
symbol String,
payload String,
payload_hash String,
fetched_at String
) ENGINE = ReplacingMergeTree(fetched_at)
ORDER BY (provider, category, endpoint, symbol)`, c.database, c.restTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamentals_timeseries (
symbol String,
concept LowCardinality(String),
value Float64,
fiscal_year UInt16,
fiscal_period LowCardinality(String),
end_date Date,
filed_date Date,
form LowCardinality(String),
taxonomy LowCardinality(String),
unit LowCardinality(String),
ingested_at DateTime
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(end_date)
ORDER BY (symbol, concept, end_date)`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamental_factors (
symbol String,
as_of_date Date,
revenue Float64,
net_income Float64,
assets Float64,
liabilities Float64,
equity Float64,
eps Float64,
book_value_per_share Float64,
price Float64,
market_cap Float64,
pe Float64,
pb Float64,
roe Float64,
roa Float64,
debt_to_equity Float64,
revenue_growth Float64,
eps_growth Float64,
profit_margin Float64,
asset_turnover Float64,
ingested_at DateTime
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(as_of_date)
ORDER BY (symbol, as_of_date)`, c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS revenue Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS net_income Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS assets Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS liabilities Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS eps Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS book_value_per_share Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS debt_to_equity Float64", c.database),
	}
	for _, q := range queries {
		if err := c.exec(ctx, q, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClickHouseRecordStore) Save(ctx context.Context, record MarketDataRecord) error {
	if record.Fetched.IsZero() {
		record.Fetched = time.Now().UTC()
	}

	row := map[string]any{
		"provider":     record.Provider,
		"category":     record.Category,
		"endpoint":     record.Endpoint,
		"symbol":       record.Symbol,
		"payload":      string(record.Payload),
		"payload_hash": hashPayload(record.Payload),
		"fetched_at":   record.Fetched.UTC().Format(time.RFC3339Nano),
	}

	b, err := json.Marshal(row)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.database, c.restTable)
	return c.exec(ctx, query, append(b, '\n'))
}

func (c *ClickHouseRecordStore) SaveTick(ctx context.Context, table string, tick ClickHouseTick) error {
	if table == "" {
		table = "ticks"
	}
	if err := c.EnsureTickTable(ctx, table); err != nil {
		return err
	}
	b, err := json.Marshal(tick)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.database, table)
	return c.exec(ctx, query, append(b, '\n'))
}

func (c *ClickHouseRecordStore) EnsureTickTable(ctx context.Context, table string) error {
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
symbol String,
source String,
event_type String,
event_time Int64,
ingest_time Int64,
sequence Int64,
price Float64,
size Float64,
bid Float64,
ask Float64,
quality String
) ENGINE = MergeTree
ORDER BY (symbol, event_time, sequence)`, c.database, table)
	return c.exec(ctx, query, nil)
}

func (c *ClickHouseRecordStore) exec(ctx context.Context, query string, body []byte) error {
	u := c.endpoint
	var (
		requestBody []byte
		isGzipped   bool
	)
	if len(body) > 0 {
		compressed, cErr := gzipCompressBytes(body)
		if cErr == nil {
			requestBody = compressed
			isGzipped = true
		} else {
			requestBody = body
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(requestBody))
	if err != nil {
		return err
	}
	if isGzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	q := req.URL.Query()
	q.Set("query", query)
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("clickhouse request failed status=%d query=%s", resp.StatusCode, query)
	}
	return nil
}

func (c *ClickHouseRecordStore) Close() error { return nil }

func gzipCompressBytes(data []byte) ([]byte, error) {
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	if _, err := zw.Write(data); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
