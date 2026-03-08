package storage

import (
	"bytes"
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return err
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
