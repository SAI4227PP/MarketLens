package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type ClickHouseQueryClientConfig struct {
	Endpoint            string
	RequestTimeout      time.Duration
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	IdleConnTimeout     time.Duration
}

type ClickHouseQueryClient struct {
	endpoint string
	client   *http.Client
}

const (
	DefaultClickHouseEndpoint = "http://localhost:8123"
	DefaultClickHouseDatabase = "finnhub_market"
)

func ResolveClickHouseDefaults(endpoint, database string, timeout, defaultTimeout time.Duration) (string, string, time.Duration) {
	e := strings.TrimSpace(endpoint)
	if e == "" {
		e = DefaultClickHouseEndpoint
	}
	db := strings.TrimSpace(database)
	if db == "" {
		db = DefaultClickHouseDatabase
	}
	to := timeout
	if to <= 0 {
		to = defaultTimeout
	}
	return e, db, to
}

func NewClickHouseQueryClient(cfg ClickHouseQueryClientConfig) *ClickHouseQueryClient {
	endpoint, _, _ := ResolveClickHouseDefaults(cfg.Endpoint, "", 0, 0)
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 15 * time.Second
	}
	if cfg.MaxIdleConns <= 0 {
		cfg.MaxIdleConns = 100
	}
	if cfg.MaxIdleConnsPerHost <= 0 {
		cfg.MaxIdleConnsPerHost = 100
	}
	if cfg.IdleConnTimeout <= 0 {
		cfg.IdleConnTimeout = 90 * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:     cfg.IdleConnTimeout,
	}
	return &ClickHouseQueryClient{
		endpoint: strings.TrimRight(endpoint, "/"),
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}
}

func (c *ClickHouseQueryClient) QueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	if strings.TrimSpace(c.endpoint) == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("query", query)
	for k, v := range params {
		q.Set("param_"+normalizeClickHouseParamKey(k), v)
	}
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	if expectedRows <= 0 {
		expectedRows = 500
	}
	dec := json.NewDecoder(resp.Body)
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

func (c *ClickHouseQueryClient) Execute(ctx context.Context, query string, params map[string]string, body []byte) error {
	if strings.TrimSpace(c.endpoint) == "" {
		return errors.New("clickhouse endpoint is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	q := req.URL.Query()
	q.Set("query", query)
	for k, v := range params {
		q.Set("param_"+normalizeClickHouseParamKey(k), v)
	}
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("clickhouse execute failed status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func normalizeClickHouseParamKey(key string) string {
	k := strings.TrimSpace(key)
	if k == "" {
		return "p"
	}
	var b strings.Builder
	b.Grow(len(k))
	for _, r := range k {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	return b.String()
}
