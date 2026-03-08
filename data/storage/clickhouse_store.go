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
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamentals_timeseries (
symbol String CODEC(ZSTD(3)),
concept LowCardinality(String),
value Float64 CODEC(ZSTD(3)),
fiscal_year UInt16 CODEC(Delta(2), ZSTD(3)),
fiscal_period LowCardinality(String),
end_date Date CODEC(Delta(2), ZSTD(3)),
filed_date Date CODEC(Delta(2), ZSTD(3)),
form LowCardinality(String),
taxonomy LowCardinality(String),
unit LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(end_date)
ORDER BY (symbol, concept, end_date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamental_factors (
symbol String CODEC(ZSTD(3)),
as_of_date Date CODEC(Delta(2), ZSTD(3)),
shares_outstanding Float64 CODEC(ZSTD(3)),
revenue Float64 CODEC(ZSTD(3)),
net_income Float64 CODEC(ZSTD(3)),
assets Float64 CODEC(ZSTD(3)),
liabilities Float64 CODEC(ZSTD(3)),
equity Float64 CODEC(ZSTD(3)),
eps Float64 CODEC(ZSTD(3)),
book_value_per_share Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
roa Float64 CODEC(ZSTD(3)),
debt_to_equity Float64 CODEC(ZSTD(3)),
revenue_growth Float64 CODEC(ZSTD(3)),
eps_growth Float64 CODEC(ZSTD(3)),
profit_margin Float64 CODEC(ZSTD(3)),
asset_turnover Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(as_of_date)
ORDER BY (symbol, as_of_date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_timeseries (
symbol String CODEC(ZSTD(3)),
ts DateTime CODEC(Delta(4), ZSTD(3)),
as_of_date Date CODEC(Delta(2), ZSTD(3)),
shares_outstanding Float64 CODEC(ZSTD(3)),
revenue Float64 CODEC(ZSTD(3)),
net_income Float64 CODEC(ZSTD(3)),
assets Float64 CODEC(ZSTD(3)),
liabilities Float64 CODEC(ZSTD(3)),
equity Float64 CODEC(ZSTD(3)),
eps Float64 CODEC(ZSTD(3)),
book_value_per_share Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
roa Float64 CODEC(ZSTD(3)),
debt_to_equity Float64 CODEC(ZSTD(3)),
revenue_growth Float64 CODEC(ZSTD(3)),
eps_growth Float64 CODEC(ZSTD(3)),
profit_margin Float64 CODEC(ZSTD(3)),
asset_turnover Float64 CODEC(ZSTD(3)),
update_source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toDate(ts)
ORDER BY (symbol, ts)
TTL ts + INTERVAL 180 DAY
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_deltas (
symbol String CODEC(ZSTD(3)),
ts DateTime CODEC(Delta(4), ZSTD(3)),
as_of_date Date CODEC(Delta(2), ZSTD(3)),
field LowCardinality(String),
old_value Float64 CODEC(ZSTD(3)),
new_value Float64 CODEC(ZSTD(3)),
update_source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (symbol, ts, field)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_1m (
symbol String,
bucket DateTime,
pe_avg_state AggregateFunction(avg, Float64),
pe_std_state AggregateFunction(stddevSamp, Float64),
pb_avg_state AggregateFunction(avg, Float64),
pb_std_state AggregateFunction(stddevSamp, Float64),
price_avg_state AggregateFunction(avg, Float64),
price_std_state AggregateFunction(stddevSamp, Float64),
samples_state AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree
PARTITION BY toDate(bucket)
ORDER BY (symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_5m (
symbol String,
bucket DateTime,
pe_avg_state AggregateFunction(avg, Float64),
pe_std_state AggregateFunction(stddevSamp, Float64),
pb_avg_state AggregateFunction(avg, Float64),
pb_std_state AggregateFunction(stddevSamp, Float64),
price_avg_state AggregateFunction(avg, Float64),
price_std_state AggregateFunction(stddevSamp, Float64),
samples_state AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree
PARTITION BY toDate(bucket)
ORDER BY (symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_1h (
symbol String,
bucket DateTime,
pe_avg_state AggregateFunction(avg, Float64),
pe_std_state AggregateFunction(stddevSamp, Float64),
pb_avg_state AggregateFunction(avg, Float64),
pb_std_state AggregateFunction(stddevSamp, Float64),
price_avg_state AggregateFunction(avg, Float64),
price_std_state AggregateFunction(stddevSamp, Float64),
samples_state AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree
PARTITION BY toDate(bucket)
ORDER BY (symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.daily_prices (
symbol String CODEC(ZSTD(3)),
d Date CODEC(Delta(2), ZSTD(3)),
close_price Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(d)
ORDER BY (symbol, d)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_earnings_calendar (
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
name String CODEC(ZSTD(3)),
hour LowCardinality(String),
time_classification LowCardinality(String),
eps_estimate Nullable(Float64) CODEC(ZSTD(3)),
number_of_estimates Nullable(UInt16) CODEC(ZSTD(3)),
last_year_eps Nullable(Float64) CODEC(ZSTD(3)),
fiscal_quarter_ending String CODEC(ZSTD(3)),
revenue_estimate Nullable(Float64) CODEC(ZSTD(3)),
market_cap String CODEC(ZSTD(3)),
market_cap_value Nullable(Float64) CODEC(ZSTD(3)),
source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (symbol, date, fiscal_quarter_ending)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_stock_earnings (
symbol String CODEC(ZSTD(3)),
period String CODEC(ZSTD(3)),
report_date Nullable(Date) CODEC(Delta(2), ZSTD(3)),
eps_actual Float64 CODEC(ZSTD(3)),
eps_estimate Float64 CODEC(ZSTD(3)),
surprise Float64 CODEC(ZSTD(3)),
surprise_percent Float64 CODEC(ZSTD(3)),
number_of_estimates Nullable(UInt16) CODEC(ZSTD(3)),
previous_quarter_eps Nullable(Float64) CODEC(ZSTD(3)),
year_ago_eps Nullable(Float64) CODEC(ZSTD(3)),
source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(ingested_at)
ORDER BY (symbol, period)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_earnings_estimate (
symbol String CODEC(ZSTD(3)),
period String CODEC(ZSTD(3)),
eps_actual Nullable(Float64) CODEC(ZSTD(3)),
eps_avg Nullable(Float64) CODEC(ZSTD(3)),
eps_low Nullable(Float64) CODEC(ZSTD(3)),
eps_high Nullable(Float64) CODEC(ZSTD(3)),
revenue_avg Nullable(Float64) CODEC(ZSTD(3)),
revenue_low Nullable(Float64) CODEC(ZSTD(3)),
revenue_high Nullable(Float64) CODEC(ZSTD(3)),
number_of_estimates Nullable(UInt16) CODEC(ZSTD(3)),
confidence_score Nullable(Float64) CODEC(ZSTD(3)),
estimate_source LowCardinality(String),
coverage LowCardinality(String),
source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(ingested_at)
ORDER BY (symbol, period, estimate_source)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.earnings_analytics (
symbol String CODEC(ZSTD(3)),
volatility Float64 CODEC(ZSTD(3)),
mean_surprise Float64 CODEC(ZSTD(3)),
std_surprise Float64 CODEC(ZSTD(3)),
samples UInt32 CODEC(ZSTD(3)),
beat_rate Float64 CODEC(ZSTD(3)),
earnings_momentum Float64 CODEC(ZSTD(3)),
confidence Float64 CODEC(ZSTD(3)),
earnings_edge Float64 CODEC(ZSTD(3)),
earnings_drift Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY symbol
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.latest_market_cap (
symbol String CODEC(ZSTD(3)),
market_cap String CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY symbol
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_1m
TO %s.factor_agg_1m AS
SELECT
symbol,
toStartOfMinute(ts) AS bucket,
avgState(pe) AS pe_avg_state,
stddevSampState(pe) AS pe_std_state,
avgState(pb) AS pb_avg_state,
stddevSampState(pb) AS pb_std_state,
avgState(price) AS price_avg_state,
stddevSampState(price) AS price_std_state,
countState() AS samples_state
FROM %s.factor_timeseries
GROUP BY symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_5m
TO %s.factor_agg_5m AS
SELECT
symbol,
toStartOfInterval(ts, INTERVAL 5 minute) AS bucket,
avgState(pe) AS pe_avg_state,
stddevSampState(pe) AS pe_std_state,
avgState(pb) AS pb_avg_state,
stddevSampState(pb) AS pb_std_state,
avgState(price) AS price_avg_state,
stddevSampState(price) AS price_std_state,
countState() AS samples_state
FROM %s.factor_timeseries
GROUP BY symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_1h
TO %s.factor_agg_1h AS
SELECT
symbol,
toStartOfHour(ts) AS bucket,
avgState(pe) AS pe_avg_state,
stddevSampState(pe) AS pe_std_state,
avgState(pb) AS pb_avg_state,
stddevSampState(pb) AS pb_std_state,
avgState(price) AS price_avg_state,
stddevSampState(price) AS price_std_state,
countState() AS samples_state
FROM %s.factor_timeseries
GROUP BY symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_daily_prices
TO %s.daily_prices AS
SELECT
symbol,
toDate(ts) AS d,
argMax(price, ts) AS close_price,
now() AS ingested_at
FROM %s.factor_timeseries
WHERE price > 0
GROUP BY symbol, d`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_earnings_analytics
TO %s.earnings_analytics AS
SELECT
symbol,
stddevSamp(surprise_percent) AS volatility,
avg(surprise) AS mean_surprise,
stddevSamp(surprise) AS std_surprise,
toUInt32(countIf(surprise_percent != 0)) AS samples,
if(countIf(surprise_percent != 0) > 0, countIf(surprise > 0) / countIf(surprise_percent != 0), 0) AS beat_rate,
(
	avg(surprise)
	* log(toFloat64(countIf(surprise_percent != 0)) + 1)
	* if(countIf(surprise_percent != 0) > 1, 1 / (1 + (stddevSamp(surprise_percent) / 100)), 0)
) AS earnings_momentum,
if(countIf(surprise_percent != 0) > 1, 1 / (1 + (stddevSamp(surprise_percent) / 100)), 0) AS confidence,
if(stddevSamp(surprise) > 0.0001, avg(surprise) / stddevSamp(surprise), 0) AS earnings_edge,
(
	avg(surprise) * if(countIf(surprise_percent != 0) > 1, 1 / (1 + (stddevSamp(surprise_percent) / 100)), 0)
) AS earnings_drift,
now() AS ingested_at
FROM %s.nasdaq_stock_earnings
GROUP BY symbol`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_latest_market_cap
TO %s.latest_market_cap AS
SELECT
symbol,
argMax(market_cap, date) AS market_cap,
now() AS ingested_at
FROM %s.nasdaq_earnings_calendar
WHERE market_cap != ''
GROUP BY symbol`, c.database, c.database, c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS shares_outstanding Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS revenue Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS net_income Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS assets Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS liabilities Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS eps Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS book_value_per_share Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS debt_to_equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_timeseries ADD COLUMN IF NOT EXISTS shares_outstanding Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS time_classification LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS market_cap_value Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_estimate ADD COLUMN IF NOT EXISTS confidence_score Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS earnings_drift Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS beat_rate Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS earnings_momentum Float64", c.database),
	}
	if err := c.createRestTable(ctx); err != nil {
		return err
	}
	for _, q := range queries {
		if err := c.exec(ctx, q, nil); err != nil {
			return err
		}
	}
	optional := []string{
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD PROJECTION IF NOT EXISTS factor_screen
(
SELECT symbol, as_of_date, roe, pb, pe, debt_to_equity
ORDER BY (roe, pb, pe)
)`, c.database),
	}
	for _, q := range optional {
		_ = c.exec(ctx, q, nil)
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
PARTITION BY toDate(toDateTime(intDiv(event_time, 1000)))
ORDER BY (symbol, event_time, sequence)
SETTINGS index_granularity = 8192`, c.database, table)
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

func (c *ClickHouseRecordStore) createRestTable(ctx context.Context) error {
	jsonDDL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
provider String CODEC(ZSTD(3)),
category String CODEC(ZSTD(3)),
endpoint String CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
payload JSON,
payload_hash String CODEC(ZSTD(3)),
fetched_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(fetched_at)
ORDER BY (provider, category, endpoint, symbol)
SETTINGS index_granularity = 8192`, c.database, c.restTable)
	if err := c.exec(ctx, jsonDDL, nil); err == nil {
		return nil
	}
	// Backward-compatible fallback for older ClickHouse versions.
	fallbackDDL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
provider String CODEC(ZSTD(3)),
category String CODEC(ZSTD(3)),
endpoint String CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
payload String CODEC(ZSTD(3)),
payload_hash String CODEC(ZSTD(3)),
fetched_at String CODEC(ZSTD(3))
) ENGINE = ReplacingMergeTree(fetched_at)
ORDER BY (provider, category, endpoint, symbol)
SETTINGS index_granularity = 8192`, c.database, c.restTable)
	return c.exec(ctx, fallbackDDL, nil)
}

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
