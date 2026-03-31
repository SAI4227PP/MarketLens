package storage

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

type ClickHouseRecordStore struct {
	endpoint  string
	database  string
	restTable string
	client    *http.Client
	username  string
	password  string
	tickReady sync.Map // table -> struct{}
	tickInit  sync.Map // table -> *sync.Mutex
	tickInitBlockedUntil sync.Map // table -> unix milli
}

type ClickHouseTick struct {
	InstrumentID string  `json:"instrument_id"`
	Symbol     string  `json:"symbol"`
	Exchange   string  `json:"exchange"`
	Source     string  `json:"source"`
	Currency   string  `json:"currency"`
	EventType  string  `json:"event_type"`
	EventTime  int64   `json:"event_time"`
	IngestTime int64   `json:"ingest_time"`
	Sequence   int64   `json:"sequence"`
	Price      float64 `json:"price"`
	Size       float64 `json:"size"`
	Bid        float64 `json:"bid"`
	Ask        float64 `json:"ask"`
	BidSize    float64 `json:"bid_size"`
	AskSize    float64 `json:"ask_size"`
	Quality    string  `json:"quality"`
}

func NewClickHouseRecordStore(endpoint, database, restTable string) *ClickHouseRecordStore {
	return NewClickHouseRecordStoreWithAuth(endpoint, database, restTable, "", "")
}

func NewClickHouseRecordStoreWithAuth(endpoint, database, restTable, username, password string) *ClickHouseRecordStore {
	if endpoint == "" {
		endpoint = "http://localhost:8123"
	}
	if database == "" {
		database = "market_data"
	}
	if restTable == "" {
		restTable = "rest_data"
	}
	rawEndpoint := strings.TrimRight(endpoint, "/")
	username = strings.TrimSpace(username)
	password = strings.TrimSpace(password)
	if username == "" {
		username = strings.TrimSpace(os.Getenv("CLICKHOUSE_USER"))
	}
	if username == "" {
		username = strings.TrimSpace(os.Getenv("CLICKHOUSE_USERNAME"))
	}
	if password == "" {
		password = strings.TrimSpace(os.Getenv("CLICKHOUSE_PASSWORD"))
	}
	if u, err := url.Parse(rawEndpoint); err == nil && u != nil {
		if u.User != nil {
			if username == "" {
				username = u.User.Username()
			}
			if pw, ok := u.User.Password(); ok && password == "" {
				password = pw
			}
			u.User = nil
			rawEndpoint = strings.TrimRight(u.String(), "/")
		}
	}
	return &ClickHouseRecordStore{
		endpoint:  rawEndpoint,
		database:  database,
		restTable: restTable,
		client:    &http.Client{Timeout: 15 * time.Second},
		username:  username,
		password:  password,
	}
}

func (c *ClickHouseRecordStore) Setup(ctx context.Context) error {
	queries := []string{
		fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.exchanges (
exchange_id String CODEC(ZSTD(3)),
name String CODEC(ZSTD(3)),
country LowCardinality(String) CODEC(ZSTD(3)),
mic LowCardinality(String) CODEC(ZSTD(3)),
timezone LowCardinality(String) CODEC(ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY exchange_id
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.instruments (
instrument_id String CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
name String CODEC(ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
market LowCardinality(String) CODEC(ZSTD(3)),
country LowCardinality(String) CODEC(ZSTD(3)),
asset_class LowCardinality(String) CODEC(ZSTD(3)),
security_type LowCardinality(String) CODEC(ZSTD(3)),
active UInt8,
created_at DateTime CODEC(Delta(4), ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (exchange, symbol, instrument_id)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.instrument_identifiers (
instrument_id String CODEC(ZSTD(3)),
exchange_ticker String CODEC(ZSTD(3)),
bloomberg_ticker String CODEC(ZSTD(3)),
cusip String CODEC(ZSTD(3)),
figi String CODEC(ZSTD(3)),
isin String CODEC(ZSTD(3)),
reuters_ticker String CODEC(ZSTD(3)),
sedol String CODEC(ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY instrument_id
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamentals (
instrument_id String CODEC(ZSTD(3)),
name String CODEC(ZSTD(3)),
ticker String CODEC(ZSTD(3)),
country LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
sector LowCardinality(String) CODEC(ZSTD(3)),
ipo_date Date CODEC(Delta(2), ZSTD(3)),
logo String CODEC(ZSTD(3)),
phone String CODEC(ZSTD(3)),
website String CODEC(ZSTD(3)),
shares_outstanding Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
profile JSON,
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (exchange, instrument_id)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.financial_statements (
instrument_id String CODEC(ZSTD(3)),
report_date Date CODEC(Delta(2), ZSTD(3)),
period LowCardinality(String),
year UInt16,
quarter UInt8,
income_statement JSON,
balance_sheet JSON,
cash_flow JSON,
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(report_date)
ORDER BY (instrument_id, report_date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.earnings (
instrument_id String CODEC(ZSTD(3)),
period LowCardinality(String),
actual_eps Float64 CODEC(ZSTD(3)),
estimate_eps Float64 CODEC(ZSTD(3)),
surprise Float64 CODEC(ZSTD(3)),
surprise_percent Float64 CODEC(ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (instrument_id, period)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.ratios (
instrument_id String CODEC(ZSTD(3)),
date DateTime CODEC(Delta(4), ZSTD(3)),
metrics JSON,
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(date)
ORDER BY (instrument_id, date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamentals_timeseries (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, concept, end_date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.fundamental_factors (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
sector LowCardinality(String),
industry LowCardinality(String),
country LowCardinality(String),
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
ORDER BY (exchange, symbol, as_of_date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_timeseries (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, ts)
TTL ts + INTERVAL 180 DAY
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_deltas (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, ts, field)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_1m (
exchange LowCardinality(String),
currency LowCardinality(String),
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
ORDER BY (exchange, symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_5m (
exchange LowCardinality(String),
currency LowCardinality(String),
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
ORDER BY (exchange, symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_agg_1h (
exchange LowCardinality(String),
currency LowCardinality(String),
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
ORDER BY (exchange, symbol, bucket)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.daily_candles (
instrument_id String CODEC(ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
d Date CODEC(Delta(2), ZSTD(3)),
open Decimal(18,6) CODEC(ZSTD(3)),
high Decimal(18,6) CODEC(ZSTD(3)),
low Decimal(18,6) CODEC(ZSTD(3)),
close_price Decimal(18,6) CODEC(ZSTD(3)),
adjusted_close Nullable(Decimal(18,6)) CODEC(ZSTD(3)),
volume UInt64 CODEC(ZSTD(3)),
trades_count UInt32 CODEC(ZSTD(3)),
vwap Nullable(Decimal(18,6)) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(d)
ORDER BY (instrument_id, d, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.intraday_candles (
instrument_id String CODEC(ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
bar_time DateTime CODEC(Delta(4), ZSTD(3)),
interval LowCardinality(String),
open Decimal(18,6) CODEC(ZSTD(3)),
high Decimal(18,6) CODEC(ZSTD(3)),
low Decimal(18,6) CODEC(ZSTD(3)),
close Decimal(18,6) CODEC(ZSTD(3)),
volume UInt64 CODEC(ZSTD(3)),
trades_count UInt32 CODEC(ZSTD(3)),
vwap Nullable(Decimal(18,6)) CODEC(ZSTD(3)),
bid Nullable(Decimal(18,6)) CODEC(ZSTD(3)),
ask Nullable(Decimal(18,6)) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(bar_time)
ORDER BY (instrument_id, interval, bar_time, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.daily_returns (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
d Date CODEC(Delta(2), ZSTD(3)),
r Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(d)
ORDER BY (exchange, symbol, d)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_earnings_calendar (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, date, fiscal_quarter_ending)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_stock_earnings (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, period)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.nasdaq_earnings_estimate (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol, period, estimate_source)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.earnings_analytics (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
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
ORDER BY (exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.macro_data (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
series LowCardinality(String),
value Float64 CODEC(ZSTD(3)),
units LowCardinality(String),
source LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, series, date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.macro_features_daily (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
gdp_growth Nullable(Float64) CODEC(ZSTD(3)),
inflation_yoy Nullable(Float64) CODEC(ZSTD(3)),
unemployment Nullable(Float64) CODEC(ZSTD(3)),
yield_spread Nullable(Float64) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.macro_signals_daily (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
yield_spread Nullable(Float64) CODEC(ZSTD(3)),
inflation_yoy_percent Nullable(Float64) CODEC(ZSTD(3)),
real_interest_rate Nullable(Float64) CODEC(ZSTD(3)),
recession_indicator UInt8,
macro_momentum Nullable(Float64) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, date)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.asset_factors_daily (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
earnings_momentum Nullable(Float64) CODEC(ZSTD(3)),
macro_regime LowCardinality(String),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_snapshot (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
sector LowCardinality(String),
industry LowCardinality(String),
country LowCardinality(String),
debt_to_equity Float64 CODEC(ZSTD(3)),
profit_margin Float64 CODEC(ZSTD(3)),
revenue_growth Float64 CODEC(ZSTD(3)),
earnings_momentum Nullable(Float64) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_rank_snapshot (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
symbol String CODEC(ZSTD(3)),
factor_name LowCardinality(String),
factor_value Float64 CODEC(ZSTD(3)),
factor_rank UInt32 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
forward_return_1d Nullable(Float64) CODEC(ZSTD(3)),
forward_return_5d Nullable(Float64) CODEC(ZSTD(3)),
forward_return_21d Nullable(Float64) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (factor_name, date, exchange, factor_rank, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_rank_intraday (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
bucket DateTime CODEC(Delta(4), ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
symbol String CODEC(ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
sector LowCardinality(String),
industry LowCardinality(String),
country LowCardinality(String),
debt_to_equity Float64 CODEC(ZSTD(3)),
profit_margin Float64 CODEC(ZSTD(3)),
revenue_growth Float64 CODEC(ZSTD(3)),
earnings_momentum Nullable(Float64) CODEC(ZSTD(3)),
pe_rank UInt32 CODEC(ZSTD(3)),
roe_rank UInt32 CODEC(ZSTD(3)),
pb_rank UInt32 CODEC(ZSTD(3)),
sector_roe_rank UInt32 CODEC(ZSTD(3)),
score Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toDate(bucket)
ORDER BY (exchange, currency, bucket, roe_rank, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_rank_daily (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
symbol String CODEC(ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
price Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
sector LowCardinality(String),
industry LowCardinality(String),
country LowCardinality(String),
debt_to_equity Float64 CODEC(ZSTD(3)),
profit_margin Float64 CODEC(ZSTD(3)),
revenue_growth Float64 CODEC(ZSTD(3)),
earnings_momentum Nullable(Float64) CODEC(ZSTD(3)),
pe_rank UInt32 CODEC(ZSTD(3)),
roe_rank UInt32 CODEC(ZSTD(3)),
pb_rank UInt32 CODEC(ZSTD(3)),
score Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, date, roe_rank, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_rank_sector (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
sector LowCardinality(String),
symbol String CODEC(ZSTD(3)),
pe Float64 CODEC(ZSTD(3)),
pb Float64 CODEC(ZSTD(3)),
roe Float64 CODEC(ZSTD(3)),
market_cap Float64 CODEC(ZSTD(3)),
sector_roe_rank UInt32 CODEC(ZSTD(3)),
sector_pe_rank UInt32 CODEC(ZSTD(3)),
score Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, sector, date, sector_roe_rank, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.alpha_signals (
signal_ts DateTime CODEC(Delta(4), ZSTD(3)),
trade_date Date CODEC(Delta(2), ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
strategy LowCardinality(String),
factor LowCardinality(String),
signal LowCardinality(String),
confidence Float64 CODEC(ZSTD(3)),
score Float64 CODEC(ZSTD(3)),
horizon LowCardinality(String),
metadata_json JSON,
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (strategy, trade_date, exchange, signal, confidence, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.alpha_strategies (
strategy_id String CODEC(ZSTD(3)),
run_id String CODEC(ZSTD(3)),
strategy_name String CODEC(ZSTD(3)),
strategy_hash String CODEC(ZSTD(3)),
factor_formula String CODEC(ZSTD(3)),
generation UInt16,
parent_a String CODEC(ZSTD(3)),
parent_b String CODEC(ZSTD(3)),
mutation_rate Float32 CODEC(ZSTD(3)),
model LowCardinality(String),
effective_factor LowCardinality(String),
candidate_factor LowCardinality(String),
horizon LowCardinality(String),
source_mode LowCardinality(String),
period LowCardinality(String),
rebalance LowCardinality(String),
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
sharpe Float64 CODEC(ZSTD(3)),
max_drawdown Float64 CODEC(ZSTD(3)),
win_rate Float64 CODEC(ZSTD(3)),
annual_return Float64 CODEC(ZSTD(3)),
volatility Float64 CODEC(ZSTD(3)),
research_score Float64 CODEC(ZSTD(3)),
walk_forward UInt8,
window_count UInt16,
train_sharpe Float64 CODEC(ZSTD(3)),
test_sharpe_std Float64 CODEC(ZSTD(3)),
wf_train_months UInt16,
wf_test_months UInt16,
wf_step_months UInt16,
metadata_json JSON,
created_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (run_id, research_score, strategy_id)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.strategy_returns (
strategy_id String CODEC(ZSTD(3)),
run_id String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
ret Float64 CODEC(ZSTD(3)),
drawdown Float64 CODEC(ZSTD(3)),
equity Float64 CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (strategy_id, date, run_id)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.strategy_genomes (
strategy_hash String CODEC(ZSTD(3)),
generation UInt16,
roe_weight Float64 CODEC(ZSTD(3)),
momentum_weight Float64 CODEC(ZSTD(3)),
pe_weight Float64 CODEC(ZSTD(3)),
parent_a String CODEC(ZSTD(3)),
parent_b String CODEC(ZSTD(3)),
mutation_rate Float32 CODEC(ZSTD(3)),
created_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toYYYYMM(created_at)
ORDER BY (generation, strategy_hash)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.strategy_metrics (
strategy_hash String CODEC(ZSTD(3)),
run_id String CODEC(ZSTD(3)),
generation UInt16,
sharpe Float64 CODEC(ZSTD(3)),
max_drawdown Float64 CODEC(ZSTD(3)),
win_rate Float64 CODEC(ZSTD(3)),
annual_return Float64 CODEC(ZSTD(3)),
volatility Float64 CODEC(ZSTD(3)),
turnover Float64 CODEC(ZSTD(3)),
capacity Float64 CODEC(ZSTD(3)),
alpha_decay Float64 CODEC(ZSTD(3)),
created_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toYYYYMM(created_at)
ORDER BY (strategy_hash, created_at)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.strategy_allocations (
run_id String CODEC(ZSTD(3)),
optimization_id String CODEC(ZSTD(3)),
strategy_id String CODEC(ZSTD(3)),
objective LowCardinality(String),
weight Float64 CODEC(ZSTD(3)),
expected_return Float64 CODEC(ZSTD(3)),
volatility Float64 CODEC(ZSTD(3)),
sharpe Float64 CODEC(ZSTD(3)),
created_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (run_id, optimization_id, strategy_id)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.strategy_health (
strategy_id String CODEC(ZSTD(3)),
run_id String CODEC(ZSTD(3)),
rolling_sharpe_30 Float64 CODEC(ZSTD(3)),
rolling_sharpe_60 Float64 CODEC(ZSTD(3)),
rolling_sharpe_90 Float64 CODEC(ZSTD(3)),
rolling_sharpe_180 Float64 CODEC(ZSTD(3)),
research_sharpe Float64 CODEC(ZSTD(3)),
live_drawdown Float64 CODEC(ZSTD(3)),
drawdown_ratio Float64 CODEC(ZSTD(3)),
sharpe_ratio Float64 CODEC(ZSTD(3)),
decay_slope Float64 CODEC(ZSTD(3)),
decay_score Float64 CODEC(ZSTD(3)),
health_status LowCardinality(String),
allocation_multiplier Float64 CODEC(ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (run_id, strategy_id, updated_at)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_definitions (
factor_name String CODEC(ZSTD(3)),
formula String CODEC(ZSTD(3)),
frequency LowCardinality(String),
category LowCardinality(String),
source_table LowCardinality(String),
enabled UInt8,
normalize UInt8,
neutralize LowCardinality(String),
lookback_window UInt16,
created_at DateTime CODEC(Delta(4), ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (factor_name)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.factor_library_values (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
factor_name LowCardinality(String),
factor_value Float64 CODEC(ZSTD(3)),
normalized_value Nullable(Float64) CODEC(ZSTD(3)),
neutralized_value Nullable(Float64) CODEC(ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(date)
ORDER BY (factor_name, date, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.feature_definitions (
feature_name String CODEC(ZSTD(3)),
expression String CODEC(ZSTD(3)),
frequency LowCardinality(String),
category LowCardinality(String),
source_table LowCardinality(String),
enabled UInt8,
lookback_window UInt16,
created_at DateTime CODEC(Delta(4), ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (feature_name)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.feature_store (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
feature_name LowCardinality(String),
feature_value Float64 CODEC(ZSTD(3)),
ts DateTime CODEC(Delta(4), ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY (toYYYYMM(date), exchange)
ORDER BY (symbol, feature_name, date, exchange, currency)
SETTINGS index_granularity = 8192`, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_1m
TO %s.factor_agg_1m AS
SELECT
exchange,
currency,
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
GROUP BY exchange, currency, symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_5m
TO %s.factor_agg_5m AS
SELECT
exchange,
currency,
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
GROUP BY exchange, currency, symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_agg_1h
TO %s.factor_agg_1h AS
SELECT
exchange,
currency,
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
GROUP BY exchange, currency, symbol, bucket`, c.database, c.database, c.database),
		fmt.Sprintf(`DROP TABLE IF EXISTS %s.mv_daily_candles`, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_daily_returns
TO %s.daily_returns AS
SELECT
curr.exchange AS exchange,
curr.currency AS currency,
curr.symbol AS symbol,
curr.d AS d,
(curr.close_price / prev.close_price) - 1 AS r,
now() AS ingested_at
FROM %s.daily_candles AS curr
ASOF LEFT JOIN %s.daily_candles AS prev
ON curr.exchange = prev.exchange AND curr.symbol = prev.symbol AND prev.d < curr.d
WHERE prev.close_price > 0`, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_earnings_analytics
TO %s.earnings_analytics AS
SELECT
exchange,
currency,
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
GROUP BY exchange, currency, symbol`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_macro_features_daily
TO %s.macro_features_daily AS
WITH dates AS (
	SELECT DISTINCT exchange, currency, date
	FROM %s.macro_data
),
pivot AS (
	SELECT
		exchange,
		currency,
		date,
		maxIf(toNullable(value), series = 'GDP') AS gdp,
		maxIf(toNullable(value), series = 'CPIAUCSL') AS cpi,
		maxIf(toNullable(value), series = 'UNRATE') AS unemployment,
		maxIf(toNullable(value), series = 'DGS10') AS dgs10,
		maxIf(toNullable(value), series = 'DGS2') AS dgs2,
		maxIf(toNullable(value), series = 'T10Y2Y') AS t10y2y
	FROM %s.macro_data
	GROUP BY exchange, currency, date
)
SELECT
	d.exchange AS exchange,
	d.currency AS currency,
	d.date AS date,
	if(not isNull(p.gdp) AND not isNull(py.gdp) AND py.gdp != 0, ((p.gdp / py.gdp) - 1.0) * 100.0, NULL) AS gdp_growth,
	if(not isNull(p.cpi) AND not isNull(py.cpi) AND py.cpi != 0, ((p.cpi / py.cpi) - 1.0) * 100.0, NULL) AS inflation_yoy,
	p.unemployment AS unemployment,
	if(not isNull(p.t10y2y), p.t10y2y, if(not isNull(p.dgs10) AND not isNull(p.dgs2), p.dgs10 - p.dgs2, NULL)) AS yield_spread,
	now() AS ingested_at
FROM dates d
LEFT JOIN pivot p ON p.exchange = d.exchange AND p.currency = d.currency AND p.date = d.date
LEFT JOIN pivot py ON py.exchange = d.exchange AND py.currency = d.currency AND py.date = addYears(d.date, -1)`, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_macro_signals_daily
TO %s.macro_signals_daily AS
WITH dates AS (
	SELECT DISTINCT exchange, currency, date
	FROM %s.macro_data
),
pivot AS (
	SELECT
		exchange,
		currency,
		date,
		maxIf(toNullable(value), series = 'DGS10') AS dgs10,
		maxIf(toNullable(value), series = 'DGS2') AS dgs2,
		maxIf(toNullable(value), series = 'T10Y2Y') AS t10y2y,
		maxIf(toNullable(value), series = 'FEDFUNDS') AS fedfunds,
		maxIf(toNullable(value), series = 'CPIAUCSL') AS cpi
	FROM %s.macro_data
	GROUP BY exchange, currency, date
)
SELECT
	d.exchange AS exchange,
	d.currency AS currency,
	d.date AS date,
	if(not isNull(p.t10y2y), p.t10y2y, if(not isNull(p.dgs10) AND not isNull(p.dgs2), p.dgs10 - p.dgs2, NULL)) AS yield_spread,
	if(not isNull(p.cpi) AND not isNull(py.cpi) AND py.cpi != 0, ((p.cpi / py.cpi) - 1.0) * 100.0, NULL) AS inflation_yoy_percent,
	if(not isNull(p.fedfunds) AND not isNull(p.cpi) AND not isNull(py.cpi) AND py.cpi != 0,
		p.fedfunds - (((p.cpi / py.cpi) - 1.0) * 100.0),
		NULL) AS real_interest_rate,
	toUInt8(if(if(not isNull(p.t10y2y), p.t10y2y, if(not isNull(p.dgs10) AND not isNull(p.dgs2), p.dgs10 - p.dgs2, NULL)) < 0, 1, 0)) AS recession_indicator,
	if(not isNull(p.cpi) AND not isNull(py.cpi) AND py.cpi != 0,
		(if(not isNull(p.t10y2y), p.t10y2y, if(not isNull(p.dgs10) AND not isNull(p.dgs2), p.dgs10 - p.dgs2, 0.0))) * (((p.cpi / py.cpi) - 1.0) * 100.0),
		NULL) AS macro_momentum,
	now() AS ingested_at
FROM dates d
LEFT JOIN pivot p ON p.exchange = d.exchange AND p.currency = d.currency AND p.date = d.date
LEFT JOIN pivot py ON py.exchange = d.exchange AND py.currency = d.currency AND py.date = addYears(d.date, -1)`, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_asset_factors_daily
TO %s.asset_factors_daily AS
WITH latest_ratios AS (
	SELECT
		instrument_id,
		argMax(metrics, date) AS metrics,
		argMax(date, date) AS ratio_ts
	FROM %s.ratios
	GROUP BY instrument_id
),
latest_earnings AS (
	SELECT
		instrument_id,
		argMax(surprise_percent, updated_at) AS surprise_percent
	FROM %s.earnings
	GROUP BY instrument_id
)
SELECT
	ifNull(i.exchange, ifNull(f.exchange, '')) AS exchange,
	ifNull(f.currency, '') AS currency,
	i.symbol AS symbol,
	toDate(coalesce(r.ratio_ts, f.updated_at, i.updated_at, now())) AS date,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'pe'),
		JSONExtractFloat(toJSONString(r.metrics), 'pe_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'peTTM'),
		0
	) AS pe,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'pb'),
		JSONExtractFloat(toJSONString(r.metrics), 'pb_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'priceToBook'),
		0
	) AS pb,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'roe'),
		JSONExtractFloat(toJSONString(r.metrics), 'roe_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'returnOnEquityTTM'),
		0
	) AS roe,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'price'),
		JSONExtractFloat(toJSONString(r.metrics), 'close'),
		JSONExtractFloat(toJSONString(r.metrics), 'last'),
		0
	) AS price,
	ifNull(f.market_cap, 0) AS market_cap,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'earnings_momentum'),
		JSONExtractFloat(toJSONString(r.metrics), 'earningsMomentum'),
		ifNull(e.surprise_percent, 0),
		0
	) AS earnings_momentum,
	if(
		isNull(mf.yield_spread) OR isNull(mf.inflation_yoy) OR isNull(mf.unemployment),
		'unknown',
		if(
			mf.yield_spread < 0 AND mf.unemployment >= 5.5,
			'recession',
			if(
				mf.inflation_yoy >= 4 AND mf.unemployment >= 4.5,
				'stagflation',
				if(
					mf.inflation_yoy <= 2.5 AND mf.unemployment < 5,
					'disinflation',
					'expansion'
				)
			)
		)
	) AS macro_regime,
	now() AS ingested_at
FROM %s.instruments i
LEFT JOIN %s.fundamentals f
ON f.instrument_id = i.instrument_id
LEFT JOIN latest_ratios r
ON r.instrument_id = i.instrument_id
LEFT JOIN latest_earnings e
ON e.instrument_id = i.instrument_id
LEFT JOIN %s.macro_features_daily mf
ON ifNull(i.exchange, ifNull(f.exchange, '')) = mf.exchange
AND toDate(coalesce(r.ratio_ts, f.updated_at, i.updated_at, now())) = mf.date
WHERE i.active = 1
AND i.symbol != ''`, c.database, c.database, c.database, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_snapshot
TO %s.factor_snapshot AS
WITH latest_ratios AS (
	SELECT
		instrument_id,
		argMax(metrics, date) AS metrics,
		argMax(date, date) AS ratio_ts
	FROM %s.ratios
	GROUP BY instrument_id
),
latest_earnings AS (
	SELECT
		instrument_id,
		argMax(surprise_percent, updated_at) AS surprise_percent
	FROM %s.earnings
	GROUP BY instrument_id
)
SELECT
ifNull(i.exchange, ifNull(f.exchange, '')) AS exchange,
	ifNull(f.currency, '') AS currency,
	i.symbol AS symbol,
	toDate(coalesce(r.ratio_ts, f.updated_at, i.updated_at, now())) AS date,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'pe'),
		JSONExtractFloat(toJSONString(r.metrics), 'pe_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'peTTM'),
		0
	) AS pe,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'pb'),
		JSONExtractFloat(toJSONString(r.metrics), 'pb_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'priceToBook'),
		0
	) AS pb,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'roe'),
		JSONExtractFloat(toJSONString(r.metrics), 'roe_ttm'),
		JSONExtractFloat(toJSONString(r.metrics), 'returnOnEquityTTM'),
		0
	) AS roe,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'price'),
		JSONExtractFloat(toJSONString(r.metrics), 'close'),
		JSONExtractFloat(toJSONString(r.metrics), 'last'),
		0
	) AS price,
	ifNull(f.market_cap, 0) AS market_cap,
	ifNull(f.sector, '') AS sector,
	'' AS industry,
	ifNull(i.country, ifNull(f.country, '')) AS country,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'debt_to_equity'),
		JSONExtractFloat(toJSONString(r.metrics), 'debtToEquity'),
		JSONExtractFloat(toJSONString(r.metrics), 'totalDebtToEquity'),
		0
	) AS debt_to_equity,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'profit_margin'),
		JSONExtractFloat(toJSONString(r.metrics), 'profitMargin'),
		JSONExtractFloat(toJSONString(r.metrics), 'netMargin'),
		0
	) AS profit_margin,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'revenue_growth'),
		JSONExtractFloat(toJSONString(r.metrics), 'revenueGrowth'),
		JSONExtractFloat(toJSONString(r.metrics), 'revenueGrowthTTM'),
		0
	) AS revenue_growth,
	coalesce(
		JSONExtractFloat(toJSONString(r.metrics), 'earnings_momentum'),
		JSONExtractFloat(toJSONString(r.metrics), 'earningsMomentum'),
		ifNull(e.surprise_percent, 0),
		0
	) AS earnings_momentum,
	now() AS ingested_at
FROM %s.instruments i
LEFT JOIN %s.fundamentals f
ON f.instrument_id = i.instrument_id
LEFT JOIN latest_ratios r
ON r.instrument_id = i.instrument_id
LEFT JOIN latest_earnings e
ON e.instrument_id = i.instrument_id
WHERE i.active = 1
AND i.symbol != ''`, c.database, c.database, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_feature_store_from_factor_snapshot
TO %s.feature_store AS
SELECT
	fs.exchange AS exchange,
	fs.currency AS currency,
	fs.symbol AS symbol,
	fs.date AS date,
	tupleElement(feature_pair, 1) AS feature_name,
	tupleElement(feature_pair, 2) AS feature_value,
	toDateTime(fs.date) AS ts,
	now() AS ingested_at
FROM %s.factor_snapshot fs
ARRAY JOIN [
	tuple('pe', fs.pe),
	tuple('pb', fs.pb),
	tuple('roe', fs.roe),
	tuple('price', fs.price),
	tuple('market_cap', fs.market_cap),
	tuple('debt_to_equity', fs.debt_to_equity),
	tuple('profit_margin', fs.profit_margin),
	tuple('revenue_growth', fs.revenue_growth),
	tuple('earnings_momentum', ifNull(fs.earnings_momentum, 0))
] AS feature_pair`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_rank_intraday
TO %s.factor_rank_intraday AS
WITH latest_ratios AS (
SELECT
	instrument_id,
	argMax(metrics, date) AS metrics,
	argMax(date, date) AS ratio_ts
FROM %s.ratios
GROUP BY instrument_id
),
latest_earnings AS (
SELECT
	instrument_id,
	argMax(surprise_percent, updated_at) AS surprise_percent,
	argMax(updated_at, updated_at) AS earnings_ts
FROM %s.earnings
GROUP BY instrument_id
),
base AS (
SELECT
ifNull(i.exchange, ifNull(f.exchange, '')) AS exchange,
ifNull(f.currency, '') AS currency,
toStartOfFiveMinute(coalesce(r.ratio_ts, e.earnings_ts, f.updated_at, i.updated_at, now())) AS bucket,
toDate(coalesce(r.ratio_ts, e.earnings_ts, f.updated_at, i.updated_at, now())) AS date,
i.symbol AS symbol,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'pe'),
	JSONExtractFloat(toJSONString(r.metrics), 'pe_ttm'),
	JSONExtractFloat(toJSONString(r.metrics), 'peTTM'),
	0
) AS pe,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'pb'),
	JSONExtractFloat(toJSONString(r.metrics), 'pb_ttm'),
	JSONExtractFloat(toJSONString(r.metrics), 'priceToBook'),
	0
) AS pb,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'roe'),
	JSONExtractFloat(toJSONString(r.metrics), 'roe_ttm'),
	JSONExtractFloat(toJSONString(r.metrics), 'returnOnEquityTTM'),
	0
) AS roe,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'price'),
	JSONExtractFloat(toJSONString(r.metrics), 'close'),
	JSONExtractFloat(toJSONString(r.metrics), 'last'),
	0
) AS price,
ifNull(f.market_cap, 0) AS market_cap,
ifNull(f.sector, 'unknown') AS sector,
'' AS industry,
ifNull(i.country, ifNull(f.country, '')) AS country,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'debt_to_equity'),
	JSONExtractFloat(toJSONString(r.metrics), 'debtToEquity'),
	JSONExtractFloat(toJSONString(r.metrics), 'totalDebtToEquity'),
	0
) AS debt_to_equity,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'profit_margin'),
	JSONExtractFloat(toJSONString(r.metrics), 'profitMargin'),
	JSONExtractFloat(toJSONString(r.metrics), 'netMargin'),
	0
) AS profit_margin,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'revenue_growth'),
	JSONExtractFloat(toJSONString(r.metrics), 'revenueGrowth'),
	JSONExtractFloat(toJSONString(r.metrics), 'revenueGrowthTTM'),
	0
) AS revenue_growth,
coalesce(
	JSONExtractFloat(toJSONString(r.metrics), 'earnings_momentum'),
	JSONExtractFloat(toJSONString(r.metrics), 'earningsMomentum'),
	ifNull(e.surprise_percent, 0),
	0
) AS earnings_momentum,
(
	0.3 * roe +
	0.2 * profit_margin +
	0.2 * revenue_growth +
	0.2 * ifNull(earnings_momentum, 0) -
	0.1 * pe
) AS raw_score,
now() AS ingested_at
FROM %s.instruments AS i
LEFT JOIN %s.fundamentals AS f
ON f.instrument_id = i.instrument_id
LEFT JOIN latest_ratios AS r
ON r.instrument_id = i.instrument_id
LEFT JOIN latest_earnings AS e
ON e.instrument_id = i.instrument_id
WHERE i.active = 1
AND i.symbol != ''
),
sector_neutralized AS (
SELECT
	*,
	raw_score - avg(raw_score) OVER (
		PARTITION BY exchange, currency, bucket, sector
	) AS sector_neutral_score,
	ntile(10) OVER (
		PARTITION BY exchange, currency, bucket
		ORDER BY if(market_cap > 0, log10(market_cap), 0)
	) AS market_cap_bucket
FROM base
)
SELECT
exchange,
currency,
bucket,
date,
symbol,
pe,
pb,
roe,
price,
market_cap,
sector,
industry,
country,
debt_to_equity,
profit_margin,
revenue_growth,
earnings_momentum,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, bucket ORDER BY pe ASC, symbol ASC)) AS pe_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, bucket ORDER BY roe DESC, symbol ASC)) AS roe_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, bucket ORDER BY pb ASC, symbol ASC)) AS pb_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, bucket, sector ORDER BY roe DESC, symbol ASC)) AS sector_roe_rank,
sector_neutral_score - avg(sector_neutral_score) OVER (
	PARTITION BY exchange, currency, bucket, market_cap_bucket
) AS score,
ingested_at
FROM sector_neutralized`, c.database, c.database, c.database, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_rank_daily
TO %s.factor_rank_daily AS
WITH base AS (
SELECT
exchange,
currency,
date,
symbol,
pe,
pb,
roe,
price,
market_cap,
ifNull(sector, 'unknown') AS sector,
industry,
country,
debt_to_equity,
profit_margin,
revenue_growth,
earnings_momentum,
(
	0.3 * roe +
	0.2 * profit_margin +
	0.2 * revenue_growth +
	0.2 * ifNull(earnings_momentum, 0) -
	0.1 * pe
) AS raw_score,
now() AS ingested_at
FROM %s.factor_snapshot
),
sector_neutralized AS (
SELECT
	*,
	raw_score - avg(raw_score) OVER (
		PARTITION BY exchange, currency, date, sector
	) AS sector_neutral_score,
	ntile(10) OVER (
		PARTITION BY exchange, currency, date
		ORDER BY if(market_cap > 0, log10(market_cap), 0)
	) AS market_cap_bucket
FROM base
)
SELECT
exchange,
currency,
date,
symbol,
pe,
pb,
roe,
price,
market_cap,
sector,
industry,
country,
debt_to_equity,
profit_margin,
revenue_growth,
earnings_momentum,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, date ORDER BY pe ASC, symbol ASC)) AS pe_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, date ORDER BY roe DESC, symbol ASC)) AS roe_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, date ORDER BY pb ASC, symbol ASC)) AS pb_rank,
sector_neutral_score - avg(sector_neutral_score) OVER (
	PARTITION BY exchange, currency, date, market_cap_bucket
) AS score,
ingested_at
FROM sector_neutralized`, c.database, c.database, c.database),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_factor_rank_sector
TO %s.factor_rank_sector AS
WITH base AS (
SELECT
exchange,
currency,
date,
sector,
symbol,
pe,
pb,
roe,
market_cap,
(
	0.4 * roe +
	0.2 * ifNull((100.0 / nullIf(pe, 0)), 0) +
	0.2 * ifNull((100.0 / nullIf(pb, 0)), 0) +
	0.2 * if(market_cap > 0, log10(market_cap), 0)
) AS score,
now() AS ingested_at
FROM %s.factor_snapshot
)
SELECT
exchange,
currency,
date,
sector,
symbol,
pe,
pb,
roe,
market_cap,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, date, sector ORDER BY roe DESC, symbol ASC)) AS sector_roe_rank,
toUInt32(row_number() OVER (PARTITION BY exchange, currency, date, sector ORDER BY pe ASC, symbol ASC)) AS sector_pe_rank,
score,
ingested_at
FROM base`, c.database, c.database, c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS shares_outstanding Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS revenue Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS net_income Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS assets Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS liabilities Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS eps Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS book_value_per_share Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS debt_to_equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS sector LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS industry LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.fundamental_factors ADD COLUMN IF NOT EXISTS country LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_snapshot ADD COLUMN IF NOT EXISTS sector LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_snapshot ADD COLUMN IF NOT EXISTS industry LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_snapshot ADD COLUMN IF NOT EXISTS country LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_timeseries ADD COLUMN IF NOT EXISTS shares_outstanding Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS factor_name String", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS source_table LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS formula String", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS frequency LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS category LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS enabled UInt8", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS normalize UInt8", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS neutralize LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS lookback_window UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_definitions ADD COLUMN IF NOT EXISTS updated_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS exchange LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS currency LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS symbol String", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS date Date", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS factor_name LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS factor_value Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS normalized_value Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS neutralized_value Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_library_values ADD COLUMN IF NOT EXISTS ingested_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS feature_name String", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS expression String", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS frequency LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS category LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS source_table LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS enabled UInt8", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS lookback_window UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_definitions ADD COLUMN IF NOT EXISTS updated_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS symbol String", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS date Date", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS feature_name LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS feature_value Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS exchange LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS currency LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS ts DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.feature_store ADD COLUMN IF NOT EXISTS ingested_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS bloomberg_ticker String", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS cusip String", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS figi String", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS isin String", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS reuters_ticker String", c.database),
		fmt.Sprintf("ALTER TABLE %s.instrument_identifiers ADD COLUMN IF NOT EXISTS sedol String", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements ADD COLUMN IF NOT EXISTS income_statement JSON", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements ADD COLUMN IF NOT EXISTS balance_sheet JSON", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements ADD COLUMN IF NOT EXISTS cash_flow JSON", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements MODIFY COLUMN period LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements MODIFY COLUMN year UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.financial_statements MODIFY COLUMN quarter UInt8", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS time_classification LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_calendar ADD COLUMN IF NOT EXISTS market_cap_value Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.nasdaq_earnings_estimate ADD COLUMN IF NOT EXISTS confidence_score Nullable(Float64)", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS earnings_drift Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS beat_rate Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.earnings_analytics ADD COLUMN IF NOT EXISTS earnings_momentum Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_rank_intraday ADD COLUMN IF NOT EXISTS pe_rank UInt32", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_rank_intraday ADD COLUMN IF NOT EXISTS roe_rank UInt32", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_rank_intraday ADD COLUMN IF NOT EXISTS pb_rank UInt32", c.database),
		fmt.Sprintf("ALTER TABLE %s.factor_rank_intraday ADD COLUMN IF NOT EXISTS sector_roe_rank UInt32", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS strategy_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS run_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS strategy_name String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS strategy_hash String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS factor_formula String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS generation UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS parent_a String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS parent_b String", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS mutation_rate Float32", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS model LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS effective_factor LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS candidate_factor LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS horizon LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS source_mode LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS period LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS rebalance LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS exchange LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS currency LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS sharpe Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS max_drawdown Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS win_rate Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS annual_return Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS volatility Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS research_score Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS walk_forward UInt8", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS window_count UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS train_sharpe Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS test_sharpe_std Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS wf_train_months UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS wf_test_months UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS wf_step_months UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS metadata_json JSON", c.database),
		fmt.Sprintf("ALTER TABLE %s.alpha_strategies ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS strategy_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS run_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS date Date", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS ret Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS drawdown Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS equity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_returns ADD COLUMN IF NOT EXISTS ingested_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS strategy_hash String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS generation UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS roe_weight Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS momentum_weight Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS pe_weight Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS parent_a String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS parent_b String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS mutation_rate Float32", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_genomes ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS strategy_hash String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS run_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS generation UInt16", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS sharpe Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS max_drawdown Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS win_rate Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS annual_return Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS volatility Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS turnover Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS capacity Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS alpha_decay Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_metrics ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS run_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS optimization_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS strategy_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS objective LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS weight Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS expected_return Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS volatility Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS sharpe Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_allocations ADD COLUMN IF NOT EXISTS created_at DateTime", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS strategy_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS run_id String", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS rolling_sharpe_30 Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS rolling_sharpe_60 Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS rolling_sharpe_90 Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS rolling_sharpe_180 Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS research_sharpe Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS live_drawdown Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS drawdown_ratio Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS sharpe_ratio Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS decay_slope Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS decay_score Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS health_status LowCardinality(String)", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS allocation_multiplier Float64", c.database),
		fmt.Sprintf("ALTER TABLE %s.strategy_health ADD COLUMN IF NOT EXISTS updated_at DateTime", c.database),
	}
	if err := c.createRestTable(ctx); err != nil {
		return err
	}
	for _, q := range queries {
		if err := c.exec(ctx, q, nil); err != nil {
			return err
		}
	}
	if err := c.migrateFeatureStoreOrderKeyIfEnabled(ctx); err != nil {
		return err
	}
	optional := []string{
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD PROJECTION IF NOT EXISTS factor_screen
(
SELECT symbol, as_of_date, roe, pb, pe, debt_to_equity
ORDER BY (roe, pb, pe)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD INDEX IF NOT EXISTS idx_pe pe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD INDEX IF NOT EXISTS idx_roe roe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD INDEX IF NOT EXISTS idx_pb pb TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD INDEX IF NOT EXISTS idx_market_cap market_cap TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamental_factors
ADD PROJECTION IF NOT EXISTS screener_projection
(
SELECT symbol, as_of_date, pe, pb, roe, market_cap
ORDER BY (roe DESC, pe ASC, market_cap DESC)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.asset_factors_daily
ADD PROJECTION IF NOT EXISTS asset_screen
(
SELECT symbol, date, roe, pe, pb, macro_regime
ORDER BY (macro_regime, roe, pe, pb)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.asset_factors_daily
ADD PROJECTION IF NOT EXISTS screener_projection
(
SELECT symbol, date, pe, pb, roe, market_cap, earnings_momentum, macro_regime
ORDER BY (roe DESC, pe ASC, market_cap DESC)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD PROJECTION IF NOT EXISTS screener_projection
(
SELECT symbol, date, pe, pb, roe, market_cap, earnings_momentum, sector, industry, country
ORDER BY (roe DESC, pe ASC, market_cap DESC)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD INDEX IF NOT EXISTS idx_pe pe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD INDEX IF NOT EXISTS idx_roe roe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD INDEX IF NOT EXISTS idx_pb pb TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD INDEX IF NOT EXISTS idx_market_cap market_cap TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_snapshot
ADD INDEX IF NOT EXISTS idx_momentum earnings_momentum TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_snapshot
ADD INDEX IF NOT EXISTS idx_factor_name factor_name TYPE set(100) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_snapshot
ADD INDEX IF NOT EXISTS idx_date date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_snapshot
ADD INDEX IF NOT EXISTS idx_rank factor_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_bucket bucket TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_score score TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_market_cap market_cap TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_pe pe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_roe roe TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_pb pb TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_roe_rank roe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_pe_rank pe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD INDEX IF NOT EXISTS idx_sector_roe_rank sector_roe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_intraday
ADD PROJECTION IF NOT EXISTS fast_screen
(
SELECT symbol, roe, pe, pb, market_cap, roe_rank, pe_rank, score
ORDER BY (exchange, currency, bucket, roe_rank, symbol)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_daily
ADD INDEX IF NOT EXISTS idx_roe_rank roe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_daily
ADD INDEX IF NOT EXISTS idx_pe_rank pe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_daily
ADD PROJECTION IF NOT EXISTS fast_screen
(
SELECT symbol, roe, pe, pb, market_cap, roe_rank, pe_rank, score
ORDER BY (exchange, date, roe_rank, symbol)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_sector
ADD INDEX IF NOT EXISTS idx_sector_roe_rank sector_roe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_sector
ADD INDEX IF NOT EXISTS idx_sector_pe_rank sector_pe_rank TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_signals
ADD INDEX IF NOT EXISTS idx_trade_date trade_date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_signals
ADD INDEX IF NOT EXISTS idx_strategy strategy TYPE set(32) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_signals
ADD INDEX IF NOT EXISTS idx_signal signal TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_signals
ADD INDEX IF NOT EXISTS idx_horizon horizon TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_signals
ADD PROJECTION IF NOT EXISTS alpha_signals_date_projection
(
SELECT trade_date, exchange, currency, strategy, signal, confidence, score, symbol, horizon
ORDER BY (trade_date, exchange, currency, strategy, signal, confidence, symbol)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_run run_id TYPE set(256) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_hash strategy_hash TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_generation generation TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_parent_a parent_a TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_score research_score TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_created created_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_walk_forward walk_forward TYPE set(2) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_effective_factor effective_factor TYPE set(128) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_period period TYPE set(16) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD INDEX IF NOT EXISTS idx_alphalab_rebalance rebalance TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD PROJECTION IF NOT EXISTS alpha_lab_listing_projection
(
SELECT
run_id,
strategy_id,
 strategy_name,
 strategy_hash,
 generation,
 parent_a,
 parent_b,
 model,
 effective_factor,
candidate_factor,
period,
rebalance,
exchange,
currency,
research_score,
created_at
ORDER BY (run_id, created_at, research_score, strategy_id)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.alpha_strategies
ADD PROJECTION IF NOT EXISTS alpha_lab_factor_projection
(
SELECT
effective_factor,
walk_forward,
created_at,
research_score,
run_id,
strategy_id,
strategy_name
ORDER BY (effective_factor, walk_forward, created_at, research_score, run_id, strategy_id)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_returns
ADD INDEX IF NOT EXISTS idx_strategy_returns_date date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_returns
ADD INDEX IF NOT EXISTS idx_strategy_returns_run run_id TYPE set(256) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_returns
ADD INDEX IF NOT EXISTS idx_strategy_returns_ret ret TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_returns
ADD PROJECTION IF NOT EXISTS strategy_returns_timeseries_projection
(
SELECT strategy_id, run_id, date, ret, drawdown, equity
ORDER BY (strategy_id, date, run_id)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_genomes
ADD INDEX IF NOT EXISTS idx_strategy_genomes_hash strategy_hash TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_genomes
ADD INDEX IF NOT EXISTS idx_strategy_genomes_generation generation TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_genomes
ADD INDEX IF NOT EXISTS idx_strategy_genomes_created created_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_metrics
ADD INDEX IF NOT EXISTS idx_strategy_metrics_hash strategy_hash TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_metrics
ADD INDEX IF NOT EXISTS idx_strategy_metrics_run run_id TYPE set(256) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_metrics
ADD INDEX IF NOT EXISTS idx_strategy_metrics_generation generation TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_metrics
ADD INDEX IF NOT EXISTS idx_strategy_metrics_created created_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_allocations
ADD INDEX IF NOT EXISTS idx_strategy_allocations_run run_id TYPE set(256) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_allocations
ADD INDEX IF NOT EXISTS idx_strategy_allocations_opt optimization_id TYPE set(1024) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_allocations
ADD INDEX IF NOT EXISTS idx_strategy_allocations_strategy strategy_id TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_allocations
ADD INDEX IF NOT EXISTS idx_strategy_allocations_weight weight TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_allocations
ADD INDEX IF NOT EXISTS idx_strategy_allocations_created created_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_health
ADD INDEX IF NOT EXISTS idx_strategy_health_run run_id TYPE set(256) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_health
ADD INDEX IF NOT EXISTS idx_strategy_health_strategy strategy_id TYPE set(10000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_health
ADD INDEX IF NOT EXISTS idx_strategy_health_status health_status TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_health
ADD INDEX IF NOT EXISTS idx_strategy_health_score decay_score TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.strategy_health
ADD INDEX IF NOT EXISTS idx_strategy_health_updated updated_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks
MODIFY TTL toDateTime(intDiv(event_time, 1000)) + INTERVAL 30 DAY`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks
ADD COLUMN IF NOT EXISTS instrument_id String AFTER symbol`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_nse
MODIFY TTL toDateTime(intDiv(event_time, 1000)) + INTERVAL 30 DAY`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_nse
ADD COLUMN IF NOT EXISTS instrument_id String AFTER symbol`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_nasdaq
MODIFY TTL toDateTime(intDiv(event_time, 1000)) + INTERVAL 30 DAY`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_nasdaq
ADD COLUMN IF NOT EXISTS instrument_id String AFTER symbol`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_other
MODIFY TTL toDateTime(intDiv(event_time, 1000)) + INTERVAL 30 DAY`, c.database),
		fmt.Sprintf(`ALTER TABLE IF EXISTS %s.ticks_other
ADD COLUMN IF NOT EXISTS instrument_id String AFTER symbol`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_definitions
ADD INDEX IF NOT EXISTS idx_factor_name factor_name TYPE set(100) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_definitions
ADD INDEX IF NOT EXISTS idx_enabled enabled TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_definitions
ADD INDEX IF NOT EXISTS idx_factor_updated_at updated_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_library_values
ADD INDEX IF NOT EXISTS idx_factor_name factor_name TYPE set(100) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_library_values
ADD INDEX IF NOT EXISTS idx_date date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_definitions
ADD INDEX IF NOT EXISTS idx_feature_name feature_name TYPE set(100) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_definitions
ADD INDEX IF NOT EXISTS idx_feature_enabled enabled TYPE set(8) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_definitions
ADD INDEX IF NOT EXISTS idx_feature_updated_at updated_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_name feature_name TYPE set(100) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_date date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_exchange exchange TYPE set(32) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_currency currency TYPE set(16) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_symbol symbol TYPE set(5000) GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_value feature_value TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD INDEX IF NOT EXISTS idx_feature_ts ts TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD PROJECTION IF NOT EXISTS feature_latest_projection
(
SELECT exchange, currency, symbol, date, feature_name, feature_value, ts
ORDER BY (feature_name, exchange, currency, date, feature_value, symbol)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD PROJECTION IF NOT EXISTS feature_timeseries_projection
(
SELECT symbol, date, feature_name, feature_value, ts, exchange, currency
ORDER BY (symbol, feature_name, exchange, currency, date, ts)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.feature_store
ADD PROJECTION IF NOT EXISTS feature_symbol_history_projection
(
SELECT symbol, feature_name, date, feature_value, exchange, currency, ts
ORDER BY (symbol, feature_name, date, exchange, currency, ts)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.factor_rank_snapshot
ADD PROJECTION IF NOT EXISTS backtest_projection
(
SELECT
date,
factor_rank,
forward_return_1d,
forward_return_5d,
forward_return_21d
ORDER BY (factor_name, date, factor_rank)
)`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.daily_candles
ADD INDEX IF NOT EXISTS idx_symbol symbol TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.daily_candles
ADD INDEX IF NOT EXISTS idx_date d TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.daily_returns
ADD INDEX IF NOT EXISTS idx_symbol symbol TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.daily_returns
ADD INDEX IF NOT EXISTS idx_date d TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.exchanges
ADD INDEX IF NOT EXISTS idx_exchange_id exchange_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.exchanges
ADD INDEX IF NOT EXISTS idx_exchange_mic mic TYPE set(256) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.exchanges
ADD INDEX IF NOT EXISTS idx_exchange_name name TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instruments
ADD INDEX IF NOT EXISTS idx_instruments_active active TYPE set(8) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instruments
ADD INDEX IF NOT EXISTS idx_instruments_exchange exchange TYPE set(64) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instruments
ADD INDEX IF NOT EXISTS idx_instruments_symbol symbol TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instruments
ADD INDEX IF NOT EXISTS idx_instruments_name name TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instruments
ADD INDEX IF NOT EXISTS idx_instruments_updated_at updated_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamentals
ADD INDEX IF NOT EXISTS idx_fundamentals_ticker ticker TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamentals
ADD INDEX IF NOT EXISTS idx_fundamentals_instrument_id instrument_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamentals
ADD INDEX IF NOT EXISTS idx_fundamentals_name name TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamentals
ADD INDEX IF NOT EXISTS idx_fundamentals_exchange exchange TYPE set(64) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.fundamentals
ADD INDEX IF NOT EXISTS idx_fundamentals_market_cap market_cap TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.financial_statements
ADD INDEX IF NOT EXISTS idx_financial_statements_instrument_id instrument_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.financial_statements
ADD INDEX IF NOT EXISTS idx_financial_statements_report_date report_date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.earnings
ADD INDEX IF NOT EXISTS idx_earnings_instrument_id instrument_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.earnings
ADD INDEX IF NOT EXISTS idx_earnings_updated_at updated_at TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.ratios
ADD INDEX IF NOT EXISTS idx_ratios_instrument_id instrument_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.ratios
ADD INDEX IF NOT EXISTS idx_ratios_date date TYPE minmax GRANULARITY 4`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_instrument_id instrument_id TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_exchange_ticker exchange_ticker TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_bloomberg bloomberg_ticker TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_cusip cusip TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_figi figi TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_isin isin TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_reuters reuters_ticker TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
		fmt.Sprintf(`ALTER TABLE %s.instrument_identifiers
ADD INDEX IF NOT EXISTS idx_identifier_sedol sedol TYPE tokenbf_v1(2048, 3, 0) GRANULARITY 1`, c.database),
	}
	for _, q := range optional {
		_ = c.exec(ctx, q, nil)
	}
	for _, tickTable := range []string{"ticks", "ticks_nse", "ticks_nasdaq", "ticks_other"} {
		if err := c.EnsureTickTable(ctx, tickTable); err != nil {
			return err
		}
		if err := c.ensureCandleViewsFromTicks(ctx, tickTable); err != nil {
			return err
		}
	}
	_ = c.setupKafkaTickPipelineFromEnv(ctx)
	return nil
}

func (c *ClickHouseRecordStore) migrateFeatureStoreOrderKeyIfEnabled(ctx context.Context) error {
	if !envBoolOrDefault("FEATURE_STORE_MIGRATE_SYMBOL_FIRST", false) {
		return nil
	}
	queryClient := NewClickHouseQueryClient(ClickHouseQueryClientConfig{
		Endpoint:            c.endpoint,
		Username:            c.username,
		Password:            c.password,
		RequestTimeout:      30 * time.Second,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	})
	checkQ := `SELECT sorting_key, partition_key
FROM system.tables
WHERE database = {database:String}
AND name = 'feature_store'
LIMIT 1
FORMAT JSONEachRow`
	rows, err := queryClient.QueryJSONEachRow(ctx, checkQ, map[string]string{
		"database": c.database,
	}, 1)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	sortingKey := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", rows[0]["sorting_key"])))
	partitionKey := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", rows[0]["partition_key"])))
	symbolIdx := strings.Index(sortingKey, "symbol")
	featureIdx := strings.Index(sortingKey, "feature_name")
	dateIdx := strings.Index(sortingKey, "date")
	sortingKeyOK := symbolIdx >= 0 && featureIdx > symbolIdx && dateIdx > featureIdx
	partitionKeyOK := strings.Contains(partitionKey, "toyyyymm(date)") && strings.Contains(partitionKey, "exchange")
	if sortingKeyOK && partitionKeyOK {
		return nil
	}

	tmpTable := "feature_store_symbol_key_tmp"
	backupTable := "feature_store_backup_" + time.Now().UTC().Format("20060102150405")

	dropTmpQ := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", c.database, tmpTable)
	if err := c.exec(ctx, dropTmpQ, nil); err != nil {
		return err
	}
	createTmpQ := fmt.Sprintf(`CREATE TABLE %s.%s (
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
date Date CODEC(Delta(2), ZSTD(3)),
feature_name LowCardinality(String),
feature_value Float64 CODEC(ZSTD(3)),
ts DateTime CODEC(Delta(4), ZSTD(3)),
ingested_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY (toYYYYMM(date), exchange)
ORDER BY (symbol, feature_name, date, exchange, currency)
SETTINGS index_granularity = 8192`, c.database, tmpTable)
	if err := c.exec(ctx, createTmpQ, nil); err != nil {
		return err
	}
	backfillQ := fmt.Sprintf(`INSERT INTO %s.%s
(exchange, currency, symbol, date, feature_name, feature_value, ts, ingested_at)
SELECT exchange, currency, symbol, date, feature_name, feature_value, ts, ingested_at
FROM %s.feature_store`, c.database, tmpTable, c.database)
	if err := c.exec(ctx, backfillQ, nil); err != nil {
		return err
	}
	swapQ := fmt.Sprintf(`RENAME TABLE
%s.feature_store TO %s.%s,
%s.%s TO %s.feature_store`, c.database, c.database, backupTable, c.database, tmpTable, c.database)
	return c.exec(ctx, swapQ, nil)
}

func (c *ClickHouseRecordStore) Save(ctx context.Context, record MarketDataRecord) error {
	if record.Fetched.IsZero() {
		record.Fetched = time.Now().UTC()
	}

	exchange, currency, symbol := normalizeRecordDimensions(record)
	payloadValue := map[string]any{}
	if len(record.Payload) > 0 {
		var decoded any
		if err := json.Unmarshal(record.Payload, &decoded); err == nil {
			if obj, ok := decoded.(map[string]any); ok && obj != nil {
				payloadValue = obj
			} else {
				// ClickHouse JSON column expects object-like payloads in this table.
				payloadValue = map[string]any{"_value": decoded}
			}
		} else {
			payloadValue = map[string]any{"_raw": string(record.Payload)}
		}
	}
	row := map[string]any{
		"provider":     record.Provider,
		"category":     record.Category,
		"endpoint":     record.Endpoint,
		"exchange":     exchange,
		"currency":     currency,
		"symbol":       symbol,
		"payload":      payloadValue,
		"payload_hash": hashPayload(record.Payload),
		"fetched_at":   record.Fetched.UTC().Format("2006-01-02 15:04:05"),
		"updated_at":   time.Now().UTC().Format("2006-01-02 15:04:05"),
	}

	b, err := json.Marshal(row)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.database, c.restTable)
	return c.exec(ctx, query, append(b, '\n'))
}

func (c *ClickHouseRecordStore) SaveTick(ctx context.Context, table string, tick ClickHouseTick) error {
	tick.Symbol = strings.ToUpper(strings.TrimSpace(tick.Symbol))
	tick.InstrumentID = strings.TrimSpace(tick.InstrumentID)
	if tick.InstrumentID == "" {
		tick.InstrumentID = tick.Symbol
	}
	tick.Exchange = strings.ToUpper(strings.TrimSpace(tick.Exchange))
	tick.Source = strings.ToLower(strings.TrimSpace(tick.Source))
	tick.Currency = strings.ToUpper(strings.TrimSpace(tick.Currency))
	if tick.Exchange == "" {
		tick.Exchange = defaultExchangeFromSource(tick.Source)
	}
	if tick.Currency == "" {
		tick.Currency = defaultCurrencyFromSource(tick.Source)
	}
	if !isFiniteFloat64(tick.Price) || tick.Price < 0 {
		tick.Price = 0
	}
	if !isFiniteFloat64(tick.Size) || tick.Size < 0 {
		tick.Size = 0
	}
	if !isFiniteFloat64(tick.BidSize) || tick.BidSize < 0 {
		tick.BidSize = 0
	}
	if !isFiniteFloat64(tick.AskSize) || tick.AskSize < 0 {
		tick.AskSize = 0
	}
	// Keep bid/ask finite and positive to prevent legacy MV avgIf(...)->NaN->Decimal overflow.
	if !isFiniteFloat64(tick.Bid) || tick.Bid <= 0 {
		if tick.Price > 0 {
			tick.Bid = tick.Price
		} else {
			tick.Bid = 0
		}
	}
	if !isFiniteFloat64(tick.Ask) || tick.Ask <= 0 {
		if tick.Bid > 0 {
			tick.Ask = tick.Bid
		} else if tick.Price > 0 {
			tick.Ask = tick.Price
		} else {
			tick.Ask = 0
		}
	}
	table = resolveTickTable(table, tick.Exchange)
	if err := c.ensureTickTableOnce(ctx, table); err != nil {
		if isClickHouseAuthError(err) || isTickInitCooldownError(err) {
			return nil
		}
		return err
	}
	b, err := json.Marshal(tick)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.database, table)
	if err := c.exec(ctx, query, append(b, '\n')); err != nil {
		if isLegacyBidAskMVDecimalOverflow(err) {
			if healErr := c.ensureCandleViewsFromTicks(ctx, table); healErr == nil {
				if retryErr := c.exec(ctx, query, append(b, '\n')); retryErr == nil {
					return nil
				}
			}
		}
		if isClickHouseAuthError(err) {
			return nil
		}
		return err
	}
	return nil
}

func resolveTickTable(table, exchange string) string {
	t := strings.TrimSpace(table)
	if t != "" && !strings.EqualFold(t, "auto") {
		return t
	}
	if !envBoolOrDefault("CLICKHOUSE_TICKS_SPLIT_BY_EXCHANGE", false) && !strings.EqualFold(t, "auto") {
		return "ticks"
	}
	return tickTableForExchange(exchange)
}

func tickTableForExchange(exchange string) string {
	ex := strings.ToUpper(strings.TrimSpace(exchange))
	switch ex {
	case "NSE", "BSE":
		return "ticks_nse"
	case "NASDAQ", "NYSE", "AMEX", "ARCA":
		return "ticks_nasdaq"
	default:
		if ex == "" {
			return "ticks_other"
		}
		return "ticks_" + sanitizeTableSuffix(strings.ToLower(ex))
	}
}

func sanitizeTableSuffix(raw string) string {
	if raw == "" {
		return "other"
	}
	var b strings.Builder
	for _, ch := range raw {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteRune(ch)
			continue
		}
		b.WriteByte('_')
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "other"
	}
	return out
}

func defaultExchangeFromSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "finnhub", "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func defaultCurrencyFromSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "INR"
	case "finnhub", "alpaca", "nasdaq", "sec", "economic":
		return "USD"
	default:
		return ""
	}
}

func defaultCurrencyFromExchange(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "NSE", "BSE":
		return "INR"
	case "NASDAQ", "NYSE", "ARCA", "AMEX":
		return "USD"
	default:
		return ""
	}
}

func normalizeRecordDimensions(record MarketDataRecord) (string, string, string) {
	rawSymbol := strings.TrimSpace(record.Symbol)
	exchange := ""
	symbol := strings.ToUpper(rawSymbol)
	if idx := strings.Index(rawSymbol, ":"); idx > 0 && idx < len(rawSymbol)-1 {
		exchange = strings.ToUpper(strings.TrimSpace(rawSymbol[:idx]))
		symbol = strings.ToUpper(strings.TrimSpace(rawSymbol[idx+1:]))
	}
	currency := ""
	if len(record.Payload) > 0 {
		var payload map[string]any
		if err := json.Unmarshal(record.Payload, &payload); err == nil {
			if exchange == "" {
				if v, ok := payload["exchange"].(string); ok {
					exchange = strings.ToUpper(strings.TrimSpace(v))
				}
			}
			if v, ok := payload["currency"].(string); ok {
				currency = strings.ToUpper(strings.TrimSpace(v))
			}
		}
	}
	if exchange == "" {
		exchange = defaultExchangeFromSource(record.Provider)
	}
	if currency == "" {
		currency = defaultCurrencyFromExchange(exchange)
	}
	if currency == "" {
		currency = defaultCurrencyFromSource(record.Provider)
	}
	return exchange, currency, symbol
}

func (c *ClickHouseRecordStore) ensureTickTableOnce(ctx context.Context, table string) error {
	if untilAny, ok := c.tickInitBlockedUntil.Load(table); ok {
		if untilMs, okMs := untilAny.(int64); okMs && untilMs > 0 {
			nowMs := time.Now().UTC().UnixMilli()
			if nowMs < untilMs {
				return &tickInitCooldownError{Table: table, UntilUnixMs: untilMs}
			}
			c.tickInitBlockedUntil.Delete(table)
		}
	}
	if _, ok := c.tickReady.Load(table); ok {
		return nil
	}

	lockAny, _ := c.tickInit.LoadOrStore(table, &sync.Mutex{})
	tableLock := lockAny.(*sync.Mutex)
	tableLock.Lock()
	defer tableLock.Unlock()

	if _, ok := c.tickReady.Load(table); ok {
		return nil
	}

	if err := c.EnsureTickTable(ctx, table); err != nil {
		if isClickHouseAuthError(err) {
			c.tickInitBlockedUntil.Store(table, time.Now().UTC().Add(5*time.Minute).UnixMilli())
		}
		return err
	}

	c.tickReady.Store(table, struct{}{})
	return nil
}

func (c *ClickHouseRecordStore) EnsureTickTable(ctx context.Context, table string) error {
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
instrument_id String,
symbol String,
exchange LowCardinality(String),
source LowCardinality(String),
currency LowCardinality(String),
event_type String,
event_time Int64,
ingest_time Int64,
sequence Int64,
price Float64,
size Float64,
bid Float64,
ask Float64,
bid_size Float64,
ask_size Float64,
quality String
) ENGINE = MergeTree
PARTITION BY toDate(toDateTime(intDiv(event_time, 1000)))
ORDER BY (exchange, symbol, event_time, sequence)
TTL toDateTime(intDiv(event_time, 1000)) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192`, c.database, table)
	if err := c.exec(ctx, query, nil); err != nil {
		return err
	}
	alters := []string{
		fmt.Sprintf(`ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS instrument_id String AFTER symbol`, c.database, table),
		fmt.Sprintf(`ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS bid_size Float64 AFTER ask`, c.database, table),
		fmt.Sprintf(`ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS ask_size Float64 AFTER bid_size`, c.database, table),
	}
	for _, alter := range alters {
		if err := c.exec(ctx, alter, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClickHouseRecordStore) ensureCandleViewsFromTicks(ctx context.Context, tickTable string) error {
	sourceTable := strings.TrimSpace(tickTable)
	if sourceTable == "" {
		return nil
	}
	suffix := sanitizeTableSuffix(strings.ToLower(sourceTable))
	dropIntraday := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_intraday_candles_1m", c.database, suffix)
	if err := c.exec(ctx, dropIntraday, nil); err != nil {
		return err
	}
	mvIntraday := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_intraday_candles_1m
TO %s.intraday_candles AS
SELECT
	if(lengthUTF8(trim(BOTH ' ' FROM instrument_id)) = 0, symbol, instrument_id) AS instrument_id,
	exchange,
	currency,
	symbol,
	toStartOfMinute(toDateTime(intDiv(event_time, 1000))) AS bar_time,
	'1m' AS interval,
	toDecimal64(argMin(price, event_time), 6) AS open,
	toDecimal64(max(price), 6) AS high,
	toDecimal64(min(price), 6) AS low,
	toDecimal64(argMax(price, event_time), 6) AS close,
	toUInt64(sumIf(size, size > 0)) AS volume,
	toUInt32(count()) AS trades_count,
	toDecimal64(avgIf(price, price > 0), 6) AS vwap,
	if(
		isFinite(avgIf(bid, bid > 0)),
		toDecimal64(avgIf(bid, bid > 0), 6),
		CAST(NULL, 'Nullable(Decimal(18,6))')
	) AS bid,
	if(
		isFinite(avgIf(ask, ask > 0)),
		toDecimal64(avgIf(ask, ask > 0), 6),
		CAST(NULL, 'Nullable(Decimal(18,6))')
	) AS ask,
	now() AS ingested_at
FROM %s.%s
WHERE price > 0
GROUP BY instrument_id, exchange, currency, symbol, bar_time`, c.database, suffix, c.database, c.database, sourceTable)
	if err := c.exec(ctx, mvIntraday, nil); err != nil {
		return err
	}
	dropDaily := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_daily_candles", c.database, suffix)
	if err := c.exec(ctx, dropDaily, nil); err != nil {
		return err
	}
	mvDaily := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_daily_candles
TO %s.daily_candles AS
SELECT
	if(lengthUTF8(trim(BOTH ' ' FROM instrument_id)) = 0, symbol, instrument_id) AS instrument_id,
	exchange,
	currency,
	symbol,
	toDate(toDateTime(intDiv(event_time, 1000))) AS d,
	toDecimal64(argMin(price, event_time), 6) AS open,
	toDecimal64(max(price), 6) AS high,
	toDecimal64(min(price), 6) AS low,
	toDecimal64(argMax(price, event_time), 6) AS close_price,
	CAST(NULL, 'Nullable(Decimal(18,6))') AS adjusted_close,
	toUInt64(sumIf(size, size > 0)) AS volume,
	toUInt32(count()) AS trades_count,
	toDecimal64(avgIf(price, price > 0), 6) AS vwap,
	now() AS ingested_at
FROM %s.%s
WHERE price > 0
GROUP BY instrument_id, exchange, currency, symbol, d`, c.database, suffix, c.database, c.database, sourceTable)
	return c.exec(ctx, mvDaily, nil)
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
	if strings.TrimSpace(c.username) != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	if isGzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	q := req.URL.Query()
	q.Set("query", query)
	q.Set("allow_experimental_json_type", "1")
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		bodyText := strings.TrimSpace(string(body))
		const maxBodyLen = 2048
		if len(bodyText) > maxBodyLen {
			bodyText = bodyText[:maxBodyLen]
		}
		return &clickHouseHTTPError{StatusCode: resp.StatusCode, Query: query, Body: bodyText}
	}
	return nil
}

func (c *ClickHouseRecordStore) Close() error { return nil }

func (c *ClickHouseRecordStore) createRestTable(ctx context.Context) error {
	jsonDDL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
provider String CODEC(ZSTD(3)),
category String CODEC(ZSTD(3)),
endpoint String CODEC(ZSTD(3)),
exchange LowCardinality(String) CODEC(ZSTD(3)),
currency LowCardinality(String) CODEC(ZSTD(3)),
symbol String CODEC(ZSTD(3)),
payload JSON,
payload_hash String CODEC(ZSTD(3)),
fetched_at DateTime CODEC(Delta(4), ZSTD(3)),
updated_at DateTime CODEC(Delta(4), ZSTD(3))
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (provider, category, endpoint, exchange, symbol)
SETTINGS index_granularity = 8192`, c.database, c.restTable)
	if err := c.exec(ctx, jsonDDL, nil); err != nil {
		return err
	}
	alterExchange := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS exchange LowCardinality(String) AFTER endpoint", c.database, c.restTable)
	if err := c.exec(ctx, alterExchange, nil); err != nil {
		return err
	}
	alterCurrency := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS currency LowCardinality(String) AFTER exchange", c.database, c.restTable)
	if err := c.exec(ctx, alterCurrency, nil); err != nil {
		return err
	}
	alterUpdatedAt := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS updated_at DateTime AFTER fetched_at", c.database, c.restTable)
	if err := c.exec(ctx, alterUpdatedAt, nil); err != nil {
		return err
	}
	// Best-effort schema alignment for existing deployments that may still have legacy String types.
	optional := []string{
		fmt.Sprintf("ALTER TABLE %s.%s MODIFY COLUMN payload JSON", c.database, c.restTable),
		fmt.Sprintf("ALTER TABLE %s.%s MODIFY COLUMN fetched_at DateTime", c.database, c.restTable),
		fmt.Sprintf("ALTER TABLE %s.%s MODIFY COLUMN updated_at DateTime", c.database, c.restTable),
	}
	for _, q := range optional {
		_ = c.exec(ctx, q, nil)
	}
	return nil
}

func (c *ClickHouseRecordStore) FetchFundamentalsProfile(ctx context.Context, symbol string) (map[string]any, bool, error) {
	if c == nil {
		return nil, false, fmt.Errorf("clickhouse store is not configured")
	}
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, fmt.Errorf("symbol is required")
	}
	queryClient := NewClickHouseQueryClient(ClickHouseQueryClientConfig{
		Endpoint:       c.endpoint,
		Username:       c.username,
		Password:       c.password,
		RequestTimeout: 10 * time.Second,
	})
	query := fmt.Sprintf(`SELECT
instrument_id,
name,
ticker,
country,
currency,
exchange,
sector,
toString(ipo_date) AS ipo_date,
logo,
phone,
website,
shares_outstanding,
market_cap,
profile,
updated_at
FROM %s.fundamentals
WHERE
upper(ticker) = upper({symbol:String})
OR upper(instrument_id) = upper({symbol:String})
OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String})
ORDER BY updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, c.database)

	rows, err := queryClient.QueryJSONEachRow(ctx, query, map[string]string{
		"symbol": symbol,
	}, 1)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	row := rows[0]
	out := map[string]any{
		"instrument_id":      fmt.Sprintf("%v", row["instrument_id"]),
		"name":               fmt.Sprintf("%v", row["name"]),
		"ticker":             fmt.Sprintf("%v", row["ticker"]),
		"country":            fmt.Sprintf("%v", row["country"]),
		"currency":           fmt.Sprintf("%v", row["currency"]),
		"exchange":           fmt.Sprintf("%v", row["exchange"]),
		"sector":             fmt.Sprintf("%v", row["sector"]),
		"ipo_date":           fmt.Sprintf("%v", row["ipo_date"]),
		"logo":               fmt.Sprintf("%v", row["logo"]),
		"phone":              fmt.Sprintf("%v", row["phone"]),
		"website":            fmt.Sprintf("%v", row["website"]),
		"shares_outstanding": row["shares_outstanding"],
		"market_cap":         row["market_cap"],
		"profile":            row["profile"],
		"updated_at":         fmt.Sprintf("%v", row["updated_at"]),
	}
	return out, true, nil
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

func envBoolOrDefault(key string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if raw == "" {
		return fallback
	}
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

type clickHouseHTTPError struct {
	StatusCode int
	Query      string
	Body       string
}

func (e *clickHouseHTTPError) Error() string {
	if strings.TrimSpace(e.Body) == "" {
		return fmt.Sprintf("clickhouse request failed status=%d query=%s", e.StatusCode, e.Query)
	}
	return fmt.Sprintf("clickhouse request failed status=%d query=%s body=%s", e.StatusCode, e.Query, e.Body)
}

func isClickHouseAuthError(err error) bool {
	var httpErr *clickHouseHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden
	}
	return false
}

func isFiniteFloat64(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func isLegacyBidAskMVDecimalOverflow(err error) bool {
	var httpErr *clickHouseHTTPError
	if !errors.As(err, &httpErr) {
		return false
	}
	body := strings.ToLower(strings.TrimSpace(httpErr.Body))
	if body == "" {
		return false
	}
	return strings.Contains(body, "decimal convert overflow") &&
		strings.Contains(body, "cannot convert infinity or nan to decimal") &&
		strings.Contains(body, "avgif(__table1.bid")
}

type tickInitCooldownError struct {
	Table       string
	UntilUnixMs int64
}

func (e *tickInitCooldownError) Error() string {
	if e == nil {
		return "clickhouse tick init cooldown active"
	}
	return fmt.Sprintf("clickhouse tick init cooldown active table=%s until=%s", strings.TrimSpace(e.Table), time.UnixMilli(e.UntilUnixMs).UTC().Format(time.RFC3339))
}

func isTickInitCooldownError(err error) bool {
	var cdErr *tickInitCooldownError
	return errors.As(err, &cdErr)
}

func (c *ClickHouseRecordStore) setupKafkaTickPipelineFromEnv(ctx context.Context) error {
	brokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if brokers == "" {
		return nil
	}
	topicPrefix := strings.TrimSpace(os.Getenv("KAFKA_TOPIC_PREFIX"))
	if topicPrefix == "" {
		topicPrefix = "market"
	}
	topic := strings.TrimSpace(os.Getenv("KAFKA_TICKS_TOPIC"))
	if topic == "" {
		topic = topicPrefix + ".ticks"
	}
	targetTable := strings.TrimSpace(os.Getenv("CLICKHOUSE_TICKS_TABLE"))
	if targetTable == "" {
		if envBoolOrDefault("CLICKHOUSE_TICKS_SPLIT_BY_EXCHANGE", false) {
			targetTable = "auto"
		} else {
			targetTable = "ticks"
		}
	}
	kafkaTable := strings.TrimSpace(os.Getenv("CLICKHOUSE_KAFKA_TICKS_TABLE"))
	if kafkaTable == "" {
		kafkaTable = "ticks_kafka"
	}
	consumerGroup := strings.TrimSpace(os.Getenv("CLICKHOUSE_KAFKA_GROUP"))
	if consumerGroup == "" {
		consumerGroup = "marketlens_clickhouse_ticks"
	}

	createKafkaTable := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
instrument_id String,
symbol String,
exchange String,
source String,
currency String,
event_type String,
event_time Int64,
ingest_time Int64,
sequence Int64,
price Float64,
size Float64,
bid Float64,
ask Float64,
bid_size Float64,
ask_size Float64,
quality String
) ENGINE = Kafka
SETTINGS
 kafka_broker_list = '%s',
 kafka_topic_list = '%s',
 kafka_group_name = '%s',
 kafka_format = 'JSONEachRow',
 kafka_num_consumers = 1,
 kafka_handle_error_mode = 'stream'`, c.database, kafkaTable, brokers, topic, consumerGroup)
	if err := c.exec(ctx, createKafkaTable, nil); err != nil {
		return err
	}
	alterKafkaInstrumentID := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS instrument_id String FIRST", c.database, kafkaTable)
	if err := c.exec(ctx, alterKafkaInstrumentID, nil); err != nil {
		return err
	}
	alterKafkaExchange := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS exchange String AFTER symbol", c.database, kafkaTable)
	if err := c.exec(ctx, alterKafkaExchange, nil); err != nil {
		return err
	}
	alterKafka := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS currency String AFTER source", c.database, kafkaTable)
	if err := c.exec(ctx, alterKafka, nil); err != nil {
		return err
	}
	alterKafkaBidSize := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS bid_size Float64 AFTER ask", c.database, kafkaTable)
	if err := c.exec(ctx, alterKafkaBidSize, nil); err != nil {
		return err
	}
	alterKafkaAskSize := fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS ask_size Float64 AFTER bid_size", c.database, kafkaTable)
	if err := c.exec(ctx, alterKafkaAskSize, nil); err != nil {
		return err
	}

	if strings.EqualFold(strings.TrimSpace(targetTable), "auto") {
		nseTable := tickTableForExchange("NSE")
		nasdaqTable := tickTableForExchange("NASDAQ")
		otherTable := "ticks_other"
		for _, tbl := range []string{nseTable, nasdaqTable, otherTable} {
			if err := c.EnsureTickTable(ctx, tbl); err != nil {
				return err
			}
		}
		mvNSE := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_%s
TO %s.%s AS
SELECT
instrument_id, symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, bid_size, ask_size, quality
FROM %s.%s
WHERE upperUTF8(exchange) IN ('NSE', 'BSE', 'XNSE', 'XBOM')`, c.database, kafkaTable, nseTable, c.database, nseTable, c.database, kafkaTable)
		dropMvNSE := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_%s", c.database, kafkaTable, nseTable)
		if err := c.exec(ctx, dropMvNSE, nil); err != nil {
			return err
		}
		if err := c.exec(ctx, mvNSE, nil); err != nil {
			return err
		}
		if err := c.ensureCandleViewsFromTicks(ctx, nseTable); err != nil {
			return err
		}
		mvUS := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_%s
TO %s.%s AS
SELECT
instrument_id, symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, bid_size, ask_size, quality
FROM %s.%s
WHERE upperUTF8(exchange) IN ('NASDAQ', 'NYSE', 'AMEX', 'ARCA', 'XNAS', 'XNYS', 'XASE', 'ARCX')`, c.database, kafkaTable, nasdaqTable, c.database, nasdaqTable, c.database, kafkaTable)
		dropMvUS := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_%s", c.database, kafkaTable, nasdaqTable)
		if err := c.exec(ctx, dropMvUS, nil); err != nil {
			return err
		}
		if err := c.exec(ctx, mvUS, nil); err != nil {
			return err
		}
		if err := c.ensureCandleViewsFromTicks(ctx, nasdaqTable); err != nil {
			return err
		}
		mvOther := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_%s
TO %s.%s AS
SELECT
instrument_id, symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, bid_size, ask_size, quality
FROM %s.%s
WHERE upperUTF8(exchange) NOT IN ('NSE', 'BSE', 'XNSE', 'XBOM', 'NASDAQ', 'NYSE', 'AMEX', 'ARCA', 'XNAS', 'XNYS', 'XASE', 'ARCX')`, c.database, kafkaTable, otherTable, c.database, otherTable, c.database, kafkaTable)
		dropMvOther := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_%s", c.database, kafkaTable, otherTable)
		if err := c.exec(ctx, dropMvOther, nil); err != nil {
			return err
		}
		if err := c.exec(ctx, mvOther, nil); err != nil {
			return err
		}
		return c.ensureCandleViewsFromTicks(ctx, otherTable)
	}

	if err := c.EnsureTickTable(ctx, targetTable); err != nil {
		return err
	}
	createMV := fmt.Sprintf(`CREATE MATERIALIZED VIEW IF NOT EXISTS %s.mv_%s_to_%s
TO %s.%s AS
SELECT
instrument_id,
symbol,
exchange,
source,
currency,
event_type,
event_time,
ingest_time,
sequence,
price,
size,
bid,
ask,
bid_size,
ask_size,
quality
FROM %s.%s`, c.database, kafkaTable, targetTable, c.database, targetTable, c.database, kafkaTable)
	dropMv := fmt.Sprintf("DROP TABLE IF EXISTS %s.mv_%s_to_%s", c.database, kafkaTable, targetTable)
	if err := c.exec(ctx, dropMv, nil); err != nil {
		return err
	}
	if err := c.exec(ctx, createMV, nil); err != nil {
		return err
	}
	return c.ensureCandleViewsFromTicks(ctx, targetTable)
}

