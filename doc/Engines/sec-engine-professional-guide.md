# SEC Fundamentals Engine Professional Guide

## 1. Scope and Objectives
This document specifies the in-house SEC fundamentals engine in `MarketLens`.

Primary objectives:
- remove third-party dependency for fundamentals endpoints
- ingest SEC filings/facts with production-safe request handling
- compute institutional-style ratios and TTM metrics
- persist normalized payloads to Redis, PostgreSQL, and ClickHouse
- expose an API surface equivalent to key fundamentals endpoints

Primary implementation:
- [sec_engine.go](c:\MarketLens\data\engines\sec\sec_engine.go)
- [daily_fundamental_ingestor.go](c:\MarketLens\data\engines\sec\daily_fundamental_ingestor.go)
- [sec_routes.go](c:\MarketLens\api\routes\sec_routes.go)
- [ws_control.go](c:\MarketLens\api\routes\ws_control.go)
- [redis_stream.go](c:\MarketLens\data\streaming\redis_stream.go)
- [router.go](c:\MarketLens\api\routes\router.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)

## 2. End-to-End Pipeline
```text
SEC company_tickers.json
        |
        v
Ticker -> CIK Resolver
        |
        +-----------------------------+
        |                             |
        v                             v
submissions/CIKxxxx.json      api/xbrl/companyfacts/CIKxxxx.json
        |                             |
        v                             v
Company Metadata Parser       XBRL Facts Parser
        |                             |
        +-------------+---------------+
                      |
                      v
      Metrics + Financial Statement Builder
                      |
                      v
      Schema Envelope (version/source/ingest_time)
                      |
                      v
      RecordStore (Redis + PostgreSQL + ClickHouse)
                      |
                      v
               SEC REST API Layer
```

## 3. Data Sources
### 3.1 Ticker/CIK map
- `GET /files/company_tickers.json`
- used by `resolveCIK` to map symbol -> zero-padded CIK

### 3.2 Company profile and filing history
- `GET /submissions/CIK{CIK}.json`
- used by `FetchCompanyProfile` for:
- company name
- industry/sector-like fields
- exchange
- website
- IPO-period derivation from earliest `S-1`, `S-1/A`, `F-1`, `F-1/A`, `424B4` filing date

### 3.3 Financial facts (XBRL)
- `GET /api/xbrl/companyfacts/CIK{CIK}.json`
- used by:
- `FetchFinancialsReported`
- `FetchStockMetric`
- `FetchBasicFinancials`

## 4. Production Controls
### 4.1 Rate limiting
- request pacing via `time.NewTicker(120 * time.Millisecond)` in engine initialization
- ticker channel is consumed by `getJSON`
- enforces SEC-safe request cadence

### 4.2 Retry policy
- up to 3 attempts
- retries on `429`, `503`, and other `5xx`
- 1-second context-aware backoff between retries

### 4.3 Payload schema envelope
All major SEC responses include:
- `schema_version`
- `source`
- `provider`
- `ingest_time`

### 4.4 SEC facts cache
- Redis cache key versioning:
- `sec:facts:v2:CIK<CIK>`
- payload is gzip-compressed JSON (memory optimized)
- default TTL: 12 hours (`SEC_FACTS_CACHE_TTL_SECONDS`)

### 4.5 Timeseries reprocessing guard
- before writing fundamentals timeseries, engine checks marker:
- `sec:facts_processed:v2:<SYMBOL>`
- if present, skips re-insert for the TTL window

## 5. API Surface
Registered SEC endpoints:
- `/v1/sec/financials-reported`
- `/v1/sec/metric`
- `/v1/sec/company-profile`
- `/v1/sec/basic-financials`
- `/v1/sec/fundamentals/timeseries`
- `/v1/sec/insider-transactions`
- `/v1/sec/insider-sentiment`
- `/v1/sec/filings` (GET)
- `/v1/sec/stocks/screener`
- `/v1/sec/universe/load/start` (POST)
- `/v1/sec/universe/load/stop` (POST)
- `/v1/sec/universe/load/status` (GET)

### 5.1 Financial statements
- Engine method: `FetchFinancialsReported`
- Output includes statement buckets:
- `report.bs` (balance sheet)
- `report.ic` (income statement)
- `report.cf` (cash flow)
Sample response:
```json
{
  "schema_version": 1,
  "source": "sec",
  "provider": "sec",
  "currency": "USD",
  "ingest_time": "2026-03-08T10:22:11.123456789Z",
  "cik": "0000320193",
  "symbol": "AAPL",
  "data": [
    {
      "symbol": "AAPL",
      "cik": "0000320193",
      "form": "10-Q",
      "endDate": "2025-12-28",
      "report": {
        "bs": [
          {"concept":"Assets","label":"Assets","unit":"USD","value":352583000000,"form":"10-Q","endDate":"2025-12-28"}
        ],
        "ic": [
          {"concept":"Revenues","label":"Revenues","unit":"USD","value":124300000000,"form":"10-Q","endDate":"2025-12-28"},
          {"concept":"NetIncomeLoss","label":"Net Income (Loss)","unit":"USD","value":34900000000,"form":"10-Q","endDate":"2025-12-28"}
        ],
        "cf": [
          {"concept":"NetCashProvidedByUsedInOperatingActivities","label":"Net Cash from Operating Activities","unit":"USD","value":36500000000,"form":"10-Q","endDate":"2025-12-28"}
        ]
      }
    }
  ]
}
```

### 5.2 Company profile
- Engine method: `FetchCompanyProfile`
- Output includes:
- `name`, `finnhubIndustry`, `gsector`, `exchange`, `weburl`, `cik`
- `sharesOutstanding`
- `ipoDate` (derived from filing history)
- `logo` (derived from website domain as `https://logo.clearbit.com/<domain>`)
- `marketCapitalization` computed as `sharesOutstanding * latestPrice` when latest trade is available in Redis latest-price cache; otherwise `null`
Sample response:
```json
{
  "schema_version": 1,
  "source": "sec",
  "provider": "sec",
  "currency": "USD",
  "ingest_time": "2026-03-08T10:22:11.123456789Z",
  "ticker": "AAPL",
  "name": "Apple Inc.",
  "finnhubIndustry": "Electronic Computers",
  "gsector": "Large accelerated filer",
  "exchange": "Nasdaq",
  "sharesOutstanding": 15123000000,
  "marketCapitalization": 2989257150000,
  "weburl": "https://www.apple.com",
  "logo": "https://logo.clearbit.com/apple.com",
  "ipoDate": "1980-12-12",
  "cik": "0000320193"
}
```

### 5.3 Metrics
- Engine method: `FetchStockMetric`
- Output includes:
- `revenueTTM`, `netIncomeTTM`, `epsTTM`
- `totalAssets`, `totalLiabilities`, `totalEquity`
- `debtToEquity`, `bookValuePerShareAnnual`, `sharesOutstanding`
- `roeTTM` and `roeTTMPercent`
Sample response:
```json
{
  "schema_version": 1,
  "source": "sec",
  "provider": "sec",
  "currency": "USD",
  "ingest_time": "2026-03-08T10:22:11.123456789Z",
  "symbol": "AAPL",
  "metric": {
    "revenueTTM": 395321000000,
    "netIncomeTTM": 100145000000,
    "totalAssets": 352583000000,
    "totalLiabilities": 289741000000,
    "totalEquity": 62842000000,
    "roeTTM": 1.5936,
    "roeTTMPercent": 159.36,
    "debtToEquity": 4.6112,
    "epsTTM": 6.58,
    "revenueLatest": 124300000000,
    "netIncomeLatest": 34900000000,
    "epsLatest": 2.30,
    "bookValuePerShareAnnual": 4.16,
    "sharesOutstanding": 15123000000
  }
}
```

### 5.4 Basic financials
- Engine method: `FetchBasicFinancials`
- Output includes:
- `netMargin`, `assetTurnover`, `equityMultiplier`
- `debtToEquity`, `roeTTM`, `roeTTMPercent`
Sample response:
```json
{
  "schema_version": 1,
  "source": "sec",
  "provider": "sec",
  "currency": "USD",
  "ingest_time": "2026-03-08T10:22:11.123456789Z",
  "symbol": "AAPL",
  "metric": {
    "netMargin": 0.2533,
    "assetTurnover": 1.1212,
    "equityMultiplier": 5.6113,
    "debtToEquity": 4.6112,
    "roeTTM": 1.5936,
    "roeTTMPercent": 159.36,
    "revenueTTM": 395321000000,
    "netIncomeTTM": 100145000000
  }
}
```

### 5.5 Fundamentals time series
- Engine method: `FetchFundamentalTimeseries`
- Query params:
- `symbol` (required)
- `concept` (required, example `Revenues`, `NetIncomeLoss`, `EarningsPerShareBasic`)
- `limit` (optional, default `40`, max `1000`)
- Response shape:
- `symbol`, `concept`, `series[]`
- each point includes:
- `date`, `value`, `fiscalYear`, `fiscalPeriod`, `filedDate`, `unit`
Sample response:
```json
{
  "symbol": "AAPL",
  "concept": "Revenues",
  "series": [
    {"date":"2024-12-28","value":124300000000,"fiscalYear":2025,"fiscalPeriod":"Q1","filedDate":"2025-01-31","unit":"USD"},
    {"date":"2024-09-28","value":94930000000,"fiscalYear":2024,"fiscalPeriod":"Q4","filedDate":"2024-11-01","unit":"USD"},
    {"date":"2024-06-29","value":85780000000,"fiscalYear":2024,"fiscalPeriod":"Q3","filedDate":"2024-08-02","unit":"USD"}
  ]
}
```

### 5.6 Factor screener
- Engine method: `ScreenFactors`
- Endpoint: `/v1/sec/stocks/screener`
- supported filters:
- `roe_gte`
- `debt_to_equity_lte` (primary)
- `debt_ratio_lte` (backward-compatible alias mapped to `debt_to_equity_lte`)
- `pe_gte`
- `pb_lte`
- `roa_gte`
- `limit` (default `100`, max `1000`)
Sample response:
```json
{
  "count": 2,
  "data": [
    {
      "symbol": "AAPL",
      "as_of_date": "2025-01-31",
      "shares_outstanding": 15123000000,
      "revenue": 395321000000,
      "net_income": 100145000000,
      "assets": 352583000000,
      "liabilities": 289741000000,
      "equity": 62842000000,
      "eps": 6.58,
      "book_value_per_share": 4.16,
      "price": 198.33,
      "market_cap": 2989257150000,
      "pe": 30.14,
      "pb": 47.66,
      "roe": 1.5936,
      "roa": 0.2840,
      "debt_to_equity": 4.6112,
      "revenue_growth": 0.061,
      "eps_growth": 0.082,
      "profit_margin": 0.2533,
      "asset_turnover": 1.1212
    },
    {
      "symbol": "MSFT",
      "as_of_date": "2025-01-30",
      "shares_outstanding": 7420000000,
      "revenue": 254120000000,
      "net_income": 91700000000,
      "assets": 478200000000,
      "liabilities": 162900000000,
      "equity": 315300000000,
      "eps": 11.77,
      "book_value_per_share": 32.23,
      "price": 416.75,
      "market_cap": 3095000000000,
      "pe": 35.42,
      "pb": 12.93,
      "roe": 0.412,
      "roa": 0.186,
      "debt_to_equity": 0.48,
      "revenue_growth": 0.153,
      "eps_growth": 0.177,
      "profit_margin": 0.361,
      "asset_turnover": 0.516
    }
  ]
}
```

### 5.7 Insider transactions (SEC Form 4)
- Engine method: `FetchInsiderTransactions`
- Endpoint: `/v1/sec/insider-transactions`
- Query params:
- `symbol` (required)
- `from` (optional `YYYY-MM-DD`)
- `to` (optional `YYYY-MM-DD`)
Sample response:
```json
{
  "symbol": "AAPL",
  "data": [
    {
      "symbol": "AAPL",
      "insider": "Timothy D. Cook",
      "transactionType": "Buy",
      "shares": 50000,
      "price": 185.2,
      "date": "2026-03-01",
      "ownershipType": "Direct",
      "form": "4",
      "transactionCode": "P",
      "securityTitle": "Common Stock",
      "filedDate": "2026-03-02",
      "source": "sec"
    }
  ]
}
```

### 5.8 Insider sentiment
- Engine method: `FetchInsiderSentiment`
- Endpoint: `/v1/sec/insider-sentiment`
- Derived from SEC Form 4 transaction stream
Sample response:
```json
{
  "symbol": "AAPL",
  "metric": {
    "insider_buy_volume": 125000,
    "insider_buy_ratio": 0.71,
    "insider_sell_pressure": 0.29,
    "buy_count": 4,
    "sell_count": 2
  }
}
```

### 5.9 SEC filing events stream (10-K / 10-Q / 8-K)
- Engine method: `PublishFilingEvents` (automatic) + `FetchAllFilings` (API read)
- Endpoint: `/v1/sec/filings` (`GET`)
- Query params:
- `symbol` (required)
- `from` (optional `YYYY-MM-DD`)
- `to` (optional `YYYY-MM-DD`)
- `limit` (optional; all available recent filings when omitted)
- Source: `submissions/CIK{cik}.json`
- Kafka topic: `market.sec.filings` (configurable)
- Kafka writer mode: async (non-blocking for trade path)
- Auto trigger:
- when websocket ingestion is running and SEC engine mode is enabled, trade flow calls a throttled auto-publisher (`<=1 publish per symbol per 24h`)
- `GET` response returns all available recent filings for the stock from SEC submissions feed (not only 10-K/10-Q/8-K).
Sample `GET /v1/sec/filings?symbol=AAPL&limit=2` response:
```json
{
  "symbol": "AAPL",
  "cik": "0000320193",
  "count": 2,
  "data": [
    {
      "symbol": "AAPL",
      "cik": "0000320193",
      "form": "8-K",
      "filed": "2026-03-05",
      "accession": "0000320193-26-000045",
      "primaryDocument": "aapl-20260305x8k.htm",
      "source": "sec_submissions"
    },
    {
      "symbol": "AAPL",
      "cik": "0000320193",
      "form": "10-Q",
      "filed": "2026-02-01",
      "accession": "0000320193-26-000012",
      "primaryDocument": "aapl-20251228x10q.htm",
      "source": "sec_submissions"
    }
  ]
}
```

Sample Kafka event payload (`market.sec.filings`):
```json
{
  "symbol": "AAPL",
  "cik": "0000320193",
  "form": "10-K",
  "filed": "2026-02-01",
  "accession": "0000320193-26-000012",
  "source": "sec_submissions"
}
```

### 5.10 Point-in-time price join for factors
- factor snapshots use historical trade price as-of the factor date (filing date), not only latest price
- primary lookup:
- ClickHouse `prices_intraday` / `prices_daily` as-of price row at or before factor date
- fallback:
- Redis latest-price cache when historical tick is unavailable
- this enables point-in-time factor accuracy (`PE_t = price_t / EPS_t`) for backtesting

## 6. TTM Computation Model
TTM fields are calculated from the latest 4 quarterly filings:
- uses `10-Q` / `10-Q/A` entries
- deduplicates by quarter end date (keeps latest filed record)
- sums most recent four quarters
- falls back to latest single value if <4 quarters available

Covered TTM metrics:
- `revenueTTM`
- `netIncomeTTM`
- `epsTTM`

## 7. Metric Unit Conventions
- `roeTTM` is a ratio (example: `1.58`)
- `roeTTMPercent` is a percent value (example: `158`)
- `debtToEquity` is a ratio (example: `4.66`)

## 8. Persistence Topology
Persistence adapter:
- `CompositeStore` writes to Redis, PostgreSQL, and ClickHouse.

### 8.1 Redis
- key structure via `RedisRecordStore`
- hot cache with configurable TTL
- SEC market-cap lookup uses a separate latest-price hash key populated by websocket ingestion:
- hash key example: `market.price.latest`
- field: `<SYMBOL>` (example `AAPL`)
- value: JSON payload containing `symbol`, `event_type`, `event_time`, `price`, and metadata
- SEC facts response cache stores gzip-compressed JSON blobs keyed by versioned CIK keys

### 8.2 PostgreSQL
- `market_data` table via `PostgresRecordStore`
- upsert dimensions: `(provider, category, endpoint, exchange, symbol)`
- payload hash dedupe and JSON shape guard (`payload` must be object/array)
- security master + fundamentals tables:
- `exchanges`, `instruments`, `instrument_identifiers`, `fundamentals`, `financial_statements`, `earnings`, `ratios`
- `instruments.exchange_id` is canonical (FK), `instruments.exchange` is denormalized cache/display
- India compatibility: `instrument_identifiers.bse_code` and optional India/ETF/index JSON blocks in `fundamentals` with type checks
- retention helpers in bootstrap SQL:
- `cleanup_old_price_partitions(retention_months)` for price partitions
- `cleanup_market_data(retention_days)` for raw payload retention
- BRIN indexes for large partitioned bar scans:
- `idx_prices_intraday_brin` on `prices_intraday(bar_time)`
- `idx_prices_daily_brin` on `prices_daily(trade_date)`
- optional future tuning (not enabled by default):
- `ALTER TABLE prices_intraday SET (autovacuum_vacuum_scale_factor = 0.01);`

### 8.3 ClickHouse
- `rest_data` table via `ClickHouseRecordStore`
- `JSONEachRow` ingestion for analytical queries
- security master + fundamentals tables:
- `exchanges`, `instruments`, `instrument_identifiers`, `fundamentals`, `financial_statements`, `earnings`, `ratios`
- `fundamentals_timeseries` table for historical facts
- default table name configurable by `SEC_CLICKHOUSE_TIMESERIES_TABLE`
- `fundamental_factors` table for screening/ranking
- default table name configurable by `SEC_CLICKHOUSE_FACTORS_TABLE`
- `factor_timeseries` table for historical factor snapshots (backtesting/momentum)
- default table name configurable by `SEC_CLICKHOUSE_FACTOR_TIMESERIES_TABLE`
- `fundamentals_timeseries` schema optimizations:
- `ReplacingMergeTree(ingested_at)`
- `PARTITION BY toYear(end_date)`
- `ORDER BY (symbol, concept, end_date)`
- `LowCardinality` on repeated string columns
- `fundamental_factors` includes base + factor fields:
- base: `revenue`, `net_income`, `assets`, `liabilities`, `equity`, `eps`, `book_value_per_share`
- valuation/profitability: `price`, `market_cap`, `pe`, `pb`, `roe`, `roa`, `debt_to_equity`, `profit_margin`, `asset_turnover`
- growth: `revenue_growth`, `eps_growth`
- `factor_timeseries` stores the same factor columns plus:
- `ts` (event/snapshot timestamp)
- `update_source` (`sec_refresh` or `trade_recalc`)
- recommended partition/order (new deployments):
- `PARTITION BY toDate(ts)`
- `ORDER BY (symbol, ts)`
- `factor_deltas` stores change-only updates for factor fields (`field`, `old_value`, `new_value`)
- `factor_agg_1m`, `factor_agg_5m`, `factor_agg_1h` store aggregate states for:
- `pe` avg/std
- `pb` avg/std
- `price` avg/std
- sample count
- materialized views continuously populate aggregates from `factor_timeseries`

## 9. Batch Ingestion (Fund-Style)
Implementation:
- `DailyFundamentalIngestor` in [daily_fundamental_ingestor.go](c:\MarketLens\data\engines\sec\daily_fundamental_ingestor.go)

Pipeline behavior:
- fetch ticker universe from SEC
- parallel worker ingestion per symbol via `LoadUniverseFundamentals`
- for each symbol:
- resolve CIK
- fetch SEC `companyfacts`
- normalize + dedupe facts
- bulk insert `fundamentals_timeseries`
- compute factor snapshot (from TTM/latest + latest Redis price if available)
- bulk insert `fundamental_factors`
- return run summary:
- `totalSymbols`, `succeeded`, `failed`, `rowsInserted`, `factorRowsInserted`

### 9.1 Global stock universe loader
- async control APIs:
- `POST /v1/sec/universe/load/start?workers=20&limit=0`
- `limit=0` means full SEC ticker universe (all available US listed symbols)
- `POST /v1/sec/universe/load/stop`
- `GET /v1/sec/universe/load/status`
- intended use:
- overnight load of full universe (e.g., ~8500 symbols) into:
- `fundamentals_timeseries`
- `fundamental_factors`
- then query via screener API for factor selection/ranking

### 9.2 Real-time factor recalculation on trade stream
- websocket trade events (`event_type=t`) trigger incremental price-sensitive factor updates
- updates are throttled per symbol (5-second minimum interval) to avoid factor-row explosion on high-frequency symbols
- update path:
- trade tick -> recompute `price`, `market_cap`, `pe`, `pb` using latest factor baseline
- `market_cap` uses persisted `shares_outstanding * trade_price` when shares are available
- `as_of_date` remains the filing snapshot date; only `ts` changes for realtime updates
- write fresh row to:
- `fundamental_factors` (for latest screener view)
- `factor_timeseries` (for historical factor evolution)
- `factor_deltas` (change-only event trail)
- if SEC engine is active (`FINANCIALS_ENGINE=sec`), this runs continuously while WS ingestors are running
Sample `start` response:
```json
{
  "status": "started",
  "workers": 20,
  "limit": 0
}
```

Sample `stop` response:
```json
{
  "status": "stopped"
}
```

Sample `status` response:
```json
{
  "running": true,
  "started_at": "2026-03-08T10:22:11.123456789Z",
  "completed_at": "0001-01-01T00:00:00Z",
  "uptime_seconds": 312,
  "last_error": "",
  "summary": {
    "totalSymbols": 8500,
    "succeeded": 8234,
    "failed": 266,
    "rowsInserted": 4123000,
    "factorRowsInserted": 8234
  }
}
```

## 10. Known Gaps
- market cap is `null` when no recent Redis trade price exists for the symbol
- logos depend on external logo host availability
- only fields available through SEC filings/facts are guaranteed

## 11. Live Price Feed Integration
Latest-price cache writer:
- websocket ingestion runtime in [ws_control.go](c:\MarketLens\api\routes\ws_control.go)
- Redis publisher in [redis_stream.go](c:\MarketLens\data\streaming\redis_stream.go)
- only trade events (`event_type=t`) are stored
- per-symbol value is replaced only when incoming event time is newer

Read path in SEC engine:
- `FetchCompanyProfile` -> `getLatestTradePriceFromRedis`
- reads `HGET <latest_price_key> <SYMBOL>`
- parses `price` and computes market cap
- fallback read keys also include provider-specific defaults:
- `market.alpaca.latest_price`
- `market.trades.latest`
- `market.latest_price`

Environment keys:
- `SEC_LATEST_PRICE_KEY` (preferred for SEC engine)
- fallback: `SEC_TRADE_STREAM_KEY` (default `market.price.latest`)
- realtime factor update throttle:
- `SEC_REALTIME_FACTOR_MIN_INTERVAL_SECONDS` (default `30`)
- writer-side defaults:
- `ALPACA_REDIS_LATEST_PRICE_KEY` (default `market.alpaca.latest_price`)
- SEC filing stream:
- `SEC_KAFKA_BROKERS` (fallback `KAFKA_BROKERS`)
- `SEC_FILINGS_TOPIC` (default `market.sec.filings`)
- timeseries storage key:
- `SEC_CLICKHOUSE_TIMESERIES_TABLE` (default `fundamentals_timeseries`)
- factors storage key:
- `SEC_CLICKHOUSE_FACTORS_TABLE` (default `fundamental_factors`)
- factor history table:
- `SEC_CLICKHOUSE_FACTOR_TIMESERIES_TABLE` (default `factor_timeseries`)
- ticks lookup for point-in-time price join:
- `SEC_CLICKHOUSE_TICKS_DATABASE` (fallback `CLICKHOUSE_DATABASE`, default `market_stream`)
- `SEC_CLICKHOUSE_TICKS_TABLE` (fallback `CLICKHOUSE_TICKS_TABLE`, default `ticks`)

## 12. Operational Checks
- SEC request rate and retry frequency
- endpoint latency by route
- Redis/PostgreSQL/ClickHouse write success
- batch run success/failure ratio
- CIK resolution coverage and cache hit rate
