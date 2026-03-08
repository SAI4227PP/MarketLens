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
- request pacing via `time.Tick(120 * time.Millisecond)` in `getJSON`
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
- `sec:facts:v1:CIK<CIK>`
- payload is gzip-compressed JSON (memory optimized)
- default TTL: 12 hours (`SEC_FACTS_CACHE_TTL_SECONDS`)

### 4.5 Timeseries reprocessing guard
- before writing fundamentals timeseries, engine checks marker:
- `sec:facts_processed:v1:<SYMBOL>`
- if present, skips re-insert for the TTL window

## 5. API Surface
Registered SEC endpoints:
- `/v1/sec/financials-reported`
- `/v1/sec/metric`
- `/v1/sec/company-profile`
- `/v1/sec/basic-financials`
- `/v1/sec/fundamentals/timeseries`
- `/v1/sec/stocks/screener`

### 5.1 Financial statements
- Engine method: `FetchFinancialsReported`
- Output includes statement buckets:
- `report.bs` (balance sheet)
- `report.ic` (income statement)
- `report.cf` (cash flow)

### 5.2 Company profile
- Engine method: `FetchCompanyProfile`
- Output includes:
- `name`, `finnhubIndustry`, `gsector`, `exchange`, `weburl`, `cik`
- `sharesOutstanding`
- `ipoDate` (derived from filing history)
- `logo` (derived from website domain as `https://logo.clearbit.com/<domain>`)
- `marketCapitalization` computed as `sharesOutstanding * latestPrice` when latest trade is available in Redis latest-price cache; otherwise `null`

### 5.3 Metrics
- Engine method: `FetchStockMetric`
- Output includes:
- `revenueTTM`, `netIncomeTTM`, `epsTTM`
- `totalAssets`, `totalLiabilities`, `totalEquity`
- `debtToEquity`, `bookValuePerShareAnnual`, `sharesOutstanding`
- `roeTTM` and `roeTTMPercent`

### 5.4 Basic financials
- Engine method: `FetchBasicFinancials`
- Output includes:
- `netMargin`, `assetTurnover`, `equityMultiplier`
- `debtToEquity`, `roeTTM`, `roeTTMPercent`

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

### 5.6 Factor screener
- Engine method: `ScreenFactors`
- Endpoint: `/v1/sec/stocks/screener`
- supported filters:
- `roe_gte`
- `debt_ratio_lte`
- `pe_gte`
- `pb_lte`
- `roa_gte`
- `limit` (default `100`, max `1000`)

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
- hash key example: `market.finnhub.latest_price`
- field: `<SYMBOL>` (example `AAPL`)
- value: JSON payload containing `symbol`, `event_type`, `event_time`, `price`, and metadata
- SEC facts response cache stores gzip-compressed JSON blobs keyed by versioned CIK keys

### 8.2 PostgreSQL
- `market_data` table via `PostgresRecordStore`
- upsert + payload hash dedupe

### 8.3 ClickHouse
- `rest_data` table via `ClickHouseRecordStore`
- `JSONEachRow` ingestion for analytical queries
- `fundamentals_timeseries` table for historical facts
- default table name configurable by `SEC_CLICKHOUSE_TIMESERIES_TABLE`
- `fundamental_factors` table for screening/ranking
- default table name configurable by `SEC_CLICKHOUSE_FACTORS_TABLE`

## 9. Batch Ingestion (Fund-Style)
Implementation:
- `DailyFundamentalIngestor` in [daily_fundamental_ingestor.go](c:\MarketLens\data\engines\sec\daily_fundamental_ingestor.go)

Pipeline behavior:
- fetch ticker universe from SEC
- parallel worker ingestion per symbol
- for each symbol ingest:
- profile
- financials reported
- stock metric
- basic financials
- return run summary (`total`, `succeeded`, `failed`)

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

Environment keys:
- `SEC_LATEST_PRICE_KEY` (preferred for SEC engine)
- fallback: `SEC_TRADE_STREAM_KEY`
- writer-side defaults:
- `FINNHUB_REDIS_LATEST_PRICE_KEY` (default `market.finnhub.latest_price`)
- `ALPACA_REDIS_LATEST_PRICE_KEY` (default `market.alpaca.latest_price`)
- timeseries storage key:
- `SEC_CLICKHOUSE_TIMESERIES_TABLE` (default `fundamentals_timeseries`)

## 12. Operational Checks
- SEC request rate and retry frequency
- endpoint latency by route
- Redis/PostgreSQL/ClickHouse write success
- batch run success/failure ratio
- CIK resolution coverage and cache hit rate
