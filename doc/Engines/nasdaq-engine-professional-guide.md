# Calendar Events Engine Professional Guide (NASDAQ + NSE)

## 1. Scope and Objectives
This document specifies the in-house calendar events engine in `MarketLens`, covering Nasdaq and NSE via unified endpoints.

Primary objectives:
- provide an internal replacement path for key Finnhub earnings endpoints
- ingest Nasdaq earnings calendar/history with production-safe request controls
- normalize partial estimate coverage (with explicit missing fields)
- persist payloads to Redis, PostgreSQL, and ClickHouse
- store structured analytical rows in dedicated ClickHouse Nasdaq tables

Primary implementation:
- [nasdaq_engine.go](c:\MarketLens\data\engines\calendar_events\nasdaq_engine.go)
- [calendar_events_routes.go](c:\MarketLens\api\routes\calendar_events_routes.go)
- [router.go](c:\MarketLens\api\routes\router.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)

## 2. End-to-End Pipeline
```text
Nasdaq API
  /api/calendar/earnings
  /api/company/{symbol}/earnings
           |
           v
Request Throttle + Retry
           |
           v
Normalizer
 (eps/surprise/time class/revenue, market cap numeric)
           |
           +------------------------------+
           |                              |
           v                              v
Composite Store Persist          Structured ClickHouse Inserts
(Redis -> PostgreSQL -> CH rest) (nasdaq_earnings_* tables)
           |
           v
      Route Responses
```

## 3. API Surface
Registered calendar-events endpoints (use `exchange=NASDAQ|NSE`):
- `/v1/calendar-events/calendar-earnings`
- `/v1/calendar-events/stock-earnings`
- `/v1/calendar-events/earnings-estimate`

Exchange routing:
- `exchange=NASDAQ` (default when omitted)
- `exchange=NSE`
- `market` is also accepted as an alias for `exchange`

### 3.1 Calendar earnings
- Engine method: `FetchEarningsCalendar`
- Range method: `FetchEarningsCalendarRange`
- Query params:
- `date` (optional `YYYY-MM-DD`)
- `from` + `to` (optional range, max 60 days)
- `symbol` (optional filter)
- `name` (optional company-name filter; used when `symbol` is not provided)
- Returns:
- `symbol`, `date`, `hour`, `timeClass`
- `epsEstimate`, `numberOfEstimates`, `lastYearEPS`
- `revenueEstimate` (when present)
- `marketCapitalization` + normalized `marketCapValue`
Sample response:
```json
{
  "source": "nasdaq",
  "date": "2026-03-08",
  "symbol_filter": "AAPL",
  "count": 1,
  "earningsCalendar": [
    {
      "symbol": "AAPL",
      "date": "2026-03-08",
      "name": "Apple Inc.",
      "hour": "After Market Close",
      "timeClass": "AMC",
      "epsEstimate": 1.52,
      "numberOfEstimates": 23,
      "lastYearEPS": 1.34,
      "fiscalQuarterEnding": "Mar/2026",
      "revenueEstimate": 92300000000,
      "marketCapitalization": "$2.8T",
      "marketCapValue": 2800000000000,
      "source": "nasdaq"
    }
  ]
}
```

### 3.2 Stock earnings
- Engine method: `FetchStockEarnings`
- Query params:
- `symbol` or `name` (one required; `name` is resolved to symbol)
- Returns:
- `period`
- `epsActual`
- `epsEstimate`
- `surprise = epsActual - epsEstimate`
- `surprisePercent`
Sample response:
```json
{
  "source": "nasdaq",
  "symbol": "AAPL",
  "count": 2,
  "earnings": [
    {
      "symbol": "AAPL",
      "period": "Mar 2026",
      "epsActual": 1.53,
      "epsEstimate": 1.5,
      "surprise": 0.03,
      "surprisePercent": 2,
      "reportDate": "2026-05-01",
      "numberOfEstimates": 23,
      "previousQuarterEPS": 2.18,
      "yearAgoEPS": 1.34,
      "consensusForecastText": "1.50",
      "source": "nasdaq"
    },
    {
      "symbol": "AAPL",
      "period": "Dec 2025",
      "epsActual": 2.18,
      "epsEstimate": 2.1,
      "surprise": 0.08,
      "surprisePercent": 3.81,
      "reportDate": "2026-01-30",
      "numberOfEstimates": 25,
      "previousQuarterEPS": 1.46,
      "yearAgoEPS": 2.11,
      "consensusForecastText": "2.10",
      "source": "nasdaq"
    }
  ]
}
```

### 3.3 Earnings estimate (partial)
- Engine method: `FetchEarningsEstimate`
- Query params:
- `symbol` or `name` (one required; `name` is resolved to symbol)
- Returns partial fields:
- supported: `epsAvg`, `epsActual`, `numberOfEstimates`
- synthetic when enough history exists: `epsLow`, `epsHigh` (from historical surprise stddev, capped to avoid outlier bands)
- typically missing: `revenueLow`, `revenueHigh`
- payload explicitly marks `coverage: "partial"`
- estimate fetch order:
- ClickHouse first (`nasdaq_earnings_estimate`)
- Redis estimate cache fallback (`nasdaq:earnings:estimate:<SYMBOL>`)
- Nasdaq API last (calendar + stock earnings)
- when Nasdaq API fallback is needed for estimate composition:
- calendar dependency order: ClickHouse range rows (`today` to `today + 7d`) -> Redis day caches across the same range -> Nasdaq API
- stock earnings dependency order: ClickHouse rows -> Nasdaq API
- Nasdaq calendar API fallback scans each day in-window (`today` to `today + 7d`) and caches the fetched day rows
- includes analytics from historical surprises:
- Redis analytics cache first (`nasdaq:earnings:analytics:<SYMBOL>`)
- ClickHouse materialized analytics table (`earnings_analytics`)
- fallback aggregate query on `nasdaq_stock_earnings`
- `confidenceScore` per estimate row
- `confidenceModel` block (`volatility`, `samples`, formula)
- includes surprise statistics block:
- `surpriseStats` (`meanSurprise`, `stdSurprise`, `earningsEdge`, `earningsDrift`)
- additional quality factors:
- `beatRate` (positive surprise ratio)
- `earningsMomentum = meanSurprise * log(samples + 1) * confidence`
- post-earnings drift signals:
- `postEarningsDrift5D` (average 5-day move after earnings report date, %)
- `directionalDrift5D` (5-day move adjusted by `sign(surprisePercent)`, %)
- `marketDrift5D` (SPY 5-day move on same earnings dates, %)
- `relativeDrift5D = postEarningsDrift5D - marketDrift5D`
- `expectedPostEarningsDrift5D` (directional drift scaled by confidence and mean surprise sign)
- `driftSamples` (historical sample count with valid +5 day price pair)
- `earningsEdge` uses a guarded denominator (`stdSurprise > 0.0001`) and is clamped to `[-10, 10]`
- `earningsDrift = meanSurprise * confidence`
- for ClickHouse-served estimate payloads, `marketCapitalization` is populated from:
- `fundamentals.market_cap` (primary market-cap source)
- fallback query to latest row in `nasdaq_earnings_calendar`
- top-level `earningsEdge`
- top-level `earningsDrift`

Request examples:
```http
GET /v1/calendar-events/calendar-earnings?exchange=NSE&symbol=RELIANCE
GET /v1/calendar-events/calendar-earnings?exchange=NASDAQ&name=Apple
GET /v1/calendar-events/stock-earnings?exchange=NSE&name=Tata%20Consultancy
GET /v1/calendar-events/earnings-estimate?exchange=NASDAQ&symbol=MSFT
```
Sample response:
```json
{
  "source": "nasdaq",
  "symbol": "AAPL",
  "count": 1,
  "estimate": [
    {
      "symbol": "AAPL",
      "period": "Mar/2026",
      "epsActual": null,
      "epsAvg": 1.52,
      "epsLow": 1.44,
      "epsHigh": 1.6,
      "revenueAvg": 92300000000,
      "revenueLow": null,
      "revenueHigh": null,
      "numberOfEstimates": 23,
      "confidenceScore": 0.94,
      "estimateSource": "nasdaq_calendar",
      "coverage": "partial",
      "missingFields": [
        "revenueLow",
        "revenueHigh"
      ],
      "fiscalQuarterEnding": "Mar/2026",
      "marketCapitalization": "$2.8T"
    }
  ],
  "coverage": "partial",
  "confidenceModel": {
    "formula": "1 / (1 + (stddev_surprise_percent / 100))",
    "confidenceScore": 0.94,
    "volatility": 6.3,
    "samples": 12,
    "error": ""
  },
  "surpriseStats": {
    "meanSurprise": 0.03,
    "stdSurprise": 0.08,
    "earningsEdge": 0.38,
    "earningsDrift": 0.0282,
    "postEarningsDrift5D": 1.8,
    "directionalDrift5D": 1.2,
    "expectedPostEarningsDrift5D": 0.95,
    "driftSamples": 10,
    "error": ""
  },
  "earningsEdge": 0.38,
  "earningsDrift": 0.0282,
  "postEarningsDrift5D": 1.8,
  "expectedPostEarningsDrift5D": 0.95,
  "note": "Nasdaq public data provides partial estimate coverage vs full paid estimate datasets.",
  "supported": [
    "epsAvg",
    "epsActual",
    "numberOfEstimates"
  ],
  "missing": [
    "epsLow",
    "epsHigh",
    "revenueLow",
    "revenueHigh"
  ]
}
```

## 4. Production Controls
### 4.1 Rate limiting
- configured via `RequestInterval`
- default: `200ms` (~5 req/sec)
- applied before each Nasdaq HTTP call

### 4.2 Retry policy
- up to 3 attempts
- retries transient status classes (`429`, `503`, `5xx`)
- 1-second context-aware backoff

### 4.3 Header strategy
Nasdaq requests send browser-like headers:
- `User-Agent`
- `Accept`
- `Origin: https://www.nasdaq.com`
- `Referer: https://www.nasdaq.com/`

### 4.4 Redis calendar cache
- key format: `nasdaq:earnings:<YYYY-MM-DD>`
- gzip-compressed JSON payload
- default TTL: 12h (`CalendarCacheTTL`)
- range mode uses batched pipeline writes (`setCachedCalendars`)

### 4.5 Redis analytics cache
- key format: `nasdaq:earnings:analytics:<SYMBOL>`
- gzip-compressed JSON payload of analytics aggregate
- default TTL: 24h (`AnalyticsCacheTTL`)
- invalidated after fresh stock earnings ingestion

## 5. Range Query Strategy
`FetchEarningsCalendarRange` execution order:
1. Validate and clamp date range (max 60 days)
2. Query local ClickHouse table `nasdaq_earnings_calendar`
3. Fallback to Redis day cache
4. Fetch missing days from Nasdaq
5. Persist aggregated range payload
6. Insert structured rows to ClickHouse
7. Batch cache newly fetched days to Redis

Response may include:
- `servedFrom: "clickhouse"` when range is served from local CH

## 6. Persistence Topology
### 6.1 Composite store persistence order
`persist(...)` writes in this order:
1. Redis
2. PostgreSQL
3. ClickHouse (`rest_data`)

### 6.2 Structured ClickHouse inserts
After `persist(...)`, engine writes structured rows to:
- `nasdaq_earnings_calendar`
- `nasdaq_stock_earnings`
- `nasdaq_earnings_estimate`
  - includes `confidence_score` (nullable)

## 6.3 NSE Calendar Kafka + Redis Downstream
NSE calendar engine also publishes strict per-event Kafka messages (one message per event):
- `market.nse.calendar_announcements` (schema id `1010`)
- `market.nse.calendar_actions` (schema id `1011`)

Kafka payload contract highlights:
- `message_type = calendar_event`
- `op in {insert, update, delete}`
- partition key: `symbol` when available, fallback `event_id`
- stream-specific strict fields:
  - announcements omit action-only fields (`ex_date`, `record_date`, `value`, `currency`, `ratio`, `face_value`)
  - actions omit announcement-only fields (`announcement_text`, `attachment_url`, `event_subtype`)

Downstream runtime integration:
- `KafkaMarketProcessor` consumes both calendar channels for NSE runtime
- Redis downstream cache keys:
  - `market.price.latest:calendar:nse:calendar_announcements`
  - `market.price.latest:calendar:nse:calendar_actions`
- Redis pub/sub channels:
  - `market.price.latest:calendar:nse:calendar_announcements:updates`
  - `market.price.latest:calendar:nse:calendar_actions:updates`

## 7. ClickHouse Schema
Defined in `ClickHouseRecordStore.Setup`:
- `nasdaq_earnings_calendar`
  - includes `time_classification`, `market_cap_value`
- `nasdaq_stock_earnings`
- `nasdaq_earnings_estimate`
- `earnings_analytics` (precomputed per-symbol earnings analytics)
- `mv_earnings_analytics` (materialized view into `earnings_analytics`)
- `daily_candles` (symbol daily close series)
- `mv_daily_candles` (materialized view from `factor_timeseries`)
- `fundamentals.market_cap` (latest by `updated_at`)

Schema characteristics:
- `ReplacingMergeTree(ingested_at)`
- `ZSTD` codecs
- `index_granularity = 8192`
- backward-safe `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for newer fields

Analytics read strategy:
1. Redis analytics cache (`nasdaq:earnings:analytics:<SYMBOL>`)
2. ClickHouse `earnings_analytics` (latest row)
3. Fallback aggregate query on `nasdaq_stock_earnings`

## 8. Normalization Rules
- financial shorthand parsing:
- `$2.8T` -> `2800000000000`
- `$92.3B` -> `92300000000`
- earnings-time classification:
- `Before Market Open` -> `BMO`
- `After Market Close` -> `AMC`
- `During Market Hours` -> `DMH`
- unknown text -> `UNKNOWN`

## 9. Environment Variables
- `NASDAQ_BASE_URL` (default `https://api.nasdaq.com`)
- `NASDAQ_USER_AGENT`
- `NASDAQ_TIMEOUT_SECONDS`
- `NASDAQ_REDIS_ADDR`
- `NASDAQ_REDIS_TTL_SECONDS`
- `MARKET_DATA_POSTGRES_DSN`
- `NASDAQ_CLICKHOUSE_ENDPOINT`
- `NASDAQ_CLICKHOUSE_DATABASE`
- `NASDAQ_CLICKHOUSE_REST_TABLE`
- `NSE_CALENDAR_BASE_URL` (default `https://www.nseindia.com/api`)
- `NSE_CALENDAR_SITE_URL` (default `https://www.nseindia.com`)
- `NSE_CALENDAR_USER_AGENT`
- `NSE_CALENDAR_REDIS_ADDR`
- `NSE_CALENDAR_REDIS_TTL_SECONDS`
- `MARKET_DATA_POSTGRES_DSN`
- `NSE_CALENDAR_CLICKHOUSE_ENDPOINT`
- `NSE_CALENDAR_CLICKHOUSE_DATABASE`
- `NSE_CALENDAR_CLICKHOUSE_REST_TABLE`
- `NSE_CALENDAR_TIMEOUT_SECONDS`
- `NSE_CALENDAR_REQUEST_INTERVAL_SECONDS`
- `NSE_CALENDAR_CACHE_TTL_SECONDS`
- shared infrastructure:
- `MARKET_DATA_POSTGRES_DSN`
- `MARKET_DATA_CLICKHOUSE_DATABASE`

## 10. Known Gaps
- revenue estimate ranges (`revenueLow`, `revenueHigh`) are not reliably available from public Nasdaq payloads
- `epsLow`/`epsHigh` are synthetic model outputs and may be absent when historical sample depth is insufficient
- revenue estimate availability is intermittent by symbol/date
- if both Nasdaq endpoints fail, estimate endpoint returns combined fetch error

## 11. Operational Checks
- Nasdaq request rate/latency and retry count
- Redis cache hit rate for day keys
- ClickHouse structured insert success rate
- Composite store write success per backend
- range query hit ratio from ClickHouse vs Nasdaq fetch fallback

