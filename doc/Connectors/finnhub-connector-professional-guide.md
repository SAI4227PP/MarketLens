# Finnhub Connector Professional Guide

## 1. Scope
This document specifies the current Finnhub integration in `MarketLens`.

Current role:
- **REST-only** connector for fundamentals/news/insider/economic datasets.
- No realtime trade/quote/bar websocket ingestion from Finnhub.
- Realtime market-data pipeline is sourced from Alpaca/NSE.

Primary implementation:
- [finnhub_connector.go](c:\MarketLens\data\connectors\finnhub_connector.go)
- [finnhub_routes.go](c:\MarketLens\api\routes\finnhub_routes.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)

## 2. Configuration Model
Configuration object: `FinnhubConfig`
- `RESTEndpoint`
- `APIToken`
- `RESTRequestsPerSec`
- `RedisAddr`, `RedisTTL`
- `PostgresDSN`
- `ClickHouseEndpoint`, `ClickHouseDatabase`, `ClickHouseRestTable`

Notes:
- Stream endpoint / subscription universe fields were removed from active behavior.
- `Next(ctx)` returns a disabled error for realtime usage.

## 3. Supported REST Surface (Persisted)
### 3.1 Fundamentals and Valuation
- `/stock/financials-reported`
- `/stock/metric`
- `/company/profile2`
- `/company/basic-financials`

### 3.2 Earnings
- `/calendar/earnings`
- `/stock/earnings`
- `/stock/earnings-estimate`

### 3.3 Analyst
- `/stock/recommendation`
- `/stock/price-target`

### 3.4 News and Sentiment
- `/news`
- `/company-news`
- `/news-sentiment`

### 3.5 Insider
- `/stock/insider-transactions`
- `/stock/insider-sentiment`

### 3.6 Macro/Economic
- `/economic`

## 4. Persistence Topology
Persistence adapter:
- `CompositeStore` writes to Redis, PostgreSQL, and ClickHouse.

Redis keys:
- `market:finnhub:<category>:<endpoint>:<symbol>`
- request-cache: `md:req:v1:finnhub:<path>?<sorted_query_params>`

PostgreSQL:
- database: `market_data`
- table: `market_data`
- upsert key: `(provider, category, endpoint, exchange, symbol)`
- payload constraint: `payload` must be JSON `object` or `array`

ClickHouse:
- database: `market_data`
- table: `rest_data` (default)

Payload write shape:
- connector persists JSON as `{ "exchange": "...", "currency": "...", "payload": <upstream_response> }`.

## 5. API Routes
Finnhub REST routes are available under `/v1/finnhub/*` via:
- [finnhub_routes.go](c:\MarketLens\api\routes\finnhub_routes.go)

There are no active Finnhub realtime websocket control routes in `router.go`.

## 6. Operational Notes
- Missing `FINNHUB_API_TOKEN` causes connector initialization failure.
- REST errors (4xx/5xx) are propagated per endpoint.
- Redis request-cache can satisfy repeated calls within TTL.

## 7. Dataflow
```text
Finnhub REST
     |
     v
FinnhubConnector (REST-only)
     |
     v
CompositeStore
  |      |      |
  v      v      v
Redis  Postgres ClickHouse
```

Realtime dataflow is separate:
- Alpaca/NSE connector -> Kafka -> Market processor -> Redis/ClickHouse/Postgres -> WS clients.
