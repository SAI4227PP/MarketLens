# Finnhub Connector Professional Guide

## 1. Scope and Objectives
This document specifies the current production-style implementation for Finnhub market-data ingestion and fundamental-data harvesting in `MarketLens`.

Primary objectives:
- low-latency real-time trade intake over WebSocket
- normalized event contract compatibility across providers
- deterministic persistence of REST datasets to Redis and PostgreSQL
- source-isolated Kafka topic routing with Avro framing compatibility

Primary implementation:
- [finnhub_connector.go](c:\MarketLens\data\connectors\finnhub_connector.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)
- [finnhub.yaml](c:\MarketLens\config\finnhub.yaml)
- [postgres-init.sql](c:\MarketLens\config\postgres-init.sql)

## 2. Control Plane and Data Plane
### 2.1 Control Plane
Configuration object: `FinnhubConfig`
- stream endpoint
- REST endpoint
- API token
- symbol universe + max symbol cap
- Redis/TTL settings
- PostgreSQL DSN

Connection lifecycle:
- `connectIfNeeded` establishes stream session and subscribes universe
- `readLoop` provides long-running consumption with reconnect backoff
- `heartbeatLoop` enforces liveness with periodic ping
- `closeOnce` ensures idempotent shutdown semantics

### 2.2 Data Plane
WebSocket:
- endpoint: `wss://ws.finnhub.io?token=<API_TOKEN>`
- supported inbound envelope: `{ "type":"trade", "data":[...] }`
- each trade maps to canonical `MarketEvent` with `event_type="t"`

REST:
- endpoint base: `https://finnhub.io/api/v1`
- all successful REST payloads are persisted through `RecordStore`

## 3. Canonical Event Contract
Shared provider-neutral schema:
- `symbol`
- `source`
- `event_type`
- `event_time`
- `ingest_time`
- `sequence`
- `price`
- `size`
- `bid`
- `ask`
- `quality`

Contract source:
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)

Finnhub mapping notes:
- `source` = `finnhub`
- `event_type` currently only `t` from trade stream
- `bid/ask` set to `0` because websocket trade payload does not supply quote ladder

## 4. Supported Endpoint Surface (Implemented)
### 4.1 Fundamentals and Valuation
- `/quote`
- `/stock/financials-reported`
- `/stock/metric`
- `/company/profile2`
- `/company/basic-financials`

Typical fields included by provider payloads:
- revenue, net income, EPS, EBITDA
- ROE, ROA, P/E, P/B, margins

### 4.2 Earnings
- `/calendar/earnings`
- `/stock/earnings`
- `/stock/earnings-estimate`

### 4.3 Analyst
- `/stock/recommendation`
- `/stock/price-target`

### 4.4 News and Sentiment
- `/news`
- `/company-news`
- `/news-sentiment`

### 4.5 Insider
- `/stock/insider-transactions`
- `/stock/insider-sentiment`

### 4.6 Macro/Economic
- `/economic`

## 5. Persistence Topology
Persistence adapter:
- `CompositeStore` writes to Redis and PostgreSQL sequentially

### 5.1 Redis (hot cache)
Implementation:
- `RedisRecordStore.Save`

Keyspace:
- `market:finnhub:<category>:<endpoint>:<symbol>`

Value:
- serialized JSON envelope containing metadata + raw payload string

Retention:
- TTL configurable (`RedisTTL`)

### 5.2 PostgreSQL (durable store)
Implementation:
- `PostgresRecordStore.Save`

Table:
- `finnhub_market_data`

Write semantics:
- `INSERT ... ON CONFLICT ... DO UPDATE`
- uniqueness key: `(provider, category, endpoint, symbol)`
- payload column type: `JSONB`

Initialization:
- [postgres-init.sql](c:\MarketLens\config\postgres-init.sql)

## 6. Kafka Interoperability
Connector does not publish directly; normalized `MarketEvent` objects are compatible with:
- `KafkaStream.Publish` in [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)

Source-isolated topic namespace:
- `market.finnhub.trades`
- `market.finnhub.quotes`
- `market.finnhub.bars`
- `market.finnhub.meta`

Current effective route for stream trades:
- `event_type = t` -> `market.finnhub.trades`

## 7. Reliability Characteristics
- reconnection loop on stream read failure
- heartbeat ping for dead-peer detection
- bounded in-memory channels for events/errors
- monotonic atomic sequence for emitted events
- graceful close with resource cleanup

Known behavior:
- REST payload persistence is best-effort (`persist` errors are not escalated to caller paths that currently ignore return in fetch wrappers)

## 8. Failure Modes and Mitigations
- token missing -> immediate connector initialization/runtime error
- websocket disconnect -> reconnect with fixed delay
- REST 4xx/5xx -> propagated error with endpoint + status
- Redis write failure -> propagated by `RecordStore.Save`
- PostgreSQL unavailable at startup -> connector falls back to Redis-only composite path

## 9. Security and Secret Handling
- token passed as query parameter for WebSocket and as query parameter for REST
- no credentials committed in code
- runtime injection required via environment/config loader

## 10. Deployment and Operations
Infrastructure dependency:
- [docker-compose.yml](c:\MarketLens\docker-compose.yml) for Redis/PostgreSQL/Kafka local stack

Operational checks:
- websocket connected and receiving trades
- REST latency and status code distribution
- Redis hit/write metrics
- PostgreSQL upsert latency and conflict rate
- event lag (`ingest_time - event_time`)

## 11. Production Hardening Backlog
- add request-level rate limiter and retry budgets for REST
- add circuit-breaker for repeated REST failures
- add explicit metrics for reconnect count and store write failures
- optionally promote persistence writes from best-effort to strict mode per endpoint category

## 12. Dataflow Diagram
```text
Finnhub WebSocket
       │
       ▼
Kafka
market.finnhub.trades
```

```text
Finnhub REST
       │
       ▼
MarketDataStore
       │
 ┌──────────────┐
 │ Redis Cache  │
 │ PostgreSQL   │
 └──────────────┘
```
