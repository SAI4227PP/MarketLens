# Finnhub Connector Professional Guide

## 1. Scope and Objectives
This document specifies the current implementation of Finnhub integration in `MarketLens`.

Primary objectives:
- low-latency real-time trade intake over WebSocket
- normalized event contract compatibility across providers
- deterministic REST persistence to Redis, PostgreSQL, and ClickHouse
- source-isolated Kafka topic routing compatibility

Primary implementation:
- [finnhub_connector.go](c:\MarketLens\data\connectors\finnhub_connector.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)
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
- ClickHouse endpoint/database/table

Connection lifecycle:
- `connectIfNeeded` establishes stream session and subscribes universe
- `readLoop` consumes continuously with reconnect backoff
- `heartbeatLoop` enforces liveness with periodic ping
- `Close` performs idempotent shutdown

### 2.2 Data Plane
WebSocket:
- endpoint: `wss://ws.finnhub.io?token=<API_TOKEN>`
- accepted envelope: `{ "type":"trade", "data":[...] }`
- mapped canonical event type: `t`

REST:
- endpoint base: `https://finnhub.io/api/v1`
- successful REST payloads are persisted through `RecordStore`
- `/quote` is persisted using strict canonical payload shape (`eventType = q`)

## 3. Canonical Event Contract
Shared provider-neutral fields:
- `symbol`
- `source`
- `exchange`
- `currency`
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

Strict persisted payload:
- built via `StrictMarketPayload(evt, raw)`
- schema version: `market_event_v1`
- required normalized keys: `symbol, source, exchange, currency, eventType, eventTime, ingestTime, sequence, price, size, bid, ask, quality, raw`

Finnhub mapping notes:
- `source = "finnhub"`
- `event_type = "t"` for websocket trades
- `bid/ask = 0` for trade-only websocket payloads

### 3.1 Sample responses
Strict trade payload (websocket, persisted):
```json
{
  "schemaVersion": "market_event_v1",
  "symbol": "AAPL",
  "source": "finnhub",
  "exchange": "NASDAQ",
  "currency": "USD",
  "eventType": "t",
  "eventTime": 1773110400123,
  "ingestTime": 1773110400180,
  "sequence": 9934102,
  "price": 221.37,
  "size": 100,
  "bid": 0,
  "ask": 0,
  "quality": "live",
  "raw": {
    "s": "AAPL",
    "p": 221.37,
    "v": 100,
    "t": 1773110400123,
    "x": "NASDAQ"
  }
}
```

Strict quote payload (REST `/quote`, persisted):
```json
{
  "schemaVersion": "market_event_v1",
  "symbol": "MSFT",
  "source": "finnhub",
  "exchange": "NASDAQ",
  "currency": "USD",
  "eventType": "q",
  "eventTime": 1773110410000,
  "ingestTime": 1773110410000,
  "sequence": 9934201,
  "price": 417.82,
  "size": 0,
  "bid": 0,
  "ask": 0,
  "quality": "snapshot",
  "raw": {
    "c": 417.82,
    "h": 420.01,
    "l": 413.12,
    "o": 415.44,
    "pc": 416.19,
    "exchange": "NASDAQ",
    "currency": "USD"
  }
}
```

## 4. Supported REST Surface (Persisted)
### 4.1 Fundamentals and Valuation
- `/stock/financials-reported`
- `/stock/metric`
- `/company/profile2`
- `/company/basic-financials`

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
- `CompositeStore` writes to Redis, PostgreSQL, and ClickHouse sequentially.

### 5.1 Redis (hot cache)
Implementation:
- `RedisRecordStore.Save`

Key format:
- `market:finnhub:<category>:<endpoint>:<symbol>`

Value:
- JSON envelope with metadata, payload, and payload hash

Retention:
- TTL configurable via `RedisTTL`

### 5.2 PostgreSQL (durable relational store)
Implementation:
- `PostgresRecordStore.Save`

Database/table:
- database: `market_data`
- table: `market_data`

Write semantics:
- `INSERT ... ON CONFLICT ... DO UPDATE`
- uniqueness key: `(provider, category, endpoint, symbol)`
- dedupe by `payload_hash`

### 5.3 ClickHouse (analytics store)
Implementation:
- `ClickHouseRecordStore.Save`

Database/table:
- database: `market_data`
- table: `rest_data`

Write semantics:
- `JSONEachRow` inserts for fast analytical retrieval

## 6. Kafka Interoperability
Connector does not publish directly; normalized `MarketEvent` is compatible with:
- `KafkaStream.Publish` in [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)

Canonical topics:
- `market.finnhub.trades`
- `market.finnhub.quotes`
- `market.finnhub.bars`
- `market.finnhub.meta`

Current stream mapping:
- `event_type=t` -> `market.finnhub.trades`
- `event_type=q` (REST quote snapshots) -> `market.finnhub.quotes`

## 7. Reliability Characteristics
- reconnect loop on stream read failure
- heartbeat ping for dead-peer detection
- bounded in-memory channels for events/errors
- atomic sequence monotonicity
- graceful close with connector/store cleanup

Current storage policy:
- strict persistence for supported REST endpoints
- persistence failures are returned to caller
- quote endpoint fetch persists by design using strict canonical payload

## 8. Failure Modes and Mitigations
- missing token -> startup/runtime error
- websocket disconnect -> reconnect with fixed delay
- REST 4xx/5xx -> propagated endpoint-status error
- Redis write failure -> propagated
- PostgreSQL/ClickHouse init failure -> connector initialization error

## 9. Security and Secret Handling
- token is injected at runtime
- no credentials hardcoded in connector logic
- use env/config for API tokens and DSNs

## 10. Operations
Infrastructure dependency:
- [docker-compose.yml](c:\MarketLens\docker-compose.yml)

Core checks:
- websocket trade throughput and reconnect rate
- REST latency and error rate by endpoint
- Redis write success and dedupe effectiveness
- PostgreSQL upsert latency/conflict stats
- ClickHouse insert latency/failure rate

## 11. Dataflow
```text
Finnhub WebSocket
       |
       v
Kafka
market.finnhub.trades
```

```text
Finnhub REST
       |
       v
MarketDataStore
       |
 +----------------+
 | Redis Cache    |
 | PostgreSQL     |
 | ClickHouse     |
 +----------------+
```
