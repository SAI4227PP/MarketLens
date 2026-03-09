# NSE Connector Professional Guide

## 1. Scope and Objectives
This document specifies the current NSE connector implementation in `MarketLens`.

Primary objectives:
- resilient NSE quote ingestion with low operational overhead
- provider-neutral normalized event contract compatibility
- deterministic persistence to Redis, PostgreSQL, and ClickHouse
- strict payload schema parity with other connectors (Finnhub/NSE)

Primary implementation:
- [nse_connector.go](c:\MarketLens\data\connectors\nse_connector.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)

## 2. Control Plane and Data Plane
### 2.1 Control Plane
Configuration object: `NSEConfig`
- NSE base URL
- universe + max symbol cap
- Redis/TTL settings
- PostgreSQL DSN
- ClickHouse endpoint/database/table
- polling interval

Lifecycle:
- `Next` starts `pollLoop` once
- `pollLoop` fetches snapshots on interval
- `Close` performs idempotent shutdown

### 2.2 Data Plane
Transport:
- NSE REST APIs (polling model, no websocket in current connector)

Primary poll path:
- `/equity-stockIndices?index=NIFTY 50`
- extracts symbol last prices for configured universe in one request

Fallback path:
- per-symbol `/quote-equity?symbol=<SYMBOL>`

Session behavior:
- handles NSE `401/403` with cookie warmup (`https://www.nseindia.com`) then retries request

## 3. Canonical Event Contract
Contract source:
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)

Strict persisted payload:
- built via `StrictMarketPayload(evt, raw)`
- schema version: `market_event_v1`
- normalized keys:
  - `symbol, source, exchange, currency, eventType, eventTime, ingestTime, sequence, price, size, bid, ask, quality, raw`

NSE mapping notes:
- `source = "nse"`
- `exchange = "NSE"`
- `currency = "INR"`
- `eventType = "q"` (quote snapshot)
- `quality = "snapshot"`

## 4. Sample Responses
### 4.1 Strict quote payload (persisted)
```json
{
  "schemaVersion": "market_event_v1",
  "symbol": "RELIANCE",
  "source": "nse",
  "exchange": "NSE",
  "currency": "INR",
  "eventType": "q",
  "eventTime": 1773110400123,
  "ingestTime": 1773110400456,
  "sequence": 128734,
  "price": 2987.45,
  "size": 0,
  "bid": 0,
  "ask": 0,
  "quality": "snapshot",
  "raw": {
    "info": {
      "symbol": "RELIANCE"
    },
    "priceInfo": {
      "lastPrice": 2987.45
    }
  }
}
```

### 4.2 Market status payload (persisted endpoint payload)
```json
{
  "exchange": "NSE",
  "currency": "INR",
  "payload": {
    "marketState": [
      {
        "market": "Capital Market",
        "marketStatus": "Open"
      }
    ]
  }
}
```

## 5. Supported REST Surface (Persisted)
### 5.1 Quote and Market
- `/quote-equity`
- `/quote-equity?section=trade_info`
- `/marketStatus`
- `/allIndices`
- `/equity-stockIndices`
- `/holiday-master`

Persistence behavior:
- quote/trade-info responses are persisted with strict canonical payload
- non-quote market/index/calendar responses are persisted as endpoint payloads with `exchange/currency` envelope

## 6. Persistence Topology
Persistence adapter:
- `CompositeStore` writes to Redis, PostgreSQL, and ClickHouse.

### 6.1 Redis (hot cache)
Implementation:
- `RedisRecordStore.Save`

Key format:
- `market:nse:<category>:<endpoint>:<symbol>`

### 6.2 PostgreSQL (durable relational store)
Implementation:
- `PostgresRecordStore.Save`

Defaults:
- database: `market_data`
- table: `market_data`

### 6.3 ClickHouse (analytics store)
Implementation:
- `ClickHouseRecordStore.Save`

Defaults:
- database: `market_data`
- table: `rest_data`

## 7. Reliability Characteristics
- single-shot index snapshot ingestion to reduce request fan-out
- fallback per-symbol path for degraded index responses
- per-request timeout guard (`nsePerRequestTimeout`)
- pacing delay for fallback symbol calls (`nseSymbolCallDelay`)
- bounded event/error channels
- warmup + retry logic for NSE anti-bot session behavior

## 8. Kafka Interoperability
Connector emits normalized `MarketEvent` and is compatible with Kafka stream publishing path.

Canonical topic expectation:
- `eventType=q` -> `market.nse.quotes`

## 9. Failure Modes and Mitigations
- NSE `401/403` -> automatic warmup + retry
- invalid/missing `lastPrice` -> symbol event skipped with error emission
- store init failure -> surfaced via connector initialization error
- persistence failure -> emitted and/or returned to caller

## 10. Operations Checklist
- verify NSE reachability from runtime environment
- monitor:
  - poll success/failure rate
  - fallback activation frequency
  - quote extraction failure count
  - Redis/PostgreSQL/ClickHouse write success rate

## 11. Dataflow
```text
NSE REST Polling
       |
       v
NSEConnector (normalized MarketEvent)
       |
       +--> Kafka (optional): market.nse.quotes
       |
       +--> CompositeStore
             |- Redis
             |- PostgreSQL (market_data.market_data)
             `- ClickHouse (market_data.rest_data)
```
