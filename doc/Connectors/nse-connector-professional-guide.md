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
- [security_master_universe.go](c:\MarketLens\data\connectors\security_master_universe.go)
- [universe.go](c:\MarketLens\data\connectors\universe.go)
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

Universe source-of-truth:
- stream poll universe is resolved from universal book tables:
  - `instruments` (active symbols)
  - `instrument_identifiers`
  - `exchanges` (alias mapping)
- NSE/BSE alias handling includes `NSE/XNSE` and `BSE/XBOM`.
- manual `symbols` / `include_symbols` are constrained to universal-book symbols.
- if resolved universe is empty, connector startup fails fast.

Startup cache behavior:
- security-master bootstrap checks Redis cache first, then local file snapshot cache, then PostgreSQL query.
- PostgreSQL universe resolution prefers `instruments.exchange_id` (fallback `instruments.exchange`) and uses `instrument_identifiers.exchange_ticker` with `bse_code` fallback for India symbols.
- cache key is derived from DSN + exchange aliases + `maxSymbols`.
- TTL controlled by `SECURITY_MASTER_CACHE_TTL_SECONDS` (default `300`).
- Redis cache address priority:
  - `SECURITY_MASTER_CACHE_REDIS_ADDR`
  - fallback: `REDIS_ADDR`, `ALPACA_REDIS_ADDR`, `NSE_REDIS_ADDR`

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
  - `symbol, source, exchange, currency, event_type, event_time, ingest_time, sequence, bid, ask, optional bid_size/ask_size, quality, raw`

NSE mapping notes:
- `source = "nse"`
- `exchange = "NSE"`
- `currency = "INR"`
- `event_type = "q"` (quote snapshot)
- `quality = "snapshot"`

## 4. Sample Responses
### 4.1 Strict quote payload (persisted)
```json
{
  "schema_version": 1,
  "symbol": "RELIANCE",
  "source": "nse",
  "exchange": "NSE",
  "currency": "INR",
  "event_type": "q",
  "event_time": 1773110400123,
  "ingest_time": 1773110400456,
  "sequence": 128734,
  "bid": 2987.4,
  "ask": 2987.5,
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
  "source": "nse",
  "exchange": "NSE",
  "currency": "INR",
  "payload": {
    "marketState": [
      {
        "market": "Capital Market",
        "marketStatus": "Open",
        "tradeDate": "11-Mar-2026",
        "index": "NIFTY 50"
      }
    ],
    "tradingDate": "11-Mar-2026"
  },
  "meta": {
    "provider": "nse",
    "category": "market",
    "endpoint": "marketStatus",
    "symbol": "",
    "captured_at": 1773110400456
  },
  "captured_at": 1773110400456,
  "raw": {
    "marketState": [
      {
        "marketStatus": "Open"
      }
    ],
    "tradingDate": "11-Mar-2026"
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
- read-through request cache in `getJSONCached`

Key format:
- `market:nse:<category>:<endpoint>:<symbol>`
- `md:req:v1:nse:<path>?<sorted_query_params>`

Value:
- `market:*` key stores persisted envelope (`exchange`, `currency`, payload metadata)
- `md:req:*` key stores raw upstream JSON response bytes

Retention:
- TTL configurable via `RedisTTL`

Read behavior:
- `Fetch*` REST methods use Redis request-cache first and fallback to upstream on miss
- polling stream path keeps direct `getJSON` fetch for freshness (`pollLoop`/`fetchIndexSnapshot`/`fetchQuote`)

### 6.2 PostgreSQL (durable relational store)
Implementation:
- `PostgresRecordStore.Save`

Defaults:
- database: `market_data`
- table: `market_data`
- upsert key dimensions: `(provider, category, endpoint, exchange, symbol)`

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
- `event_type=q` -> `market.nse.quotes`
- snapshot channel (canonical): `market.nse.snapshots`
- raw replay channel: `market.nse.raw`
- dead-letter channel: `market.nse.invalid`

Websocket runtime behavior:
- ingestor publishes connector events to Kafka first
- `kafka_market_processor` consumes Kafka topics and fans out to state/cache/storage sinks
- `KAFKA_BROKERS` is required when running `/v1/ws/nse/start`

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
       +--> Ingestor
       |      |
       |      +--> Kafka: market.nse.raw|quotes|snapshots|invalid
       |              |
       |              v
       |        Kafka Market Processor
       |              |
       |              +--> MarketStateEngine -> WS clients (/v1/ws/market/stream)
       |              +--> Redis latest cache
       |              +--> Postgres bars (prices_intraday/prices_daily)
       |              `--> ClickHouse stream sink
       |
       +--> CompositeStore
             |- Redis
             |- PostgreSQL (market_data.market_data)
             `- ClickHouse (market_data.rest_data)
```
