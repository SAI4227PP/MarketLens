# Alpaca Connector Professional Guide

## 1. Scope and Objectives
This document specifies the professional connector implementation for Alpaca market-data ingestion and normalization in `MarketLens`.

Primary objectives:
- resilient WebSocket market feed ingestion
- deterministic symbol-universe selection
- provider-agnostic normalized event contract
- Kafka-compatible topic routing and Avro payload semantics

Primary implementation:
- [alpaca_connector.go](c:\MarketLens\data\connectors\alpaca_connector.go)
- [security_master_universe.go](c:\MarketLens\data\connectors\security_master_universe.go)
- [universe.go](c:\MarketLens\data\connectors\universe.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_normalizer.go](c:\MarketLens\data\ingestion\market_normalizer.go)
- [websocket_ingestor.go](c:\MarketLens\data\ingestion\websocket_ingestor.go)
- [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)
- [kafka_market_processor.go](c:\MarketLens\data\streaming\kafka_market_processor.go)
- [ws_control.go](c:\MarketLens\api\routes\ws_control.go)

## 2. Endpoint Model
- stream endpoint default: `wss://stream.data.alpaca.markets/v2/iex`
- data REST endpoint: `https://data.alpaca.markets`
- trading REST endpoint: `https://api.alpaca.markets`

Implementation rationale:
- trading API host is required for `/v2/assets` universe discovery
- data API host is used for bars/snapshots retrieval

## 3. Connector Control Plane
Configuration object: `AlpacaConfig`
- stream endpoint
- data REST endpoint
- trading REST endpoint
- API key/secret
- PostgreSQL DSN (universal-book source)
- universe config and max symbol cap

Lifecycle:
- `connectIfNeeded` establishes authenticated stream
- `auth` sends `action=auth`
- `subscribe` submits channel subscriptions for resolved universe
- `readLoop` processes stream frames continuously with reconnect
- `heartbeatLoop` pings session to detect stale transport
- `Close` executes idempotent teardown

Concurrency model:
- atomic sequence ID generation (`sync/atomic`)
- mutex-protected connection pointer transitions
- bounded event/error channels for backpressure isolation

## 4. Symbol Universe Management
Universe builder pipeline (`buildSubscriptionUniverse`):
1. Load active symbols from universal book in PostgreSQL (`instruments` + `instrument_identifiers`, with `exchanges` alias mapping).
2. Restrict to US exchange aliases (`NASDAQ/XNAS`, `NYSE/XNYS`, `AMEX/XASE`, `ARCA/ARCX`).
3. Build provider subscription symbol list from canonical rows.
4. Apply constrained universe controls (`symbols`, `include_symbols`, `exclude_symbols`) against universal-book symbols only.
5. Enforce `MaxSymbols` cap.

Startup cache behavior:
- security-master bootstrap checks Redis cache first, then local file snapshot cache, then PostgreSQL query.
- cache key is derived from DSN + exchange aliases + `maxSymbols`.
- TTL controlled by `SECURITY_MASTER_CACHE_TTL_SECONDS` (default `300`).
- Redis cache address priority:
  - `SECURITY_MASTER_CACHE_REDIS_ADDR`
  - fallback: `REDIS_ADDR`, `ALPACA_REDIS_ADDR`, `NSE_REDIS_ADDR`

Startup policy:
- no local default-universe fallback in stream subscription path.
- if universal book resolution is empty, startup fails fast with explicit error.

## 5. Data Plane Semantics
Handled stream event types:
- `t`: trades
- `q`: quotes
- `b`: bars
- `u`: updated bars
- `d`: daily bars
- `s`: status
- `l`: LULD
- `x`: cancel error
- `c`: correction

Control events:
- `success`, `subscription` -> ignored in market-event output path
- `error` -> emitted to connector error channel

Unknown event behavior:
- surfaced as error message (`unknown/unhandled event type`) for observability

## 6. Canonical Mapping to MarketEvent
Output contract fields:
- `symbol`
- `source = alpaca`
- `event_type`
- `event_time` (provider timestamp parse with fallback)
- `ingest_time` (system UTC millis)
- `sequence` (atomic monotonic)
- `price`, `size`, `bid`, `ask`, `bid_size`, `ask_size`
- `quality`

Derived mapping rules:
- quote events compute mid-price if provider `p` missing and `bid/ask` valid
- bar-like events (`b/u/d`) use `close` as price and `volume` as size when present
- `qualityForEventType` marks unknown event types explicitly

## 7. Ingestion and Normalization Layer
Normalizer implementation:
- [market_normalizer.go](c:\MarketLens\data\ingestion\market_normalizer.go)

Validation logic:
- mandatory: `symbol`, `source`, `event_type`
- price required for price-bearing types (`t/q/b/u/d`)
- bid/ask pair integrity enforced only when present
- stale tagging using `maxStalenessMs`

Ingest-run behavior:
- [websocket_ingestor.go](c:\MarketLens\data\ingestion\websocket_ingestor.go)
- connector event -> normalize -> publish to registered publishers -> invoke handler
- publisher errors are fail-fast and terminate run loop with context

## 8. Kafka Topic and Schema Compatibility
Routing convention:
- `market.alpaca.trades` <- `t/c/x`
- `market.alpaca.quotes` <- `q/l`
- `market.alpaca.snapshots` <- snapshot poller (`FetchSnapshots`)
- `market.alpaca.bars` <- `b/u/d`
- `market.alpaca.meta` <- `s` and fallback
- `market.alpaca.raw` <- pre-normalization connector output
- `market.alpaca.invalid` <- dead-letter events (normalization rejects and processor decode/validation/sink failures)

Encoding convention:
- Avro `MarketEventV1`
- Confluent wire framing:
  - byte `0` magic
  - 4-byte schema id
  - Avro payload

Producer runtime characteristics:
- hash partitioner for key-stable ordering per symbol
- snappy compression
- batch size and timeout tuned for throughput

Processor subscription behavior:
- `source=alpaca` processor subscription is scoped to:
  - `trades`, `quotes`, `meta`, `snapshots`
- this avoids binding to channels that Alpaca path does not publish in current runtime

## 8.1 Runtime Bootstrap
- API startup bootstraps market runtime via `startMarketRealtimeRuntime(...)`.
- Runtime toggles:
  - `MARKET_RUNTIME_ENABLED` (default `true`)
  - `MARKET_RUNTIME_ALPACA_ENABLED` (default `true`)
- credential resolution order for runtime bootstrap:
  - environment: `ALPACA_API_KEY`, `ALPACA_API_SECRET`
  - config file: `config/alpaca.yaml` -> `alpaca.api_key`, `alpaca.api_secret`
  - legacy compatibility: `alpaca.key_env`, `alpaca.secret_env` (env-var name lookup first, then literal fallback)
- startup skips Alpaca path only when credentials are still missing after all sources.
- Kafka processor group id:
  - `KAFKA_MARKET_PROCESSOR_ALPACA_GROUP_ID` (default `marketlens_stream_processor_alpaca`)
- market session window controls (used by connector snapshot polling):
  - `ALPACA_MARKET_START_TIME` (default `09:30`)
  - `ALPACA_MARKET_END_TIME` (default `16:00`)
  - `ALPACA_MARKET_TIMEZONE` (default `America/New_York`)
  - `ALPACA_CYCLE_LOG_EVERY` (default `5`)
  - YAML equivalents under `alpaca`:
    - `market_start_time`
    - `market_end_time`
    - `market_timezone`
- when outside configured window, connector logs:
  - `alpaca market status market=closed reason=window now=<RFC3339> timezone=<tz> window=<start>-<end>`

## 9. Reliability Characteristics
- reconnect on socket read failure with fixed delay
- heartbeat ping with timeout guard
- bounded channels to avoid unbounded memory growth
- idempotent connector shutdown

## 10. Operational Checklist
- API credentials loaded via environment/config.
- correct plan endpoint selected (`IEX` for dev, `SIP` when licensed).
- `/v2/assets` reachable on trading endpoint.
- Kafka topics writable and consumer Avro decoding validated.
- monitor:
  - reconnect count
  - dropped-event count (channel full paths)
  - stale ratio
  - publish error count

## 11. Hardening Backlog
- add exponential backoff + jitter policy
- add schema-registry backed schema-id management (remove static ids)

## 12. Dataflow Diagram
```text
Alpaca WebSocket
       |
       v
Connector
       |
       +--> Ingestor
               |
               +--> Kafka topic (raw): market.alpaca.raw
               +--> Kafka topic (normalized): market.alpaca.trades|quotes|snapshots|bars|meta
               `--> Kafka topic (invalid): market.alpaca.invalid

Alpaca Snapshot Poller
       |
       v
Kafka topic (snapshot): market.alpaca.snapshots
       |
       v
Kafka Market Processor
       |
       +--> MarketStateEngine
       |      |
       |      +--> WS clients (/v1/ws/market/stream)
       +--> Redis latest cache
       +--> Postgres bars (intraday_candles/daily_candles)
       `--> ClickHouse stream sink
```

