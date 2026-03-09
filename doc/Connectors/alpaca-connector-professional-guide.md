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
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [market_normalizer.go](c:\MarketLens\data\ingestion\market_normalizer.go)
- [websocket_ingestor.go](c:\MarketLens\data\ingestion\websocket_ingestor.go)
- [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)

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
1. Fetch assets from trading endpoint.
2. Filter `tradable=true` and `status=active`.
3. Restrict exchange to `NASDAQ|NYSE`.
4. Deduplicate and normalize symbol strings.
5. Apply `exclude_symbols`.
6. Enforce `MaxSymbols` cap.

Fallback:
- if upstream universe lookup fails to produce candidates, fallback to local default universe.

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
- `price`, `size`, `bid`, `ask`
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
- `market.alpaca.bars` <- `b/u/d`
- `market.alpaca.meta` <- `s` and fallback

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
- add metrics instrumentation for each connector stage
- add exponential backoff + jitter policy
- add explicit dead-letter path for unknown event types
- add schema-registry backed schema-id management (remove static ids)

## 12. Dataflow Diagram
```text
Alpaca WebSocket
       │
       ▼
Kafka
market.alpaca.*
```
