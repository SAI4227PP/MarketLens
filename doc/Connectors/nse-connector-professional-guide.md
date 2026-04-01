# NSE Connector Professional Guide

## 1. Scope
This document describes the current NSE connector implementation in `MarketLens`.

Primary implementation:
- [nse_connector.go](c:\MarketLens\data\connectors\nse_connector.go)
- [security_master_universe.go](c:\MarketLens\data\connectors\security_master_universe.go)
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)
- [kafka_stream.go](c:\MarketLens\data\streaming\kafka_stream.go)
- [kafka_market_processor.go](c:\MarketLens\data\streaming\kafka_market_processor.go)
- [redis_stream.go](c:\MarketLens\data\streaming\redis_stream.go)
- [market_runtime.go](c:\MarketLens\api\market_runtime.go)

## 2. Universe and Symbol Selection
- Universe is loaded from security master tables (`instruments`, identifiers, exchanges mapping).
- NSE stream universe is restricted to NSE aliases (`NSE`, `XNSE`).
- Only `asset_class = EQUITY` symbols are selected for live polling.
- If the resolved universe is empty, connector startup fails fast.

## 3. Polling Model
- Connector is REST-poll based (no NSE websocket feed in this connector).
- Poll loop:
  - 1) checks configured market time window (`market_start_time`/`market_end_time` in configured timezone); if outside window, cycle is skipped
  - 2) checks `/marketStatus` for capital market open/closed state
  - 3) if market-status call fails, cycle is skipped (no further NSE API calls in that cycle)
  - 4) if market is open, calls index snapshots first using static `topIndices` via `/equity-stockIndices` (one-by-one in order)
  - 5) emits ticks as each index snapshot is processed (no wait for full index fanout)
  - 6) each symbol is emitted at most once per cycle even if present in multiple indices
  - index fetch latency controls: per-index request timeout is short and total index-phase budget is bounded per cycle
  - 7) then falls back to per-symbol `/quote-equity` for symbols missing from index snapshots, with up to 2 retries per symbol in the same cycle
  - 8) missing-symbol fallback is processed concurrently with a bounded worker pool for lower end-to-end cycle latency
  - 9) cycle ends and waits for next poll interval
- Fallback calls are rate-smoothed with delay + jitter.
- `401/403` responses trigger NSE cookie warmup (`https://www.nseindia.com`) and retry.
- Weekend guard: Saturday/Sunday are treated as closed by schedule gate.

Request headers are browser-like to improve NSE endpoint acceptance:
- full Chromium-style `User-Agent`
- `Accept`, `Accept-Language`
- `Origin`, `Referer`
- `Sec-Fetch-*`
- `Cache-Control`, `Pragma`

## 4. Event Contract (Current)
NSE emits derived trade-style events:
- `event_type = "t"`
- `quality = "derived_trade"`
- `price > 0`
- `size = 0` (NSE connector does not provide reliable trade size in this path)
- no bid/ask fields for NSE trade events

Canonical event struct source:
- [connector_interface.go](c:\MarketLens\data\connectors\connector_interface.go)

## 5. Persisted Payload Shape (Current)
NSE persisted payload is trade-shaped and does not include raw wrapper fields:

```json
{
  "schema_version": 1,
  "instrument_id": "XNSE:RELIANCE",
  "symbol": "RELIANCE",
  "source": "nse",
  "exchange": "XNSE",
  "currency": "INR",
  "event_type": "t",
  "event_time": 1760884805123,
  "ingest_time": 1760884805123,
  "sequence": 12877,
  "is_synthetic": false,
  "quality": "derived_trade",
  "price": 2942.35,
  "size": 0
}
```

Notes:
- no outer envelope (`exchange/currency/payload`) for this persisted trade payload
- no `raw` field in this persisted trade payload

## 6. Kafka Path
NSE connector supports direct Kafka publishing hooks:
- `SetKafkaPublisher(...)`
- `SetKafkaChannelPublisher(...)`
- `SetKafkaJSONChannelPublisher(...)` (for index heatmap payload publishing)

Expected topic mapping:
- NSE trade event (`event_type=t`) -> `market.nse.trades`
- NSE heatmap index payload -> `market.nse.indices`
  - Avro channel: `indices` (schema id `1008`)
  - payload shape:
    - `index_name`
    - `timestamp`
    - `constituents[]` with:
      - `symbol`, `lastPrice`, `change`, `pChange`
      - `totalTradedVolume`, `totalTradedValue`, `ffmc`
      - `dayHigh`, `dayLow`, `yearHigh`, `yearLow`
      - `meta.industry`

Kafka processor compatibility:
- trade validation requires `price > 0`
- `size <= 0` is allowed for source `nse`
- non-NSE trade sources still require `size > 0`
- `indices` channel is decoded/validated by processor and tracked via `indices_decoded_total`
- `indices` payloads are not converted into `MarketEvent`; they are forwarded to Redis heatmap publish path
- processor subscription for `source=nse` is scoped to `trades` + `indices`

## 7. Runtime Bootstrap
API startup bootstraps market runtime via `startMarketRealtimeRuntime(...)`.

Runtime toggles:
- `MARKET_RUNTIME_ENABLED` (default `true`)
- `MARKET_RUNTIME_NSE_ENABLED` (default `true`)

Runtime components started for NSE:
- NSE connector producer loop (REST poll -> Kafka)
- NSE Kafka processor loop (Kafka -> Redis/ClickHouse/Postgres + heatmap path)

Group id:
- `KAFKA_MARKET_PROCESSOR_NSE_GROUP_ID` (default `marketlens_stream_processor_nse`)

## 8. Redis and WebSocket Path
- Kafka processor fans out decoded trade events to Redis sink (`RedisStream.Publish`).
- Redis latest tick payload for NSE carries trade fields (`price`, `size=0`) and omits bid/ask for trade events.
- `/v1/ws/market/stream?provider=nse&stream=ticks` reads from Redis snapshot + Redis pub/sub updates.
- Heatmap websocket stream uses Redis heatmap channels and replay buffers.

## 9. Reliability Characteristics
- market-open gate prevents unnecessary closed-market polling
- index-first strategy reduces request fan-out
- symbol-level fallback maintains continuity when batch index path is partial/unavailable
- per-request timeout guards and bounded channels protect process stability

## 10. Operational Notes
- Ensure `KAFKA_BROKERS` is configured for realtime flow.
- Runtime config source order: environment variables override `config/nse.yaml` values, which override built-in defaults.
- Market schedule configuration:
  - YAML (`config/nse.yaml`, under `nse:`):
    - `market_start_time` (format `HH:MM`, default `09:15`)
    - `market_end_time` (format `HH:MM`, default `15:30`)
    - `market_timezone` (IANA TZ, default `Asia/Kolkata`)
  - Runtime env overrides:
    - `NSE_MARKET_START_TIME`
    - `NSE_MARKET_END_TIME`
    - `NSE_MARKET_TIMEZONE`
  - Note: invalid time format fails open (connector continues polling instead of deadlocking).
- Ensure Redis env for NSE stream is configured:
  - `NSE_REDIS_ADDR` (fallback `REDIS_ADDR`)
  - `NSE_TRADE_STREAM_KEY` (fallback `MARKET_STREAM_KEY`)
- Ensure backend container has outbound internet egress and DNS resolution for `www.nseindia.com` (HTTPS 443 + DNS 53).
- Cloudflare Tunnel is ingress-only; it does not provide outbound DNS/HTTPS for NSE polling.
- Avoid forcing DNS TCP (`dns_opt: use-vc`) unless required by your environment.
- Latency tuning knobs (runtime env):
  - `NSE_REQUEST_TIMEOUT_MS` (default `5000`)
  - `NSE_INDEX_REQUEST_TIMEOUT_MS` (default `2000`)
  - `NSE_INDEX_BATCH_BUDGET_MS` (default `6000`)
  - `NSE_SYMBOL_WORKERS` (default `8`)
  - `NSE_SYMBOL_MAX_RETRIES` (default `2`)
  - `NSE_SYMBOL_RETRY_DELAY_MS` (default `120`)
  - `NSE_CYCLE_LOG_EVERY` (default `5`) for periodic cycle summary logs
- Monitor:
  - index-path hit ratio vs fallback ratio
  - NSE request failures and warmup retry frequency
  - Kafka invalid topic volume for `market.nse.invalid`
  - websocket metrics endpoint `/v1/ws/market/metrics`
