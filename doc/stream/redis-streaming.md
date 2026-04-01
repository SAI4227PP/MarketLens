# Redis + WebSocket Streaming (Market + Heatmap)

## Scope
Covers Redis storage, pub/sub, and websocket delivery for:
- ticks (`trades`, `quotes`, `snapshots`)
- candles (`last`, `final`)
- heatmap (`indices + global merged sector view`)
- calendar events (`calendar_announcements`, `calendar_actions`)

Files:
- `data/streaming/redis_stream.go`
- `api/routes/web_socket.go`
- `api/routes/router.go`
- `data/streaming/kafka_market_processor.go`
- `data/engines/heatmap/heatmap_engine.go`

## Calendar Redis Keys
For NSE calendar downstream cache:
- `market.price.latest:calendar:nse:calendar_announcements`
- `market.price.latest:calendar:nse:calendar_actions`

Field model:
- Redis hash field key: uppercased `event_id`
- Value: strict JSON payload emitted by calendar Kafka consumer path

Delete behavior:
- `op = delete` removes hash field (`HDEL`) and still publishes update payload to pub/sub

## Calendar Pub/Sub Channels
- `market.price.latest:calendar:nse:calendar_announcements:updates`
- `market.price.latest:calendar:nse:calendar_actions:updates`

## Heatmap Redis Keys
For `NIFTY 50` (`NIFTY_50`):
- `heatmap:index:NIFTY_50` (gzip + versioned)
- `heatmap:summary:NIFTY_50` (gzip + versioned)
- `heatmap:indexes` (Redis set via `SADD`)
- `heatmap:sector:ALL` (gzip + versioned global merged sectors)

## Heatmap Sector Taxonomy
Global/sector heatmap views are emitted using this sector set:
- Auto
- Banking
- IT
- Pharma
- FMCG
- Energy
- Utilities
- Telecom
- Metals & Mining
- Capital Goods / Industrials
- Construction & Infrastructure
- Real Estate
- Consumer Durables
- Consumer Services / Retail
- Chemicals
- Logistics & Transportation
- Aerospace & Defense
- Exchange / Market Infrastructure
- Others

Notes:
- Utilities is separate from Energy.
- NSE index pseudo rows (for example NIFTY 50) are filtered before tile generation.
## Heatmap Pub/Sub Channels
- Per index: `heatmap:index:<INDEX_KEY>` (example `heatmap:index:NIFTY_50`)
- Global channel: `heatmap:global`
- Per sector: `heatmap:sector:<SECTOR_KEY>`

## Heatmap Replay Streams
Redis stream replay buffers are maintained per channel:
- `heatmap:replay:heatmap:index:<INDEX_KEY>`
- `heatmap:replay:heatmap:global`
- `heatmap:replay:heatmap:sector:<SECTOR_KEY>`

Each published heatmap delta envelope is appended via `XADD` with capped length (`MAXLEN ~ 512`), so reconnecting websocket clients can fetch recent deltas before consuming live pub/sub.
Per-index update payload (delta-only, no full bundle):
```json
{
  "version": 1,
  "index_name": "NIFTY 50",
  "index_key": "NIFTY_50",
  "updated_at": 1773912345678,
  "ttl_sec": 600,
  "delta_batch": {
    "type": "delta_batch",
    "index": "NIFTY 50",
    "seq": 10231,
    "timestamp": 1773912345678,
    "data": [
      { "symbol": "INFY", "p_change": 1.2, "color_bucket": "green" },
      { "symbol": "RELIANCE", "last_price": 2501.0 },
      { "symbol": "OLDCO", "deleted": true }
    ]
  }
}
```

Notes on `delta_batch.data`:
- Sparse delta: only changed fields are included for each symbol.
- Metadata fields like `industry` are snapshot-only.
- Delta fields are intentionally minimal: only `last_price`, `p_change`, `color_bucket`, and `deleted` are used.
- First ingest for an index emits snapshot only (delta data is empty).
- Deletions use `{ "symbol": "...", "deleted": true }`.
- Delta rows are ordered by impact (`abs(p_change)` desc), then by symbol.
- Index channel (`heatmap:index:<INDEX_KEY>`) publishes per-index `delta_batch`.
- Global channel (`heatmap:global`) carries `global_delta` only (no full sectors in realtime payload).
- Sector channels (`heatmap:sector:<SECTOR_KEY>`) carry sector-filtered `global_delta` rows (plus delete rows for safe cleanup).
- Snapshot key writes are throttled by snapshot sequence (first snapshot + every `N` updates).

Global update payload (delta-only realtime envelope):
```json
{
  "version": 1,
  "index_name": "GLOBAL",
  "index_key": "GLOBAL",
  "updated_at": 1773912345678,
  "ttl_sec": 600,
  "scope": "global",
  "changed_index": "NIFTY_50",
  "delta_batch": { "type": "global_delta", "index": "GLOBAL", "seq": 22011, "timestamp": 1773912345678, "data": [{ "symbol": "INFY", "p_change": 1.2 }] }
}
```

## TTL Policy
`heatmapTTL(...)`:
- Market hours (IST weekday 09:00-15:45): `10m` (first 10 minutes after open uses `1m`).
- Before open: TTL expires 1 minute before 09:00 IST (forces fresh open snapshot).
- After close/weekend: TTL expires 1 minute before next market open (next weekday 09:00 IST).

## Reliability + Safety
- `TxPipeline()` for heatmap write transaction.
- Heatmap persistence and pub/sub fanout run in separate pipelines (`TxPipeline` for writes, `Pipeline` for publishes).
- Retry up to 3 attempts with backoff.
- Internal Redis timeout guard (`2s`) per retry attempt.
- Snapshot payload guard (`compressed snapshot <= 1_000_000 bytes`).
- Realtime heatmap pub/sub payloads are gzip-compressed (`delta_batch` envelopes).
- Heatmap deltas are replayable from Redis Streams (`XADD` ring buffer per channel).
- Heatmap subscriber backpressure uses a latest-wins strategy (evict one queued row, enqueue newest).
- Redis layer does not compute deltas; only engine-generated deltas are published.
- Index catalog is maintained via Redis set (`SADD heatmap:indexes`).
- All-index lookups use `SMEMBERS` on those sets (no `SCAN`/`KEYS`).

## Metrics
`HeatmapPublishMetrics()`:
- `heatmap_publish_success_total`
- `heatmap_publish_fail_total`
- `redis_retry_total`

WebSocket metrics endpoint:
- `GET /v1/ws/market/metrics`

Sample response:
```json
{
  "stream": "market_ws",
  "metrics": {
    "ws_active_connections": 45,
    "ws_connections_total": 120,
    "ws_disconnects_total": 113,
    "ws_errors_total": 4,
    "calendar_updates_sent_total": 321,
    "heatmap_updates_sent_total": 9876,
    "ws_slow_client_drops_total": 12
  }
}
```
## WebSocket Delivery Behavior
- Heatmap subscription scopes:
  - `/global` -> `heatmap:global`
  - `/index/<INDEX>` -> `heatmap:index:<INDEX_KEY>`
  - `/sector/<SECTOR>` -> `heatmap:sector:<SECTOR_KEY>`
- Indexed stream: sends `snapshot` once, then prefers `delta_batch` from pub/sub (`heatmap_delta_batch` websocket message).
- `delta_batch` is produced by `HeatmapEngine.IngestRecordWithDeltas(...)` and forwarded by Redis.
- Sector view is built globally (merged across all latest indexes) and served from `heatmap:sector:ALL`.
- Indexed fallback: if `delta_batch` is missing, fallback is `LatestHeatmapViews(...)`.
- Global stream consumes `heatmap:global`; sector streams consume `heatmap:sector:<SECTOR_KEY>`.
- WebSocket layer drops stale/duplicate heatmap deltas by seq per delta scope/key.
- Live streams are batched in websocket layer (100ms / 64 max) before send.
- WebSocket does not merge/coalesce symbol deltas; merge/coalesce is owned upstream (engine/consumer/Redis publish path).
- Active websocket connections are capped (`20000`); above limit returns `503 Too many connections`.
- Per-connection pending queue is capped (`1000`); overflow is treated as slow client and connection is dropped.
- Calendar stream (`stream=calendar`) supports single or both calendar channels:
  - single: `calendar_channel=calendar_actions` or `calendar_channel=calendar_announcements`
  - both: `calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
- Calendar websocket snapshot reads Redis calendar cache hashes before live pub/sub updates.
- Write-timeout handling:
  - heatmap: timeout-dropped message closes connection to force reconnect/resync.
  - ticks/candles/calendar: timeout-dropped message is best-effort dropped and stream continues.

