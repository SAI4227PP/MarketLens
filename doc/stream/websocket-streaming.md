# WebSocket Streaming Guide

## Routes
- Stream: `/v1/ws/market/stream`
- Metrics: `/v1/ws/market/metrics`

## Query Params
- `provider`: `nse` | `alpaca`
- `stream`: `ticks` | `candles` | `heatmap`
- `index`: optional for heatmap (`NIFTY 50`)
- `topic`: optional heatmap topic selector
  - `/global`
  - `/sector/<SECTOR_NAME>` (example `/sector/IT`)
  - `/index/<INDEX_NAME>` (example `/index/NIFTY 50`)
- `snapshot`: `true|false` (default `true`)
- `interval`: candles interval

## Runtime Behavior
- Write timeout per message: `2s`
- Heartbeat ping: every `30s` (`5s` ping timeout)
- Read pump enabled to detect dead clients and close stream loop
- Blocking select loops (no busy-spin loop)
- Slow-client drop threshold: 3 consecutive write timeouts

## Message Format
Live updates use typed envelope:
```json
{
  "type": "trade_update",
  "stream": "ticks",
  "provider": "nse",
  "data": { "...": "..." }
}
```

Heatmap uses snapshot + delta sync flow:
1. `snapshot` once on connect
2. `heatmap_delta_batch` for live updates (engine-generated sparse deltas, skipped on first ingest until baseline snapshot exists; delta rows are impact-prioritized by `abs(p_change)`)

Heatmap delta sample:
```json
{
  "type": "heatmap_delta_batch",
  "stream": "heatmap",
  "provider": "nse",
  "data": {
    "index_key": "NIFTY_50",
    "index_name": "NIFTY 50",
    "version": 1,
    "updated_at": 1773912345678,
    "ttl_sec": 600,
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

Compatibility note:
- Server also includes `deltas` as an alias of `data` in this envelope for backward compatibility.
- Frontend should track `lastSeq` per index and ignore deltas where `seq <= lastSeq`.
- On reconnect, reset `lastSeq` from snapshot `data.snapshot.seq`.

## Batching
Live update streams (`ticks`, `candles`, `heatmap`) are batched:
- Flush interval: `100ms`
- Max batch size: `64`

When batch size > 1, websocket sends:
```json
{
  "type": "batch",
  "stream": "heatmap",
  "provider": "nse",
  "count": 3,
  "data": [
    { "type": "heatmap_delta_batch", "stream": "heatmap", "provider": "nse", "data": { "...": "..." } },
    { "type": "heatmap_delta_batch", "stream": "heatmap", "provider": "nse", "data": { "...": "..." } }
  ]
}
```

If exactly one pending message exists, server sends single-message envelope (not a batch wrapper).

## Encoding Path
WebSocket writes use pre-encoded JSON:
- `json.Marshal(payload)`
- `conn.Write(..., websocket.MessageText, bytes)`

This replaces per-write `wsjson.Write` allocations.

## Observability
- `ws_connections_total`
- `ws_disconnects_total`
- `ws_errors_total`
- `heatmap_updates_sent_total`
- `ws_slow_client_drops_total`

Metrics endpoint example:
```http
GET /v1/ws/market/metrics
```

## Heatmap Behavior
### Indexed Heatmap
`/v1/ws/market/stream?provider=nse&stream=heatmap&index=NIFTY%2050`
1. Send initial snapshot.
2. Subscribe `heatmap:index:<INDEX_KEY>`.
3. Read recent replay deltas from Redis Stream buffer (`XREVRANGE`) and send them first.
4. Prefer wrapped `delta_batch` from live pub/sub and send `heatmap_delta_batch`.
5. If `delta_batch` is missing, fallback to `LatestHeatmapViews(...)`.

### All-Indices Heatmap
`/v1/ws/market/stream?provider=nse&stream=heatmap`
1. Send initial all-index sectors snapshot.
2. Subscribe `heatmap:global`.
3. Read recent replay deltas from Redis Stream buffer (`XREVRANGE`) and send them first.
4. Prefer `heatmap_delta_batch` when `delta_batch` is present in global payload.
5. Otherwise consume `heatmap_update` metadata (full sectors come from snapshot).
6. Fallback to `LatestAllHeatmapSectors(...)` when payload is missing.

### Topic-Segmented Heatmap
Use `topic` for selective subscriptions:
- Global: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/global`
- Sector: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/sector/IT`
- Index: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/index/NIFTY%2050`

Notes:
- `topic` narrows payload fanout for clients.
- `index` query param remains supported for backward compatibility.
- `/global` uses snapshot + delta flow (`snapshot`, then `heatmap_delta_batch` when available) from `heatmap:global`.
- `/sector/<name>` subscribes `heatmap:sector:<SECTOR_KEY>` and prefers `heatmap_delta_batch` when `delta_batch` exists.

## Notes
- Heatmap updates are Redis pub/sub backed with Redis Stream replay buffers for reconnect gap coverage.
- Kafka market processor must be running for fresh heatmap data.




