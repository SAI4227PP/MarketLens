# WebSocket Streaming Guide

## Routes
- Stream: `/v1/ws/market/stream`
- Metrics: `/v1/ws/market/metrics`

## Query Params
- `provider`: `nse` | `alpaca`
- `stream`: `ticks` | `candles` | `calendar` | `heatmap`
- Stream aliases accepted by server:
  - `ticker` / `tick` -> `ticks`
  - `candle` / `condle` -> `candles`
  - `events` -> `calendar`
- `calendar_channel`: calendar stream selector
  - `calendar_announcements`
  - `calendar_actions`
  - `calendar_events`
  - use one value for a single channel, or repeat parameter to subscribe to both
    - `...&calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
- `index`: optional for heatmap (`NIFTY 50`)
- `topic`: optional heatmap topic selector
  - `/global`
  - `/sector/<SECTOR_NAME>` (example `/sector/IT`)
  - `/index/<INDEX_NAME>` (example `/index/NIFTY 50`)
- `snapshot`: `true|false` (default `true`)
- `interval`: candles interval
- `include_final`: candles only (`true|false`)
- `snapshot_limit`: ticks/candles/calendar snapshot size (bounded by server)

## Quick URLs
Production (`wss`):
- NSE Ticker: `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=ticker`
- NSE Candle: `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=candle&interval=1m`
- NSE Heatmap (global): `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=heatmap`
- NSE Heatmap (index): `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/index/NIFTY%2050`
- NSE Calendar (both channels): `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
- NSE Calendar (announcements): `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_announcements`
- Alpaca Ticker: `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=alpaca&stream=ticker`
- Alpaca Candle: `wss://backend.trackeatfit.me/v1/ws/market/stream?provider=alpaca&stream=candle&interval=1m`

Local (`ws`):
- NSE Ticker: `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=ticker`
- NSE Candle: `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=candle&interval=1m`
- NSE Heatmap (global): `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=heatmap`
- NSE Heatmap (index): `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/index/NIFTY%2050`
- NSE Calendar (both channels): `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
- NSE Calendar (actions): `ws://localhost:8080/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_actions`
- Alpaca Ticker: `ws://localhost:8080/v1/ws/market/stream?provider=alpaca&stream=ticker`
- Alpaca Candle: `ws://localhost:8080/v1/ws/market/stream?provider=alpaca&stream=candle&interval=1m`

Notes:
- Heatmap URLs above are NSE-focused; use `ticks`/`candles` for Alpaca validation.
## Runtime Behavior
- Active connection cap: `20000` (above this returns `503`)
- Write timeout per message: `2s`
- Heartbeat ping: every `30s` (`5s` ping timeout)
- Read pump enabled to detect dead clients and close stream loop
- Slow-client timeout threshold: `3` consecutive write timeouts
- Pending queue hard limit per connection: `1000` messages
- Heatmap Redis subscription buffer: `4096`
- Batching enabled for all streams (`ticks`, `candles`, `calendar`, `heatmap`)

Timeout behavior by stream:
- `heatmap`: timeout-dropped message closes connection so client reconnects/resyncs.
- `ticks`/`candles`/`calendar`: timeout-dropped message is best-effort dropped; stream continues.

Backpressure behavior:
- `ticks`, `candles`, and `calendar` use latest-wins draining under burst load.
- Heatmap uses seq-based stale filtering (`seq <= lastSeq` dropped per scope/key).
- When heatmap pending queue is full, server keeps higher-impact updates and drops lower-impact ones (`abs(p_change)`, deletions highest).
- Heatmap delta envelopes include `impact_max` and each row may include `impact` (used by WS priority dropping).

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
2. `heatmap_delta_batch` for live updates (engine-generated sparse deltas; rows impact-prioritized by `abs(p_change)`)

Calendar stream flow:
1. optional `snapshot` once on connect from Redis calendar cache hashes (single channel snapshot for one `calendar_channel`, combined snapshot when both channels are requested)
2. live Redis pub/sub updates are forwarded as typed calendar envelopes

Calendar live message types:
- `calendar_insert`
- `calendar_update`
- `calendar_delete`

Calendar live message sample:
```json
{
  "type": "calendar_update",
  "stream": "calendar",
  "provider": "nse",
  "data": {
    "op": "update",
    "event_id": "NSE:RELIANCE:ANNOUNCEMENT:20260322",
    "symbol": "RELIANCE",
    "calendar_channel": "calendar_announcements",
    "updated_at": 1773912345678
  }
}
```

Calendar snapshot sample:
```json
{
  "type": "snapshot",
  "stream": "calendar",
  "provider": "nse",
  "calendar_channel": "calendar_announcements,calendar_actions",
  "data": [
    {
      "op": "update",
      "event_id": "NSE:RELIANCE:ANNOUNCEMENT:20260322",
      "calendar_channel": "calendar_announcements"
    }
  ]
}
```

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

Compatibility notes:
- Frontend should track `lastSeq` per delta scope/key and ignore deltas where `seq <= lastSeq`.
- Frontend should ignore unknown delta metadata fields (for example `impact_max`, row-level `impact`) and only apply business fields it needs.

## Batching
Live update streams (`ticks`, `candles`, `calendar`, `heatmap`) are batched:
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
WebSocket writes use pre-encoded JSON via pooled buffers:
- `encodeJSONPayload(payload)`
- `json.NewEncoder(buffer)` with `sync.Pool`
- `conn.Write(..., websocket.MessageText, bytes)`

## Observability
- `ws_active_connections`
- `ws_connections_total`
- `ws_disconnects_total`
- `ws_errors_total`
- `ticks_updates_sent_total`
- `candles_updates_sent_total`
- `calendar_updates_sent_total`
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
5. If payload is non-delta (legacy shape), forward as `heatmap_update`.

### Global Heatmap
`/v1/ws/market/stream?provider=nse&stream=heatmap`
1. Send initial global sectors snapshot.
2. Subscribe `heatmap:global`.
3. Read recent replay deltas from Redis Stream buffer (`XREVRANGE`) and send them first.
4. Prefer `heatmap_delta_batch` when `delta_batch` is present.
5. Otherwise forward `heatmap_update` payload.

### Topic-Segmented Heatmap
Use `topic` for selective subscriptions:
- Global: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/global`
- Sector: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/sector/Telecom`
- Index: `/v1/ws/market/stream?provider=nse&stream=heatmap&topic=/index/NIFTY%2050`

Notes:
- `topic` narrows payload fanout for clients.
- `index` query param remains supported for backward compatibility.
- `/global` maps to `heatmap:global`.
- `/sector/<name>` maps to `heatmap:sector:<SECTOR_KEY>`.
- `/index/<name>` maps to `heatmap:index:<INDEX_KEY>`.

### Sector Taxonomy
Current heatmap sector mapping includes:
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
- Utilities is intentionally separate from Energy.
- NSE index pseudo rows like NIFTY 50 are filtered at ingest and are not emitted as sector tiles.
## Notes
- Heatmap updates are Redis pub/sub backed with Redis Stream replay buffers for reconnect gap coverage.
- Kafka market processor must be running for fresh heatmap data.


## Troubleshooting
- Connected but snapshot is empty (quotes/snapshots/trades all empty):
  - Upstream connector/processor path has no fresh events in Redis yet.
  - Verify runtime startup logs for market runtime started source=<provider>.
  - Verify Redis hash size for active stream key (for example HLEN market.price.latest).
- Alpaca stream connected but no data is arriving:
  - Check runtime status: `GET /v1/ws/alpaca/status`.
  - If stopped, start runtime: `POST /v1/ws/alpaca/start`.
  - Reconnect client to `/v1/ws/market/stream?provider=alpaca&stream=ticks` or `...&stream=candles&interval=1m` and verify snapshot/live envelopes.- Browser websocket tool shows generic connect error while backend works in wscat:
  - Tool may be enforcing browser-origin constraints; verify with a native WS client.
  - Backend WS handler now allows cross-origin upgrades for market stream clients.
- NSE connector logs DNS lookup errors:
  - Ensure backend service has outbound internet egress (not only internal Docker network).
  - Set stable DNS resolvers for backend container in docker-compose.yml.
- Using Cloudflare Tunnel but NSE still fails:
  - Tunnel is ingress-only; backend still needs outbound DNS/HTTPS access to NSE endpoints.
- NSE connector logs repeated upstream fetch failures:
  - Ensure request headers are browser-like (User-Agent, Origin, Referer, Sec-Fetch-*).




