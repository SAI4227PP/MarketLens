# Heatmap Engine Professional Guide

## 1. Scope
This guide documents the real-time heatmap engine used for index constituent ingest, per-index snapshots, sparse deltas, and global merged sector views.

Primary implementation files:
- `data/engines/heatmap/heatmap_engine.go`
- `data/streaming/kafka_market_processor.go`
- `data/streaming/redis_stream.go`
- `api/routes/web_socket.go`

---

## 2. Engine API
Core methods in `HeatmapEngine`:
- `IngestRecord(record map[string]any) (HeatmapSnapshot, error)`
- `IngestRecordWithDeltas(record map[string]any) (HeatmapSnapshot, HeatmapDeltaBatch, error)`
- `Latest(indexName string) (HeatmapSnapshot, bool)`
- `AllLatest() map[string]HeatmapSnapshot`
- `BuildGlobalSectorView() ([]SectorHeatmap, error)`
- `BuildSectorView(indexName string) ([]SectorHeatmap, error)` (compat wrapper; delegates to global view)
- `Metrics() map[string]int64`
- `PruneStaleGlobalState(cutoffMs int64) int`

---

## 3. Input Contract (Index Record)
Expected fields in index ingest record:
- `index_name` (required)
- `timestamp` (optional; defaults to current UTC millis)
- `constituents` (required array)

Each constituent row should include:
- `symbol` (required)
- `lastPrice` (required > 0)
- `ffmc` (required > 0)
- `change` (optional)
- `pChange` (optional)
- `updated_at` or `updatedAt` (optional; used for cross-index freshness dedup)
- `meta.industry` (optional)

Invalid/empty records are rejected and counted in `errors_total`.

---

## 4. Snapshot Model
`HeatmapSnapshot` fields:
- `index_name`
- `timestamp`
- `generated_at`
- `seq`
- `tiles`
- `summary`

`HeatmapTile` highlights:
- `symbol`, `industry`
- `last_price`, `change`, `p_change`
- `updated_at` (critical for cross-index symbol conflict resolution)
- `size_weight` (normalized within index snapshot)
- `color_score`, `color_bucket`

Summary includes:
- advances/declines/unchanged
- average percent change
- total FFMC

---

## 5. Delta Model
`HeatmapDeltaBatch`:
- `type` (`delta_batch` for index stream, `global_delta` for merged/global stream)
- `index`
- `seq`
- `timestamp`
- `data` (`[]HeatmapDelta`)

`HeatmapDelta` row semantics:
- always includes `symbol`
- changed fields only (`last_price`, `p_change`, `color_bucket`)
- removals use `{ "symbol": "...", "deleted": true }`

Behavior:
- First snapshot for an index returns no live deltas (`data=nil`) to seed baseline state.
- Delta rows are ordered by impact (descending), then symbol.
- Sequence is monotonic per engine instance (`deltaSeq`, `globalDeltaSeq`).

---

## 6. Cross-Index Symbol Resolution
Global symbol state is maintained in-memory and resolved by freshness/priority:
- `globalTiles map[string]*HeatmapTile` stores merged symbol tile by pointer.
- `globalTilesBySymbolIndex` tracks symbol membership across indexes.
- `globalBestIndex` caches the best source index per symbol.
- `symbolBestHeaps` + `symbolIndexVersion` provide fast best-candidate selection without scanning all indexes per update.
- Symbol candidate heaps use a soft cap + rebuild to avoid unbounded stale heap growth under heavy churn.

Resolution policy:
1. Newer `updated_at` wins.
2. Tie-breaker uses higher `FFMC`.

---

## 7. Global Sector View (Incremental)
Global sector state is updated incrementally on every merged symbol add/remove/update:
- `sectorViews map[string]SectorHeatmap`
- `sectorAggregates map[string]sectorAggregate`
- `sectorTileIndex map[string]map[string]int` for O(1) tile updates/removals within sector views.

`BuildGlobalSectorView()`:
- Uses incremental state + cache (`globalSectorCache`, `globalSectorDirty`).
- Applies final global `size_weight` normalization using current `globalTotalFFMC`.
- Sorts sectors by weight, then sector name.
- Sector tiles are maintained incrementally in sorted order (`sectorTileIndex`), so the build path does not re-sort each sector tile list on every call.

This avoids full dirty-sector rebuild scans from buckets on each update path.

---

## 7A. Sector Mapping

`normalizeSector(...)` maps industries into these sectors:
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

Mapping notes:
- Utilities and Energy are intentionally separate.
- Broad substring pitfalls are avoided (for example no generic contains("it") rule).

## 7B. Pseudo Row Filtering
NSE index payloads can contain index-level pseudo rows (NIFTY 50, NIFTY BANK, etc.) alongside real constituents.
These pseudo rows are filtered during ingest (isIndexPseudoSymbol) and are not emitted as tiles in sector views.

---
## 8. Caching and Performance
To reduce repeated recomputation:
- Engine maintains:
  - `globalSectorCache []SectorHeatmap`
  - `globalSectorDirty bool`
- Any successful ingest marks cache dirty.
- `BuildGlobalSectorView()` returns cached result when not dirty.
- Ingest triggers asynchronous debounced global-sector cache refresh (`requestGlobalSectorBuild`) to keep ingest latency low.

Additional performance choices:
- 64-shard global symbol state (`symbolShards [64]`) reduces lock contention on hot ingest paths.
- Each shard owns symbol maps (`globalTiles`, best-index heap/version state) behind its own mutex.
- `stateMu` now protects only per-index snapshot/tile maps; global merge+sector updates are no longer serialized behind one lock.
- Read-mostly index lookup is served via `tilesLookup atomic.Value` storing a `*tilesIndexStore` (backed by `sync.Map`), so hot paths do not rebuild/copy `map[index]tiles` on each ingest.
- Ingest updates only the changed index entry in the lookup store (`StoreIndex(indexKey, currIndexTiles)`), removing prior O(index_count) top-level map copy overhead.
- Per-index `cloneTileMap(...)` is intentionally retained before mutation to preserve snapshot immutability and avoid aliasing/races.
- Typed delta rows (`HeatmapDelta`) instead of per-row `map[string]any` allocations.
- Scratch allocations for delta/sector builds are pooled with `sync.Pool` (`borrowHeatmapDeltaSlice`, `borrowSectorHeatmapSlice`) to reduce GC pressure.
- Periodic `globalTotalFFMC` recomputation reduces long-run floating-point drift from incremental add/subtract updates.

---

## 9. Redis + WebSocket Integration
Pipeline summary:
1. Kafka `indices` message decoded.
2. `IngestRecordWithDeltas(...)` updates engine state.
3. `BuildGlobalSectorView()` produces merged sectors.
4. Redis publishes:
   - per-index snapshot/summary/delta
   - global sectors (`heatmap:sector:ALL`)
   - pub/sub channel updates (`heatmap:*`)
5. WebSocket heatmap stream sends snapshot first, then forwards delta batches (stale-seq guard + batching only; no WS-side symbol merge/coalesce). Supports `/global`, `/index/<INDEX>`, and `/sector/<SECTOR>` topics, with active-connection and per-client pending-queue guards.

---

## 10. Metrics
`HeatmapEngine.Metrics()`:
- `processed_total`
- `errors_total`
- `stale_drop_total`
- `indexes_cached`

Use with Redis/WebSocket metrics for end-to-end visibility.

---

## 11. Frontend Contract Notes
Recommended client behavior:
- Replace local state on `snapshot`.
- Apply `delta_batch` patches into existing symbol map.
- Ignore stale deltas by sequence (`incoming.seq <= lastSeq`).
- Handle deletions explicitly.

Pseudo-flow:
```js
if (msg.type === "snapshot") state = snapshotToMap(msg.data)
if (msg.type === "delta_batch") {
  if (msg.seq <= lastSeq) return
  for (const d of msg.data) {
    if (d.deleted) delete state[d.symbol]
    else state[d.symbol] = { ...state[d.symbol], ...d }
  }
  lastSeq = msg.seq
}
```

---

## 12. Operational Notes
- Engine state is in-memory per process.
- Sequence is process-local (not globally coordinated across multiple service replicas).
- Pruning safeguards:
  - Periodic stale pruning (`PruneStaleGlobalState`) every configured ingest cadence.
  - Size-threshold pruning using `MaxGlobalSymbols`.
- Global symbol selection safeguards:
  - Soft-capped best-candidate heap per symbol to control memory growth.
  - Pointer reuse for `globalTiles` entries to reduce GC churn.
- For horizontal scale, treat Redis payloads as source of truth for clients and ensure frontend applies sequence guards.

