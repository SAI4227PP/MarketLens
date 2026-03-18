# ClickHouse Professional Guide

## 1. Scope
This guide documents the ClickHouse layer used by MarketLens for:
- real-time tick ingestion
- REST payload archival
- security master and fundamentals snapshots
- factor/macro/earnings analytics tables and materialized views
- low-latency query serving for engines (screener, backtest, risk, portfolio, correlation, timeseries, search)

Primary implementation files:
- `data/storage/clickhouse_store.go`
- `data/storage/clickhouse_query_client.go`
- `data/storage/clickhouse_client.rs`
- `data/streaming/clickhouse_stream.go`

---

## 2. Architecture Overview
```text
Connectors/Engines
      |
      |  (MarketDataRecord / MarketEvent)
      v
+-------------------------------+
| ClickHouseRecordStore         |
| - Save()      -> rest_data    |
| - SaveTick()  -> prices_intraday |
| - Setup()     -> DDL + MVs    |
+-------------------------------+
      |
      +---- direct HTTP INSERT (JSONEachRow)
      |
      +---- optional Kafka pipeline (env-driven)
              ticks_kafka -> MV/aggregator -> prices_intraday
```

Query path:
```text
API Route -> Engine -> ClickHouseQueryClient -> ClickHouse HTTP API
```

---

## 3. Key Functions

### 3.0 Runtime Defaults
- Go store (`NewClickHouseRecordStore`):
  - endpoint default: `http://localhost:8123`
  - database default: `market_data`
  - REST table default: `rest_data`
- Rust client (`ClickhouseClient::new`, `with_target`):
  - endpoint default: `http://localhost:8123`
  - database default/fallback: `market_data`
  - default raw table (legacy compatibility): `ticks`

### 3.1 Storage and Schema
- `NewClickHouseRecordStore(...)`
  - Creates the store, default endpoint/database/table, and table-ensure cache.
- `(*ClickHouseRecordStore).Setup(ctx)`
  - Creates database, core tables, materialized views, indexes/projections, and optional Kafka pipeline.
- `(*ClickHouseRecordStore).createRestTable(ctx)`
  - Creates `rest_data` with `provider/category/endpoint/exchange/currency/symbol/payload/hash/fetched_at`.
- `(*ClickHouseRecordStore).EnsureTickTable(ctx, table)`
  - Legacy raw-event table schema helper.
- `(*ClickHouseRecordStore).ensureTickTableOnce(ctx, table)`
  - Ensures a table once per process/table to avoid repeated DDL checks.
  - Uses `sync.Map` + per-table mutex locking to prevent concurrent initialization races.

### 3.2 Ingestion
- `(*ClickHouseRecordStore).Save(ctx, record)`
  - Persists normalized REST records with inferred `exchange/currency` when missing.
- `(*ClickHouseRecordStore).SaveTick(ctx, table, tick)`
  - Legacy raw-event insert path (compatibility mode).
  - Tick payload includes `price`, `size`, `bid`, `ask`, `bid_size`, `ask_size`, and quality metadata.
- Canonical bar storage:
  - `prices_intraday` for aggregated 1s/5s/1m/5m/15m/1h bars
  - `prices_daily` for daily OHLCV bars
- `(*ClickHouseRecordStore).setupKafkaTickPipelineFromEnv(ctx)`
  - Configures Kafka ingestion path (legacy raw-event pipeline).
- `(*ClickHouseRecordStore).exec(ctx, query, body)`
  - Central ClickHouse HTTP executor (supports gzip payloads).

### 3.3 Query Serving
- `NewClickHouseQueryClient(...)`
  - HTTP client pooling/timeouts for read paths.
- `(*ClickHouseQueryClient).QueryJSONEachRow(...)`
  - Parameterized, safe query execution used by engines.
- `normalizeClickHouseParamKey(key)`
  - Sanitizes parameter keys before attaching as `param_*`.

### 3.4 Streaming Bridge
- `(*ClickHouseStream).Setup(ctx)`
  - Calls store setup + table ensure.
- `(*ClickHouseStream).Publish(ctx, evt)`
  - Legacy raw-event publish path; canonical bar queries read from `prices_intraday`/`prices_daily`.

---

## 4. Data Model (High-Level)

### 4.1 Raw/Operational
- `rest_data`: full REST payload archive with dimensions.
- Legacy raw-event tables (`ticks*`) may still exist for compatibility.
  - Tick schemas include `bid_size` and `ask_size` columns for quote depth sizing.
- Canonical market bars:
  - `prices_intraday`
  - `prices_daily`

### 4.2 Security Master / Fundamentals
- `exchanges`
- `instruments`
- `instrument_identifiers`
- `fundamentals`
- `financial_statements`
- `earnings`
- `ratios`

### 4.3 Factor/Fundamental
- `fundamentals_timeseries`
- `fundamental_factors`
- `factor_timeseries`
- `factor_deltas`
- `factor_snapshot`
- `factor_rank_snapshot`
- `factor_rank_intraday` (precomputed intraday screener score)
- `factor_rank_daily` (precomputed daily screener score)
- `factor_rank_sector` (sector-relative screener score/ranks)
- `feature_store` (feature repository; partitioned by `(toYYYYMM(date), exchange)`)

### 4.4 Market/Return/Macro
- `prices_daily`
- `daily_returns`
- `macro_data`
- `macro_features_daily`
- `macro_signals_daily`
- `asset_factors_daily`

### 4.5 Earnings/Search
- `nasdaq_earnings_calendar`
- `nasdaq_stock_earnings`
- `nasdaq_earnings_estimate`
- `earnings_analytics`
- `latest_market_cap`
- `alpha_strategies` (strategy registry metadata and scores)
- `strategy_returns` (daily strategy performance timeseries: return/drawdown/equity)
- `strategy_genomes` (genetic lineage store: weights, parents, generation, mutation rate)
- `strategy_metrics` (research diagnostics history: sharpe/drawdown/win_rate/turnover/capacity/alpha_decay)
- `strategy_allocations` (meta-strategy optimizer output: per-run strategy weights and portfolio-level stats)
- `strategy_health` (alpha decay monitor snapshots: rolling sharpes, decay score, status, allocation multiplier)

---

## 5. Materialized View Topology
```text
factor_timeseries
   |- mv_factor_agg_1m  -> factor_agg_1m
   |- mv_factor_agg_5m  -> factor_agg_5m
   |- mv_factor_agg_1h  -> factor_agg_1h
   `- mv_prices_daily   -> prices_daily
                          `- mv_daily_returns -> daily_returns

nasdaq_stock_earnings
   `- mv_earnings_analytics -> earnings_analytics

nasdaq_earnings_calendar
   `- mv_latest_market_cap -> latest_market_cap

macro_data
   |- mv_macro_features_daily -> macro_features_daily
   `- mv_macro_signals_daily  -> macro_signals_daily

instruments + fundamentals + latest ratios + latest earnings
   |- mv_factor_snapshot      -> factor_snapshot
   |- mv_asset_factors_daily  -> asset_factors_daily
   `- mv_feature_store_from_factor_snapshot -> feature_store

factor_snapshot
   |- mv_factor_rank_intraday -> factor_rank_intraday
   |- mv_factor_rank_daily    -> factor_rank_daily
   `- mv_factor_rank_sector   -> factor_rank_sector
```
---

## 6. Latency Model and Targets

### 6.1 Write Path Targets (single row, local network)
- Tick direct insert (`SaveTick`): p50 3-10 ms, p95 15-40 ms
- REST insert (`Save`): p50 5-15 ms, p95 20-60 ms
- Kafka pipeline mode: producer latency low, end-to-end visibility depends on Kafka + MV lag

### 6.2 Read Path Targets (engine queries)
- Simple filtered scans (indexed dimensions): p50 10-40 ms, p95 50-150 ms
- Aggregated factor/returns queries: p50 20-80 ms, p95 80-250 ms
- Score-mode screener via `factor_rank_intraday`: typically lower than on-the-fly score computation
- AlphaLab graph mode (`source=feature`) read cost scales with generated feature count and lookback window.

### 6.3 Latency Budget (typical API request)
```text
HTTP/API overhead                 2-10 ms
Engine validation/param build     1-5 ms
ClickHouse query execution       10-150 ms
JSON decode + response           2-20 ms
Total                            15-185 ms (normal)
```

Note:
- Numbers are practical targets, not hard guarantees.
- Use production metrics/traces to baseline your hardware and data volume.
- For Alpha Research Graph scale control, cap per-run graph feature materialization via `graph_budget` to limit ClickHouse compute pressure.
- Rolling operators (`mean_20d`, `vol_30d`) use window functions over `(exchange, currency, symbol, date)` and should be budgeted accordingly.

---

## 7. Multi-Market Correctness Rules
- Always carry `symbol + exchange + currency` in storage and API payloads.
- Prefer exchange-qualified symbol tuple filtering for request universes:
  - `(exchange, symbol) IN (...)`
- Add explicit currency predicates only when required by the engine/use case:
  - `AND currency = {currency:String}`
- Partition/order keys must include exchange for symbol collision safety.
- Never assume symbol uniqueness across markets.
- `feature_store` specifically uses `PARTITION BY (toYYYYMM(date), exchange)` to improve multi-exchange pruning.
---

## 8. Performance Practices
- Use `LowCardinality(String)` for exchange/currency/categorical fields.
- Keep ORDER BY aligned to query predicates (exchange-first where relevant).
- Use MVs for hot aggregations and precomputed ranking.
- Keep heavy runtime joins out of request path when possible.
- Use projections/indexes for common screener and factor filters.
- Keep HTTP client pooling enabled (`MaxIdleConns`, `MaxIdleConnsPerHost`).

---

## 9. Operations Checklist
- Run `Setup()` before serving API traffic.
- Validate env-driven Kafka settings:
  - `KAFKA_BROKERS`
  - `KAFKA_TOPIC_PREFIX` / `KAFKA_TICKS_TOPIC`
  - `CLICKHOUSE_TICKS_TABLE`
  - `CLICKHOUSE_TICKS_SPLIT_BY_EXCHANGE`
  - `CLICKHOUSE_KAFKA_TICKS_TABLE`
  - `CLICKHOUSE_KAFKA_GROUP`
- Monitor:
  - query latency p50/p95/p99
  - MV lag/freshness
  - insert errors and timeout rate
  - table part growth/merge pressure

---

## 10. Future Upgrades
- Add retention policies by table category.
- Add rollup compaction strategy for high-frequency `prices_intraday` partitions.
- Add query observability dashboards per engine.
- Add explicit SLOs per endpoint and enforce with alerting.

---

## 11. Advanced Quant Optimization: Pre-Ranked Factor Tables

This is a proven hedge-fund pattern for very high query volumes.

### 11.1 Why this matters
Classic screener query pattern:
```sql
SELECT symbol, pe, roe
FROM factor_snapshot
WHERE exchange = 'NSE'
  AND pe < 15
  AND roe > 20
ORDER BY roe DESC
LIMIT 20
```

Even with indexes/projections, ClickHouse still performs:
- range reads
- filter evaluation
- runtime sort

At scale this can be 50-200+ ms depending on cardinality and merge state.

### 11.2 Rank-table pattern
Persist rank columns physically and query by rank thresholds.

Reference schema pattern:
```sql
CREATE TABLE factor_rank_intraday (
  exchange LowCardinality(String),
  currency LowCardinality(String),
  date Date,
  symbol String,
  pe Float64,
  roe Float64,
  pb Float64,
  market_cap Float64,
  pe_rank UInt32,
  roe_rank UInt32,
  pb_rank UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (exchange, date, roe_rank, symbol);
```

Fast query pattern:
```sql
SELECT symbol, roe
FROM factor_rank_intraday
WHERE exchange = 'NSE'
  AND roe_rank <= 20;
```

### 11.3 Sector-rank extension
Add sector-partitioned rank columns for smart-beta style scans:
- `sector_roe_rank`
- `sector_pe_rank`
- `sector_pb_rank`

Query:
```sql
SELECT symbol
FROM factor_rank_intraday
WHERE exchange = 'NSE'
  AND sector = 'BANK'
  AND sector_roe_rank <= 5;
```

### 11.4 Projection for screener hot path
```sql
ALTER TABLE factor_rank_intraday
ADD PROJECTION fast_screen
(
  SELECT symbol, roe, pe, pb, market_cap
  ORDER BY (exchange, date, roe_rank)
);
```

### 11.5 Current MarketLens status
- Implemented:
  - `factor_rank_intraday` table
  - `mv_factor_rank_intraday` materialized view
  - `factor_rank_daily` + `mv_factor_rank_daily`
  - `factor_rank_sector` + `mv_factor_rank_sector`
  - precomputed composite score for screener score mode with neutralization:
    - `raw_score = 0.3*roe + 0.2*profit_margin + 0.2*revenue_growth + 0.2*ifNull(earnings_momentum,0) - 0.1*pe`
    - `sector_neutral = raw_score - avg(raw_score) OVER (PARTITION BY exchange,currency,time_anchor,sector)`
    - `score = sector_neutral - avg(sector_neutral) OVER (PARTITION BY exchange,currency,time_anchor,market_cap_decile)`
  - screener score-mode routing:
    - default -> latest intraday bucket
    - `strategy=daily` -> latest daily date
    - `strategy=sector` -> latest sector-ranked date
- Next step for maximum speed:
  - add explicit percentile buckets (`top_1pct`, `top_5pct`)
  - add score-decile rollups for faster UI pagination
  - serve top-N filters directly from rank predicates
### 11.6 Recommended rank-table set
- `factor_rank_intraday`
- `factor_rank_daily`
- `factor_rank_sector`

These support:
- ultra-fast screeners
- alpha selection pipelines
- portfolio candidate generation
- risk-aware universe pruning


