# Implementation Guide (Professional Quant Standard)

## 1. Purpose and Scope
This guide defines the engineering standard for implementing quant features in `MarketLens`, from market-data ingestion through factor computation, risk gating, API exposure, and production monitoring.

Primary goals:
- Deterministic and reproducible analytics.
- Low-latency and fault-tolerant processing.
- Strict risk and data-quality controls.
- Clear research-to-production lifecycle.

## 2. System Context
Repository domains:
- `data/connectors`, `data/ingestion`, `data/streaming`, `data/storage`: market-data intake, normalization, transport, and persistence.
- `analysis/`, `features/`: analytics and alpha/factor engines (`momentum`, `volatility`, `orderflow`, `sentiment`).
- `services/`: orchestration and business logic.
- `api/`: operator/client-facing endpoints.
- `monitoring/`: feed health, latency tracking, and runtime reliability.
- `config/`: environment, provider, and analysis configuration.
- `utils/`: shared infrastructure (time and logging utilities).

## 3. Engineering Principles
- Correctness before optimization: prove outputs, then tune latency.
- Deterministic by default: same input window must produce same output.
- Explicit data contracts: schema/versioned payloads across boundaries.
- Safe degradation: stale/partial input should downgrade behavior, not crash.
- Observability as a feature: every critical path must be measurable.

## 4. Quant Development Lifecycle
1. Problem Framing
- Define hypothesis, signal horizon, instruments/universe, and target metric.
- Document assumptions and invalidation criteria.

2. Research Spec
- Define raw inputs, transformations, and expected feature distribution.
- Define warm-up window, resampling policy, and missing-data behavior.

3. Design Review
- Interface contract for connector -> normalizer -> feature engine -> service -> API.
- Latency budget and failure modes (provider outage, delayed ticks, schema drift).

4. Implementation
- Build in the appropriate module with isolated responsibilities.
- Wire with config-based parameters, not hard-coded constants.

5. Validation
- Backtest/offline replay on fixed snapshots.
- Out-of-sample and regime-based checks.
- Stress and chaos testing for degraded feeds.

6. Controlled Release
- Canary rollout with side-by-side shadow metrics.
- Promote only after stability and metric thresholds are met.

## 5. Data and Interface Standards
### 5.1 Market Data Contract
Each event/frame should include:
- `symbol`
- `source`
- `event_time` (exchange time, UTC normalized)
- `ingest_time` (system receive time)
- `sequence` or monotonic source cursor
- payload fields (price, size, side, venue, etc.)

Rules:
- No implicit timezone handling. Store UTC internally.
- Preserve provider provenance and original sequence where possible.
- Never silently coerce invalid numeric values (NaN/inf/negative where forbidden).

### 5.2 Normalization Rules
- Centralize unit conversions (currency, notional, bps, lot size).
- Stamp quality flags (`delayed`, `partial`, `recovered`, `imputed`).
- Reject or quarantine malformed records with structured error reason.

### 5.3 Versioning
- Schema changes require version bump and compatibility notes.
- API responses must support additive evolution before breaking changes.

## 6. Latency, Throughput, and Reliability Targets
Define and publish SLOs per pipeline stage:
- Ingestion p99 latency
- Feature compute p99 latency
- API response p99 latency
- Feed freshness lag
- Availability target per critical service

Recommended production policy:
- p50/p95/p99 metrics mandatory per stage.
- Backpressure strategy documented for each stream processor.
- Graceful failover for primary data provider outages.

## 7. Risk Controls (Mandatory)
- Pre-trade or signal-emission gates must include:
  - stale-data threshold
  - max spread/volatility guardrails
  - circuit breaker on anomalous jump conditions
- Hard-stop conditions must be explicit and test-covered.
- All thresholds parameterized via `config/` with environment separation.

## 8. Feature Engine Standards
For any engine in `features/` or `analysis/`:
- Input contract:
  - expected cadence (tick, 1s, 1m)
  - warm-up requirement
  - missing/outlier handling
- Output contract:
  - value range constraints
  - confidence/quality metadata
  - timestamp alignment and horizon semantics
- Calibration:
  - parameters traceable to research run ID or documented rationale

## 9. Testing and Validation Matrix
### 9.1 Unit Tests
- Mathematical correctness for transformations and indicators.
- Boundary cases (empty windows, duplicate timestamps, gaps, outliers).

### 9.2 Integration Tests
- Connector -> normalizer -> feature engine data flow.
- Stream and storage interoperability (Kafka/Redis/ClickHouse layers).

### 9.3 Determinism Tests
- Replay identical input twice; enforce byte-equivalent outputs where expected.

### 9.4 Performance Tests
- Load profile at expected peak symbol universe.
- Validate no uncontrolled latency spikes under burst scenarios.

### 9.5 Fault Injection
- Simulate provider disconnects, delayed packets, and malformed payloads.
- Verify safe fallback and alert generation.

## 10. Observability and Operations
Required telemetry:
- Metrics: throughput, lag, latency percentiles, error rates, drop rates.
- Logs: structured JSON with correlation IDs and symbol/source tags.
- Tracing: request/stream-span lineage for cross-service debugging.

Alerting minimum:
- feed stale beyond threshold
- connector error burst
- feature compute timeout
- API p99 breach

Runbooks:
- Every critical alert must map to a concrete remediation procedure.

## 11. Security and Governance
- Secrets must not be committed; load from secure environment sources.
- Access to provider credentials and production configs should be least-privilege.
- Research artifacts used for production calibration should be immutable and referenced.
- Change approvals required for risk limits and production thresholds.

## 12. Coding Standards (Multi-Language)
- Rust (`analysis/`, `services/`, `monitoring/`, some `features/`):
  - prefer explicit types for domain models
  - avoid panic paths in production code; return typed errors
- Go (`api/`, `data/ingestion`, `data/streaming`, connectors):
  - pass context through request/stream boundaries
  - keep handlers thin; delegate logic to services
- C++ (`features/orderflow`):
  - isolate performance-critical loops
  - avoid hidden heap churn in hot paths
- Python (`features/sentiment`):
  - pin dependency versions
  - isolate model I/O and inference from orchestration

Across all languages:
- No magic constants in logic paths; parameterize via config.
- Failures must be actionable and include source, symbol, and phase.

## 13. Release and Rollback Procedure
1. Validate against test matrix.
2. Deploy to staging with replay data.
3. Canary in production with shadow comparison.
4. Monitor SLO and quality deltas for fixed observation window.
5. Promote or rollback based on pre-defined decision thresholds.

Rollback requirements:
- previous stable artifact and config snapshot available
- migration compatibility verified before release

## 14. Implementation Checklist (Use Per PR)
- [ ] Problem statement and acceptance criteria documented.
- [ ] Data contract updates reviewed and versioned.
- [ ] Risk gates and stale-data checks implemented.
- [ ] Unit/integration/performance tests added or updated.
- [ ] Metrics/logs/traces for new critical path added.
- [ ] Config values externalized and environment-scoped.
- [ ] Runbook/operational notes updated.
- [ ] Rollback plan validated.

## 15. PR Template Snippet
Use this structure in each implementation PR:

```text
Title: <feature>: <short description>

Business/Research Intent:
- Hypothesis:
- Target instruments/horizon:

Data Contract Changes:
- Input schema/version:
- Output schema/version:

Risk Controls:
- Stale threshold:
- Circuit breaker conditions:

Validation:
- Unit:
- Integration:
- Replay/Backtest:
- Performance:

Operational Impact:
- New metrics/alerts:
- Runbook updates:

Release Plan:
- Canary scope:
- Success criteria:
- Rollback trigger:
```

## 16. Change Log
- 2026-03-08: Added concrete implementation baseline for search, screener, macro, and timeseries APIs.
- 2026-03-08: Replaced baseline template with professional quant engineering standard.
- 2026-03-09: Aligned baseline to current professional engine docs (AlphaLab graph pipeline, factor/feature governance, ClickHouse scaling controls, and risk/screener score-neutralization updates).
- 2026-03-09: Added genetic lineage + research diagnostics storage (`strategy_genomes`, `strategy_metrics`) and meta-strategy selection endpoint.

## 17. Current Implementation Baseline (Go + ClickHouse)
This section tracks production-relevant components currently implemented in this repository.

### 17.1 API Surfaces
- Search:
  - `GET /v1/search`
- Time series analytics:
  - `GET /v1/timeseries`
- Quant screener:
  - `GET /v1/screener`
  - `GET /v1/screener/cross-asset`
- Alpha:
  - `GET /v1/alpha/signals` (supports optional decay-health gate via `apply_health=true&run_id=...`)
- Backtest:
  - `GET /v1/backtest`
- Portfolio:
  - `GET /v1/portfolio/optimize`
  - `GET /v1/portfolio/backtest`
  - `GET /v1/portfolio/risk` (includes optional Risk Guard limits: `max_var`, `max_drawdown`, `max_beta`, `max_sector_exposure`, `max_position_size`)
  - `GET /v1/portfolio/risk-graph` (hidden-correlation network across assets/strategies/factors)
  - strict risk API:
  - `RiskWithLimits(...)` is required for risk endpoint behavior
  - request fails unless at least one risk-limit parameter is provided
- Feature Store:
  - `GET /v1/features?action=definitions|query`
  - `POST /v1/features?action=definitions|compute`
- Factor Library:
  - `GET /v1/factors/definitions`
  - `POST /v1/factors/definitions`
  - `POST /v1/factors/compute`
  - `POST /v1/factors/compute-all`
- Alpha Research Lab:
  - `POST /v1/research/alpha-lab/run`
  - `GET /v1/research/alpha-lab/strategies`
- Meta Strategy:
  - `GET /v1/research/meta-strategy/select`
  - `GET /v1/research/meta-strategy/optimize`
  - `GET /v1/research/strategy-health`
- Macro (Economic):
  - `GET /v1/economic`
  - `GET /v1/macro/indicators`
  - `GET /v1/macro/signals`
  - `GET /v1/macro/regime`
  - `GET /v1/macro/hmm-regime`
  - `GET /v1/macro/crash-probability`
- Realtime stream control and client feed:
  - `POST /v1/ws/alpaca/start|stop`, `GET /v1/ws/alpaca/status`
  - `POST /v1/ws/nse/start|stop`, `GET /v1/ws/nse/status`
  - `GET /v1/ws/market/stream?provider=<alpaca|nse>`

Runtime execution note:
- Full platform orchestration is served by the Go API process (`go run ./api`).
- Rust `main.rs` is an analytics runtime path for Rust-native analysis modules and optional ClickHouse tick writes.

### 17.2 ClickHouse Data Model
- Core factors:
  - `fundamental_factors`, `factor_timeseries`, `factor_deltas`
  - aggregate tables: `factor_agg_1m`, `factor_agg_5m`, `factor_agg_1h`
  - derived tables/views: `prices_daily`, `daily_returns`, `factor_snapshot`, `asset_factors_daily`
  - pre-ranked screener tables/views: `factor_rank_intraday`, `factor_rank_daily`, `factor_rank_sector`
- Earnings:
  - `nasdaq_earnings_calendar`, `nasdaq_stock_earnings`, `nasdaq_earnings_estimate`, `earnings_analytics`
- Macro:
  - `macro_data`, `macro_features_daily`, `macro_signals_daily`
- Search:
  - `instruments`, `fundamentals`, `instrument_identifiers`
- Feature and factor governance:
  - `feature_definitions`, `feature_store`
  - `factor_definitions`, `factor_library_values`, `factor_rank_snapshot`
- Research/registry:
  - `alpha_strategies`, `strategy_returns`, `strategy_genomes`, `strategy_metrics`, `strategy_allocations`, `strategy_health`

### 17.3 Query/Engine Standards in Current Implementation
- Search engine:
  - parameterized ClickHouse queries with symbol/name matching and rank ordering
  - text indexes (`tokenbf_v1`) on `instruments.symbol`, `instruments.name`, and identifier columns
- Screener engine:
  - allowlisted sort fields and macro-regime validation
  - parameterized filters with pagination and score modes
  - pre-joined `factor_snapshot` to avoid heavy runtime joins
  - score mode from pre-ranked tables with two-step neutralization:
  - sector-neutralized raw score
  - market-cap-bucket neutralization (decile bucket)
- Time series engine:
  - allowlisted metrics only
  - interval-aware routing:
  - `price` from `prices_daily` (`1d/1w/1mo`) or factor aggregates (`1m/5m/1h`)
  - non-price metrics from `factor_timeseries`
  - `PREWHERE` symbol filtering for reduced I/O
- Feature store engine:
  - expression validation with allowlisted columns/functions
  - feature compute from `factor_snapshot`/`factor_timeseries` with delete+recompute window
  - partition strategy: `PARTITION BY (toYYYYMM(date), exchange)` for multi-exchange pruning
  - rolling time-series operators supported in expressions:
  - `mean_20d(x)` (20-row rolling mean by `exchange,currency,symbol`)
  - `vol_30d(x)` (30-row rolling `stddevSamp` by `exchange,currency,symbol`)
- Factor library engine:
  - definition upsert semantics treat `factor_name` as unique
  - deduplicated reads using `FINAL` to avoid stale duplicates during merges
  - optional normalization and sector neutralization path into `factor_library_values`
- Alpha research lab:
  - mixed candidate generation:
  - factor-path candidates (`single`, `weighted`, presets)
  - graph-path candidates materialized to `feature_store`
  - graph run controls:
  - `graph_depth`, `graph_ratio`, `graph_ops`, `graph_budget`
  - graph materialization budget cap enforced per run to control ClickHouse load
  - top strategies persisted to `alpha_strategies`; return series persisted to `strategy_returns`
  - strategy lineage persisted to `strategy_genomes`
  - research diagnostics persisted to `strategy_metrics`
- Meta strategy engine:
  - ranks candidate strategies by score/risk/capacity/decay profile
  - enforces pairwise correlation gate using `strategy_returns`
  - outputs deployable low-correlation subset for portfolio layer
  - applies Alpha Decay overlay from `strategy_health` during optimize (default `apply_health=true`)
  - auto-disables `health_status=disabled` and scales degrading strategies by `allocation_multiplier`

### 17.4 ClickHouse Scale and Safety Controls
- Multi-market correctness:
  - exchange/currency-aware predicates and schemas
  - feature store partition includes exchange dimension
- Research graph cost controls:
  - cap feature materialization via `graph_budget`
  - throttle materialization concurrency through run-level worker limits
- Rolling-operator cost awareness:
  - `mean_20d`/`vol_30d` compile to window functions; treat as higher-cost compute path
- Tick-table initialization safety:
  - one-time tick table ensure uses per-table synchronized readiness (race-safe under concurrency)

### 17.5 Realtime Websocket Pipeline (Current)
- Source:
  - connector websocket loop (`alpaca`) plus poll-based source (`nse`)
  - NSE emits derived trade events (`event_type=t`) with `price>0`, `size=0`, no bid/ask
  - snapshot polling is tiered (`fast/medium/slow`) with request-per-minute guard
- Runtime requirement:
  - `KAFKA_BROKERS` must be configured; websocket runtime fails fast otherwise
- Kafka topics per source:
  - `market.<source>.trades`
  - `market.<source>.quotes`
  - `market.<source>.snapshots`
  - `market.<source>.bars`
  - `market.<source>.meta`
  - `market.<source>.indices` (NSE heatmap stream)
  - `market.<source>.raw` (pre-normalization replay)
  - `market.<source>.invalid` (dead-letter for decode/validation/sink failures)
- Stream processor/state:
  - ingestor publishes raw events to `raw`, normalized events to canonical channels, and normalization rejects to `invalid`
  - `kafka_market_processor` consumes source topics and fans out to sinks
  - kafka validation accepts `size=0` trade events only for `source=nse`
  - `indices` channel uses Avro schema `NSEHeatmapIndexV1` (`schema_id=1008`) and carries:
  - `index_name`, `timestamp`, `constituents[]` with price/change/volume/value/ffmc/day/year ranges + `meta.industry`
  - processor validates/decode-counts `indices` and does not fan it into Redis/ClickHouse/Postgres tick sinks
- Redis realtime contract:
  - tick pub/sub: `market.price.latest:updates`
  - candle pub/sub channels: `market.price.latest:candles:updates:<source>:<kind>:<interval>`
  - trade payloads carry `price`/`size`; quote payloads carry `bid`/`ask`
- Sinks:
  - Redis latest-price cache
  - Postgres bar storage (`prices_intraday`, `prices_daily`)
  - ClickHouse stream sink
- Client delivery:
  - `/v1/ws/market/stream` returns initial snapshot + live updates
  - tick live message types: `trade_update`, `quote_update`, `snapshot_update`
  - websocket flow subscribes first, then sends snapshot, then drains buffered live updates
- Runtime metrics exposure:
  - `/v1/ws/<provider>/status` includes:
  - `snapshot_metrics` (batches/events/errors/lag/tier coverage)
  - `connector_metrics` (events/reconnects/rest calls)
  - `processor_metrics` (decoded/decode errors/publish errors/invalid count/kafka lag/indices decoded)

### 17.8 Security Master Startup Cache (Current)
- Universe bootstrap loader uses a two-layer cache before hitting PostgreSQL:
  - Redis cache (when configured)
  - local file snapshot cache
- Cache key dimensions:
  - postgres DSN
  - normalized exchange alias list
  - `maxSymbols`
- Cache TTL:
  - `SECURITY_MASTER_CACHE_TTL_SECONDS` (default `300`)
- Redis address resolution:
  - `SECURITY_MASTER_CACHE_REDIS_ADDR` (preferred)
  - fallback: `REDIS_ADDR`, `ALPACA_REDIS_ADDR`, `NSE_REDIS_ADDR`

### 17.6 Implementation Docs
- Engine alignment: `doc/Engines/engine-stack-alignment.md`
- Alpha: `doc/Engines/alpha-engine-professional-guide.md`
- Alpha Research Lab: `doc/Engines/alpha-research-lab-guide.md`
- Backtest: `doc/Engines/backtest-engine-professional-guide.md`
- Correlation: `doc/Engines/correlation-engine-professional-guide.md`
- Factor Library: `doc/Engines/factor-library-engine-professional-guide.md`
- Feature Store: `doc/Engines/feature-store-engine-professional-guide.md`
- Economic: `doc/Engines/economic-engine-professional-guide.md`
- Calendar Events (Nasdaq): `doc/Engines/nasdaq-engine-professional-guide.md`
- Meta Strategy: `doc/Engines/meta-strategy-engine-professional-guide.md`
- Portfolio: `doc/Engines/portfolio-optimizer-engine-professional-guide.md`
- Risk: `doc/Engines/risk-engine-professional-guide.md`
- Screener: `doc/Engines/screener-engine-professional-guide.md`
- Search: `doc/Engines/search-engine-professional-guide.md`
- SEC: `doc/Engines/sec-engine-professional-guide.md`
- Time series: `doc/Engines/timeseries-engine-professional-guide.md`

### 17.7 ClickHouse Baseline (Reference)
Production storage currently includes:
- Raw and operational:
  - `rest_data`
  - bar tables:
  - `prices_intraday`
  - `prices_daily`
- Fundamentals and factors:
  - `fundamentals_timeseries`, `fundamental_factors`, `factor_timeseries`, `factor_deltas`
  - `factor_agg_1m`, `factor_agg_5m`, `factor_agg_1h`
  - `prices_daily`, `daily_returns`, `factor_snapshot`, `asset_factors_daily`
  - `factor_rank_snapshot`, `factor_rank_intraday`, `factor_rank_daily`, `factor_rank_sector`
  - `factor_definitions`, `factor_library_values`
- Feature layer:
  - `feature_definitions`, `feature_store`
- Earnings:
  - `nasdaq_earnings_calendar`, `nasdaq_stock_earnings`, `nasdaq_earnings_estimate`
  - `earnings_analytics`, `latest_market_cap`
- Macro:
  - `macro_data`, `macro_features_daily`, `macro_signals_daily`
- Search:
  - `instruments`, `fundamentals`, `instrument_identifiers`
- Alpha and research registry:
  - `alpha_signals`
  - `alpha_strategies`
  - `strategy_returns`
  - `strategy_genomes`
  - `strategy_metrics`
  - `strategy_allocations`
  - `strategy_health`

