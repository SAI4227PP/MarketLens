# MarketLens

MarketLens is a production-oriented quantitative research and analytics platform for multi-market data ingestion, factor/feature computation, alpha discovery, portfolio analytics, and risk diagnostics.

## 1. Platform Scope
MarketLens supports an end-to-end quant lifecycle:
- ingest and normalize provider data
- persist curated datasets in ClickHouse
- compute factors/features with governed definitions
- generate and evaluate alpha strategies (including graph-generated candidates)
- evolve strategies with genetic search and lineage tracking
- optimize and risk-test portfolios
- expose operational analytics via API

## 2. Architecture
```text
Market Data Connectors
        |
        v
Ingestion + Normalization
        |
        v
Kafka Topics (realtime + snapshot)
        |
        v
Kafka Stream Processor
        |
        +--> Market State Engine -> /v1/ws/market/stream
        +--> Redis latest cache
        +--> Postgres market model (live_snapshot, intraday_candles, daily_candles)
        +--> ClickHouse tick sink
        |
        v
ClickHouse Core Tables + Materialized Views
        |
        +--> Factor/Feature Layer (factor_snapshot, feature_store, rank tables)
        |         |
        |         +--> Alpha Engine / Alpha Research Lab
        |                   |
        |                   +--> Backtest Engine
        |                   |
        |                   +--> Strategy Registry
        |                   |
        |                   +--> Meta Strategy Engine
        |
        +--> Portfolio + Risk Engines
        |
        +--> API Surfaces
```

## 3. Repository Layout
- `api/`: HTTP routing and engine exposure
- `data/connectors`: market/provider connectors
- `data/ingestion`: normalization and ingestion flow
- `data/storage`: ClickHouse/Redis persistence and schema setup
- `data/streaming`: streaming adapters
- `data/engines`: quant engines (alpha, backtest, screener, risk, portfolio, feature/factor libraries, etc.)
- `research/alphalab`: automated strategy generation/evaluation/persistence
- `analysis/`, `features/`: additional analytics/feature modules (Rust/C++/Python)
- `monitoring/`: operational telemetry components
- `config/`: deployment/runtime configuration
- `doc/`: professional engine and platform documentation

## 4. Engineering Standard
The canonical engineering standard is:
- [Implementation Guide](doc/implementation-guide.md)

All feature work should follow this lifecycle:
1. Research intent and acceptance criteria
2. Data/contract specification
3. Risk and failure-mode design
4. Implementation with config-driven controls
5. Deterministic validation and performance checks
6. Controlled rollout with rollback readiness

## 5. Core Capabilities (Current)
- Governed factor and feature definitions with compute pipelines
- Screener score ranking via precomputed rank tables
- Sector and market-cap neutralization for score stability
- Portfolio optimization and backtesting from alpha/feature sources
- Portfolio risk analytics with factor and sector exposures
- Alpha Research Lab with automated candidate generation and persistence
- Genetic Alpha mode with crossover/mutation evolution loop
- Meta Strategy selection layer for low-correlation strategy subset selection
- Graph-based alpha discovery with runtime controls:
  - `graph_depth`
  - `graph_ratio`
  - `graph_ops`
  - `graph_budget`
- Feature expression rolling operators:
  - `mean_20d(x)`
  - `vol_30d(x)`

## 6. ClickHouse Baseline
Default analytical database target is `market_data` (multi-exchange), with `exchange` as a first-class dimension for symbol collision safety and global factor modeling.

Primary datasets include:
- factor core: `fundamental_factors`, `factor_timeseries`, `factor_snapshot`
- rank layer: `factor_rank_intraday`, `factor_rank_daily`, `factor_rank_sector`, `factor_rank_snapshot`
- feature/factor governance: `feature_definitions`, `feature_store`, `factor_definitions`, `factor_library_values`
- returns/risk support: `daily_candles`, `daily_returns`
- research registry: `alpha_strategies`, `strategy_returns`, `strategy_genomes`, `strategy_metrics`
- macro/search/earnings: `macro_*`, `nasdaq_*`, `earnings_analytics`
- security master/fundamentals: `exchanges`, `instruments`, `instrument_identifiers`, `fundamentals`, `financial_statements`, `earnings`, `ratios`

PostgreSQL security-master notes:
- exchange matching in runtime prefers normalized `exchange_id` when available and falls back to `instruments.exchange` (current India datasets commonly populate `exchange`).
- `instruments.exchange` is a denormalized cache/display field.
- `instrument_identifiers` supports US + India identifiers, including `bse_code`.
- API/sync indexes include:
  - `idx_instruments_symbol_active` (`symbol, active`)
  - `idx_instruments_active_search` (`symbol, popularity_score DESC` where `active = TRUE`)
  - `idx_instruments_sync` (`instrument_id, updated_at DESC`)
- `market_data` uniqueness dimensions are `(provider, category, endpoint, exchange, symbol)`.
- `market_data.payload` accepts JSON `object` or `array` and is GIN-indexed for JSON queries.
- `fundamentals.profile` is enforced as JSON `object` and is GIN-indexed.
- time-series pruning/scans are optimized with BRIN indexes:
  - `idx_intraday_candles_brin` on `intraday_candles(candle_start)`
  - `idx_daily_candles_brin` on `daily_candles(trade_date)`

Scale/safety highlights:
- `feature_store` partitioning: `(toYYYYMM(date), exchange)` for multi-exchange pruning
- intraday-bar table ensure path is concurrency-safe
- AlphaLab graph materialization is budget-capped (`graph_budget`)

Universal book and stream-subscription policy:
- `exchanges`, `instruments`, and `instrument_identifiers` are the canonical universe source for realtime connectors.
- universe resolution prefers `instruments.exchange_id` (fallback `instruments.exchange`) and identifier fallback `exchange_ticker -> bse_code` for India support.
- Alpaca/Finnhub/NSE connector startup resolves subscription symbols from this universal book only.
- If no active symbols are resolved for the provider exchange set, connector startup fails fast.
- Realtime websocket runtime requires Kafka brokers (`KAFKA_BROKERS`) and runs Kafka-first fanout.
- API startup bootstraps market runtime for enabled sources (`MARKET_RUNTIME_NSE_ENABLED`, `MARKET_RUNTIME_ALPACA_ENABLED`).
- NSE realtime path emits derived trade events (event_type=t) with price>0, size=0, and no bid/ask.
- NSE also publishes index heatmap payloads to `market.nse.indices` (Avro channel `indices`, schema id `1008`).
- NSE calendar engine publishes strict per-message calendar events to:
  - `market.nse.calendar_announcements` (schema id `1010`)
  - `market.nse.calendar_actions` (schema id `1011`)
- Kafka market processor (NSE runtime) consumes calendar topics and writes Redis downstream calendar cache.
- Redis downstream calendar cache keys:
  - `<MARKET_STREAM_KEY>:calendar:nse:calendar_announcements`
  - `<MARKET_STREAM_KEY>:calendar:nse:calendar_actions`
- Redis downstream calendar update channels:
  - `<MARKET_STREAM_KEY>:calendar:nse:calendar_announcements:updates`
  - `<MARKET_STREAM_KEY>:calendar:nse:calendar_actions:updates`
- Market websocket now supports calendar downstream mode from Redis:
  - single channel: `/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_actions`
  - both channels: `/v1/ws/market/stream?provider=nse&stream=calendar&calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
  - `calendar_channel` supports `calendar_announcements`, `calendar_actions`, `calendar_events`.
- Manual `symbols` / `include_symbols` are constrained to symbols present in the universal book.
- Exchange alias handling supports MIC/name variants (examples: `XNAS`/`NASDAQ`, `XNYS`/`NYSE`, `XASE`/`AMEX`, `ARCX`/`ARCA`).

Redis request-cache policy for repeated REST reads:
- Connectors now use read-through Redis caching before upstream REST calls for repeated requests.
- Provider request cache key format:
  - `md:req:v1:finnhub:<path>?<sorted_query_params>`
  - `md:req:v1:nse:<path>?<sorted_query_params>`
  - `md:req:v1:coingecko:<path>?<sorted_query_params>`
- Cache TTL is connector-scoped via `RedisTTL`.
- Persist cache path (`market:<provider>:<category>:<endpoint>:<symbol>`) remains active for storage-layer payload durability and dedupe.
- NSE live poll loop keeps direct fetch behavior for market freshness; cached read path is used by explicit REST fetch methods.

PostgreSQL retention jobs:
- `cleanup_old_price_partitions(retention_months default 36)` for monthly partition cleanup.
- `cleanup_market_data(retention_days default 7)` for raw payload retention control.
- optional future tuning (not enabled by default):
  - `ALTER TABLE intraday_candles SET (autovacuum_vacuum_scale_factor = 0.01);`

Market API endpoints (price/search):
- `GET /v1/instruments/intraday` returns instrument rows with compact price block:
  - `price.value`, `price.change`, `price.change_pct`, `price.open`, `price.high`, `price.low`, `price.prev`
- `GET /v1/instruments/price?instrument_id=<id>` returns one instrument only:
  - `{ "instrument_id": "...", "price": { ... } }`

Calendar API identity:
- NSE calendar rows now store and return both `symbol` and `instrument_id`.

## 7. API and Engine Docs
Endpoint contracts are maintained in engine-specific docs to avoid README drift.

Recommended entry points:
- [Engine Stack Alignment](doc/Engines/engine-stack-alignment.md)
- [Alpha Engine Guide](doc/Engines/alpha-engine-professional-guide.md)
- [Alpha Research Lab Guide](doc/Engines/alpha-research-lab-guide.md)
- [Backtest Engine Guide](doc/Engines/backtest-engine-professional-guide.md)
- [Correlation Engine Guide](doc/Engines/correlation-engine-professional-guide.md)
- [Feature Store Guide](doc/Engines/feature-store-engine-professional-guide.md)
- [Factor Library Guide](doc/Engines/factor-library-engine-professional-guide.md)
- [Economic Engine Guide](doc/Engines/economic-engine-professional-guide.md)
- [Calendar Events Engine Guide (NASDAQ + NSE)](doc/Engines/nasdaq-engine-professional-guide.md)
- [NSE Calendar Events API Endpoints](doc/Engines/nse-calendar-events-api-endpoints.md)
- [Meta Strategy Engine Guide](doc/Engines/meta-strategy-engine-professional-guide.md)
- [Portfolio Guide](doc/Engines/portfolio-optimizer-engine-professional-guide.md)
- [Risk Guide](doc/Engines/risk-engine-professional-guide.md)
- [Screener Guide](doc/Engines/screener-engine-professional-guide.md)
- [Search Guide](doc/Engines/search-engine-professional-guide.md)
- [SEC Engine Guide](doc/Engines/sec-engine-professional-guide.md)
- [Company Fundamentals Engine Guide](doc/Engines/company-fundamentals-engine-professional-guide.md)
- [Time Series Guide](doc/Engines/timeseries-engine-professional-guide.md)
- [ClickHouse Guide](doc/clickhouse-professional-guide.md)

Calendar events REST API (NSE):

1. GET /v1/calendar-events/announcements
Query params: date (optional), from (optional), to (optional), symbol (optional), name (optional), type (optional), limit (optional, default 50), offset (optional, default 0).
Purpose: returns NSE corporate announcements from PostgreSQL with pagination.

2. GET /v1/calendar-events/actions
Query params: date (optional), from (optional), to (optional), symbol (optional), name (optional), type (optional), limit (optional, default 50), offset (optional, default 0).
Purpose: returns NSE corporate actions from PostgreSQL with pagination.

3. GET /v1/calendar-events/all
Query params: date (optional), from (optional), to (optional), symbol (optional), name (optional), type (optional), limit (optional, default 50), offset (optional, default 0).
Purpose: returns merged announcements + actions with stream labels (`announcement` or `action`).

Example requests:
- GET /v1/calendar-events/announcements?from=2026-03-20&to=2026-03-25&limit=50&offset=0
- GET /v1/calendar-events/actions?date=2026-03-22&symbol=RELIANCE
- GET /v1/calendar-events/all?from=2026-03-20&to=2026-03-25&type=all&limit=50&offset=0

Response notes:
- `date` has priority over `from` and `to`.
- For `date=YYYY-MM-DD`, response normalizes `from` and `to` to the same date.
- Sorting order is `date ASC, is_important DESC, importance_score DESC, event_timestamp ASC`.

## 8. Local Development
Prerequisites:
- Go 1.22+
- Rust stable toolchain (`cargo`)
- Python 3.11+
- Docker (optional, local infra)

Common commands:
- API server: `go run ./api`
- Rust entrypoint: `cargo run`
- Tests: `go test ./... && cargo test`
- Local infra: `docker compose up -d`

Runtime note:
- Full multi-layer platform engines (alpha/backtest/screener/portfolio/risk/feature/factor/research) run through the Go API process.
- `main.rs` runs the Rust analytics runtime path (analysis engines + optional ClickHouse tick sink), not the full platform orchestration.

## 9. License
No open-source license has been granted for this repository at this time.
All rights are reserved by the project owner until a `LICENSE` file is added.

