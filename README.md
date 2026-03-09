# MarketLens

MarketLens is a multi-language quantitative market intelligence stack for ingesting live market data, computing analytics/features, and exposing operational and analytical outputs through services and APIs.

## Objectives
- Build deterministic, production-grade quant analytics.
- Maintain low-latency, reliable data and feature pipelines.
- Enforce strong risk, validation, and observability standards.

## Repository Structure
- `api/`: API server and route handlers.
- `services/`: orchestration/business logic layer.
- `analysis/`: analytical modules (regime, liquidity, correlation, market structure).
- `features/`: feature engines (momentum, volatility, orderflow, sentiment).
- `data/connectors/`: provider connectors and interfaces.
- `data/ingestion/`: ingestion and normalization flow.
- `data/streaming/`: streaming transport adapters (Kafka/Redis).
- `data/storage/`: persistence/cache integrations (ClickHouse/Redis).
- `monitoring/`: latency/feed health monitoring.
- `config/`: provider and analysis configuration.
- `utils/`: shared utilities (logging, time, helpers).
- `doc/`: engineering and implementation documentation.

## Engineering Standard
Implementation and release standards are defined in:
- [Implementation Guide](c:\MarketLens\doc\implementation-guide.md)

This guide is mandatory for feature development, validation, and production rollout.

Engine-specific implementation references:
- [Engine Stack Alignment](c:\MarketLens\doc\Engines\engine-stack-alignment.md)
- [Alpha Engine Guide](c:\MarketLens\doc\Engines\alpha-engine-professional-guide.md)
- [Backtest Engine Guide](c:\MarketLens\doc\Engines\backtest-engine-professional-guide.md)
- [Correlation Engine Guide](c:\MarketLens\doc\Engines\correlation-engine-professional-guide.md)
- [FRED Engine Guide](c:\MarketLens\doc\Engines\fred-engine-professional-guide.md)
- [Factor Library Engine Guide](c:\MarketLens\doc\Engines\factor-library-engine-professional-guide.md)
- [Feature Store Engine Guide](c:\MarketLens\doc\Engines\feature-store-engine-professional-guide.md)
- [Alpha Research Lab Guide](c:\MarketLens\doc\Engines\alpha-research-lab-guide.md)
- [Nasdaq Engine Guide](c:\MarketLens\doc\Engines\nasdaq-engine-professional-guide.md)
- [Portfolio Engine Guide](c:\MarketLens\doc\Engines\portfolio-optimizer-engine-professional-guide.md)
- [Risk Engine Guide](c:\MarketLens\doc\Engines\risk-engine-professional-guide.md)
- [Screener Engine Guide](c:\MarketLens\doc\Engines\screener-engine-professional-guide.md)
- [Search Engine Guide](c:\MarketLens\doc\Engines\search-engine-professional-guide.md)
- [SEC Engine Guide](c:\MarketLens\doc\Engines\sec-engine-professional-guide.md)
- [Time Series Engine Guide](c:\MarketLens\doc\Engines\timeseries-engine-professional-guide.md)

## Quant Workflow (Required)
1. Define hypothesis, scope, horizon, and acceptance criteria.
2. Specify data contracts and failure modes.
3. Implement with config-driven parameters and explicit risk gates.
4. Validate with unit/integration/determinism/performance tests.
5. Add observability (metrics, logs, alerts, runbook notes).
6. Release via controlled rollout with rollback readiness.

## Development Notes
- The codebase spans Rust, Go, C++, and Python. Keep boundaries explicit and contracts stable.
- Avoid hard-coded strategy/risk constants in code paths; place them in `config/`.
- Preserve timestamp integrity (`event_time` vs `ingest_time`) and source provenance.
- Treat stale/partial market data as first-class operational states.

## Contribution Expectations
Every change should include:
- Clear problem statement and impact scope.
- Contract/schema implications.
- Risk control updates (if signal or execution logic changes).
- Test evidence for correctness and regressions.
- Operational impact notes (new metrics/alerts/runbook updates).

## Getting Started
Prerequisites:
- Go 1.22+
- Rust (stable toolchain with `cargo`)
- Python 3.11+ (for sentiment module workflows)
- Docker (optional, for local infra)

Commands:
- Run API: `go run ./api`
- Run Rust analytics entrypoint: `cargo run`
- Run tests: `go test ./... && cargo test`
- Start local infra: `docker compose up -d`

Rust runtime env knobs:
- `MARKETLENS_FEATURE_WINDOW` (default `32`)
- `MARKETLENS_BENCHMARK_RETURN` (default `0.0006`)
- `MARKETLENS_WRITE_CLICKHOUSE` (default `false`)
- `CLICKHOUSE_ENDPOINT` (default `http://localhost:8123`)
- `CLICKHOUSE_DATABASE` (default `marketlens`)
- `CLICKHOUSE_TICKS_TABLE` (default `ticks`; set `auto` to route by exchange)
- `CLICKHOUSE_TICKS_SPLIT_BY_EXCHANGE` (default `false`; when `true`, routes to `ticks_nse`, `ticks_nasdaq`, `ticks_other`)

Feature/factor automation knobs:
- `FEATURE_AUTOMATION_ENABLED` (default `false`)
- `FEATURE_AUTOMATION_RUN_ON_START` (default `true`)
- `FEATURE_AUTOMATION_INTERVAL_MINUTES` (default `60`)
- `FEATURE_AUTOMATION_LOOKBACK_DAYS` (default `30`)
- `FEATURE_AUTOMATION_EXCHANGE` (optional filter)
- `FEATURE_AUTOMATION_CURRENCY` (optional filter)
- `FEATURE_AUTOMATION_COMPUTE_FEATURES` (default `true`)
- `FEATURE_AUTOMATION_COMPUTE_FACTORS` (default `true`)
- `FEATURE_AUTOMATION_ENSURE_SCHEMA` (default `true`)
- `FEATURE_AUTOMATION_CLICKHOUSE_ENDPOINT` (optional override)
- `FEATURE_AUTOMATION_CLICKHOUSE_DATABASE` (optional override)

## Current Implementation Baseline
- Rust analytics stack with:
  - momentum and volatility engines
  - liquidity/market structure/correlation/regime analysis
  - orchestration service and latency monitor
  - storage adapters for Redis and ClickHouse abstractions
- Go stack with:
  - connector interfaces and seeded provider connectors
  - ingestion normalizer and websocket-style ingestion loop
  - Redis/Kafka stream publishers
  - API routes for market analysis and volatility snapshots
  - feed health monitor for freshness checks
- C++ orderflow engine:
  - rolling VPIN-like imbalance metric
- Python sentiment engine:
  - lexicon-based headline sentiment scoring and aggregation

## Active API Endpoints (Go)
- Health:
  - `/health`
- Search and analytics:
  - `/v1/search`
  - `/v1/alpha/signals` (supports `source=rank|feature`, `feature_name=` for feature mode)
  - `/v1/factors/definitions`
  - `/v1/factors/compute`
  - `/v1/factors/compute-all`
  - `/v1/features` (single feature-store endpoint; use `action=definitions|compute|query`)
  - `/v1/timeseries` (supports `source=alpha|feature`, `metric=`/`metrics=`, `feature_name=`, `feature_n=`, `forward_fill=true`)
  - `/v1/correlation` (supports `source=feature`, `feature_name=`, `feature_n=`)
  - `/v1/correlation/rolling` (supports `window=60`, `source=feature`, `feature_name=`, `feature_n=`)
  - `/v1/portfolio/optimize` (supports `source=alpha|feature`, `feature_name=`, `feature_n=`)
  - `/v1/portfolio/backtest` (supports `source=alpha|feature`, `feature_name=`, `feature_n=`)
  - `/v1/portfolio/risk` (supports `source=feature`, `feature_name=`, `feature_n=`)
  - `/v1/backtest` (supports `source=alpha|feature`, `feature_name=` for feature mode)
  - `/v1/backtest/decay` (supports `source=alpha|feature`, `feature_name=` for feature mode)
  - `/v1/research/alpha-lab/run` (POST; auto-generate/evaluate/rank/persist strategies)
  - `/v1/research/alpha-lab/strategies` (GET; list persisted research strategies)
  - `/v1/screener` (supports `source=feature`, `feature_name=`, `exchange=`, `currency=`)
  - `/v1/screener/cross-asset`
- Macro (FRED):
  - `/v1/fred/economic`
  - `/v1/macro/indicators`
  - `/v1/macro/signals`
  - `/v1/macro/regime`
  - `/v1/macro/hmm-regime`
  - `/v1/macro/crash-probability`
- Earnings (Nasdaq):
  - `/v1/nasdaq/calendar-earnings`
  - `/v1/nasdaq/stock-earnings`
  - `/v1/nasdaq/earnings-estimate`

## ClickHouse Baseline
Production storage currently includes:
- Fundamentals and factors:
  - `fundamental_factors`, `factor_timeseries`, `factor_deltas`
  - `factor_agg_1m`, `factor_agg_5m`, `factor_agg_1h`
  - `daily_prices`, `daily_returns`, `factor_snapshot`, `asset_factors_daily`, `factor_rank_snapshot`
  - `factor_definitions`, `factor_library_values`
- Feature layer:
  - `feature_definitions`, `feature_store`
- Earnings:
  - `nasdaq_earnings_calendar`, `nasdaq_stock_earnings`, `nasdaq_earnings_estimate`, `earnings_analytics`
- Macro:
  - `macro_data`, `macro_features_daily`, `macro_signals_daily`
- Search:
  - `symbol_master`
