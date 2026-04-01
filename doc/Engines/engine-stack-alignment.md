# Engine Stack Alignment

## Scope
This document aligns engine responsibilities in MarketLens after alpha signal engine rollout.

The standard flow is:
raw data -> feature store/factor library -> ranks/signals -> portfolio -> risk -> backtest/research feedback

## Engine Map

| Engine | Purpose | Primary Inputs | Primary Outputs | Used By |
|---|---|---|---|---|
| Feature Store Engine | Centralized feature definitions, computation, and retrieval. | `factor_snapshot` (and supported source tables), feature definitions | `feature_store`, feature query datasets | Alpha, backtest, portfolio, risk, screener, research |
| Factor Library Engine | Config-driven factor definitions and rank generation. | `factor_snapshot`, factor definitions | `factor_library_values`, `factor_rank_snapshot` | Alpha, backtest, screener, research |
| Alpha Engine | Generate trading signals from ranked factors (`LONG`/`SHORT`). | `factor_rank_intraday`, `factor_rank_daily`, `factor_rank_sector` | API signal rows, optional `alpha_signals` persisted rows | Portfolio engine, risk workflows, backtesting/research |
| Alpha Research Lab | Automated candidate generation, evaluation, and strategy persistence. | factor definitions, `factor_snapshot`, `feature_store`, backtest settings | ranked strategy runs, `alpha_strategies`, `strategy_returns`, `strategy_genomes`, `strategy_metrics` | Research iteration, portfolio/risk downstream workflows |
| Meta Strategy Engine | Select and optimize deployable low-correlation strategy subset from registry candidates. | `alpha_strategies`, `strategy_returns`, `strategy_metrics` | selected strategy set + optimized weights (`strategy_allocations`) | Portfolio construction, risk controls |
| Backtest Engine | Historical simulation and strategy diagnostics. | factor/rank snapshots, returns series, strategy params | Sharpe, drawdown, turnover, hit ratio, decay diagnostics | Quant research, strategy iteration |
| Correlation Engine | Correlation analytics for diversification and risk. | Price/return series, selected symbols/factors | Pairwise and matrix correlations, rolling correlation | Risk engine, portfolio optimization |
| Economic Engine | Macro data ingestion and macro regime features/signals. | Economic series and transforms | `macro_data`, `macro_features_daily`, `macro_signals_daily`, regime outputs | Macro-aware screening, regime-aware models |
| Calendar Events Engine (NASDAQ + NSE) | Multi-exchange earnings/calendar events ingestion and normalized event payloads. | Nasdaq earnings endpoints + NSE corporate announcements | `nasdaq_earnings_calendar`, `nasdaq_stock_earnings`, `nasdaq_earnings_estimate`, normalized `calendarEvents` payloads (exchange-aware) | Fundamental/event pipelines, research |
| Portfolio Engine | Convert alpha candidates/signals to portfolio weights. | Alpha signals/candidates, constraints, returns/risk stats | Target weights, rebalanced backtest outputs | Risk engine, execution layers |
| Risk Engine | Portfolio risk measurement, risk graph analytics, and guardrails. | Portfolio weights, return series, benchmark, optional risk limits, factor snapshot | Volatility, beta, VaR, expected shortfall, tracking error, limit breaches + mitigation guidance (`riskGuard`), hidden-correlation graph (`risk-graph`) | Portfolio validation, risk controls |
| Screener Engine | Fundamental/rank-based stock filtering and discovery. | `factor_snapshot`, rank tables, filter params | Screened symbol sets with selected metrics/scores | Research, upstream signal discovery |
| Search Engine | Symbol discovery and lookup for APIs/UI. | `instruments` + `fundamentals` + `instrument_identifiers` | Ranked symbol search results | UI/API symbol workflows |
| SEC Engine | SEC filings and fundamentals ingestion/serving. | SEC EDGAR + market data context | Fundamentals and filing/insider datasets | Factor computation, fundamental research |
| Time Series Engine | Time-series analytics on factors/prices/returns. | `factor_timeseries`, aggregate tables, `daily_candles`, `daily_returns` | Metric series, trends, derived signals | Alpha/risk/backtest/research |

## Alpha Engine Notes
- Endpoint: `GET /v1/alpha/signals`
- Strategy layer behavior:
  - `LONG`: top N by strategy order
  - `SHORT`: bottom N by strategy order
- Source modes:
  - `source=rank` (default): reads factor rank tables
  - `source=feature`: reads latest `feature_store` values for `feature_name`
- Current query pattern:
  - latest anchor is computed once via `WITH (SELECT max(anchor) ...) AS latest_anchor`
  - `LONG` + `SHORT` are combined into a single ClickHouse roundtrip via `UNION ALL`
- Persistence target: `alpha_signals` (optional, `persist=true`)

## Integration Contracts
- Feature contract:
  - feature identifiers are lowercase snake_case
  - feature values are computed centrally once and reused across engines
  - rolling feature operators are supported in definitions:
  - `mean_20d(x)`, `vol_30d(x)`
- Rank-table contract for alpha/screener:
  - intraday anchor: `bucket`
  - daily/sector anchor: `date`
  - screener score-mode uses precomputed neutralized ranks (sector + market-cap bucket adjustment)
- Portfolio/risk contract:
  - signal direction and confidence must be explicit and normalized
  - mixed-currency handling must remain explicit (reject, normalize, or separate books)
- Backtest contract:
  - signal timestamps and effective trade dates must be preserved for replayability
- Research-graph contract:
  - graph-generated candidates materialize to `feature_store` before backtest evaluation
  - run-level controls govern scale: `graph_depth`, `graph_ratio`, `graph_ops`, `graph_budget`
- Meta-strategy contract:
  - selection operates on persisted registry outputs; no direct factor recompute in selection pass
  - correlation gate uses aligned `strategy_returns` date intersections
  - ranking inputs include `research_score`, `sharpe`, `drawdown`, `capacity`, `alpha_decay`

## Near-Term Enhancements
- Signal decay:
  - `confidence_t = confidence_0 * exp(-lambda * hours_since_signal)`
- Multi-factor aggregation:
  - weighted blend (example): `0.4 momentum + 0.3 value + 0.3 quality`
- Position caps:
  - per-symbol and per-sector caps enforced at portfolio construction layer
