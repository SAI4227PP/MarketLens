# Future Quant Platform Architecture

## 1. Purpose
This document defines the target multi-layer architecture for MarketLens so the platform scales like an institutional quant research stack.

Design goals:
- clear separation of concerns from ingestion to risk
- faster research iteration and strategy deployment
- reproducible pipelines with auditable data lineage
- low-latency factor and portfolio workflows

Storage baseline:
- use a unified analytics database `market_data`
- separate markets by explicit dimensions (`exchange`, `currency`, `symbol`) rather than per-market databases

---

## 2. Layered Model

Target architecture layers:
- `L0` Raw Data Layer
- `L1` Normalized Market Data Layer
- `L2` Feature Engineering Layer
- `L3` Factor Layer
- `L4` Alpha Signal Layer
- `L5` Portfolio Construction Layer
- `L6` Risk Layer

---

## 3. Current Mapping (MarketLens)

### L0: Raw Data Layer
Purpose:
- store exact upstream responses for replay, audit, and debugging

Current tables/components:
- `rest_data`
- `ClickHouseRecordStore.Save(...)`

Status:
- `Implemented`

### L1: Normalized Market Data
Purpose:
- standardize market data dimensions (`exchange`, `currency`, `symbol`)

Current tables/components:
- `intraday_candles`
- `daily_candles`
- `daily_returns`
- universal master: `instruments`, `instrument_identifiers`, `fundamentals`
- bar ingest from normalized market events

Status:
- `Implemented`

### L2: Feature Engineering
Purpose:
- compute model inputs from normalized data

Current tables/components:
- `factor_timeseries`
- `asset_factors_daily`
- `macro_features_daily`
- `macro_signals_daily`

Status:
- `Implemented`

### L3: Factor Layer
Purpose:
- convert features into ranked factor views for fast selection

Current tables/components:
- `factor_rank_intraday`
- `factor_rank_daily`
- `factor_rank_sector`
- score/rank materialized views

Status:
- `Implemented`

### L4: Alpha Signal Layer
Purpose:
- generate actionable long/short/hold signals from factor/rank regimes

Current tables/components:
- `alpha_signals`
- Alpha engine (`/v1/alpha/signals`) with optional persistence
- rank-table driven signal sourcing:
  - `factor_rank_intraday`
  - `factor_rank_daily`
  - `factor_rank_sector`
- feature-source mode from `feature_store`

Status:
- `Implemented`

### L5: Portfolio Construction
Purpose:
- optimize holdings under return/risk/constraint objectives

Current components:
- Portfolio engine (`optimize`, `backtest`)
- max-sharpe / min-variance / target-return style optimization

Status:
- `Implemented`

### L6: Risk Layer
Purpose:
- portfolio risk decomposition and benchmark-relative metrics

Current components:
- Risk engine (`beta`, `trackingError`, `VaR`, `ES`, factor and sector exposures)

Status:
- `Implemented`

---

## 4. Current Implemented Architecture (As-Built)

### 4.1 Runtime component flow
```text
Security Master (Postgres)
   -> loadSecurityMasterUniverse() + ResolveUniverseFromMaster()
   -> universe split: websocket subset + snapshot subset
                |
                v
Realtime Connectors (Alpaca websocket, NSE poll)
                |
                v
Ingestor
  - raw events -> Kafka `market.<source>.raw`
  - normalized events -> Kafka `market.<source>.trades|quotes|bars|meta`
  - normalization rejects -> Kafka `market.<source>.invalid`
  - snapshot poller -> Kafka `market.<source>.snapshots`
                |
                v
Kafka Market Processor
  - consumes trades/quotes/bars/meta/snapshots
  - decode/validation/sink failures -> `market.<source>.invalid`
                |
                +--> MarketStateEngine -> WS clients (`/v1/ws/market/stream`)
                +--> Redis latest cache
                +--> Postgres bars (`intraday_candles`, `daily_candles`)
                `--> ClickHouse stream sink
                |
                v
ClickHouse Query Serving
  - Alpha Engine
    - rank-source: factor_rank_intraday/daily/sector
    - feature-source: feature_store
    - optional persistence: alpha_signals
  - Alpha Research Lab
    - candidate generation (factor + graph)
    - graph materialization to feature_store
    - evaluation via backtest engine
    - persistence: alpha_strategies + strategy_returns + strategy_genomes + strategy_metrics + strategy_allocations
  - Screener Engine
    - fundamentals: factor_snapshot + rank tables
    - cross-asset: asset_factors_daily
  - Backtest Engine
    - source: factor/alpha/feature
  - Portfolio Engine
    - daily_returns -> optimize/backtest
  - Risk Engine
    - daily_returns + factor_snapshot -> risk metrics/decomposition
```

### 4.2 Current table topology in production path
- Raw:
  - `rest_data`
- Market normalized:
  - `intraday_candles` + `daily_candles` + `daily_returns`, universal master (`instruments`, `instrument_identifiers`, `fundamentals`)
- Features:
  - `factor_timeseries`, `asset_factors_daily`, `macro_features_daily`, `macro_signals_daily`
- Factors/ranks:
  - `factor_snapshot`, `factor_rank_intraday`, `factor_rank_daily`, `factor_rank_sector`
- Alpha/research:
  - `alpha_signals`, `alpha_strategies`, `strategy_returns`, `strategy_genomes`, `strategy_metrics`, `strategy_allocations`
- Portfolio/Risk consumption:
  - `daily_returns` (portfolio + risk)
  - `factor_snapshot` (risk exposure/decomposition)

### 4.3 Current query behavior highlights
- Screener:
  - `sort_by=score` defaults to latest `factor_rank_intraday` bucket
  - `strategy=daily` uses latest `factor_rank_daily` date
  - `strategy=sector` uses latest `factor_rank_sector` date (with snapshot join for full columns)
- Portfolio/Risk:
  - universe filter is exchange-qualified symbol tuples: `(exchange, symbol)`
  - currency is validated from returned rows; mixed-currency universes are rejected

---

## 5. Reference Dataflow (Target)

```text
Data Sources (Alpaca websocket, NSE poll, SEC, Economic, REST connectors)
                |
                v
L0 Raw Data (`rest_data`, Kafka `market.<source>.raw`)
                |
                v
L1 Normalized Market Data (Kafka normalized channels, intraday_candles, daily_candles, daily_returns, instruments, instrument_identifiers, fundamentals)
                |
                v
L2 Feature Engineering (factor_timeseries, macro_features, asset_factors)
                |
                v
L3 Factor Layer (factor_rank_intraday/daily/sector)
                |
                v
L4 Alpha Signals (alpha_signals + alpha engine)
                |
                v
L5 Portfolio Engine (optimize/backtest)
                |
                v
L6 Risk Engine (beta, VaR, ES, tracking error, exposures)
```

---

## 6. Immediate Next Step: Alpha Signal Layer Enhancements

### 6.1 Current table
`alpha_signals`

Current core schema:
- `signal_ts DateTime`
- `trade_date Date`
- `exchange LowCardinality(String)`
- `currency LowCardinality(String)`
- `symbol String`
- `strategy LowCardinality(String)`
- `factor LowCardinality(String)`
- `signal LowCardinality(String)` (`LONG`, `SHORT`, `FLAT`)
- `confidence Float64`
- `score Float64`
- `horizon LowCardinality(String)` (`intraday`, `daily`, `swing`)
- `metadata_json JSON`
- `ingested_at DateTime`

Current engine layout:
- `ReplacingMergeTree(ingested_at)`
- `PARTITION BY toYYYYMM(trade_date)`
- `ORDER BY (strategy, trade_date, exchange, signal, confidence, symbol)`

### 6.2 Current signal engine responsibilities
- read from `factor_rank_intraday` / `factor_rank_daily` / `factor_rank_sector`
- apply strategy rules and thresholds
- write deterministic signal snapshots to `alpha_signals`
- expose API endpoint for latest and historical signals

### 6.3 Near-term enhancement templates
- `momentum_top_bottom`
  - long top N by momentum score/rank
  - short bottom N
- `quality_value_blend`
  - long high `roe`, low `pe`, low `pb`
- `sector_neutral_quality`
  - select top quality names per sector using `sector_roe_rank`

---

## 7. Example Signal Query Patterns

Top-ranked intraday candidates:
```sql
SELECT exchange, symbol, score
FROM factor_rank_intraday
WHERE bucket = (SELECT max(bucket) FROM factor_rank_intraday)
  AND roe_rank <= 20
  AND pe < 20
ORDER BY score DESC
LIMIT 50
```

Sector-relative selection:
```sql
SELECT exchange, sector, symbol, sector_roe_rank
FROM factor_rank_sector
WHERE date = (SELECT max(date) FROM factor_rank_sector)
  AND sector_roe_rank <= 5
ORDER BY sector, sector_roe_rank
```

---

## 8. Operating Principles
- keep `exchange + currency + symbol` as first-class dimensions through all layers
- use pre-ranked materialized views for low-latency screening paths
- keep L0 raw payloads immutable for audit/replay
- isolate strategy logic in L4 so L5/L6 remain reusable
- avoid mixed-currency universes inside portfolio/risk requests unless explicit FX normalization is added

---

## 9. Maturity Snapshot

Current maturity:
- `L0` Raw Data: `Ready`
- `L1` Normalized Data: `Ready`
- `L2` Features: `Ready`
- `L3` Factors: `Ready`
- `L4` Alpha Signals: `Ready`
- `L5` Portfolio: `Ready`
- `L6` Risk: `Ready`

MarketLens is now a full research-to-portfolio pipeline with all layers implemented.

---

## 10. Why We Need This Update Now

The platform works today, but the next scale step needs a formal architecture update for four reasons:

1. Latency and throughput pressure
- factor and screener workloads grow quickly as symbols, universes, and strategy runs increase
- pre-ranked layers and clear separation of L2/L3/L4 keep query latency predictable

2. Correctness across markets
- multi-exchange and multi-currency data can silently contaminate results if not separated by design
- explicit layer contracts enforce dimension safety (`exchange`, `currency`, `symbol`) end-to-end

3. Research velocity
- with a dedicated alpha layer, strategy logic can evolve independently from storage, portfolio, and risk components
- Alpha Research Lab extends this with automated candidate generation and evaluation

4. Operational reliability and governance
- institutional workflows need replayability, auditability, and deterministic signal snapshots
- this update formalizes reproducible lineage from raw payload to signal to portfolio decision

In short:
- current system = strong foundation
- updated architecture = scalable research platform with production-grade strategy lifecycle

---

## 11. Institutional Blueprint (Detailed)

MarketLens is already close to a real quant research platform. The next step is formal adoption of a hedge-fund style multi-layer factor architecture, so strategy development stays fast while data and execution scale safely.

### 11.1 Institutional layer model
- `L0` Raw Data Layer
- `L1` Normalized Market Data
- `L2` Feature Engineering
- `L3` Factor Layer
- `L4` Alpha Signals
- `L5` Portfolio + Risk

### 11.2 L0: Raw data (ingestion)
Purpose:
- preserve exact upstream API responses for reproducibility

Current implementation:
- table: `rest_data`
- key fields: `provider`, `endpoint`, `exchange`, `symbol`, `payload`, `fetched_at`

Example:
- `provider=finnhub`, `endpoint=quote`, `exchange=NASDAQ`, `symbol=AAPL`, `payload={...}`

Benefits:
- replay ingestion
- audit trail
- debugging

### 11.3 L1: Normalized market data
Purpose:
- transform raw payloads into standardized market records

Current implementation:
- `intraday_candles`
- `daily_candles`
- `daily_returns`
- universal master: `instruments`, `instrument_identifiers`, `fundamentals`

Example normalized row:
- `exchange=NASDAQ`, `symbol=AAPL`, `price=190`, `currency=USD`

### 11.4 L2: Feature engineering
Purpose:
- compute model inputs (not final investable factors)

Current implementation:
- `factor_timeseries`
- `asset_factors_daily`
- `macro_features_daily`
- `macro_signals_daily`

Feature examples:
- `pe`, `pb`, `roe`, `revenue_growth`, `earnings_momentum`, `yield_spread`, `inflation`

### 11.5 L3: Factor layer
Purpose:
- transform features into ranking/selection-ready factor structures

Current implementation:
- `factor_rank_intraday`
- `factor_rank_daily`
- `factor_rank_sector`

This is the start of alpha research and candidate selection.

### 11.6 L4: Alpha signals
Purpose:
- generate trade intent from factor ranks

Target examples:
- long top decile quality
- short bottom decile value
- momentum breakout

Current storage:
- `alpha_signals`

Example:
- `symbol=NVDA`, `signal=LONG`, `confidence=0.82`, `factor=momentum`

Signal flow:
```text
factor_ranks
    |
    v
alpha_models
    |
    v
alpha_signals
```

### 11.7 L5: Portfolio + Risk
Portfolio construction tasks:
- portfolio optimization
- position sizing
- constraints and limits

Risk tasks:
- beta, tracking error, VaR, expected shortfall
- factor and sector exposures

### 11.8 Full institutional target flow
```text
                 DATA SOURCES
 ------------------------------------------------
  NSE | Finnhub | SEC | Economic | (optional) Crypto
 ------------------------------------------------
                    |
                    v
              RAW DATA LAYER
                (rest_data)
                    |
                    v
         NORMALIZED MARKET DATA
  intraday_candles | daily_candles | daily_returns
                    |
                    v
          FEATURE ENGINEERING
   factor_timeseries | macro_features
                    |
                    v
               FACTOR LAYER
   factor_rank_intraday / daily / sector
                    |
                    v
                ALPHA MODELS
         signal generation + persistence
              (alpha_signals)
                    |
                    v
            PORTFOLIO CONSTRUCTION
               optimize weights
                    |
                    v
                 RISK ENGINE
      beta | VaR | tracking error | exposure
```

### 11.9 Current status snapshot
| Layer | Status |
|---|---|
| Raw data | `Implemented` |
| Normalized data | `Implemented` |
| Feature layer | `Implemented` |
| Factor layer | `Implemented` |
| Portfolio engine | `Implemented` |
| Risk engine | `Implemented` |
| Alpha signal engine | `Implemented` |

### 11.10 Example alpha strategy
Momentum-style candidate selection:
```sql
SELECT symbol
FROM factor_rank_intraday
WHERE roe_rank <= 20
ORDER BY roe_rank
```

Then:
- portfolio engine converts candidates/signals into weights
- risk engine validates portfolio risk before execution

### 11.11 Practical conclusion
MarketLens now contains the dedicated alpha signal layer and the core institutional research-to-portfolio lifecycle:
- raw data
- normalized data
- features
- factors
- alpha signals
- portfolio
- risk

---

## 12. Genetic Alpha Engine (Next Major Extension)

The next scale step is a self-evolving strategy discovery system that sits on top of the current Alpha Research Lab and Backtest Engine.

Core idea:
- each strategy is represented as a genome (parameter vector + factor expression)
- a population of genomes is evaluated each generation
- top performers survive and produce offspring via crossover + mutation
- the process repeats until convergence or generation budget is reached

### 12.1 Placement in architecture
```text
Market Data
    |
    v
Factor Engine
    |
    v
Feature Store
    |
    v
Alpha Research Graph
    |
    v
Genetic Alpha Engine
    |
    v
Alpha Engine
    |
    v
Backtest Engine
    |
    v
Strategy Registry / Portfolio Engine
```

### 12.2 Genome model

Example conceptual genome:
- `ROEWeight float64`
- `MomentumWeight float64`
- `PEWeight float64`
- optional hyperparameters: holding horizon, rebalance frequency, universe mask, risk penalty

Scoring expression example:
```text
score = (ROEWeight * roe) + (MomentumWeight * earnings_momentum) + (PEWeight * pe)
```

### 12.3 Evolution cycle

Per generation:
1. generate or carry-forward population
2. compile genome to executable factor formula
3. evaluate via backtest engine
4. compute fitness (for example: Sharpe with drawdown penalty)
5. select elite genomes
6. create children through crossover
7. apply mutation noise
8. persist results and lineage

Minimal pseudo flow:
```text
for generation in 1..N:
    evaluate(population)
    elites = select_top_k(population)
    children = crossover(elites)
    population = mutate(children + elites)
```

### 12.4 Fitness and selection policy

Recommended fitness:
- primary: risk-adjusted return (`sharpe`)
- penalties: max drawdown, turnover, instability across windows
- optional robustness: train/validation split by market regime

Selection defaults:
- population size: `100`
- elite survivors: top `20`
- offspring: `80` via crossover + mutation
- early stop: no improvement after fixed generations

### 12.5 Storage integration (ClickHouse)

`alpha_strategies` already stores core strategy artifacts. Add lineage columns for genetic research:
- `generation UInt16`
- `parent_a String`
- `parent_b String`
- `mutation_rate Float32`
- `fitness Float64`

Dedicated genetic lineage table:
- `strategy_genomes(strategy_hash, generation, roe_weight, momentum_weight, pe_weight, parent_a, parent_b, mutation_rate, created_at)`

Dedicated research metrics table:
- `strategy_metrics(strategy_hash, run_id, generation, sharpe, max_drawdown, win_rate, annual_return, volatility, turnover, capacity, alpha_decay, created_at)`

This enables:
- replay of discovery history
- ancestry analysis
- regime-specific family performance comparisons

### 12.6 Runtime integration with existing components

Genetic alpha workflow:
1. Genetic engine creates candidate genomes.
2. Alpha engine materializes formulas/signals.
3. Backtest engine evaluates candidates.
4. Strategy registry persists winning strategies.
5. Meta strategy engine selects a low-correlation deployable subset.
6. Portfolio engine consumes promoted strategies.

All required platform building blocks already exist in MarketLens; this extension mostly adds orchestration, search policy, and lineage metadata.

### 12.7 Throughput assumptions (planning)

Example planning numbers:
- `1000` strategies per batch
- `8` workers
- `~150ms` average backtest per strategy (depends on horizon/universe)

These imply a practical high-throughput search loop suitable for daily automated discovery runs, subject to current backtest cost profile.

### 12.8 Guardrails before production

Required controls:
- out-of-sample validation and walk-forward checks
- overfitting controls (complexity penalties, turnover constraints)
- duplicate strategy hashing and deduplication
- promotion gates before live portfolio usage

### 12.9 Outcome

With this layer, MarketLens moves from "manual strategy authoring + evaluation" to "automated strategy discovery + evaluation + registry-driven promotion", which is the core capability of a modern quant research platform.


