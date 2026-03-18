# Alpha Research Lab Guide

## Purpose
Run large batches of strategy experiments automatically on top of existing factor/feature tables and engines.

Flow:
- strategy generator (factor + graph candidates) -> graph feature materialization (`feature_definitions`/`feature_store`) -> evaluator (backtest engine) -> ranking -> strategy registry (`alpha_strategies`) + performance timeseries (`strategy_returns`)

## Endpoints
- `POST /v1/research/alpha-lab/run`
- `GET /v1/research/alpha-lab/strategies`
- `GET /v1/research/meta-strategy/select`
- `GET /v1/research/meta-strategy/optimize`

## Run Endpoint
Request:
```http
POST /v1/research/alpha-lab/run?count=1000&top=50&period=1y&rebalance=monthly&persist_top_n=20&concurrency=8&exchange=NASDAQ&currency=USD
```

Query params:
- `mode` run mode (`default|genetic`, default `default`)
- `count` strategies to generate/evaluate (default `500`, max `10000`)
- `top` top symbols per rebalance in backtest (default `50`, max `1000`)
- `period` backtest period (default `1y`)
- `rebalance` (`daily|weekly|monthly|quarterly`, default `monthly`)
- `neutralize` optional (`sector|industry|market_cap`) for factor-neutral evaluation
- `walk_forward` optional (`true|false`, default `false`)
- `wf_train_months` train window months for walk-forward (default `24`)
- `wf_test_months` test window months for walk-forward (default `6`)
- `wf_step_months` step size months for rolling windows (default `6`)
- `persist_top_n` number of best strategies stored in registry (default `20`)
- `concurrency` parallel evaluator workers (default `8`, max `64`)
- `seed` optional deterministic generator seed
- `exchange` optional exchange filter
- `currency` optional currency filter
- `graph_depth` graph composition depth for generated feature candidates (default `2`, max `4`)
- `graph_ratio` share of generated candidates reserved for graph/features (default `0.33`, max `0.95`)
- `graph_ops` comma-separated graph operators (`add,sub,mul,div,log,sqrt`)
- `graph_budget` hard cap for graph feature materialization per run (default `600`, capped by `count`)
- `population` genetic population size per generation (default `200`, max `2000`, only `mode=genetic`)
- `generations` number of evolution generations (default `20`, max `200`, only `mode=genetic`)
- `elite_count` survivor count per generation (default `population/5`, min `2`, only `mode=genetic`)
- `mutation_rate` per-gene mutation probability (default `0.2`, max `1.0`, only `mode=genetic`)
- `mutation_scale` mutation noise scale (default `0.15`, max `1.0`, only `mode=genetic`)

Response (sample):
```json
{
  "source": "alphalab",
  "run_id": "alphalab_20260309_041500",
  "generated": 1000,
  "graph_features_prepared": 280,
  "graph_features_failed": 6,
  "evaluated": 1000,
  "successful": 996,
  "failed": 4,
  "persisted_top_n": 20,
  "best_strategy_name": "weighted_0731",
  "best_strategy_score": 0.89,
  "best_sharpe": 1.92,
  "best_drawdown": 0.11,
  "best_win_rate": 0.58
}
```

Genetic mode request:
```http
POST /v1/research/alpha-lab/run?mode=genetic&population=150&generations=30&elite_count=30&mutation_rate=0.2&mutation_scale=0.1&top=50&period=1y&rebalance=monthly&persist_top_n=40&concurrency=8&exchange=NASDAQ&currency=USD
```

Genetic mode response includes:
- `mode=genetic`
- `generations`, `population`, `elite_count`
- `mutation_rate`, `mutation_scale`
- `best_by_generation` (generation-wise best strategy summary)

## Registry Endpoint
Request:
```http
GET /v1/research/alpha-lab/strategies?run_id=alphalab_20260309_041500&limit=50
```

Query params:
- `run_id` optional run filter
- `limit` row count (default `50`, max `1000`)

## Storage
`ClickHouseRecordStore.Setup()` creates:
- `alpha_strategies`
- `strategy_returns`
- `strategy_genomes`
- `strategy_metrics`

Fields:
- `strategy_id`, `run_id`, `strategy_name`, `factor_formula`
- `strategy_hash` (SHA-256 style deterministic hash of formula; used for dedupe/traceability)
- `generation`, `parent_a`, `parent_b`, `mutation_rate` (genetic lineage metadata)
- `model`, `effective_factor`, `candidate_factor`
- `horizon`, `source_mode`, `period`, `rebalance`
- `exchange`, `currency`
- `sharpe`, `max_drawdown`, `win_rate`, `annual_return`, `volatility`, `research_score`
- `walk_forward`, `window_count`, `train_sharpe`, `test_sharpe_std`
- `wf_train_months`, `wf_test_months`, `wf_step_months`
- `metadata_json`, `created_at`

Notes:
- `model` is persisted from evaluator effective resolution (not raw candidate input).
- Walk-forward metrics are persisted both as top-level columns and inside `metadata_json` for compatibility.

Registry endpoint rows include the same top-level strategy fields above plus `metadata_json`.
It now also includes latest deployment/health fields:
- `health_status`, `allocation_multiplier`, `decay_score` (from latest `strategy_health`)
- `latest_alloc_weight`, `latest_optimization_id` (from latest `strategy_allocations`)

`strategy_returns` fields:
- `strategy_id`, `run_id`, `date`
- `ret`, `drawdown`, `equity`
- `ingested_at`

This table is intended for downstream portfolio/risk timeseries consumption.

`strategy_genomes` fields:
- `strategy_hash`, `generation`
- `roe_weight`, `momentum_weight`, `pe_weight`
- `parent_a`, `parent_b`, `mutation_rate`
- `created_at`

`strategy_metrics` fields:
- `strategy_hash`, `run_id`, `generation`
- `sharpe`, `max_drawdown`, `win_rate`, `annual_return`, `volatility`
- `turnover`, `capacity`, `alpha_decay`
- `created_at`

Runtime behavior:
- for each persisted top strategy, alpha-lab stores one daily row in `strategy_returns`
- `ret` is the daily backtest portfolio return
- `equity` is compounded from an initial `1.0`
- `drawdown` is stored as `(equity / running_peak) - 1` (non-positive)

## Ranking
Current research ranking score:
- `0.5 * sharpe - 0.3 * max_drawdown + 0.2 * win_rate`

This favors high risk-adjusted return while penalizing deeper drawdowns.

## Factor Universe
Generator builds candidates from:
- enabled `factor_definitions` (dynamic)
- fallback/default core factors when registry is empty

Current executable set is constrained to factors supported by `factor_snapshot` and expression allowlist:
- `roe`, `pe`, `pb`, `market_cap`, `profit_margin`, `revenue_growth`, `debt_to_equity`, `earnings_momentum`

Alpha research graph candidate types:
- factor-path candidates:
  - weighted (`model=weighted` with `roe_w/em_w/pe_w`)
  - single-factor (`source=factor`, `factor=<name>`)
- graph-path candidates (`source=feature`):
  - generated arithmetic/transform formulas are hashed to deterministic feature ids (`ag_<hash>`)
  - definitions are upserted into `feature_definitions`
  - values are computed into `feature_store`
  - backtest runs with `source=feature&feature_name=ag_<hash>`

Graph operators currently used:
- binary: `+`, `-`, `*`, guarded `/` (with `nullIf`)
- unary transforms: `log(abs(x)+1)`, `sqrt(abs(x))`
- depth and operator set are controlled by `graph_depth` and `graph_ops`
- total graph feature materialization is bounded by `graph_budget`

Feature expression time-series operators:
- `mean_20d(x)` -> 20-day rolling average window
- `vol_30d(x)` -> 30-day rolling volatility (`stddevSamp`) window

Model/factor fallback behavior:
- weighted candidates use `model=weighted` with custom `roe_w/em_w/pe_w`
- single-factor candidates use `factor=<name>` path
- only truly incomplete candidates (`model=""`, `factor=""`, weights all `0`) fall back to `model=quality_value`

## Walk-Forward Mode
When `walk_forward=true`, each strategy is evaluated over rolling train/test windows:
- train: `wf_train_months`
- test: `wf_test_months`
- step: `wf_step_months`

Scoring uses aggregated out-of-sample (test) metrics and applies a small instability penalty on test Sharpe standard deviation.

## Meta Strategy Selection
Endpoint:
```http
GET /v1/research/meta-strategy/select?run_id=alphalab_genetic_20260309_120000&select_n=10&candidate_pool=200&max_correlation=0.75&lookback_days=252&min_sharpe=0.5
```

Purpose:
- select a tradable subset from many discovered strategies
- constrain portfolio crowding by correlation thresholding
- prefer high score + high Sharpe + low drawdown + better capacity/decay profile

Ensemble optimizer:
```http
GET /v1/research/meta-strategy/optimize?run_id=alphalab_genetic_20260309_120000&select_n=10&objective=max_sharpe&max_weight=0.35&turnover_lambda=0.05&persist=true
```
