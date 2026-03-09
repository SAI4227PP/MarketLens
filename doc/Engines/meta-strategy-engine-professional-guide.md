# Meta Strategy Engine Guide

## Endpoint
- `GET /v1/research/meta-strategy/select`
- `GET /v1/research/meta-strategy/optimize`

## Purpose
Select a deployable subset of strategies from AlphaLab outputs by combining:
- performance quality (`research_score`, `sharpe`, `max_drawdown`)
- durability diagnostics (`alpha_decay`)
- deployment fitness (`capacity`)
- diversification control (pairwise return correlation gate)

## Query Params
- `run_id` (optional): restrict candidates to a specific AlphaLab run
- `select_n` (optional, default `10`, max `100`): number of strategies to select
- `candidate_pool` (optional, default `200`, max `5000`): number of top candidates to evaluate before correlation gating
- `max_correlation` (optional, default `0.75`, max `0.99`): absolute pairwise return correlation threshold
- `lookback_days` (optional, default `252`, max `3000`): return lookback window for correlation estimation
- `min_sharpe` (optional, default effectively disabled): minimum strategy sharpe filter
- `max_drawdown` (optional): maximum allowed drawdown filter (positive magnitude)
- `min_capacity` (optional): minimum capacity filter

## Example
Request:
```http
GET /v1/research/meta-strategy/select?run_id=alphalab_genetic_20260309_120000&select_n=10&candidate_pool=200&max_correlation=0.75&lookback_days=252&min_sharpe=0.5
```

Response:
```json
{
  "source": "meta_strategy",
  "database": "finnhub_market",
  "run_id": "alphalab_genetic_20260309_120000",
  "requested": 10,
  "candidate_pool": 200,
  "selected": 10,
  "max_correlation": 0.75,
  "lookback_days": 252,
  "average_correlation": 0.31,
  "rows": [
    {
      "strategy_id": "alphalab_genetic_20260309_120000_00001",
      "strategy_hash": "8f0d...",
      "strategy_name": "gen_0019_0032",
      "run_id": "alphalab_genetic_20260309_120000",
      "generation": 19,
      "research_score": 1.18,
      "sharpe": 2.06,
      "max_drawdown": 0.12,
      "annual_return": 0.23,
      "volatility": 0.21,
      "capacity": 0.87,
      "alpha_decay": 0.03,
      "turnover": 0.014
    }
  ]
}
```

## Ensemble Optimize
Request:
```http
GET /v1/research/meta-strategy/optimize?run_id=alphalab_genetic_20260309_120000&select_n=10&candidate_pool=200&max_correlation=0.75&lookback_days=252&objective=max_sharpe&risk_free_rate=0.02&shrinkage_alpha=0.10&max_weight=0.35&turnover_lambda=0.05
```

Optimization params:
- `objective` (`max_sharpe|min_variance`, default `max_sharpe`)
- `risk_free_rate` (default `0.02`)
- `shrinkage_alpha` (`0..1`, default `0.10`)
- `max_weight` (`0..1`, default `1.0`)
- `turnover_lambda` (`>=0`, default `0`)
- `prev_weights` optional comma-separated weights aligned to selected strategy order
- `persist` (`true|false`, default `true`): persist final allocation rows to `strategy_allocations`

Optimize response includes:
- selected strategy set (post correlation gate)
- optimized `weights` by `strategy_id` and ordered `weight_rows`
- `risk_contribution`
- top-level `portfolio_expected_return`, `portfolio_volatility`, `portfolio_sharpe`
- detailed metrics: expected return / volatility / sharpe / turnover / diversification ratio / HHI
- covariance and correlation matrices over aligned strategy return history

## Allocation Persistence
Optimizer writes one row per selected strategy into `strategy_allocations`:
- `run_id`, `optimization_id`, `strategy_id`
- `objective`, `weight`
- `expected_return`, `volatility`, `sharpe`
- `created_at`

## Selection Logic
1. Load candidate strategies from `alpha_strategies` (optionally filtered by `run_id`).
2. Enrich with latest diagnostics from `strategy_metrics`.
3. Rank by composite score (favoring high score/sharpe/capacity and penalizing drawdown/decay).
4. Greedily select up to `select_n` while enforcing pairwise correlation threshold.
5. Return selected set and summary stats.

## Data Sources
- `alpha_strategies`: primary candidate registry
- `strategy_metrics`: turnover/capacity/alpha_decay diagnostics
- `strategy_returns`: return series used for pairwise correlation gating

## Notes
- Correlation uses overlapping dates only across each strategy pair.
- If no candidates pass constraints, endpoint returns an error.
- This layer is designed as a strategy-selection bridge between research registry and portfolio construction.
