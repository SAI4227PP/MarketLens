# Portfolio Optimizer Engine Guide

## Endpoint
- `GET /v1/portfolio/optimize`
- `GET /v1/portfolio/backtest`

## Query Params
- `symbols` (required unless `source=alpha|feature|strategy`; comma-separated, at least 2)
- symbol format supports `EXCHANGE:SYMBOL` (default exchange is `NASDAQ` when omitted)
- `source` (optional): `manual` (default), `alpha`, `feature`, or `strategy`
- `strategy_ids` (optional alias for `symbols` when `source=strategy`; comma-separated strategy ids from `strategy_returns`)
- `strategy` (optional when `source=alpha`): `momentum`, `quality`, `value` (default `momentum`)
- `horizon` (optional when `source=alpha`): `intraday`, `daily`, `sector` (default `daily`)
- `feature_name` (required when `source=feature`): lowercase snake_case feature id from `feature_store`
- `exchange` (optional when `source=alpha|feature`): exchange filter for universe resolution
- `currency` (optional when `source=alpha|feature`): currency filter for universe resolution
- `alpha_n` (optional when `source=alpha`, default `20`, max `500`): number of LONG alpha symbols to resolve
- `feature_n` (optional when `source=feature`, default `alpha_n`, max enforced by engine): top feature-ranked symbols to resolve
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `1y`)
- `risk_free_rate` (optional annual decimal; default `0.02`)
- `frontier_points` (optional integer; default `20`, min `2`, max `100`)
- `shrinkage_alpha` (optional; `0..1`, default `0.10`) for covariance shrinkage
- `max_weight` (optional; `0..1`, default `1.0`) max per-asset weight constraint
- `transaction_cost_lambda` (optional; `>=0`, default `0`) turnover penalty strength
- `prev_weights` (optional comma-separated weights aligned with `symbols`; e.g. `0.4,0.3,0.3`)

## Example
Request:
```http
GET /v1/portfolio/optimize?symbols=AAPL,NVDA,MSFT&period=1y&risk_free_rate=0.02&frontier_points=20&shrinkage_alpha=0.10&max_weight=0.20&transaction_cost_lambda=0.05&prev_weights=0.4,0.3,0.3
```

Alpha-driven request:
```http
GET /v1/portfolio/optimize?source=alpha&strategy=momentum&horizon=daily&alpha_n=20&period=1y
```

Feature-driven request:
```http
GET /v1/portfolio/optimize?source=feature&feature_name=quality_score&feature_n=20&exchange=NASDAQ&currency=USD&period=1y
```

Response:
```json
{
  "source": "clickhouse",
  "period": "1y",
  "fromDate": "2025-03-09",
  "symbols": ["NASDAQ:AAPL", "NASDAQ:NVDA", "NASDAQ:MSFT"],
  "count": 3,
  "currency": "USD",
  "observations": 245,
  "dateRange": { "start": "2025-03-10", "end": "2026-03-06" },
  "riskFreeRate": 0.02,
  "shrinkageAlpha": 0.10,
  "constraints": { "maxWeight": 0.20, "transactionCostLambda": 0.05, "hasPreviousWeights": true },
  "previousWeights": { "AAPL": 0.40, "NVDA": 0.30, "MSFT": 0.30 },
  "expectedReturns": {
    "AAPL": 0.14,
    "NVDA": 0.22,
    "MSFT": 0.12
  },
  "covarianceMatrix": [
    [0.062, 0.041, 0.030],
    [0.041, 0.115, 0.038],
    [0.030, 0.038, 0.055]
  ],
  "sampleCovarianceMatrix": [
    [0.071, 0.045, 0.033],
    [0.045, 0.128, 0.041],
    [0.033, 0.041, 0.061]
  ],
  "correlationMatrix": [
    [1.0, 0.49, 0.51],
    [0.49, 1.0, 0.47],
    [0.51, 0.47, 1.0]
  ],
  "portfolioMetrics": {
    "maxSharpeReturn": 0.18,
    "maxSharpeVol": 0.24,
    "minVarianceReturn": 0.13,
    "minVarianceVol": 0.19
  },
  "maxSharpe": {
    "expectedReturn": 0.18,
    "volatility": 0.24,
    "sharpe": 0.67,
    "turnover": 0.14,
    "riskContribution": { "AAPL": 0.22, "NVDA": 0.33, "MSFT": 0.45 },
    "diversificationRatio": 1.28,
    "hhi": 0.34,
    "weights": {
      "AAPL": 0.29,
      "NVDA": 0.38,
      "MSFT": 0.33
    }
  },
  "minVariance": {
    "expectedReturn": 0.13,
    "volatility": 0.19,
    "sharpe": 0.58,
    "turnover": 0.10,
    "riskContribution": { "AAPL": 0.30, "NVDA": 0.24, "MSFT": 0.46 },
    "diversificationRatio": 1.35,
    "hhi": 0.30,
    "weights": {
      "AAPL": 0.36,
      "NVDA": 0.19,
      "MSFT": 0.45
    }
  },
  "frontier": [
    { "targetReturn": 0.12, "expectedReturn": 0.12, "volatility": 0.20, "sharpe": 0.50, "weights": { "AAPL": 0.42, "NVDA": 0.18, "MSFT": 0.40 } },
    { "targetReturn": 0.15, "expectedReturn": 0.15, "volatility": 0.22, "sharpe": 0.59, "weights": { "AAPL": 0.34, "NVDA": 0.28, "MSFT": 0.38 } },
    { "targetReturn": 0.18, "expectedReturn": 0.18, "volatility": 0.24, "sharpe": 0.67, "weights": { "AAPL": 0.29, "NVDA": 0.38, "MSFT": 0.33 } }
  ]
}
```

## Notes
- Uses `daily_returns` as the return source.
- Return query universe is filtered by `(exchange, symbol)` tuples; currency is inferred from result rows.
- Response `symbols` are exchange-qualified (`EXCHANGE:SYMBOL`).
- Aligns observations by date across all requested symbols before optimization.
- Mixed-currency universes are rejected for correctness.
- Optimizer is long-only with full investment (`weights >= 0`, `sum(weights)=1`).
- Max per-asset weight constraint is supported via `max_weight`.
- Turnover control is supported via `transaction_cost_lambda` and optional `prev_weights`.
- The response includes `riskContribution` for both `maxSharpe` and `minVariance` portfolios.
- The response includes `diversificationRatio` (`w^T sigma / sqrt(w^T Sigma w)`).
- The response includes Herfindahl concentration index `hhi = sum(w_i^2)`.
- Covariance shrinkage is supported via `shrinkage_alpha`: `Sigma_shrink = alpha * F + (1-alpha) * Sigma`, where `F` is diagonal identity-scaled target.
- Covariance diagonal conditioning is applied before optimization to reduce degenerate-matrix issues.
- Annualized expected returns are clamped to a bounded range before optimization for stability.
- Returns both max-sharpe and minimum-variance allocations plus an efficient frontier.
- Frontier points now include portfolio weights for each return/volatility point.
- In `source=feature` mode, the symbol set is resolved from latest `feature_store` rows for the requested `feature_name`, ordered by `feature_value DESC`.

## Portfolio Backtest

### Query Params
- `symbols` (required unless `source=alpha|feature|strategy`; comma-separated, at least 2; at least 1 for `source=strategy`)
- symbol format supports `EXCHANGE:SYMBOL` (default exchange is `NASDAQ` when omitted)
- `source` (optional): `manual` (default), `alpha`, `feature`, or `strategy`
- `strategy_ids` (optional alias for `symbols` when `source=strategy`; comma-separated strategy ids from `strategy_returns`)
- `strategy` (optional when `source=alpha`): `momentum`, `quality`, `value` (default `momentum`)
- `horizon` (optional when `source=alpha`): `intraday`, `daily`, `sector` (default `daily`)
- `feature_name` (required when `source=feature`): lowercase snake_case feature id from `feature_store`
- `exchange` (optional when `source=alpha|feature`): exchange filter for universe resolution
- `currency` (optional when `source=alpha|feature`): currency filter for universe resolution
- `alpha_n` (optional when `source=alpha`, default `20`, max `500`)
- `feature_n` (optional when `source=feature`, default `alpha_n`)
- `weights` (optional; comma-separated, aligned to symbols; defaults to equal weights)
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `1y`)
- `rebalance` (optional): `daily`, `weekly`, `monthly`, `quarterly` (default `monthly`)
- `initial_capital` (optional float; default `100000`)
- `risk_free_rate` (optional annual decimal; default `0`)

### Example
Request:
```http
GET /v1/portfolio/backtest?symbols=AAPL,NVDA,MSFT&weights=0.4,0.35,0.25&period=3y&rebalance=monthly&initial_capital=100000&risk_free_rate=0.02
```

Alpha-driven request:
```http
GET /v1/portfolio/backtest?source=alpha&strategy=value&horizon=daily&alpha_n=20&period=1y&rebalance=monthly
```

Feature-driven request:
```http
GET /v1/portfolio/backtest?source=feature&feature_name=quality_score&feature_n=20&period=1y&rebalance=monthly&exchange=NASDAQ&currency=USD
```

Response:
```json
{
  "source": "clickhouse",
  "period": "3y",
  "fromDate": "2023-03-09",
  "symbols": ["NASDAQ:AAPL", "NASDAQ:NVDA", "NASDAQ:MSFT"],
  "count": 3,
  "currency": "USD",
  "observations": 735,
  "dateRange": { "start": "2023-03-10", "end": "2026-03-06" },
  "rebalance": "monthly",
  "rebalances": 35,
  "initialCapital": 100000,
  "finalEquity": 176420.31,
  "riskFreeRate": 0.02,
  "targetWeights": { "AAPL": 0.4, "NVDA": 0.35, "MSFT": 0.25 },
  "currentWeights": { "AAPL": 0.38, "NVDA": 0.37, "MSFT": 0.25 },
  "performance": {
    "totalReturn": 0.7642,
    "cagr": 0.211,
    "meanReturn": 0.198,
    "volatility": 0.245,
    "sharpe": 0.779,
    "sortino": 1.162,
    "maxDrawdown": 0.286
  },
  "equityCurve": [
    { "date": "2023-03-10", "return": 0.0041, "equity": 100410.0 }
  ]
}
```

### Backtest Notes
- Rebalancing is calendar-driven: `daily`, ISO `weekly`, `monthly`, or `quarterly`.
- Returns are computed from aligned `daily_returns` rows across all requested symbols.
- In `source=alpha` mode, the symbol set is resolved from latest `alpha_signals` LONG rows before return alignment.
- In `source=feature` mode, the symbol set is resolved from latest `feature_store` rows for the selected `feature_name` before return alignment.
- In `source=strategy` mode, returns are pulled directly from `strategy_returns` by `strategy_id` (response `sourceMode: "strategy_returns"`).
- Weights drift with relative performance between rebalance dates, then reset to target weights on rebalance dates.
- `performance.sharpe` uses annualized mean return (not CAGR) and annualized volatility from portfolio daily returns.
- `performance.sortino` is included and uses downside deviation relative to `risk_free_rate`.
