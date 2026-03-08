# Portfolio Optimizer Engine Guide

## Endpoint
- `GET /v1/portfolio/optimize`

## Query Params
- `symbols` (required; comma-separated, at least 2)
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

Response:
```json
{
  "source": "clickhouse",
  "period": "1y",
  "fromDate": "2025-03-09",
  "symbols": ["AAPL", "NVDA", "MSFT"],
  "count": 3,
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
    { "targetReturn": 0.12, "expectedReturn": 0.12, "volatility": 0.20, "sharpe": 0.50 },
    { "targetReturn": 0.15, "expectedReturn": 0.15, "volatility": 0.22, "sharpe": 0.59 },
    { "targetReturn": 0.18, "expectedReturn": 0.18, "volatility": 0.24, "sharpe": 0.67 }
  ]
}
```

## Notes
- Uses `daily_returns` as the return source.
- Aligns observations by date across all requested symbols before optimization.
- Optimizer is long-only with full investment (`weights >= 0`, `sum(weights)=1`).
- Max per-asset weight constraint is supported via `max_weight`.
- Turnover control is supported via `transaction_cost_lambda` and optional `prev_weights`.
- The response includes `riskContribution` for both `maxSharpe` and `minVariance` portfolios.
- The response includes `diversificationRatio` (`w^T sigma / sqrt(w^T Sigma w)`).
- The response includes Herfindahl concentration index `hhi = sum(w_i^2)`.
- Covariance shrinkage is supported via `shrinkage_alpha`: `Sigma_shrink = alpha * F + (1-alpha) * Sigma`, where `F` is diagonal identity-scaled target.
- Returns both max-sharpe and minimum-variance allocations plus an efficient frontier.
