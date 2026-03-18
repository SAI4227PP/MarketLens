# Risk Engine Guide

## Endpoint
- `GET /v1/portfolio/risk`
- `GET /v1/portfolio/risk-graph`

## Engine API
- `RiskWithLimits(...)` is the strict engine API and requires at least one risk limit.
- `Risk(...)` is deprecated and returns an error.

## Query Params
- `symbols` (required unless `source=feature|strategy`; comma-separated, at least 1)
- symbol format supports `EXCHANGE:SYMBOL` (default exchange is `NASDAQ` when omitted)
- `source` (optional): `manual` (default), `feature`, or `strategy`
- `strategy_ids` (optional alias for `symbols` when `source=strategy`; comma-separated strategy ids from `strategy_returns`)
- `feature_name` (required when `source=feature`): lowercase snake_case feature id from `feature_store`
- `feature_n` (optional when `source=feature`, default `20`): top feature-ranked symbols to resolve
- `exchange` (optional when `source=feature`): exchange filter for feature-universe resolution
- `currency` (optional when `source=feature`): currency filter for feature-universe resolution
- `weights` (optional; comma-separated, aligned to `symbols`; defaults to equal weight)
- `benchmark` (optional; supports `EXCHANGE:SYMBOL`; default `NASDAQ:SPY`)
  - when `source=strategy`, benchmark can be either `EXCHANGE:SYMBOL` or a single strategy id
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `1y`)
- `confidence` (optional float in `(0,1)`; default `0.95`)
- Risk Guard limits (optional; disabled when omitted or `0`):
  - strict mode: provide at least one of these parameters or the request fails
  - `max_var` (example `0.05`)
  - `max_drawdown` (example `0.10`)
  - `max_beta` (example `1.2`)
  - `max_sector_exposure` (example `0.30`)
  - `max_position_size` (example `0.10`)

## Example
Request:
```http
GET /v1/portfolio/risk?symbols=AAPL,NVDA,MSFT&weights=0.4,0.35,0.25&benchmark=SPY&period=1y&confidence=0.95
```

Request with Risk Guard limits:
```http
GET /v1/portfolio/risk?symbols=AAPL,NVDA,MSFT&weights=0.4,0.35,0.25&benchmark=SPY&period=1y&confidence=0.95&max_var=0.05&max_drawdown=0.10&max_beta=1.2&max_sector_exposure=0.30&max_position_size=0.10
```

Feature-driven request:
```http
GET /v1/portfolio/risk?source=feature&feature_name=quality_score&feature_n=20&exchange=NASDAQ&currency=USD&period=1y&confidence=0.95
```

Response:
```json
{
  "source": "clickhouse",
  "period": "1y",
  "fromDate": "2025-03-09",
  "symbols": ["NASDAQ:AAPL", "NASDAQ:NVDA", "NASDAQ:MSFT"],
  "weights": {
    "AAPL": 0.4,
    "NVDA": 0.35,
    "MSFT": 0.25
  },
  "benchmark": "NASDAQ:SPY",
  "currency": "USD",
  "count": 245,
  "beta": 1.21,
  "trackingError": 0.11,
  "informationRatio": 0.74,
  "expectedReturn": 0.18,
  "volatility": 0.27,
  "maxDrawdown": 0.23,
  "factorExposure": {
    "roe": 0.19,
    "pe": 28.4,
    "pb": 9.1,
    "market_cap": 2010000000000,
    "debt_to_equity": 1.02,
    "profit_margin": 0.24,
    "revenue_growth": 0.14,
    "earnings_momentum": 0.18
  },
  "sectorExposure": {
    "Technology": 0.75,
    "Consumer Cyclical": 0.25
  },
  "factorRiskDecomposition": {
    "totalRisk": 0.27,
    "marketRisk": 0.19,
    "factorRisk": 0.12,
    "idiosyncraticRisk": 0.15,
    "variance": {
      "total": 0.0729,
      "market": 0.0361,
      "factor": 0.0144,
      "idiosyncratic": 0.0224
    },
    "varianceShare": {
      "market": 0.495,
      "factor": 0.198,
      "idiosyncratic": 0.307
    },
    "factorContribution": {
      "roe": 0.22,
      "pe": 0.11,
      "pb": 0.09,
      "market_cap": 0.18,
      "debt_to_equity": 0.08,
      "profit_margin": 0.12,
      "revenue_growth": 0.10,
      "earnings_momentum": 0.10
    },
    "factorContributionOrdered": [
      { "factor": "debt_to_equity", "contribution": 0.08 },
      { "factor": "earnings_momentum", "contribution": 0.10 },
      { "factor": "market_cap", "contribution": 0.18 },
      { "factor": "pb", "contribution": 0.09 },
      { "factor": "pe", "contribution": 0.11 },
      { "factor": "profit_margin", "contribution": 0.12 },
      { "factor": "revenue_growth", "contribution": 0.10 },
      { "factor": "roe", "contribution": 0.22 }
    ]
  },
  "riskLimits": {
    "max_var": 0.05,
    "max_drawdown": 0.10,
    "max_beta": 1.2,
    "max_sector_exposure": 0.30,
    "max_position_size": 0.10
  },
  "riskGuard": {
    "enabled": true,
    "breached": true,
    "breachCount": 3,
    "recommendedAction": "de-risk",
    "cashWeight": 0.18,
    "rebalanceRequired": true,
    "positionCutRequired": true,
    "disableSuggested": false,
    "breaches": [
      { "limit": "max_beta", "value": 1.21, "threshold": 1.2, "severity": 0.0083, "action": "de-risk" },
      { "limit": "max_sector_exposure", "value": 0.75, "threshold": 0.30, "severity": 1.5, "action": "rebalance_sector:Technology" },
      { "limit": "max_position_size", "value": 0.40, "threshold": 0.10, "severity": 3.0, "action": "cut_position:NASDAQ:AAPL" }
    ],
    "adjustedWeights": {
      "NASDAQ:AAPL": 0.08,
      "NASDAQ:NVDA": 0.07,
      "NASDAQ:MSFT": 0.67
    }
  },
  "riskMetrics": {
    "confidence": 0.95,
    "valueAtRisk": 0.028,
    "expectedShortfall": 0.041,
    "skewness": -0.31,
    "excessKurtosis": 1.28
  }
}
```

## Notes
- No additional ClickHouse table is required for the risk engine in the default design.
  Risk is computed dynamically from existing data tables.
- Uses `daily_returns` for default return-series risk calculations.
- In `source=strategy` mode, uses `strategy_returns` for portfolio return-series risk calculations (`sourceMode: "strategy_returns"`).
- Return query universe is filtered by `(exchange, symbol)` tuples; currency is validated from returned rows.
- Beta is estimated versus benchmark by covariance/variance.
- Tracking error is annualized volatility of active returns (`portfolio - benchmark`).
- Information ratio is annualized active return divided by tracking error.
- `expectedReturn` is annualized mean portfolio return from aligned return observations.
- Response `symbols` and `benchmark` are exchange-qualified (`EXCHANGE:SYMBOL`).
- `maxDrawdown` is computed from the aligned portfolio equity curve.
- Factor and sector exposures use latest values from `factor_snapshot`.
- Factor risk decomposition estimates annualized `marketRisk`, `factorRisk`, and `idiosyncraticRisk`.
- `factorContributionOrdered` is a deterministic, alphabetically sorted factor contribution list.
- `valueAtRisk` and `expectedShortfall` are historical estimates over the selected period.
- VaR/ES are returned as positive loss magnitudes.
- `skewness` and `excessKurtosis` provide tail-shape diagnostics for portfolio returns.
- VaR/ES return `0` when fewer than 10 return observations are available (small-sample guard).
- VaR/ES are computed on benchmark-aligned portfolio returns for consistent risk windows.
- Engine rejects mixed-currency universes to avoid cross-currency contamination.
- In `source=feature` mode, symbols are auto-resolved from latest `feature_store` rows for `feature_name` (highest `feature_value` first).
- In `source=strategy` mode, factor/sector exposure blocks are not populated because strategy ids do not map to `factor_snapshot` symbols.
- Risk Guard adds post-analytics limit checks and mitigation guidance (`adjustedWeights`, `cashWeight`) but does not execute trades directly.
- API runtime compatibility:
  - `/v1/portfolio/risk` always uses `RiskWithLimits(...)`.
  - request fails if all risk-limit params are omitted or zero.

## Data Sources
- `daily_returns`: covariance, volatility, beta, VaR, expected shortfall
- `factor_snapshot`: factor exposure and sector exposure (latest available snapshot)
- `asset_factors_daily`: optional extension source for daily factor regime overlays
- `instruments` + `fundamentals`: optional extension source for country/industry/metadata exposures

## Storage Guidance
- Persist risk results only if you need historical portfolio snapshots or scheduled reporting.
- For on-demand analytics APIs, compute-in-memory from existing tables is the normal approach.

## Risk Graph Engine
Purpose:
- detect hidden correlation clusters across assets/strategies/factors
- identify crowded trade structures before concentration risk materializes

Endpoint:
```http
GET /v1/portfolio/risk-graph
```

Key query params:
- `symbols` (required unless `source=feature`)
- `strategy_ids` alias when `source=strategy`
- `source` (`manual|feature|strategy`)
- `feature_name`, `feature_n`, `exchange`, `currency` (when `source=feature`)
- `period` (`1m|3m|6m|1y|3y|5y|10y|ytd|max`)
- `min_abs_corr` (default `0.5`)
- `max_edges` (default `1500`, max `20000`)

Example:
```http
GET /v1/portfolio/risk-graph?symbols=AAPL,NVDA,MSFT,AMD&period=1y&min_abs_corr=0.6&max_edges=2000
```

Response blocks:
- `nodes`: asset/strategy/factor nodes
- `edges`:
  - `return_corr` (pairwise return correlation edges)
  - `factor_similarity` (cross-asset factor-vector similarity)
  - `factor_loading` (asset-to-factor loading edges)
- `graphStats`: edge counts by type
- `crowding`: crowding score by node
- `hiddenRiskScore`: mean absolute return correlation across retained return-correlation edges
