# Factor Backtest Engine Guide

## Endpoints
- `GET /v1/backtest`
- `GET /v1/backtest/decay`

## Query Params
- `source` (optional): `factor` (default), `alpha`, or `feature`
- `feature_name` (required when `source=feature`): lowercase snake_case feature id from `feature_store`
- `factor` (single-factor mode): `roe`, `roa`, `pe`, `pb`, `market_cap`, `profit_margin`, `revenue_growth`, `debt_to_equity`, `earnings_momentum`
- `model` (multi-factor preset mode, optional): `quality_value`, `quality`
- `roe_w`, `em_w`, `pe_w` (multi-factor custom mode, optional): custom score weights for `roe`, `earnings_momentum`, `pe`
- `strategy` (optional when `source=alpha`): `momentum`, `quality`, `value` (default `momentum`)
- `horizon` (optional when `source=alpha`): `intraday`, `daily`, `sector` (default `daily`)
- `exchange` (optional): exchange filter for source universe
- `currency` (optional): currency filter for source universe
- `top` (optional, default `50`, max `1000`)
- `weighting` (optional): `equal` (default), `market_cap`, `factor`
- `neutralize` (optional): comma-separated exposure controls: `sector`, `industry`, `market_cap`
- `benchmark` (optional): benchmark symbol for Information Ratio (for example `SPY`)
- `rebalance` (optional): `monthly`/`1mo` (default), `weekly`/`1w`, `daily`/`1d`
- `normalize` (optional, default `false`): if `true`, applies cross-sectional z-score normalization before ranking
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `5y`)
- `start_date` (optional, `YYYY-MM-DD`)
- `end_date` (optional, `YYYY-MM-DD`, default today)

`start_date` + `end_date` overrides `period`.
`factor` or (`model`) or (`roe_w`/`em_w`/`pe_w`) must be provided.
When `source=alpha`, factor/model/custom weights are not required.
When `source=feature`, `feature_name` is required and factor/model/custom weights are not required.

## Example
Request:
```http
GET /v1/backtest?factor=roe&top=50&rebalance=monthly&period=3y
```

Response:
```json
{
  "source": "clickhouse",
  "factor": "roe",
  "factorMode": "single_factor",
  "top": 50,
  "weighting": "equal",
  "neutralizedBy": ["sector"],
  "rebalance": "monthly",
  "forwardPeriods": 21,
  "normalizedFactors": false,
  "period": "3y",
  "startDate": "2023-03-01",
  "endDate": "2026-03-08",
  "count": 36,
  "returns": [
    { "date": "2023-03-01", "return": 0.012 },
    { "date": "2023-04-01", "return": 0.018 },
    { "date": "2023-05-01", "return": -0.004 }
  ],
  "totalReturn": 0.42,
  "annualReturn": 0.125,
  "sharpe": 1.9,
  "sortino": 2.4,
  "volatility": 0.18,
  "maxDrawdown": -0.12,
  "calmar": 1.04,
  "winRate": 0.61,
  "benchmark": "SPY",
  "informationRatio": 0.84
}
```

## Multi-Factor Examples
Preset model:
```http
GET /v1/backtest?model=quality_value&top=50&rebalance=monthly&period=5y
```

Custom weighted model:
```http
GET /v1/backtest?roe_w=0.4&em_w=0.3&pe_w=-0.3&top=50&rebalance=monthly&period=5y
```

## Alpha Source Example
Request:
```http
GET /v1/backtest?source=alpha&strategy=momentum&horizon=daily&top=20&rebalance=monthly&period=1y
```

Notes:
- backtest universe is read from `alpha_signals` (latest stored signals by date/side and configured filters)
- response includes `sourceMode: "alpha_signals"`

## Feature Source Example
Request:
```http
GET /v1/backtest?source=feature&feature_name=quality_score&top=50&rebalance=monthly&period=1y&exchange=NASDAQ&currency=USD
```

Notes:
- backtest universe is read from `feature_store` and joined with `daily_candles`
- optional neutralization (`sector`, `industry`, `market_cap`) is applied using `factor_snapshot`
- response includes `sourceMode: "feature_store"`

Multi-factor response shape:
```json
{
  "factor": "quality_value",
  "mode": "multi_factor",
  "rebalance": "monthly",
  "weighting": "factor",
  "totalReturn": 1.92,
  "annualReturn": 0.21,
  "sharpe": 1.44,
  "sortino": 2.10,
  "volatility": 0.17,
  "maxDrawdown": -0.28,
  "calmar": 0.75,
  "winRate": 0.62
}
```

## Weighting Examples
```http
GET /v1/backtest?factor=roe&top=50&weighting=equal
GET /v1/backtest?factor=roe&top=50&weighting=market_cap
GET /v1/backtest?factor=roe&top=50&weighting=factor
```

Information Ratio example:
```http
GET /v1/backtest?factor=roe&top=50&rebalance=monthly&period=5y&benchmark=SPY
```

Neutralization examples:
```http
GET /v1/backtest?factor=roe&top=50&neutralize=sector
GET /v1/backtest?factor=roe&top=50&neutralize=sector,industry
GET /v1/backtest?model=quality_value&top=100&neutralize=sector,market_cap
```

Rebalance-aware forward return horizon:
- `daily` -> `forwardPeriods=1`
- `weekly` -> `forwardPeriods=5`
- `monthly` -> `forwardPeriods=21`

## Decay Analysis
Request:
```http
GET /v1/backtest/decay?factor=roe&top=50&weighting=equal&period=5y
```

Feature-source decay example:
```http
GET /v1/backtest/decay?source=feature&feature_name=quality_score&top=50&weighting=factor&period=3y
```

Response:
```json
{
  "source": "clickhouse",
  "factor": "roe",
  "mode": "single_factor",
  "top": 50,
  "weighting": "equal",
  "neutralizedBy": ["sector"],
  "period": "5y",
  "startDate": "2021-03-09",
  "endDate": "2026-03-09",
  "normalizedFactors": false,
  "decay": [
    { "horizon": "1d", "return": 0.0002 },
    { "horizon": "5d", "return": 0.0008 },
    { "horizon": "21d", "return": 0.0045 },
    { "horizon": "63d", "return": 0.0062 }
  ]
}
```

## Notes
- Uses `factor_snapshot` as factor universe.
- Optional alpha mode uses `alpha_signals` as the strategy universe (`source=alpha`).
- Optional feature mode uses `feature_store` as factor universe (`source=feature`).
- Ranking is done with window `rank() OVER (PARTITION BY rebalance_bucket ORDER BY factor DESC)`.
- Multi-factor models rank on composite `factor_value` score.
- Optional normalization uses cross-sectional z-score per rebalance bucket:
  - `(value - avg(value)) / stddev(value)`
- Optional neutralization adjusts ranking partition:
  - base partition: rebalance bucket (`rebal_date`)
  - plus `sector`, `industry`, and/or market-cap decile bucket (`ntile(10)`) when requested
- Portfolio return weighting modes:
  - `equal`: `avg(next_return)`
  - `market_cap`: weighted by `market_cap / sum(market_cap)`
  - `factor`: weighted by positive `factor_value / sum(factor_value)`
- Alpha source weighting modes:
  - `equal`: equal-weight signed returns by signal side
  - `confidence` (or `factor` alias): confidence-weighted signed returns
  - `score`: absolute-score-weighted signed returns
- `next_return` is computed from next available observation per symbol.
- Risk metrics include `totalReturn`, `annualReturn`, `sharpe`, `sortino`, `volatility`, `maxDrawdown`, `calmar`, `winRate`, and `informationRatio`.
- Precomputed fast-path: engine uses `factor_rank_snapshot` automatically for single-factor non-normalized, non-neutralized runs and falls back to dynamic window queries otherwise.
