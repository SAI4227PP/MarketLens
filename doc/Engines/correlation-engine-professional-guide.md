# Correlation Engine Guide

## Endpoints
- `GET /v1/correlation`
- `GET /v1/correlation/rolling`

## Query Params
- `symbols` (required unless `source=feature`; comma-separated, at least 2)
- `source` (optional): `manual` (default) or `feature`
- `feature_name` (optional when `source=feature`): lowercase snake_case feature id from `feature_store`
- `feature_n` (optional when `source=feature`, default `20`): top feature-ranked symbols to resolve when `symbols` is omitted
- `exchange` (optional when `source=feature`): exchange filter for feature-universe resolution
- `currency` (optional when `source=feature`): currency filter for feature-universe resolution
- `metric` (optional; currently only `price`, default `price`)
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `1y`)
- `window` (rolling only; optional integer, default `60`, min `2`, max `1000`)
- `windows` (rolling only; optional comma-separated integers, e.g. `30,90`; if set, API returns multi-window rolling results)

## Example
Request:
```http
GET /v1/correlation?symbols=AAPL,NVDA,MSFT&metric=price&period=1y
```

Response:
```json
{
  "source": "clickhouse",
  "metric": "price",
  "correlationBasis": "returns",
  "period": "1y",
  "symbols": ["AAPL", "NVDA", "MSFT"],
  "count": 3,
  "pairs": [
    { "symbol1": "AAPL", "symbol2": "AAPL", "correlation": 1.0 },
    { "symbol1": "AAPL", "symbol2": "NVDA", "correlation": 0.82 },
    { "symbol1": "AAPL", "symbol2": "MSFT", "correlation": 0.74 }
  ],
  "matrix": [
    [1.0, 0.82, 0.74],
    [0.82, 1.0, 0.69],
    [0.74, 0.69, 1.0]
  ]
}
```

## Rolling Example
Request:
```http
GET /v1/correlation/rolling?symbols=AAPL,NVDA&metric=price&period=1y&window=60
```

Response:
```json
{
  "source": "clickhouse",
  "metric": "price",
  "correlationBasis": "returns",
  "period": "1y",
  "window": 60,
  "symbols": ["AAPL", "NVDA"],
  "count": 2,
  "data": [
    { "date": "2025-01-03", "correlation": 0.78 },
    { "date": "2025-01-06", "correlation": 0.81 },
    { "date": "2025-01-07", "correlation": 0.79 }
  ]
}
```

## Rolling Multi-Window Example (30d and 90d)
Request:
```http
GET /v1/correlation/rolling?symbols=AAPL,NVDA&metric=price&period=1y&windows=30,90
```

Response:
```json
{
  "source": "clickhouse",
  "metric": "price",
  "correlationBasis": "returns",
  "period": "1y",
  "fromDate": "2025-03-09",
  "symbols": ["AAPL", "NVDA"],
  "windows": [30, 90],
  "results": [
    {
      "window": 30,
      "result": {
        "source": "clickhouse",
        "metric": "price",
        "correlationBasis": "returns",
        "period": "1y",
        "window": 30,
        "symbols": ["AAPL", "NVDA"],
        "count": 2,
        "data": [
          { "date": "2025-01-03", "correlation": 0.75 },
          { "date": "2025-01-06", "correlation": 0.77 }
        ]
      }
    },
    {
      "window": 90,
      "result": {
        "source": "clickhouse",
        "metric": "price",
        "correlationBasis": "returns",
        "period": "1y",
        "window": 90,
        "symbols": ["AAPL", "NVDA"],
        "count": 2,
        "data": [
          { "date": "2025-01-03", "correlation": 0.70 },
          { "date": "2025-01-06", "correlation": 0.71 }
        ]
      }
    }
  ]
}
```

## Feature-Source Example
Request:
```http
GET /v1/correlation?source=feature&feature_name=quality_score&feature_n=20&exchange=NASDAQ&currency=USD&period=1y
```

Rolling request:
```http
GET /v1/correlation/rolling?source=feature&feature_name=quality_score&symbols=NASDAQ:AAPL,NASDAQ:MSFT&period=1y&window=60
```

## Notes
- Uses `daily_candles` and ClickHouse `corrStable(...)`.
- Correlations are computed from **daily returns** (`close / lag(close) - 1`), not raw prices.
- Correlations are computed on overlapping dates only (`JOIN ... ON d`).
- Matrix is symmetric and diagonal is initialized to `1.0`.
- Rolling correlation uses windowed `corrStable(...) OVER (...)` per pair.
- In `source=feature` mode, correlations are computed on aligned feature values from `feature_store` and response includes `sourceMode: "feature_store"`.
- For feature mode, `feature_name` is used as the feature metric; if omitted, route falls back to `metric`.
