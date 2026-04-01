# Time Series Analytics Engine Guide

## Endpoint
- `GET /v1/timeseries`

## Query Params
- `metric` (required if `metrics` is not set, except when `source=feature` with `feature_name`)
- `metrics` (required if `metric` is not set; comma-separated list)
- `symbol` or `symbols` (required unless `source=alpha|feature`; comma-separated for multi-symbol)
- `source` (optional): `manual` (default), `alpha`, or `feature`
- `strategy` (optional when `source=alpha`): `momentum`, `quality`, `value` (default `momentum`)
- `horizon` (optional when `source=alpha`): `intraday`, `daily`, `sector` (default `daily`)
- `feature_name` (optional when `source=feature`): lowercase snake_case feature id from `feature_store`
- `exchange` (optional when `source=alpha|feature`): exchange filter for universe resolution
- `currency` (optional when `source=alpha|feature`): currency filter for universe resolution
- `alpha_n` (optional when `source=alpha`, default `20`, max `500`)
- `feature_n` (optional when `source=feature`, default `alpha_n`)
- `period` (optional): `1m`, `3m`, `6m`, `1y`, `3y`, `5y`, `10y`, `ytd`, `max` (default `5y`)
- `interval` (optional): `1m`, `5m`, `1h`, `1d`, `1w`, `1mo` (default `1d`)
- `forward_fill` (optional): `true|false` (default `false`), supported for `1d|1w|1mo`
- `limit` (optional, default `5000`, max `50000`)

## Supported Metrics
- `price`, `market_cap`, `pe`, `pb`, `roe`, `roa`
- `debt_to_equity`, `revenue_growth`, `eps_growth`, `profit_margin`, `asset_turnover`
- `shares_outstanding`, `revenue`, `net_income`, `assets`, `liabilities`, `equity`
- `eps`, `book_value_per_share`

## Example API Calls

### 1. Price Series
Request:
```http
GET /v1/timeseries?symbols=AAPL,NVDA&metric=price&period=1y&interval=1d
```

Sample response:
```json
{
  "source": "clickhouse",
  "symbols": ["AAPL", "NVDA"],
  "metric": "price",
  "period": "1y",
  "interval": "1d",
  "forwardFill": false,
  "seriesCount": 2,
  "totalPoints": 504,
  "series": [
    {
      "symbol": "AAPL",
      "count": 252,
      "data": [
        { "date": "2025-03-10", "value": 174.22 },
        { "date": "2025-03-11", "value": 176.01 }
      ]
    },
    {
      "symbol": "NVDA",
      "count": 252,
      "data": [
        { "date": "2025-03-10", "value": 86.34 },
        { "date": "2025-03-11", "value": 87.90 }
      ]
    }
  ]
}
```

### 2. Factor Series
Request:
```http
GET /v1/timeseries?symbols=AAPL&metric=roe&period=5y
```

Sample response:
```json
{
  "source": "clickhouse",
  "symbol": "AAPL",
  "metric": "roe",
  "period": "5y",
  "interval": "1d",
  "forwardFill": false,
  "count": 20,
  "data": [
    { "date": "2021-03-31", "value": 0.27 },
    { "date": "2021-06-30", "value": 0.29 }
  ]
}
```

### 3. Multi Metric
Request:
```http
GET /v1/timeseries?symbols=AAPL&metrics=roe,pe,profit_margin
```

Sample response:
```json
{
  "source": "clickhouse",
  "symbol": "AAPL",
  "metrics": ["roe", "pe", "profit_margin"],
  "period": "5y",
  "interval": "1d",
  "forwardFill": false,
  "counts": {
    "roe": 20,
    "pe": 20,
    "profit_margin": 20
  },
  "totalPoints": 60,
  "series": {
    "roe": [{ "date": "2021-03-31", "value": 0.27 }],
    "pe": [{ "date": "2021-03-31", "value": 28.3 }],
    "profit_margin": [{ "date": "2021-03-31", "value": 0.24 }]
  }
}
```

### 4. Forward Fill
Request:
```http
GET /v1/timeseries?symbols=AAPL&metric=roe&period=5y&forward_fill=true
```

Sample response:
```json
{
  "source": "clickhouse",
  "symbol": "AAPL",
  "metric": "roe",
  "period": "5y",
  "interval": "1d",
  "forwardFill": true,
  "count": 1826,
  "data": [
    { "date": "2021-03-31", "value": 0.27 },
    { "date": "2021-04-01", "value": 0.27 },
    { "date": "2021-04-02", "value": 0.27 }
  ]
}
```

### 5. Alpha Universe Series
Request:
```http
GET /v1/timeseries?source=alpha&strategy=quality&horizon=daily&alpha_n=20&metric=price&period=6m&interval=1d
```

Notes:
- when `source=alpha` and symbols are not provided, engine resolves symbols from latest `alpha_signals` LONG rows
- resolved symbols are then fetched through normal timeseries read path

### 6. Feature Universe Series
Request:
```http
GET /v1/timeseries?source=feature&feature_name=quality_score&feature_n=20&exchange=NASDAQ&currency=USD&metric=quality_score&period=1y&interval=1d
```

Notes:
- when `source=feature` and symbols are not provided, engine resolves symbols from latest `feature_store` values for the selected feature
- if `feature_name` is omitted, engine falls back to `metric` (or first item from `metrics`) as the feature id
- response includes `sourceMode: "feature_store"`

Note:
- Use `forward_fill=true` (query param uses underscore).

## Single Symbol Example
Request:
```http
GET /v1/timeseries?symbol=AAPL&metric=roe&period=5y
```

Response:
```json
{
  "source": "clickhouse",
  "symbol": "AAPL",
  "metric": "roe",
  "period": "5y",
  "forwardFill": false,
  "count": 3,
  "data": [
    { "date": "2020-12-31", "value": 0.55 },
    { "date": "2021-12-31", "value": 0.60 },
    { "date": "2022-12-31", "value": 0.68 }
  ]
}
```

## Multi Symbol Example
Request:
```http
GET /v1/timeseries?symbols=AAPL,NVDA,MSFT&metric=price&period=1y
```

Response:
```json
{
  "source": "clickhouse",
  "symbols": ["AAPL", "NVDA", "MSFT"],
  "metric": "price",
  "period": "1y",
  "forwardFill": false,
  "seriesCount": 3,
  "totalPoints": 240,
  "series": [
    {
      "symbol": "AAPL",
      "count": 80,
      "data": [{ "date": "2025-01-02", "value": 186.2 }]
    }
  ]
}
```

## Multi-Metric Example (Single Symbol)
Request:
```http
GET /v1/timeseries?symbol=AAPL&metrics=roe,pe&period=5y
```

Response:
```json
{
  "source": "clickhouse",
  "symbol": "AAPL",
  "metrics": ["roe", "pe"],
  "period": "5y",
  "interval": "1d",
  "forwardFill": false,
  "counts": {
    "roe": 5,
    "pe": 5
  },
  "totalPoints": 10,
  "series": {
    "roe": [{ "date": "2021-12-31", "value": 0.28 }],
    "pe": [{ "date": "2021-12-31", "value": 24.1 }]
  }
}
```

## Multi-Metric Example (Multi Symbol)
Request:
```http
GET /v1/timeseries?symbols=AAPL,NVDA&metrics=price,market_cap&period=1y&interval=1d
```

Response:
```json
{
  "source": "clickhouse",
  "symbols": ["AAPL", "NVDA"],
  "metrics": ["price", "market_cap"],
  "period": "1y",
  "interval": "1d",
  "forwardFill": false,
  "seriesCount": 2,
  "totalPoints": 320,
  "series": [
    {
      "symbol": "AAPL",
      "counts": { "price": 80, "market_cap": 80 },
      "totalPoints": 160,
      "series": {
        "price": [{ "date": "2025-01-02", "value": 186.2 }],
        "market_cap": [{ "date": "2025-01-02", "value": 2.89e12 }]
      }
    }
  ]
}
```

## Notes
- `metric=price` source:
- `1d`/`1w`/`1mo` -> `daily_candles`
- `1m`/`5m`/`1h` -> `factor_agg_1m`/`factor_agg_5m`/`factor_agg_1h`
- non-price metrics source: `factor_timeseries`
- Optional alpha mode (`source=alpha`) resolves symbol universe from `alpha_signals` before metric fetch.
- Optional feature mode (`source=feature`) resolves symbol universe from `feature_store` before feature-series fetch.
- Feature mode reads from `feature_store` and supports `1d|1w|1mo` intervals; intraday `1m|5m|1h` is rejected for feature source.
- values are aggregated as latest point per `symbol + as_of_date` using `argMax(metric, ts)`
- Query is parameterized and metric is allowlisted
- `metrics` mode runs each metric through the same allowlisted path and returns series grouped by metric
- `forward_fill=true` fills gaps from `period` start to current date using last known value for chart continuity
- forward fill is currently applied only to `1d|1w|1mo` intervals
- `1d` forward fill is executed in ClickHouse using window `anyLast(...) OVER (...)`; `1w|1mo` use engine-side fill
