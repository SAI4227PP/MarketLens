# Screener Engine Professional Guide

## 1. Scope and Objectives
This document specifies the dedicated quant screener engine in `MarketLens`.

Primary objectives:
- provide low-latency factor screening over ClickHouse
- support both base fundamental screening and cross-asset regime-aware screening
- expose pagination, secure sorting, and score-based ranking
- leverage ClickHouse projections and data skipping indexes for speed

Primary implementation:
- `data/engines/screener/screener_engine.go`
- `api/routes/screener_routes.go`
- `api/routes/router.go`
- `data/storage/clickhouse_store.go`

## 2. End-to-End Pipeline
```text
HTTP Screener Request
        |
        v
Route Query Parsing (filters/sort/pagination)
        |
        v
Screener Engine
  - validate regime inputs
  - safe sort resolution
  - parameterized ClickHouse query
        |
        v
ClickHouse
  - factor_snapshot
  - feature_store (feature-source mode)
  - factor_rank_intraday (latest bucket for intraday score mode)
  - factor_rank_daily (latest date for daily score mode)
  - factor_rank_sector (latest date for sector strategy)
  - asset_factors_daily
  - projection + skipping index acceleration
        |
        v
JSON Response
```

## 3. API Surface
Registered screener endpoints:
- `/v1/screener`
- `/v1/screener/cross-asset`

### 3.1 Fundamental screener
Engine method: `ScreenFundamentals`

Query params:
- `source` (`manual` default, `feature`)
- `feature_name` (required for `source=feature`; lowercase snake_case)
- `pe_lt`
- `roe_gt`
- `pb_lt`
- `market_cap_gt`
- `sector`
- `industry`
- `country`
- `exchange` (optional source filter)
- `currency` (optional source filter)
- `debt_to_equity_lt`
- `profit_margin_gt`
- `revenue_growth_gt`
- `earnings_momentum_gt`
- `strategy` (`value`, `quality`, `growth`, `momentum`, `balanced`)
- `sort_by` (`roe`, `pe`, `market_cap`, `price`, `score`)
- `sort_order` (`ASC`, `DESC`)
- `limit` (default 50, max 1000)
- `offset` (default 0)

Data source:
- `factor_snapshot`
- materialized from universal master + financials:
  - `instruments` (active universe)
  - `fundamentals`
  - latest `ratios` (`argMax(metrics, date)`)
  - latest `earnings` (`argMax(surprise_percent, updated_at)`)

Feature source mode (`source=feature`):
- reads latest `feature_store` date for selected `feature_name` with optional `exchange/currency` filters
- joins `factor_snapshot` on `(exchange, currency, symbol, date)` to return fundamental columns
- default ordering in feature mode: `feature_value DESC, roe DESC, pe ASC, market_cap DESC`
- response includes `sourceMode: "feature_store"`

Default ordering:
- `roe DESC, pe ASC, market_cap DESC`

Score mode:
- when `sort_by=score`, query uses pre-ranked tables:
- default: `factor_rank_intraday` at latest `bucket`
- `strategy=daily`: `factor_rank_daily` at latest `date`
- score is precomputed by MV from raw weighted score with neutralization:
- `raw_score = 0.3*roe + 0.2*profit_margin + 0.2*revenue_growth + 0.2*ifNull(earnings_momentum,0) - 0.1*pe`
- `sector_neutral = raw_score - avg(raw_score) OVER (PARTITION BY exchange,currency,time_anchor,sector)`
- `score = sector_neutral - avg(sector_neutral) OVER (PARTITION BY exchange,currency,time_anchor,market_cap_decile)`
- order: `score DESC, roe DESC, pe ASC, market_cap DESC`

Sector strategy:
- when `strategy=sector`, query reads `factor_rank_sector` (latest `date`)
- joins `factor_snapshot` on `(exchange, currency, symbol, date)` for full factor columns
- returns sector rank columns:
- `sector_roe_rank`
- `sector_pe_rank`

Strategy presets (`/v1/screener?strategy=...`):
- `value`:
- `pe < 20`, `pb < 3`, `roe > 10`
- `quality`:
- `roe > 20`, `debt_to_equity < 1`, `profit_margin > 15`
- `growth`:
- `revenue_growth > 20`, `roe > 12`
- `momentum`:
- `earnings_momentum > 0`, `revenue_growth > 20`
- `balanced`:
- `pe < 25`, `pb < 5`, `roe > 15`, `profit_margin > 10`, `debt_to_equity < 2`, `earnings_momentum > 0`
- `sector`:
- routes to `factor_rank_sector` and prioritizes sector-relative ranking fields

Preset behavior:
- preset values are defaults
- explicitly provided query params override preset thresholds
Sample response:
```json
{
  "source": "clickhouse",
  "count": 3,
  "sortBy": "roe",
  "sortOrder": "DESC",
  "limit": 3,
  "offset": 0,
  "rows": [
    {
      "symbol": "NVDA",
      "date": "2026-03-01",
      "pe": 18.4,
      "pb": 12.1,
      "roe": 32.7,
      "price": 912.5,
      "market_cap": 2250000000000,
      "sector": "Technology",
      "industry": "Semiconductors",
      "country": "US",
      "debt_to_equity": 0.42,
      "profit_margin": 26.4,
      "revenue_growth": 38.1,
      "earnings_momentum": 0.82
    },
    {
      "symbol": "AAPL",
      "date": "2026-03-01",
      "pe": 19.2,
      "pb": 38.4,
      "roe": 28.9,
      "price": 184.7,
      "market_cap": 2860000000000,
      "sector": "Technology",
      "industry": "Consumer Electronics",
      "country": "US",
      "debt_to_equity": 1.55,
      "profit_margin": 24.7,
      "revenue_growth": 9.6,
      "earnings_momentum": 0.31
    },
    {
      "symbol": "MSFT",
      "date": "2026-03-01",
      "pe": 19.8,
      "pb": 11.7,
      "roe": 27.3,
      "price": 421.2,
      "market_cap": 3140000000000,
      "sector": "Technology",
      "industry": "Software",
      "country": "US",
      "debt_to_equity": 0.61,
      "profit_margin": 35.2,
      "revenue_growth": 13.8,
      "earnings_momentum": 0.44
    }
  ]
}
```

Sample response (`sort_by=score`):
```json
{
  "source": "clickhouse",
  "count": 3,
  "strategy": "balanced",
  "sortBy": "score",
  "sortOrder": "DESC",
  "limit": 3,
  "offset": 0,
  "rows": [
    {
      "symbol": "NVDA",
      "date": "2026-03-01",
      "pe": 18.4,
      "pb": 12.1,
      "roe": 32.7,
      "price": 912.5,
      "market_cap": 2250000000000,
      "sector": "Technology",
      "industry": "Semiconductors",
      "country": "US",
      "debt_to_equity": 0.42,
      "profit_margin": 26.4,
      "revenue_growth": 38.1,
      "earnings_momentum": 0.82,
      "score": 20.854
    }
  ]
}
```

Sample request (`source=feature`):
```http
GET /v1/screener?source=feature&feature_name=quality_score&exchange=NASDAQ&currency=USD&limit=50
```

### 3.2 Cross-asset screener
Engine method: `ScreenCrossAsset`

Query params:
- `pe_lt`
- `roe_gt`
- `pb_lt`
- `market_cap_gt`
- `macro_regime` (`expansion`, `recession`, `stagflation`, `disinflation`, `unknown`)
- `earnings_momentum_gt`
- `date` (`YYYY-MM-DD`)
- `sort_by` (`roe`, `pe`, `market_cap`, `price`, `earnings_momentum`, `score`)
- `sort_order` (`ASC`, `DESC`)
- `limit` (default 50, max 1000)
- `offset` (default 0)

Data source:
- `asset_factors_daily`

Score mode:
- when `sort_by=score`, query computes:
- `score = 0.4*roe + 0.3*ifNull(earnings_momentum,0) - 0.2*pe`
- order: `score DESC, roe DESC, pe ASC, market_cap DESC`
Sample response:
```json
{
  "source": "clickhouse",
  "count": 3,
  "sortBy": "score",
  "sortOrder": "DESC",
  "limit": 3,
  "offset": 0,
  "rows": [
    {
      "symbol": "NVDA",
      "date": "2026-03-01",
      "pe": 18.4,
      "pb": 12.1,
      "roe": 32.7,
      "price": 912.5,
      "market_cap": 2250000000000,
      "earnings_momentum": 0.82,
      "macro_regime": "expansion",
      "score": 15.48
    },
    {
      "symbol": "AMD",
      "date": "2026-03-01",
      "pe": 19.5,
      "pb": 6.4,
      "roe": 24.1,
      "price": 168.3,
      "market_cap": 280000000000,
      "earnings_momentum": 0.65,
      "macro_regime": "expansion",
      "score": 11.02
    },
    {
      "symbol": "TSM",
      "date": "2026-03-01",
      "pe": 17.9,
      "pb": 5.1,
      "roe": 23.6,
      "price": 142.7,
      "market_cap": 720000000000,
      "earnings_momentum": 0.44,
      "macro_regime": "expansion",
      "score": 10.38
    }
  ]
}
```

### 3.3 Pagination example
```http
GET /v1/screener?limit=2&offset=2
```
```json
{
  "source": "clickhouse",
  "count": 2,
  "sortBy": "roe",
  "sortOrder": "DESC",
  "limit": 2,
  "offset": 2,
  "rows": [
    {
      "symbol": "AVGO",
      "date": "2026-03-01",
      "pe": 18.1,
      "pb": 10.2,
      "roe": 25.8,
      "price": 1324.9,
      "market_cap": 620000000000
    },
    {
      "symbol": "META",
      "date": "2026-03-01",
      "pe": 17.2,
      "pb": 7.9,
      "roe": 23.1,
      "price": 512.4,
      "market_cap": 1300000000000
    }
  ]
}
```

## 4. SQL Safety and Validation
- ClickHouse parameter binding is used for all user values:
- `{param:Float64}`, `{param:String}`, `{param:Date}`, `{param:UInt32}`
- `macro_regime` is whitelisted before query execution
- sort column is resolved via allowlist, not interpolated from raw input

## 5. ClickHouse Performance Design
### 5.1 Fundamental factors acceleration
Applied in `ClickHouseRecordStore.Setup()`:
- `factor_snapshot` table + `mv_factor_snapshot` materialized view (computed from universal master + latest ratios/earnings)
- `factor_rank_intraday` table + `mv_factor_rank_intraday` materialized view (precomputed score in 5-minute buckets)
- `factor_rank_daily` table + `mv_factor_rank_daily` materialized view
- `factor_rank_sector` table + `mv_factor_rank_sector` materialized view
- `feature_store` fed by `mv_feature_store_from_factor_snapshot` for feature-source screener mode
- data skipping indexes:
- `idx_pe` on `pe`
- `idx_roe` on `roe`
- `idx_pb` on `pb`
- `idx_market_cap` on `market_cap`
- `idx_momentum` on `earnings_momentum` (`factor_snapshot`)
- `idx_bucket`, `idx_score`, `idx_market_cap`, `idx_pe`, `idx_roe`, `idx_pb` (`factor_rank_intraday`)
- `idx_roe_rank`, `idx_pe_rank` (`factor_rank_daily`)
- `idx_sector_roe_rank`, `idx_sector_pe_rank` (`factor_rank_sector`)

- projections:
- `factor_screen`
- `screener_projection` (ordered for screener-style sorting)

### 5.2 Cross-asset acceleration
`asset_factors_daily` includes projections:
- `asset_screen`
- `screener_projection`

Cross-asset table fields:
- `symbol`, `date`, `pe`, `pb`, `roe`, `price`, `market_cap`
- `earnings_momentum`, `macro_regime`

## 6. Response Shape
Typical response envelope:
```json
{
  "source": "clickhouse",
  "count": 50,
  "sortBy": "roe",
  "sortOrder": "DESC",
  "limit": 50,
  "offset": 0,
  "rows": [ ... ]
}
```

## 7. Example Requests
```http
GET /v1/screener?pe_lt=20&roe_gt=15&market_cap_gt=1000000000&sort_by=roe&sort_order=DESC&limit=50&offset=0

GET /v1/screener/cross-asset?macro_regime=expansion&roe_gt=20&pe_lt=25&earnings_momentum_gt=0&sort_by=score&limit=50

GET /v1/screener/cross-asset?date=2026-03-08&macro_regime=disinflation&sort_by=earnings_momentum&sort_order=DESC&limit=100&offset=100

GET /v1/screener?strategy=value
GET /v1/screener?strategy=quality&sort_by=roe
GET /v1/screener?strategy=growth
GET /v1/screener?strategy=momentum
GET /v1/screener?strategy=balanced&sort_by=score
GET /v1/screener?strategy=daily&sort_by=score
GET /v1/screener?strategy=sector&sector=Technology&sort_by=score
GET /v1/screener?source=feature&feature_name=quality_score&exchange=NASDAQ&currency=USD&sort_by=score
GET /v1/screener?sector=technology&roe_gt=20&market_cap_gt=1000000000
GET /v1/screener/cross-asset?macro_regime=expansion
```

## 8. Environment Variables
- `SCREENER_CLICKHOUSE_ENDPOINT` (fallback `FINNHUB_CLICKHOUSE_ENDPOINT`)
- `SCREENER_CLICKHOUSE_DATABASE` (fallback `MARKET_DATA_CLICKHOUSE_DATABASE`, then `FINNHUB_CLICKHOUSE_DATABASE`)
- `SCREENER_TIMEOUT_SECONDS`

## 9. Operational Notes
- ensure ClickHouse setup/migrations run before serving screener endpoints
- projections/indexes are added in optional DDL block for compatibility
- best performance is achieved after sufficient data is loaded and merges stabilize
- `sort_by=score` is served from the latest pre-ranked snapshot:
- intraday (`factor_rank_intraday`) by default
- daily (`factor_rank_daily`) when `strategy=daily`
- sector (`factor_rank_sector`) when `strategy=sector`

## 10. Next Recommended Enhancements
- add endpoint for saved screener presets
- add total-count query mode for richer UI pagination
- add server-side rank buckets (`top_1pct`, `top_5pct`)
- add factor z-score normalization profiles by sector
