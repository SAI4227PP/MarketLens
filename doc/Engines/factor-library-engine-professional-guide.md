# Factor Library Engine Guide

## Endpoints
- `GET /v1/factors/definitions`
- `POST /v1/factors/definitions`
- `POST /v1/factors/compute`
- `POST /v1/factors/compute-all`

## Purpose
Define and compute custom factors by configuration instead of writing new pipelines.

Pipeline:
- `factor_definitions` -> compute engine -> `factor_library_values` -> `factor_rank_snapshot`

## Definitions API

### List definitions
```http
GET /v1/factors/definitions?enabled=true
```

### Upsert definition
```http
POST /v1/factors/definitions
Content-Type: application/json

{
  "factor_name": "quality_score",
  "formula": "0.5*roe + 0.3*profit_margin + 0.2*revenue_growth",
  "frequency": "daily",
  "category": "quality",
  "source_table": "factor_snapshot",
  "enabled": true,
  "normalize": true,
  "neutralize": "sector",
  "lookback_window": 252
}
```

Notes:
- `factor_name`: lowercase snake_case
- `factor_name` is treated as unique (upsert semantics: replace existing definition for same name)
- `frequency`: currently `daily`
- `source_table`: currently `factor_snapshot`
- `neutralize`: `none` or `sector`
- formula identifiers are allowlisted for safety

## Compute API
```http
POST /v1/factors/compute?factor_name=quality_score&from_date=2025-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

Batch compute all enabled factors:
```http
POST /v1/factors/compute-all?from_date=2025-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

Compute behavior:
- loads enabled factor definition
- computes factor values into `factor_library_values`
- writes ranks into `factor_rank_snapshot` for downstream backtest/alpha workflows
- date range defaults to lookback window if `from_date` is omitted

## Storage Tables
- `factor_definitions`
- `factor_library_values`

These tables are created by ClickHouse `Setup()`.
- Reads use deduplicated `factor_definitions` rows (`FINAL`) so accidental duplicate versions are not returned.
