# Feature Store Engine Guide

## Endpoints
- `GET /v1/features?action=definitions|query`
- `POST /v1/features?action=definitions|compute|compute-all`
- `POST /v1/features/compute-all`
- `GET /v1/features/automation/status`

Defaults when `action` is omitted:
- `GET` -> `query`
- `POST` -> `compute`

## Purpose
Centralized feature repository so engines read precomputed features instead of recomputing them.

Flow:
- raw/factor data -> feature compute -> `feature_store` -> alpha/backtest/portfolio/risk/screener consumers

## Storage
- `feature_definitions`
- `feature_store`

Both are created by ClickHouse `Setup()`.

`feature_store` physical design:
- engine: `ReplacingMergeTree(ingested_at)`
- partition: `(toYYYYMM(date), exchange)`
- primary sort key: `(symbol, feature_name, date, exchange, currency)` (optimized for ML/backtest symbol-history reads)
- acceleration:
  - skipping indexes on `feature_name`, `date`, `exchange`, `currency`, `symbol`, `feature_value`, `ts`
  - projections:
    - `feature_latest_projection`
    - `feature_timeseries_projection`
    - `feature_symbol_history_projection`

## Existing Table Migration
If `feature_store` already exists with old sort key or old partition key, enable one-time migration at startup:

- `FEATURE_STORE_MIGRATE_SYMBOL_FIRST=true`

Behavior:
- creates `feature_store_symbol_key_tmp` with symbol-first order key and `(toYYYYMM(date), exchange)` partition key
- backfills from current `feature_store`
- atomically swaps tables via `RENAME TABLE`
- keeps old table as backup: `feature_store_backup_<timestamp>`

## Definition API

### Upsert feature definition
```http
POST /v1/features?action=definitions
Content-Type: application/json

{
  "feature_name": "quality_score",
  "expression": "0.5*roe + 0.3*profit_margin + 0.2*revenue_growth",
  "frequency": "daily",
  "category": "quality",
  "source_table": "factor_snapshot",
  "enabled": true,
  "lookback_window": 252
}
```

### List definitions
```http
GET /v1/features?action=definitions&enabled=true
```

## Compute API
```http
POST /v1/features?action=compute&feature_name=quality_score&from_date=2025-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

Batch compute all enabled features:
```http
POST /v1/features?action=compute&from_date=2025-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

Equivalent explicit endpoint:
```http
POST /v1/features/compute-all?from_date=2025-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

## Query API
```http
GET /v1/features?action=query&features=quality_score,roe&symbols=AAPL,NVDA&from_date=2026-01-01&to_date=2026-03-09&exchange=NASDAQ&currency=USD
```

## Engine Usage
Alpha engine (feature source):
```http
GET /v1/alpha/signals?source=feature&feature_name=quality_score&exchange=NASDAQ&currency=USD&long_n=20&short_n=20
```

Backtest engine (feature source):
```http
GET /v1/backtest?source=feature&feature_name=quality_score&top=50&rebalance=monthly&period=1y
```

Additional consumers:
```http
GET /v1/screener?source=feature&feature_name=quality_score&limit=50
GET /v1/timeseries?source=feature&feature_name=quality_score&metric=quality_score&symbols=NASDAQ:AAPL
GET /v1/correlation?source=feature&feature_name=quality_score&symbols=NASDAQ:AAPL,NASDAQ:MSFT
GET /v1/portfolio/optimize?source=feature&feature_name=quality_score&feature_n=20
GET /v1/portfolio/backtest?source=feature&feature_name=quality_score&feature_n=20
GET /v1/portfolio/risk?source=feature&feature_name=quality_score&feature_n=20
```

## Notes
- `frequency` currently supports `daily`.
- Expressions are validated against an allowlist for safety.
- Current default source table is `factor_snapshot`.
- Time-series expression operators supported:
  - `mean_20d(x)` -> rolling 20-day mean by `(exchange, currency, symbol)`
  - `vol_30d(x)` -> rolling 30-day `stddevSamp` by `(exchange, currency, symbol)`

## Internal Automation (No API Trigger Required)
Feature/factor compute can run automatically in the API process via env config:

- `FEATURE_AUTOMATION_ENABLED` (`true|false`, default `false`)
- `FEATURE_AUTOMATION_RUN_ON_START` (default `true`)
- `FEATURE_AUTOMATION_INTERVAL_MINUTES` (default `60`)
- `FEATURE_AUTOMATION_INTERVAL_SECONDS` (optional override): if set, overrides minutes and runs high-frequency schedules
- `FEATURE_AUTOMATION_LOOKBACK_DAYS` (default `30`)
- `FEATURE_AUTOMATION_REALTIME_FEATURES` (default `true`): incremental feature compute from latest stored feature date
- `FEATURE_AUTOMATION_FEATURE_OVERLAP_DAYS` (default `2`): overlap window to recalc recent days and absorb late-arriving updates
- `FEATURE_AUTOMATION_EXCHANGE` (optional filter)
- `FEATURE_AUTOMATION_CURRENCY` (optional filter)
- `FEATURE_AUTOMATION_COMPUTE_FEATURES` (default `true`)
- `FEATURE_AUTOMATION_COMPUTE_FACTORS` (default `true`)
- `FEATURE_AUTOMATION_ENSURE_SCHEMA` (default `true`)
- `FEATURE_AUTOMATION_CLICKHOUSE_ENDPOINT` (optional override)
- `FEATURE_AUTOMATION_CLICKHOUSE_DATABASE` (optional override)

When enabled, the worker runs `compute-all` internally for enabled feature/factor definitions on startup and every interval.
With realtime mode enabled, feature compute is incremental (per feature) instead of full-window backfill on each tick.

Automation status endpoint:
```http
GET /v1/features/automation/status
```

Response includes:
- scheduler config snapshot (`enabled`, `interval_seconds`, exchange/currency filters)
- run lifecycle (`running`, `last_status`, `last_trigger`, `last_started_at`, `last_finished_at`, `last_duration_ms`)
- error fields (`last_error`, `last_feature_error`, `last_factor_error`)
- counters (`runs_total`, `success_total`, `failed_total`, `skipped_total`)
