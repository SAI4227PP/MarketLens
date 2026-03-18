# Alpha Engine Professional Guide

## 1. Scope
This guide documents the alpha signal layer implemented in MarketLens.

Primary implementation files:
- `data/engines/alpha/alpha_engine.go`
- `api/routes/alpha_routes.go`
- `api/routes/router.go`
- `data/storage/clickhouse_store.go`

---

## 2. Endpoint
- `GET /v1/alpha/signals`

Purpose:
- generate long/short alpha candidates from pre-ranked factor tables or feature store values
- optionally persist generated signals into ClickHouse (`alpha_signals`)

---

## 3. Query Parameters
- `source` (optional): `rank` (default) or `feature`
- `feature_name` (required when `source=feature`): lowercase snake_case feature id from `feature_store`
- `strategy` (optional): `momentum`, `quality`, `value` (default `momentum`)
- `horizon` (optional): `intraday`, `daily`, `sector` (default `intraday`)
- `run_id` (required when `apply_health=true`): AlphaLab/MetaStrategy run id for health gating
- `apply_health` (optional): `true|false` (default `false`); scales/blocks signals from latest `strategy_health`
- `exchange` (optional): exchange filter (example `NASDAQ`)
- `currency` (optional): currency filter (example `USD`)
- `sector` (required when `horizon=sector`)
- `long_n` (optional): default `20`, max `500`
- `short_n` (optional): default `20`, max `500`
- `persist` (optional): `true|false` (default `false`)

Validation:
- invalid source/strategy/horizon returns error
- `horizon=sector` requires `sector` (rank source only)
- `feature_name` is required and validated when `source=feature`

---

## 4. Data Sources
When `source=rank`:
- `intraday` -> `factor_rank_intraday` (latest `bucket`)
- `daily` -> `factor_rank_daily` (latest `date`)
- `sector` -> `factor_rank_sector` (latest `date`)

Shared filters:
- optional `exchange`
- optional `currency`
- optional `sector`

When `source=feature`:
- table: `feature_store`
- anchor: latest available `date` for requested `feature_name`
- selection:
  - `LONG`: top `long_n` by `feature_value DESC`
  - `SHORT`: top `short_n` by `feature_value ASC`
- `horizon` is emitted as `daily`

---

## 5. Strategy Logic
- `momentum`
  - long order: `score DESC`
  - short order: `score ASC`
- `quality`
  - long order: `roe_rank ASC`
  - short order: `roe_rank DESC`
- `value`
  - long order: `pe_rank ASC` (or sector-equivalent rank in sector mode)
  - short order: `pe_rank DESC`

Confidence:
- derived from rank columns, clamped to `(0.01, 1.0]`

---

## 6. Persistence Model
When `persist=true`, generated rows are inserted into:
- `alpha_signals`

Schema highlights:
- `signal_ts`
- `trade_date`
- `exchange`, `currency`, `symbol`
- `strategy`, `factor`, `signal`
- `confidence`, `score`
- `horizon`
- `metadata_json`
- `ingested_at`

Engine/index setup:
- `ReplacingMergeTree(ingested_at)`
- partition by `toYYYYMM(trade_date)`
- indexes on `trade_date`, `strategy`, `signal`

---

## 7. Response Shape
```json
{
  "source": "clickhouse",
  "sourceMode": "factor_rank",
  "strategy": "momentum",
  "horizon": "intraday",
  "exchange": "NASDAQ",
  "currency": "USD",
  "sector": "",
  "count": 40,
  "longCount": 20,
  "shortCount": 20,
  "persisted": true,
  "inserted": 40,
  "healthGate": {
    "applied": true,
    "run_id": "alphalab_genetic_20260309_120000",
    "evaluated": 25,
    "healthy": 17,
    "degrading": 6,
    "disabled": 2,
    "effective_multiplier": 0.84,
    "disableAll": false
  },
  "rows": [
    {
      "as_of": "2026-03-09 10:35:00",
      "trade_date": "2026-03-09",
      "exchange": "NASDAQ",
      "currency": "USD",
      "symbol": "NVDA",
      "factor": "momentum",
      "signal": "LONG",
      "confidence": 0.93,
      "score": 18.44,
      "horizon": "intraday"
    }
  ]
}
```

Feature source response shape (`source=feature`):
```json
{
  "source": "clickhouse",
  "sourceMode": "feature_store",
  "strategy": "quality_score",
  "horizon": "daily",
  "exchange": "NASDAQ",
  "currency": "USD",
  "count": 40
}
```

---

## 8. Example Requests
```http
GET /v1/alpha/signals?strategy=momentum&horizon=intraday&long_n=20&short_n=20

GET /v1/alpha/signals?strategy=quality&horizon=daily&exchange=NASDAQ&currency=USD

GET /v1/alpha/signals?strategy=value&horizon=sector&sector=Technology&persist=true

GET /v1/alpha/signals?source=feature&feature_name=quality_score&exchange=NASDAQ&currency=USD&long_n=20&short_n=20
```

---

## 9. Environment Variables
- `ALPHA_CLICKHOUSE_ENDPOINT` (fallback `FINNHUB_CLICKHOUSE_ENDPOINT`)
- `ALPHA_CLICKHOUSE_DATABASE` (fallback `MARKET_DATA_CLICKHOUSE_DATABASE`, then `FINNHUB_CLICKHOUSE_DATABASE`)
- `ALPHA_TIMEOUT_SECONDS`

---

## 10. Operational Notes
- run ClickHouse `Setup()` before using alpha persistence
- use `persist=false` for research iteration and dry runs
- use `persist=true` for downstream portfolio/risk reproducibility
- for sector mode, keep sector names normalized in upstream factor tables
- optional health gate can be applied at signal time with `apply_health=true&run_id=...`
- when health gate is applied, confidence is multiplied by effective health multiplier; if all strategies are disabled, no signals are returned
- downstream consumers can use alpha universe directly:
  - backtest: `source=alpha`
  - portfolio optimize/backtest: `source=alpha`
  - timeseries: `source=alpha`
- feature-driven alpha can bypass factor-rank strategy selection:
  - alpha endpoint: `source=feature&feature_name=...`
  - backtest endpoint: `source=feature&feature_name=...`

---

## 11. Query Execution Notes
Current read path is optimized for lower ClickHouse overhead:
- latest anchor (`bucket`/`date`) is computed once:
  - `WITH (SELECT max(anchor) FROM db.table) AS latest_anchor`
- `LONG` and `SHORT` selections are executed in one roundtrip using `UNION ALL`

Why this matters:
- avoids re-evaluating `max(anchor)` in each row filter path
- reduces two network/database roundtrips to one for signal generation
