# Economic Engine Professional Guide

## 1. Scope and Objectives
This document specifies the in-house economic macro engine in `MarketLens`.

Primary objectives:
- provide direct macro-economic ingestion from the upstream economic data source (FRED)
- normalize and cache series observations for low-latency API responses
- persist payloads to Redis, PostgreSQL, and ClickHouse
- maintain structured macro storage in ClickHouse for downstream quant features
- serve precomputed macro signals/regimes from ClickHouse for production speed

Primary implementation:
- `data/engines/economic/economic_engine.go`
- `api/routes/economic_routes.go`
- `api/routes/router.go`
- `data/storage/clickhouse_store.go`

Data source website (upstream):
- Federal Reserve Economic Data (FRED), Federal Reserve Bank of St. Louis: `https://fred.stlouisfed.org/`
- API base URL used by this engine: `https://api.stlouisfed.org/fred`

## 2. End-to-End Pipeline
```text
Upstream economic data API (/series/observations)
          |
          v
Rate Limit + Retry + User-Agent
          |
          v
Normalizer (date/value)
          |
          +------------------------------+
          |                              |
          v                              v
Composite Store Persist          Structured ClickHouse Inserts
(Redis -> PostgreSQL -> CH rest) (macro_data)
          |
          v
ClickHouse Materialized Views
(macro_features_daily, macro_signals_daily)
          |
          v
Route Responses
```

## 3. API Surface
Registered economic/macro endpoints:
- `/v1/economic`
- `/v1/macro/indicators`
- `/v1/macro/signals`
- `/v1/macro/regime`
- `/v1/macro/hmm-regime`
- `/v1/macro/crash-probability`

### 3.1 Economic series
- Engine method: `FetchEconomic`
- Query params:
- `series` (required; aliases supported, e.g. `CPI` -> `CPIAUCSL`)
- `from` / `to` (`YYYY-MM-DD` preferred)
- `limit` (default 500, max 100000)
- Lookup order:
- Redis cache
- ClickHouse `macro_data`
- Upstream API fallback
Sample response:
```json
{
  "source": "economic",
  "series": "GDP",
  "from": "2024-01-01",
  "to": "2026-03-08",
  "count": 8,
  "units": "Billions of Dollars",
  "data": [
    { "date": "2024-01-01", "value": 27612.2 },
    { "date": "2024-04-01", "value": 27890.1 }
  ],
  "realtimeFrom": "2026-03-08",
  "realtimeTo": "2026-03-08",
  "servedFrom": "clickhouse"
}
```

### 3.2 Macro indicators
- Engine method: `FetchMacroIndicators`
- Returns latest point-in-time values for:
- GDP (`GDP`)
- inflation level (`CPIAUCSL`)
- unemployment (`UNRATE`)
- fed funds (`FEDFUNDS`)
- 10Y (`DGS10`)
- 2Y (`DGS2`)
- yield spread (`T10Y2Y`, fallback `DGS10-DGS2`)
Sample response:
```json
{
  "source": "economic",
  "asOf": "2026-03-08",
  "indicators": {
    "gdp": 29210.4,
    "inflation": 321.9,
    "unemployment": 4.1,
    "fedFundsRate": 5.25,
    "tenYearYield": 4.22,
    "twoYearYield": 4.63,
    "yieldSpread": -0.41
  },
  "servedFrom": "redis"
}
```

### 3.3 Macro signals
- Engine method: `FetchMacroSignals`
- Source of truth: ClickHouse `macro_signals_daily` (precomputed)
- Returns:
- `yieldSpread`
- `yieldCurveInverted`
- `inflationMomentum` (ratio + YoY%)
- `realInterestRate` (`FEDFUNDS - CPI_YOY_PERCENT`)
- `recessionIndicator`
- `macroMomentum`
Sample response:
```json
{
  "source": "economic",
  "asOf": "2026-03-08",
  "signals": {
    "yieldSpread": {
      "value": -0.41,
      "date": "2026-03-08",
      "formula": "DGS10 - DGS2 (or T10Y2Y)"
    },
    "yieldCurveInverted": { "value": true, "rule": "yieldSpread < 0" },
    "inflationMomentum": { "ratio": 1.031, "yoyPercent": 3.1, "formula": "CPI_t / CPI_t-12" },
    "realInterestRate": { "value": 2.15, "inflationYoYPercent": 3.1, "formula": "FEDFUNDS - CPI_YOY_PERCENT" },
    "recessionIndicator": { "value": true, "rule": "yieldSpread < 0" },
    "macroMomentum": { "value": -1.271, "formula": "yieldSpread * inflationYoYPercent" }
  },
  "servedFrom": "clickhouse"
}
```

### 3.4 Macro regime
- Engine method: `FetchMacroRegime`
- Uses macro indicators + macro signals
- Classifies:
- `growth` (`expansion`, `slowdown`, `contraction`, `neutral`)
- `inflation` (`high`, `moderate`, `low`)
- `rates` (`restrictive`, `neutral`, `accommodative`)
- `yieldCurve` (`inverted`, `normal`, `flat`)
- `riskRegime` (`risk-on`, `risk-off`, `neutral`)
Sample response:
```json
{
  "source": "economic",
  "asOf": "2026-03-08",
  "growth": "slowdown",
  "inflation": "moderate",
  "rates": "restrictive",
  "yieldCurve": "inverted",
  "riskRegime": "risk-off",
  "inputs": {
    "yieldSpread": -0.41,
    "inflationYoY": 3.1,
    "unemployment": 4.1,
    "fedFundsRate": 5.25
  }
}
```

### 3.5 HMM-style regime proxy
- Engine method: `FetchMacroHMMRegime`
- Uses precomputed daily feature vector (`macro_features_daily`):
- `gdp_growth`, `inflation_yoy`, `unemployment`, `yield_spread`
- Computes four probabilities:
- `expansion`
- `recession`
- `stagflation`
- `disinflation`
- Returns winner regime + probability map.
Sample response:
```json
{
  "source": "economic",
  "asOf": "2026-03-08",
  "regime": "expansion",
  "probabilities": {
    "expansion": 0.76,
    "recession": 0.08,
    "stagflation": 0.10,
    "disinflation": 0.06
  },
  "features": {
    "gdpGrowth": 2.3,
    "inflationYoY": 3.1,
    "unemployment": 4.1,
    "yieldSpread": -0.41
  },
  "model": "hmm_proxy_sigmoid_v1"
}
```

### 3.6 Crash probability
- Engine method: `FetchMacroCrashProbability`
- Uses:
- `yieldSpread`
- `realInterestRate`
- `inflationYoY`
- `unemployment`
- Returns logistic crash probability for `SPX`.
Sample response:
```json
{
  "source": "economic",
  "asOf": "2026-03-08",
  "asset": "SPX",
  "crashProbability": 0.27,
  "features": {
    "yieldSpread": -0.41,
    "realInterestRate": 2.15,
    "inflationYoY": 3.1,
    "unemployment": 4.1
  },
  "model": "macro_crash_logit_v1"
}
```

## 4. ClickHouse Schema (Macro)
Created in `ClickHouseRecordStore.Setup()`:
- `macro_data`
- `macro_features_daily`
- `macro_signals_daily`

Materialized views:
- `mv_macro_features_daily` -> `macro_features_daily`
- `mv_macro_signals_daily` -> `macro_signals_daily`

Operational requirement:
- run setup/migrations before serving macro endpoints
- ingest `macro_data` so MVs can populate

## 5. Caching and TTL
- Series cache key: `economic:economic:<series>:<from>:<to>:<limit>`
- Indicator cache key: `economic:macro:indicators`
- Signals cache key: `economic:macro:signals`
- Regime cache key: `economic:macro:regime`
- HMM cache key: `economic:macro:hmm-regime`
- Crash cache key: `economic:macro:crash-probability`

TTL:
- controlled by `EconomicEngineConfig.CacheTTL` (default 6h)

## 6. Request Safety Controls
- Request timeout: `RequestTimeout` (default 20s)
- Rate limiting: ticker-based (`RequestInterval`, default 200ms)
- Retries: 3 attempts on transient failures (`429`, `5xx`, network errors)
- Headers:
- `User-Agent: MarketLens/1.0`
- `Accept: application/json`

## 7. Error Modes
Common failure outcomes:
- missing API key (`ECONOMIC_API_KEY is not set`)
- ClickHouse precompute tables empty for strict endpoints:
- `macro_signals_daily is empty; run ClickHouse setup and ingest macro_data`
- `macro_features_daily is empty; run ClickHouse setup and ingest macro_data`

## 8. Example Requests
```http
GET /v1/economic?series=GDP&from=2020-01-01&limit=200
GET /v1/macro/indicators
GET /v1/macro/signals
GET /v1/macro/regime
GET /v1/macro/hmm-regime
GET /v1/macro/crash-probability
```

## 9. Environment Variables
- Primary (current):
- `ECONOMIC_API_KEY`
- `ECONOMIC_BASE_URL`
- `ECONOMIC_REDIS_ADDR`
- `ECONOMIC_REDIS_TTL_SECONDS`
- `ECONOMIC_POSTGRES_DSN`
- `ECONOMIC_CLICKHOUSE_ENDPOINT`
- `ECONOMIC_CLICKHOUSE_DATABASE`
- `ECONOMIC_CLICKHOUSE_REST_TABLE`
- `ECONOMIC_TIMEOUT_SECONDS`
- `ECONOMIC_CACHE_TTL_SECONDS`
- Shared infrastructure fallback (supported):
- `MARKET_DATA_POSTGRES_DSN`
- `MARKET_DATA_CLICKHOUSE_DATABASE`
- `FINNHUB_REDIS_ADDR`
- `FINNHUB_POSTGRES_DSN` (compatibility fallback)
- `FINNHUB_CLICKHOUSE_ENDPOINT`, `FINNHUB_CLICKHOUSE_DATABASE`, `FINNHUB_CLICKHOUSE_REST_TABLE` (compatibility fallback)

## 10. Next Recommended Enhancements
- add feature freshness metadata (`featureAgeDays`) in macro responses
- add historical regime timeline endpoint
- add confidence calibration using rolling out-of-sample windows

