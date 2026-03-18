# Company Fundamentals Engine Professional Guide

## 1. Scope
This document describes the Company Fundamentals read/query engine in `MarketLens`.

The engine serves normalized fundamentals APIs from internal storage layers. It does not fetch from SEC directly.

Primary implementation:
- [company_fundamentals_engine.go](c:\MarketLens\data\engines\company_fundamentals\company_fundamentals_engine.go)
- [company_fundamentals_routes.go](c:\MarketLens\api\routes\company_fundamentals_routes.go)
- [router.go](c:\MarketLens\api\routes\router.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)

## 2. Responsibility Split
Current ownership model:
- SEC engine: upstream fetch/normalize/ingest and universe refresh jobs
- Company Fundamentals engine: read/query APIs over PostgreSQL + ClickHouse

This split keeps API reads stable and low-latency while ingestion evolves independently.

## 3. Endpoint Surface
Primary non-SEC-prefixed endpoints:
- `GET /v1/company-profile`
- `GET /v1/financials-reported`
- `GET /v1/metric`
- `GET /v1/ratios`
- `GET /v1/earnings`
- `GET /v1/fundamentals/timeseries`
- `GET /v1/stocks/screener`

Route handlers:
- `CompanyFundamentalsCompanyProfileHandler`
- `CompanyFundamentalsFinancialsReportedHandler`
- `SECMetricHandler`
- `CompanyFundamentalsRatiosHandler`
- `CompanyFundamentalsEarningsHandler`
- `SECFundamentalsTimeseriesHandler`
- `SECFactorsScreenerHandler`

## 4. Data Plane Mapping
PostgreSQL-backed endpoints:
- `/v1/company-profile` -> `fundamentals`
- `/v1/financials-reported` -> `financial_statements`
- `/v1/metric` -> `ratios` (latest/page view)
- `/v1/ratios` -> `ratios`
- `/v1/earnings` -> `earnings`

ClickHouse-backed endpoints:
- `/v1/fundamentals/timeseries` -> `fundamentals_timeseries`
- `/v1/stocks/screener` -> `fundamental_factors` (latest row per symbol)

## 5. Query Contracts
Identifier contract for fundamentals routes:
- preferred: `instrument_id` (for example `XNSE:ADANIPORTS`)
- fallback: `symbol` (for example `ADANIPORTS`)

Backend matching in Postgres supports both:
- exact `instrument_id`
- symbol part from `instrument_id` via `split_part(instrument_id, ':', 2)`

### 5.1 Company Profile
Endpoint:
- `GET /v1/company-profile?instrument_id=XNSE:ADANIPORTS`
- fallback: `GET /v1/company-profile?symbol=ADANIPORTS`

Required params:
- `instrument_id` or `symbol`

Response shape (example):
```json
{
  "schema_version": 1,
  "source": "postgres",
  "provider": "marketlens",
  "currency": "INR",
  "ticker": "ADANIPORTS",
  "name": "Adani Ports and Special Economic Zone Ltd",
  "exchange": "NSE",
  "sharesOutstanding": 2160000000,
  "marketCapitalization": 2650000000000,
  "country": "IN",
  "instrument_id": "XNSE:ADANIPORTS",
  "profile": {},
  "updated_at": "2026-03-18T08:30:11.302Z"
}
```

### 5.2 Financials Reported
Endpoint:
- `GET /v1/financials-reported?instrument_id=XNSE:ADANIPORTS&page=1&limit=100`
- fallback: `GET /v1/financials-reported?symbol=ADANIPORTS&page=1&limit=100`
- optional date window: `from=YYYY-MM-DD&to=YYYY-MM-DD`

Required params:
- `instrument_id` or `symbol`

Optional params:
- `from`
- `to`
- `page` (default `1`)
- `limit` (default `100`, capped)

### 5.3 Metric
Endpoint:
- `GET /v1/metric?instrument_id=XNSE:ADANIPORTS`
- fallback: `GET /v1/metric?symbol=ADANIPORTS`

Required params:
- `instrument_id` or `symbol`

Optional params:
- `page` (default `1`)
- `limit` (default `1`)

Behavior:
- metric is derived from ratios payload and returned as normalized `metric`/`metrics` fields.

### 5.4 Ratios
Endpoint:
- `GET /v1/ratios?instrument_id=XNSE:ADANIPORTS&page=1&limit=100`
- fallback: `GET /v1/ratios?symbol=ADANIPORTS&page=1&limit=100`

Required params:
- `instrument_id` or `symbol`

Optional params:
- `page`
- `limit`

### 5.5 Earnings
Endpoint:
- `GET /v1/earnings?instrument_id=XNSE:ADANIPORTS&page=1&limit=100`
- fallback: `GET /v1/earnings?symbol=ADANIPORTS&page=1&limit=100`

Required params:
- `instrument_id` or `symbol`

Optional params:
- `page`
- `limit`

### 5.6 Fundamentals Time Series
Endpoint:
- `GET /v1/fundamentals/timeseries?instrument_id=XNSE:ADANIPORTS&concept=Revenues&limit=40`
- fallback: `GET /v1/fundamentals/timeseries?symbol=ADANIPORTS&concept=Revenues&limit=40`

Required params:
- `instrument_id` or `symbol`
- `concept`

Optional params:
- `limit` (default `40`, max `1000`)

Response shape (example):
```json
{
  "symbol": "ADANIPORTS",
  "concept": "Revenues",
  "series": [
    {
      "date": "2025-12-31",
      "value": 85723000000,
      "fiscalYear": 2025,
      "fiscalPeriod": "FY",
      "filedDate": "2026-01-29",
      "unit": "INR"
    }
  ]
}
```

### 5.7 Stocks Screener
Endpoint:
- `GET /v1/stocks/screener?roe_gte=0.15&debt_to_equity_lte=1.5&limit=100`

Optional filter params:
- `roe_gte`
- `debt_to_equity_lte`
- `debt_ratio_lte` (alias)
- `pe_gte`
- `pb_lte`
- `roa_gte`
- `limit` (default `100`, max `1000`)

Response shape:
- `{ "count": <n>, "data": [ ... ] }`

## 6. Pagination and Limits
Pagination is page/limit based for Postgres-backed list endpoints.

Normalization behavior:
- invalid or missing page -> `1`
- invalid or missing limit -> endpoint default
- hard cap enforced by engine-side sanitation

Payload pagination contract:
- `page`
- `limit`
- `has_more`
- `next_page`

## 7. Error Model
HTTP status conventions:
- `400` invalid/missing required query params
- `404` symbol/query result not found
- `502` backend query failure (store/query execution)
- `500` engine misconfiguration

## 8. Environment Configuration
Resolved in routes -> engine config:
- `MARKET_DATA_POSTGRES_DSN`
- `SEC_CLICKHOUSE_ENDPOINT`
- `SEC_CLICKHOUSE_DATABASE`
- `SEC_CLICKHOUSE_TIMESERIES_TABLE` (default `fundamentals_timeseries`)
- `SEC_CLICKHOUSE_FACTORS_TABLE` (default `fundamental_factors`)
- `SEC_QUERY_TIMEOUT_SECONDS`

## 9. Operational Considerations
- Engine is read-only against already ingested data.
- Freshness depends on SEC ingestion/universe loader cadence.
- For refresh/backfill orchestration, use SEC ingestion controls: `POST /v1/sec/universe/load/start`, `POST /v1/sec/universe/load/stop`, `GET /v1/sec/universe/load/status`.

## 10. Validation Checklist
Recommended checks after changes:
- route registration present in `router.go`
- 200 responses for happy-path symbols on all endpoints
- 404 behavior for unknown symbol
- ClickHouse query path works for timeseries and screener
- pagination contract remains stable for frontend consumers
