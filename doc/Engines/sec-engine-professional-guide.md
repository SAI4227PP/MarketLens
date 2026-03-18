# SEC Fundamentals Engine Professional Guide

## 1. Scope and Objectives
This document specifies the SEC ingestion engine in `MarketLens`.

Primary objectives:
- ingest official SEC datasets and filings safely
- normalize and persist fundamentals to PostgreSQL and ClickHouse
- publish filing events for downstream consumers
- run universe ingestion jobs for batch refresh

Important ownership split (updated):
- SEC engine is now ingestion/write focused.
- Read/query fundamentals APIs moved to the Company Fundamentals engine.

Primary implementation:
- [sec_engine.go](c:\MarketLens\data\engines\sec\sec_engine.go)
- [daily_fundamental_ingestor.go](c:\MarketLens\data\engines\sec\daily_fundamental_ingestor.go)
- [company_fundamentals_routes.go](c:\MarketLens\api\routes\company_fundamentals_routes.go)
- [router.go](c:\MarketLens\api\routes\router.go)
- [market_data_store.go](c:\MarketLens\data\storage\market_data_store.go)
- [clickhouse_store.go](c:\MarketLens\data\storage\clickhouse_store.go)

## 2. Data Sources
### 2.1 Ticker/CIK map
- `GET /files/company_tickers.json`
- used by CIK resolver

### 2.2 Filings submissions
- `GET /submissions/CIK{CIK}.json`
- used for filings timeline and filing events

### 2.3 Company facts
- `GET /api/xbrl/companyfacts/CIK{CIK}.json`
- used for normalized fundamentals ingestion and factor/timeseries writes

## 3. Active API Surface (SEC-specific)
Registered SEC-prefixed endpoints that remain on this engine:
- `/v1/sec/insider-transactions`
- `/v1/sec/insider-sentiment`
- `/v1/sec/filings` (GET)
- `/v1/sec/universe/load/start` (POST)
- `/v1/sec/universe/load/stop` (POST)
- `/v1/sec/universe/load/status` (GET)

Moved out of SEC engine (now Company Fundamentals engine):
- `/v1/company-profile`
- `/v1/financials-reported`
- `/v1/metric`
- `/v1/ratios`
- `/v1/earnings`
- `/v1/fundamentals/timeseries`
- `/v1/stocks/screener`

## 4. Persistence and Tables
SEC ingestion writes normalized outputs to:
- PostgreSQL fundamentals tables
- ClickHouse:
  - `fundamentals_timeseries`
  - `fundamental_factors`
  - `factor_timeseries`

## 5. Production Controls
### 5.1 Request pacing and retry
- SEC-safe rate pacing in engine
- retry on transient upstream failures (429/5xx style)

### 5.2 Caching
- ticker map + company facts are cached in Redis
- avoids repeated SEC downloads for hot symbols

### 5.3 Universe ingestion controls
- start/stop/status endpoints provide long-running batch orchestration
- supports worker and limit knobs

## 6. Filing and Insider Endpoints
### 6.1 Filings
- Endpoint: `/v1/sec/filings`
- source: SEC submissions
- output: filing rows (form, filed date, accession, document)

### 6.2 Insider transactions
- Endpoint: `/v1/sec/insider-transactions`
- source: SEC insider datasets / Form 4 fallback path

### 6.3 Insider sentiment
- Endpoint: `/v1/sec/insider-sentiment`
- derived from insider transaction mix (buy/sell volumes and counts)

## 7. Environment Keys
Core keys:
- `SEC_BASE_URL`
- `SEC_USER_AGENT`
- `SEC_REDIS_ADDR`
- `SEC_REDIS_TTL_SECONDS`
- `SEC_FACTS_CACHE_TTL_SECONDS`
- `MARKET_DATA_POSTGRES_DSN`
- `SEC_CLICKHOUSE_ENDPOINT`
- `SEC_CLICKHOUSE_DATABASE`
- `SEC_CLICKHOUSE_TIMESERIES_TABLE` (default `fundamentals_timeseries`)
- `SEC_CLICKHOUSE_FACTORS_TABLE` (default `fundamental_factors`)
- `SEC_CLICKHOUSE_FACTOR_TIMESERIES_TABLE` (default `factor_timeseries`)

Universe/automation:
- `SEC_AUTO_INGEST_ENABLED`
- `SEC_AUTO_INGEST_WORKERS`
- `SEC_AUTO_INGEST_LIMIT`
- `SEC_AUTO_INGEST_INTERVAL_SECONDS`

Filing stream:
- `SEC_KAFKA_BROKERS` (fallback `KAFKA_BROKERS`)
- `SEC_FILINGS_TOPIC` (default `market.sec.filings`)

## 8. Notes
If you need fundamentals read/query APIs, use the Company Fundamentals engine guide:
- [company-fundamentals-engine-professional-guide.md](c:\MarketLens\doc\Engines\company-fundamentals-engine-professional-guide.md)
