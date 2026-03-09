# Search Engine Professional Guide

## 1. Scope
This document describes the Bloomberg-style symbol lookup engine in `MarketLens`.

Primary implementation:
- `data/engines/search/search_engine.go`
- `api/routes/search_routes.go`
- `api/routes/router.go`
- `data/storage/clickhouse_store.go`

## 2. Endpoint
- `GET /v1/search`

Query params:
- `q` (required)
- `limit` (optional, default `20`, max `100`)

## 3. Response Shape
```json
{
  "source": "clickhouse",
  "query": "apple",
  "count": 3,
  "results": [
    {
      "symbol": "AAPL",
      "name": "Apple Inc.",
      "type": "equity",
      "exchange": "NASDAQ",
      "country": "US",
      "sector": "Technology",
      "industry": "Consumer Electronics",
      "market_cap": 2860000000000
    }
  ]
}
```

## 4. ClickHouse Schema
Created in `ClickHouseRecordStore.Setup()`:
- `symbol_master`
  - `symbol`, `name`, `type`, `exchange`
  - `country`, `sector`, `industry`
  - `market_cap`, `ingested_at`

Search indexes:
- `idx_symbol` on `symbol` using `tokenbf_v1`
- `idx_name` on `name` using `tokenbf_v1`
- `idx_marketcap` on `market_cap` using `minmax`

Primary order key:
- `ORDER BY (symbol, market_cap)`

## 5. Query Behavior
The engine performs case-insensitive substring search over:
- `symbol`
- `name`

Predicate:
- `symbol ILIKE concat('%', {q:String}, '%')`
- `OR name ILIKE concat('%', {q:String}, '%')`

Ranking priority:
1. exact symbol match
2. symbol prefix match
3. name prefix match
4. larger market cap
5. symbol alphabetical

## 6. Example Requests
```http
GET /v1/search?q=apple
GET /v1/search?q=nvda
GET /v1/search?q=btc&limit=10
GET /v1/search?q=tesla
```

## 7. Environment Variables
- `SEARCH_CLICKHOUSE_ENDPOINT` (fallback `FINNHUB_CLICKHOUSE_ENDPOINT`)
- `SEARCH_CLICKHOUSE_DATABASE` (fallback `MARKET_DATA_CLICKHOUSE_DATABASE`, then `FINNHUB_CLICKHOUSE_DATABASE`)
- `SEARCH_TIMEOUT_SECONDS`
