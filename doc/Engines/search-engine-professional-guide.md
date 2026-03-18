# Search Engine Professional Guide

## 1. Scope
This document describes the symbol/instrument lookup engine in `MarketLens`.

Primary implementation:
- [search_engine.go](c:\MarketLens\data\engines\search\search_engine.go)
- [search_routes.go](c:\MarketLens\api\routes\search_routes.go)
- [router.go](c:\MarketLens\api\routes\router.go)

## 2. Endpoint
- `GET /v1/search`

Query params:
- `q` (required)
- `limit` (optional, default `20`, max `100`)

## 3. Source of Truth
Search is currently PostgreSQL-backed (`source = "postgres"`) using security-master tables:
- `instruments`
- `fundamentals`
- `instrument_identifiers`
- `exchanges`

## 4. Response Shape
```json
{
  "source": "postgres",
  "query": "adani",
  "count": 2,
  "results": [
    {
      "symbol": "ADANIPORTS",
      "name": "Adani Ports and Special Economic Zone Limited",
      "type": "Equity",
      "exchange": "XNSE",
      "country": "IN",
      "market_cap": 3253190246376,
      "instrument": {
        "instrument_id": "XNSE:ADANIPORTS",
        "symbol": "ADANIPORTS",
        "exchange": "XNSE"
      },
      "instrument_identifiers": {
        "instrument_id": "XNSE:ADANIPORTS"
      },
      "exchange_record": {
        "exchange_id": "XNSE",
        "name": "NSE",
        "mic": "XNSE"
      }
    }
  ]
}
```

## 5. Query Behavior
Filters to active instruments and performs case-insensitive search over:
- `symbol`
- company name (`fundamentals.name` fallback `instruments.name`)
- exact identifier matches (`exchange_ticker`, `bloomberg_ticker`, `cusip`, `figi`, `isin`, `reuters_ticker`, `sedol`)
- exact `instrument_id`

Ranking priority:
1. exact symbol match
2. symbol prefix match
3. name prefix match
4. larger market cap
5. symbol alphabetical

## 6. Fundamentals Integration Contract
For fundamentals pages/APIs:
- resolve `instrument_id` from `/v1/search` results (`instrument.instrument_id` preferred)
- call fundamentals endpoints with `instrument_id`
- `symbol` remains supported as server-side fallback

## 7. Environment Variables
- `SEARCH_POSTGRES_DSN` (fallback: `MARKET_DATA_POSTGRES_DSN`, then `FINNHUB_POSTGRES_DSN`)
- `SEARCH_TIMEOUT_SECONDS`
- `SEARCH_CLICKHOUSE_ENDPOINT` and `SEARCH_CLICKHOUSE_DATABASE` remain in config, but active search path is Postgres-first
