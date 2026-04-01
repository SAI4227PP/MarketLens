# Search Engine Professional Guide

## 1. Scope
This document describes the symbol/instrument lookup engine in `MarketLens`.

Primary implementation:
- [search_engine.go](c:\MarketLens\data\engines\search\search_engine.go)
- [search_routes.go](c:\MarketLens\api\routes\search_routes.go)
- [router.go](c:\MarketLens\api\routes\router.go)

## 2. Endpoint
- `GET /v1/search`
- `GET /v1/instruments/intraday`
- `GET /v1/instruments/price`

Query params:
- `q` (required)
- `limit` (optional, default `20`, max `100`)

Intraday endpoint query params:
- `instrument_id` (optional)
  - type: string
  - behavior: exact, case-insensitive match against `instruments.instrument_id`
  - example: `XBOM:ABB`
- `symbol` (optional)
  - type: string
  - behavior: exact, case-insensitive match against `instruments.symbol`
  - example: `ABB`
- `exchange` (optional)
  - type: string
  - behavior:
    - single value: partial case-insensitive match (`ILIKE`)
    - comma-separated values: exact membership match (case-insensitive)
  - examples: `XBOM`, `XBOM,XNSE`
- `country` (optional)
  - type: string
  - behavior:
    - single value: partial case-insensitive match (`ILIKE`)
    - comma-separated values: exact membership match (case-insensitive)
  - examples: `IN`, `IN,US`
- `q` (optional)
  - type: string
  - behavior: broad text filter across `symbol`, `name`, `instrument_id`, `exchange`, `country`
  - example: `abb`
- `interval` (optional)
  - type: string
  - behavior: selects the latest `intraday_candles` row for the given interval per instrument
  - examples: `1m`, `5m`, `15m`, `1h`
- `active_only` (optional)
  - type: boolean-like string
  - default: `true`
  - false tokens: `0`, `false`, `no`, `n`, `off`
  - note: any other non-empty value is treated as `true`
- `limit` (optional)
  - type: integer
  - default: `20`
  - max: `200`
  - note: non-numeric values fall back to default

### Intraday Parameter Combinations
- Latest intraday for one instrument: `/v1/instruments/intraday?instrument_id=XBOM:ABB&limit=1`
- Filter by exchange + country: `/v1/instruments/intraday?exchange=XBOM&country=IN`
- Multi-exchange exact set: `/v1/instruments/intraday?exchange=XBOM,XNSE&active_only=1`
- Broad search plus interval pin: `/v1/instruments/intraday?q=abb&interval=1m`

Common country/exchange-only queries:
- Only country: `/v1/instruments/intraday?country=IN`
- Only exchange: `/v1/instruments/intraday?exchange=XBOM`
- Both: `/v1/instruments/intraday?country=IN&exchange=XBOM`
- Multi exchange/country lists: `/v1/instruments/intraday?exchange=XBOM,XNSE&country=IN,US`

Price endpoint query params:
- `instrument_id` (required)
  - type: string
  - behavior: exact case-insensitive match for one instrument
- `exchange` (optional), `country` (optional), `active_only` (optional), `interval` (optional)
  - note: endpoint returns a single instrument payload only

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

`GET /v1/instruments/intraday` response:
```json
{
  "source": "postgres",
  "count": 1,
  "interval": "1m",
  "exchange": "XBOM",
  "country": "IN",
  "q": "abb",
  "activeOnly": true,
  "results": [
    {
      "instrument_id": "XBOM:ABB",
      "symbol": "ABB",
      "name": "ABB INDIA",
      "exchange": "XBOM",
      "market": "IN",
      "country": "IN",
      "asset_class": "Equity",
      "security_type": "Common Stock",
      "active": true,
      "updated_at": "2026-03-11T16:02:38Z",
      "price": {
        "value": 6115.5,
        "change": 12.2,
        "change_pct": 0.2,
        "open": 6110.0,
        "high": 6120.0,
        "low": 6102.5,
        "prev": 6103.3
      }
    }
  ]
}
```

`GET /v1/instruments/price?instrument_id=XBOM:ABB` response:
```json
{
  "instrument_id": "XBOM:ABB",
  "price": {
    "value": 6115.5,
    "change": 12.2,
    "change_pct": 0.2,
    "open": 6110.0,
    "high": 6120.0,
    "low": 6102.5,
    "prev": 6103.3
  }
}
```

## 5. Query Behavior
Filters to active instruments and performs case-insensitive search over:
- `symbol`
- company name (`fundamentals.name` fallback `instruments.name`)
- exact identifier matches (`exchange_ticker`, `bloomberg_ticker`, `cusip`, `figi`, `isin`, `reuters_ticker`, `sedol`)
- exact `instrument_id`

Intraday endpoint behavior:
- source tables: `instruments` + latest `intraday_candles` + latest `daily_candles` + `live_snapshot`
- join key: `instrument_id`
- latest bar selection: newest `candle_start` for each instrument (optionally constrained by `interval`)
- exchange filter:
  - single value: partial match (`ILIKE`)
  - comma-separated values: exact membership match
- country filter:
  - single value: partial match (`ILIKE`)
  - comma-separated values: exact membership match
- broad `q` filter matches: `symbol`, `name`, `instrument_id`, `exchange`, `country`
- when no live/candle row exists, instrument row can still be returned with nullable price fields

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
- `MARKET_DATA_POSTGRES_DSN`
- `SEARCH_TIMEOUT_SECONDS`
- `SEARCH_CLICKHOUSE_ENDPOINT` and `SEARCH_CLICKHOUSE_DATABASE` remain in config, but active search path is Postgres-first

## 8. Route Registration
- `/v1/search`, `/v1/instruments/intraday`, and `/v1/instruments/price` are registered in the API router.
