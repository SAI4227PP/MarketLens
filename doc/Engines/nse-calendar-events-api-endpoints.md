# NSE Calendar Events API Endpoints

## Scope
This document covers only the REST API endpoints for NSE calendar events exposed by the route layer.

Registered routes:
- GET /v1/calendar-events/announcements
- GET /v1/calendar-events/actions
- GET /v1/calendar-events/all

## Shared Query Parameters
All three endpoints support:
- date: optional, format YYYY-MM-DD
- from: optional, format YYYY-MM-DD
- to: optional, format YYYY-MM-DD
- symbol: optional exact symbol filter
- name: optional company name filter (works with symbol-or-name matching)
- type: optional event type filter
- limit: optional, default 50, min 1, max 500
- offset: optional, default 0, min 0

Date range behavior:
- If date is present, date takes priority and both from and to are normalized to date in response.
- If date is not present, from and to are used as range filters when provided.

Sorting behavior:
- date ASC
- is_important DESC
- importance_score DESC
- event_timestamp ASC
- event_id ASC

## 1) GET /v1/calendar-events/announcements
Returns NSE corporate announcements from PostgreSQL.

Type filter behavior:
- Allowed values include earnings, buyback, board_meeting, management_change, compliance, order, mna, announcement.
- rights, interest, and other are normalized to all for this endpoint.

Example request:
GET /v1/calendar-events/announcements?from=2026-03-20&to=2026-03-25&type=earnings&limit=50&offset=0

Example response shape:
{
  "version": 1,
  "source": "nse",
  "exchange": "NSE",
  "from": "2026-03-20",
  "to": "2026-03-25",
  "symbol_filter": "",
  "type_filter": "earnings",
  "events": [
    {
      "eventId": "INFY|earnings|2026-03-23",
      "instrumentId": "INE009A01021",
      "symbol": "INFY",
      "eventType": "earnings",
      "eventCategory": "earnings",
      "date": "2026-03-23",
      "eventTimestamp": 1774224000000,
      "headline": "INFY earnings announced",
      "isImportant": true,
      "importanceScore": 6
    }
  ],
  "meta": {
    "version": 1,
    "exchange": "NSE",
    "source": "nse",
    "totalCount": 1,
    "count": 1,
    "deltaCount": 1,
    "lastFetchTime": "2026-03-23T09:30:00Z",
    "endpointType": "corporate_announcements",
    "requestedTypeFilter": "earnings",
    "appliedTypeFilter": "earnings",
    "limit": 50,
    "offset": 0
  }
}

## 2) GET /v1/calendar-events/actions
Returns NSE corporate actions from PostgreSQL.

Type filter behavior:
- Allowed values include dividend, split, bonus, rights, interest, other.

Example request:
GET /v1/calendar-events/actions?date=2026-03-22&symbol=RELIANCE&type=dividend&limit=20&offset=0

Example response shape:
{
  "version": 1,
  "source": "nse",
  "exchange": "NSE",
  "from": "2026-03-22",
  "to": "2026-03-22",
  "symbol_filter": "RELIANCE",
  "type_filter": "dividend",
  "events": [
    {
      "eventId": "RELIANCE|dividend|2026-03-22",
      "instrumentId": "INE002A01018",
      "symbol": "RELIANCE",
      "eventType": "dividend",
      "eventCategory": "corporate_action",
      "date": "2026-03-22",
      "eventTimestamp": 1774137600000,
      "headline": "RELIANCE dividend 10",
      "isImportant": true,
      "importanceScore": 5
    }
  ],
  "meta": {
    "version": 1,
    "exchange": "NSE",
    "source": "nse",
    "totalCount": 1,
    "count": 1,
    "deltaCount": 1,
    "lastFetchTime": "2026-03-22T09:30:00Z",
    "endpointType": "corporate_actions",
    "requestedTypeFilter": "dividend",
    "appliedTypeFilter": "dividend",
    "limit": 20,
    "offset": 0
  }
}

## 3) GET /v1/calendar-events/all
Returns a merged view of announcements and actions.

Per event stream labels:
- announcement
- action

Example request:
GET /v1/calendar-events/all?from=2026-03-20&to=2026-03-25&type=all&limit=50&offset=0

Example response shape:
{
  "version": 1,
  "exchange": "NSE",
  "from": "2026-03-20",
  "to": "2026-03-25",
  "limit": 50,
  "offset": 0,
  "total": 3,
  "events": [
    {
      "eventId": "RELIANCE|dividend|2026-03-22",
      "instrumentId": "INE002A01018",
      "symbol": "RELIANCE",
      "eventType": "dividend",
      "eventCategory": "corporate_action",
      "date": "2026-03-22",
      "eventTimestamp": 1774137600000,
      "headline": "RELIANCE dividend 10",
      "stream": "action",
      "isImportant": true,
      "importanceScore": 5
    },
    {
      "eventId": "INFY|earnings|2026-03-23",
      "instrumentId": "INE009A01021",
      "symbol": "INFY",
      "eventType": "earnings",
      "eventCategory": "earnings",
      "date": "2026-03-23",
      "eventTimestamp": 1774224000000,
      "headline": "INFY earnings announced",
      "stream": "announcement",
      "isImportant": true,
      "importanceScore": 6
    }
  ]
}

## Notes
- Data source is PostgreSQL tables corporate_announcements and corporate_actions.
- Both tables store `instrument_id` alongside `symbol`.
- `instrument_id` is resolved at write time from `instruments` + `instrument_identifiers`.
- The all endpoint is a UNION ALL merge of both sources with stream labels.
- Pagination is applied at query time using limit and offset.
