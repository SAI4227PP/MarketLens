#!/usr/bin/env python3
"""
MongoDB -> PostgreSQL migration script for MarketLens ingestion collections.

Collections migrated:
- exchanges -> exchanges
- instruments -> instruments
- instrument_identifiers -> instrument_identifiers
- fundamentals -> fundamentals
- financial_statements -> financial_statements
- earnings -> earnings
- ratios -> ratios
- market_data (optional) -> market_data

Usage:
  python Data_ingestion/mongo_to_postgres_migration.py \
    --mongo-uri "mongodb://localhost:27017" \
    --mongo-db "market_data" \
    --pg-dsn "postgresql://marketlens:marketlens@localhost:5432/market_data"
"""

from __future__ import annotations

import argparse
import datetime as dt
import decimal
import json
from typing import Any, Dict, Iterable, Optional

from pymongo import MongoClient
import psycopg2
from psycopg2.extras import Json

UNIQUE_IDENTIFIER_FIELDS = (
    "bse_code",
    "figi",
    "isin",
    "cusip",
    "bloomberg_ticker",
    "reuters_ticker",
    "sedol",
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Migrate MarketLens Mongo data into PostgreSQL.")
    p.add_argument("--mongo-uri", required=True, help="MongoDB connection URI")
    p.add_argument("--mongo-db", default="market_data", help="MongoDB database name")
    p.add_argument("--pg-dsn", required=True, help="PostgreSQL DSN")
    p.add_argument("--batch-size", type=int, default=1000, help="Cursor batch size")
    p.add_argument(
        "--include-market-data",
        action="store_true",
        help="Also migrate market_data collection (raw payload table).",
    )
    return p.parse_args()


def to_text(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


def to_limited_text(v: Any, max_len: int) -> Optional[str]:
    s = to_text(v)
    if not s:
        return None
    return s[:max_len]


def normalize_exchange(v: Any, instrument_id: str, max_len: int = 16) -> Optional[str]:
    s = to_text(v)
    if not s:
        return None
    if len(s) <= max_len:
        return s
    prefix = to_text(instrument_id.split(":", 1)[0] if ":" in instrument_id else "")
    if prefix and len(prefix) <= max_len:
        return prefix
    return s[:max_len]


def to_float(v: Any) -> Optional[float]:
    if v is None:
        return None
    try:
        if isinstance(v, decimal.Decimal):
            return float(v)
        return float(v)
    except Exception:
        return None


def to_int(v: Any, default: Optional[int] = None) -> Optional[int]:
    if v is None:
        return default
    try:
        return int(v)
    except Exception:
        return default


def to_bool(v: Any, default: bool = False) -> bool:
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    if isinstance(v, (int, float)):
        return bool(v)
    s = str(v).strip().lower()
    if s in ("true", "1", "yes", "y"):
        return True
    if s in ("false", "0", "no", "n"):
        return False
    return default


def to_date(v: Any) -> Optional[dt.date]:
    if v is None:
        return None
    if isinstance(v, dt.date) and not isinstance(v, dt.datetime):
        return v
    if isinstance(v, dt.datetime):
        return v.date()
    s = str(v).strip()
    if not s:
        return None
    # supports YYYY-MM-DD or full ISO strings
    try:
        return dt.date.fromisoformat(s[:10])
    except Exception:
        return None


def to_dt(v: Any) -> Optional[dt.datetime]:
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        return v
    if isinstance(v, dt.date):
        return dt.datetime.combine(v, dt.time.min, tzinfo=dt.timezone.utc)
    s = str(v).strip()
    if not s:
        return None
    try:
        # normalize trailing Z
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return dt.datetime.fromisoformat(s)
    except Exception:
        return None


def json_sanitize(value: Any) -> Any:
    """Convert BSON-ish values into JSON-serializable primitives."""
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    # ObjectId/other BSON custom classes
    tname = type(value).__name__
    if tname == "ObjectId":
        return str(value)
    if isinstance(value, list):
        return [json_sanitize(x) for x in value]
    if isinstance(value, dict):
        return {str(k): json_sanitize(v) for k, v in value.items()}
    return str(value)


def pick_field(doc: Dict[str, Any], profile: Dict[str, Any], key: str) -> Any:
    v = doc.get(key)
    if v is not None:
        return v
    return profile.get(key)


def iter_collection(coll, batch_size: int) -> Iterable[Dict[str, Any]]:
    for doc in coll.find({}).batch_size(batch_size):
        yield doc


def normalize_report_date(doc: Dict[str, Any]) -> Optional[dt.date]:
    def valid_year(y: Optional[int]) -> Optional[int]:
        if y is None:
            return None
        if 1900 <= y <= 2100:
            return y
        return None

    def excel_serial_to_date(v: Any) -> Optional[dt.date]:
        n = to_int(v)
        if n is None:
            return None
        # Excel serial-day date range (roughly 1954-2119).
        if 20000 <= n <= 80000:
            return dt.date(1899, 12, 30) + dt.timedelta(days=n)
        return None

    # Prefer explicit date-like fields first.
    for key in ("report_date", "date", "fiscal_date", "period_end", "filing_date"):
        d = to_date(doc.get(key))
        if d is not None:
            return d
        d = excel_serial_to_date(doc.get(key))
        if d is not None:
            return d

    year = to_int(doc.get("year"))
    quarter = to_int(doc.get("quarter"))
    period = to_text(doc.get("period")).upper()
    raw = to_text(doc.get("report_date")).upper()

    if year is None and len(raw) >= 4 and raw[:4].isdigit():
        year = int(raw[:4])
    y = valid_year(year)
    if y is None:
        # Some feeds store Excel serial date in `year` field by mistake.
        d = excel_serial_to_date(year)
        if d is not None:
            return d
        return None

    if quarter in (1, 2, 3, 4):
        return dt.date(y, quarter * 3, 1)
    if "Q1" in period:
        return dt.date(y, 3, 1)
    if "Q2" in period:
        return dt.date(y, 6, 1)
    if "Q3" in period:
        return dt.date(y, 9, 1)
    if "Q4" in period:
        return dt.date(y, 12, 1)
    # Annual / FY fallback.
    return dt.date(y, 1, 1)


def dedupe_identifier_uniques(cur, instrument_id: str, fields: Dict[str, Any]) -> Dict[str, Any]:
    cleaned = dict(fields)
    for col in UNIQUE_IDENTIFIER_FIELDS:
        val = cleaned.get(col)
        if val is None:
            continue
        v = str(val).strip()
        if not v:
            cleaned[col] = None
            continue
        q = f"SELECT instrument_id FROM instrument_identifiers WHERE {col} = %s LIMIT 1"
        cur.execute(q, (v,))
        row = cur.fetchone()
        if row and row[0] != instrument_id:
            cleaned[col] = None
        else:
            cleaned[col] = v
    return cleaned


def migrate_exchanges(cur, mdb, batch_size: int) -> int:
    coll = mdb["exchanges"]
    n = 0
    sql = """
    INSERT INTO exchanges (exchange_id, name, country, mic, timezone, updated_at)
    VALUES (%s, %s, %s, %s, %s, COALESCE(%s, NOW()))
    ON CONFLICT (exchange_id) DO UPDATE SET
      name = EXCLUDED.name,
      country = EXCLUDED.country,
      mic = EXCLUDED.mic,
      timezone = EXCLUDED.timezone,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        exchange_id = to_text(d.get("exchange_id"))
        if not exchange_id:
            continue
        cur.execute(
            sql,
            (
                exchange_id,
                d.get("name"),
                d.get("country"),
                d.get("mic"),
                d.get("timezone"),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_instruments(cur, mdb, batch_size: int) -> int:
    coll = mdb["instruments"]
    n = 0
    sql = """
    INSERT INTO instruments (
      instrument_id, symbol, name, exchange_id, exchange, market, country,
      asset_class, security_type, popularity_score, last_price, last_updated,
      active, created_at, updated_at
    )
    VALUES (
      %s, %s, %s, %s, %s, %s, %s,
      %s, %s, %s, %s, %s,
      %s, COALESCE(%s, NOW()), COALESCE(%s, NOW())
    )
    ON CONFLICT (instrument_id) DO UPDATE SET
      symbol = EXCLUDED.symbol,
      name = EXCLUDED.name,
      exchange_id = EXCLUDED.exchange_id,
      exchange = EXCLUDED.exchange,
      market = EXCLUDED.market,
      country = EXCLUDED.country,
      asset_class = EXCLUDED.asset_class,
      security_type = EXCLUDED.security_type,
      popularity_score = EXCLUDED.popularity_score,
      last_price = EXCLUDED.last_price,
      last_updated = EXCLUDED.last_updated,
      active = EXCLUDED.active,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        symbol = to_text(d.get("symbol"))
        if not instrument_id or not symbol:
            continue
        cur.execute(
            sql,
            (
                instrument_id,
                symbol,
                d.get("name"),
                d.get("exchange_id"),
                d.get("exchange"),
                d.get("market"),
                d.get("country"),
                d.get("asset_class"),
                d.get("security_type"),
                to_int(d.get("popularity_score"), 0),
                to_float(d.get("last_price")),
                to_dt(d.get("last_updated")),
                to_bool(d.get("active"), True),
                to_dt(d.get("created_at")),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_identifiers(cur, mdb, batch_size: int) -> int:
    coll = mdb["instrument_identifiers"]
    n = 0
    sql = """
    INSERT INTO instrument_identifiers (
      instrument_id, exchange_ticker, bse_code, bloomberg_ticker, cusip, figi, isin,
      reuters_ticker, sedol, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()))
    ON CONFLICT (instrument_id) DO UPDATE SET
      exchange_ticker = EXCLUDED.exchange_ticker,
      bse_code = EXCLUDED.bse_code,
      bloomberg_ticker = EXCLUDED.bloomberg_ticker,
      cusip = EXCLUDED.cusip,
      figi = EXCLUDED.figi,
      isin = EXCLUDED.isin,
      reuters_ticker = EXCLUDED.reuters_ticker,
      sedol = EXCLUDED.sedol,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        if not instrument_id:
            continue
        fields = {
            "exchange_ticker": d.get("exchange_ticker"),
            "bse_code": d.get("bse_code"),
            "bloomberg_ticker": d.get("bloomberg_ticker"),
            "cusip": d.get("cusip"),
            "figi": d.get("figi"),
            "isin": d.get("isin"),
            "reuters_ticker": d.get("reuters_ticker"),
            "sedol": d.get("sedol"),
        }
        fields = dedupe_identifier_uniques(cur, instrument_id, fields)
        cur.execute(
            sql,
            (
                instrument_id,
                fields["exchange_ticker"],
                fields["bse_code"],
                fields["bloomberg_ticker"],
                fields["cusip"],
                fields["figi"],
                fields["isin"],
                fields["reuters_ticker"],
                fields["sedol"],
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_fundamentals(cur, mdb, batch_size: int) -> int:
    coll = mdb["fundamentals"]
    n = 0
    sql = """
    INSERT INTO fundamentals (
      instrument_id, name, ticker, country, currency, exchange, sector, ipo_date,
      logo, phone, website, shares_outstanding, market_cap, profile,
      advance_decline, bond_liquidity, bond_market, bond_specification,
      etf_classification, etf_liquidity, etf_market, etf_range, etf_tracking,
      index_constituents, index_liquidity, index_market, index_market_cap,
      index_performance, index_proximity, index_range, updated_at
    )
    VALUES (
      %s, %s, %s, %s, %s, %s, %s, %s,
      %s, %s, %s, %s, %s, %s,
      %s, %s, %s, %s,
      %s, %s, %s, %s, %s,
      %s, %s, %s, %s,
      %s, %s, %s, COALESCE(%s, NOW())
    )
    ON CONFLICT (instrument_id) DO UPDATE SET
      name = EXCLUDED.name,
      ticker = EXCLUDED.ticker,
      country = EXCLUDED.country,
      currency = EXCLUDED.currency,
      exchange = EXCLUDED.exchange,
      sector = EXCLUDED.sector,
      ipo_date = EXCLUDED.ipo_date,
      logo = EXCLUDED.logo,
      phone = EXCLUDED.phone,
      website = EXCLUDED.website,
      shares_outstanding = EXCLUDED.shares_outstanding,
      market_cap = EXCLUDED.market_cap,
      profile = EXCLUDED.profile,
      advance_decline = EXCLUDED.advance_decline,
      bond_liquidity = EXCLUDED.bond_liquidity,
      bond_market = EXCLUDED.bond_market,
      bond_specification = EXCLUDED.bond_specification,
      etf_classification = EXCLUDED.etf_classification,
      etf_liquidity = EXCLUDED.etf_liquidity,
      etf_market = EXCLUDED.etf_market,
      etf_range = EXCLUDED.etf_range,
      etf_tracking = EXCLUDED.etf_tracking,
      index_constituents = EXCLUDED.index_constituents,
      index_liquidity = EXCLUDED.index_liquidity,
      index_market = EXCLUDED.index_market,
      index_market_cap = EXCLUDED.index_market_cap,
      index_performance = EXCLUDED.index_performance,
      index_proximity = EXCLUDED.index_proximity,
      index_range = EXCLUDED.index_range,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        if not instrument_id:
            continue
        profile = json_sanitize(d.get("profile")) or {}
        if not isinstance(profile, dict):
            profile = {}
        name = pick_field(d, profile, "name")
        ticker = to_limited_text(pick_field(d, profile, "ticker"), 32)
        country = pick_field(d, profile, "country")
        currency = to_limited_text(pick_field(d, profile, "currency"), 8)
        exchange = normalize_exchange(pick_field(d, profile, "exchange"), instrument_id, 16)
        sector = pick_field(d, profile, "sector")
        ipo_date = to_date(pick_field(d, profile, "ipo_date"))
        logo = pick_field(d, profile, "logo")
        phone = pick_field(d, profile, "phone")
        website = pick_field(d, profile, "website")
        shares_outstanding = to_float(pick_field(d, profile, "shares_outstanding"))
        market_cap = to_float(pick_field(d, profile, "market_cap"))
        cur.execute(
            sql,
            (
                instrument_id,
                name,
                ticker,
                country,
                currency,
                exchange,
                sector,
                ipo_date,
                logo,
                phone,
                website,
                shares_outstanding,
                market_cap,
                Json(profile),
                Json(json_sanitize(d.get("advance_decline"))) if d.get("advance_decline") is not None else None,
                Json(json_sanitize(d.get("bond_liquidity"))) if d.get("bond_liquidity") is not None else None,
                Json(json_sanitize(d.get("bond_market"))) if d.get("bond_market") is not None else None,
                Json(json_sanitize(d.get("bond_specification"))) if d.get("bond_specification") is not None else None,
                Json(json_sanitize(d.get("etf_classification"))) if d.get("etf_classification") is not None else None,
                Json(json_sanitize(d.get("etf_liquidity"))) if d.get("etf_liquidity") is not None else None,
                Json(json_sanitize(d.get("etf_market"))) if d.get("etf_market") is not None else None,
                Json(json_sanitize(d.get("etf_range"))) if d.get("etf_range") is not None else None,
                Json(json_sanitize(d.get("etf_tracking"))) if d.get("etf_tracking") is not None else None,
                Json(json_sanitize(d.get("index_constituents"))) if d.get("index_constituents") is not None else None,
                Json(json_sanitize(d.get("index_liquidity"))) if d.get("index_liquidity") is not None else None,
                Json(json_sanitize(d.get("index_market"))) if d.get("index_market") is not None else None,
                Json(json_sanitize(d.get("index_market_cap"))) if d.get("index_market_cap") is not None else None,
                Json(json_sanitize(d.get("index_performance"))) if d.get("index_performance") is not None else None,
                Json(json_sanitize(d.get("index_proximity"))) if d.get("index_proximity") is not None else None,
                Json(json_sanitize(d.get("index_range"))) if d.get("index_range") is not None else None,
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_financial_statements(cur, mdb, batch_size: int) -> int:
    coll = mdb["financial_statements"]
    n = 0
    sql = """
    INSERT INTO financial_statements (
      instrument_id, report_date, period, year, quarter,
      income_statement, balance_sheet, cash_flow, updated_at
    )
    VALUES (
      %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW())
    )
    ON CONFLICT (instrument_id, report_date) DO UPDATE SET
      period = EXCLUDED.period,
      year = EXCLUDED.year,
      quarter = EXCLUDED.quarter,
      income_statement = EXCLUDED.income_statement,
      balance_sheet = EXCLUDED.balance_sheet,
      cash_flow = EXCLUDED.cash_flow,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        report_date = normalize_report_date(d)
        if not instrument_id or report_date is None:
            continue
        period = to_text(d.get("period"))
        year = to_int(d.get("year"), 0)
        quarter = to_int(d.get("quarter"), 0)
        income = json_sanitize(d.get("income_statement")) if d.get("income_statement") is not None else []
        bal = json_sanitize(d.get("balance_sheet")) if d.get("balance_sheet") is not None else []
        cash = json_sanitize(d.get("cash_flow")) if d.get("cash_flow") is not None else []
        if not isinstance(income, list):
            income = []
        if not isinstance(bal, list):
            bal = []
        if not isinstance(cash, list):
            cash = []
        cur.execute(
            sql,
            (
                instrument_id,
                report_date,
                period,
                year,
                quarter,
                Json(income),
                Json(bal),
                Json(cash),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_earnings(cur, mdb, batch_size: int) -> int:
    coll = mdb["earnings"]
    n = 0
    sql = """
    INSERT INTO earnings (
      instrument_id, period, actual_eps, estimate_eps, surprise, surprise_percent, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()))
    ON CONFLICT (instrument_id, period) DO UPDATE SET
      actual_eps = EXCLUDED.actual_eps,
      estimate_eps = EXCLUDED.estimate_eps,
      surprise = EXCLUDED.surprise,
      surprise_percent = EXCLUDED.surprise_percent,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        period = to_text(d.get("period"))
        if not instrument_id or not period:
            continue
        cur.execute(
            sql,
            (
                instrument_id,
                period,
                to_float(d.get("actual_eps")),
                to_float(d.get("estimate_eps")),
                to_float(d.get("surprise")),
                to_float(d.get("surprise_percent")),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_ratios(cur, mdb, batch_size: int) -> int:
    coll = mdb["ratios"]
    n = 0
    sql = """
    INSERT INTO ratios (
      instrument_id, date, metrics, updated_at
    )
    VALUES (%s, %s, %s, COALESCE(%s, NOW()))
    ON CONFLICT (instrument_id, date) DO UPDATE SET
      metrics = EXCLUDED.metrics,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        instrument_id = to_text(d.get("instrument_id"))
        date = to_dt(d.get("date"))
        if not instrument_id or date is None:
            continue
        metrics = json_sanitize(d.get("metrics"))
        if not isinstance(metrics, dict):
            metrics = {}
        cur.execute(
            sql,
            (
                instrument_id,
                date,
                Json(metrics),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def migrate_market_data(cur, mdb, batch_size: int) -> int:
    coll = mdb["market_data"]
    n = 0
    sql = """
    INSERT INTO market_data (
      provider, category, endpoint, exchange, currency, symbol,
      payload, payload_hash, fetched_at, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()), COALESCE(%s, NOW()))
    ON CONFLICT (provider, category, endpoint, exchange, symbol) DO UPDATE SET
      currency = EXCLUDED.currency,
      payload = EXCLUDED.payload,
      payload_hash = EXCLUDED.payload_hash,
      fetched_at = EXCLUDED.fetched_at,
      updated_at = EXCLUDED.updated_at
    """
    for d in iter_collection(coll, batch_size):
        provider = to_text(d.get("provider"))
        category = to_text(d.get("category"))
        endpoint = to_text(d.get("endpoint"))
        if not provider or not category or not endpoint:
            continue
        payload = json_sanitize(d.get("payload"))
        if not isinstance(payload, (dict, list)):
            payload = {}
        cur.execute(
            sql,
            (
                provider,
                category,
                endpoint,
                d.get("exchange") or "",
                d.get("currency") or "",
                d.get("symbol") or "",
                Json(payload),
                d.get("payload_hash") or "",
                to_dt(d.get("fetched_at")),
                to_dt(d.get("updated_at")),
            ),
        )
        n += 1
    return n


def main() -> None:
    args = parse_args()

    mclient = MongoClient(args.mongo_uri)
    mdb = mclient[args.mongo_db]

    pconn = psycopg2.connect(args.pg_dsn)
    pconn.autocommit = False

    totals: Dict[str, int] = {}

    try:
        with pconn.cursor() as cur:
            totals["exchanges"] = migrate_exchanges(cur, mdb, args.batch_size)
            totals["instruments"] = migrate_instruments(cur, mdb, args.batch_size)
            totals["instrument_identifiers"] = migrate_identifiers(cur, mdb, args.batch_size)
            totals["fundamentals"] = migrate_fundamentals(cur, mdb, args.batch_size)
            totals["financial_statements"] = migrate_financial_statements(cur, mdb, args.batch_size)
            totals["earnings"] = migrate_earnings(cur, mdb, args.batch_size)
            totals["ratios"] = migrate_ratios(cur, mdb, args.batch_size)
            if args.include_market_data:
                totals["market_data"] = migrate_market_data(cur, mdb, args.batch_size)

        pconn.commit()
    except Exception:
        pconn.rollback()
        raise
    finally:
        pconn.close()
        mclient.close()

    print("\n========== MIGRATION SUMMARY ==========")
    for k, v in totals.items():
        print(f"{k:24s}: {v}")
    print("MongoDB -> PostgreSQL migration complete.")


if __name__ == "__main__":
    main()
