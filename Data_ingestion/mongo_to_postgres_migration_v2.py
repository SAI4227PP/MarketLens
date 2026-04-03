#!/usr/bin/env python3
"""
MongoDB -> PostgreSQL migration script for MarketLens ingestion collections.

Collections migrated (only):
- exchanges -> exchanges
- segments -> segments
- instruments -> instruments
- instrument_identifiers -> instrument_identifiers
- fundamentals_meta -> fundamentals_meta
- valuation_quality_snapshot_daily -> valuation_quality_snapshot_daily
- financial_statements -> financial_statements
- earnings_meta -> earnings_meta
- earnings -> earnings_history
- live_snapshot -> live_snapshot
- daily_candles -> daily_candles
- intraday_candles -> intraday_candles

Usage:
  python Data_ingestion/mongo_to_postgres_migration_v2.py \
    --mongo-uri "mongodb+srv://TrackEatFit:TrackEatFit2004@cluster0.k3klhct.mongodb.net/?retryWrites=true&w=majority&appName=Cluster0" \
    --mongo-db "production" \
    --pg-dsn "postgresql://marketlens:marketlens@localhost:5432/market_data"
"""

from __future__ import annotations

import argparse
import datetime as dt
import decimal
import hashlib
import math
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from pymongo import MongoClient
import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

TABLE_COLUMNS_CACHE: Dict[str, Set[str]] = {}
OBJECT_ID_24_RE = re.compile(r"^[0-9a-fA-F]{24}$")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Migrate selected MarketLens Mongo data into PostgreSQL.")
    p.add_argument("--mongo-uri", required=True, help="MongoDB connection URI")
    p.add_argument("--mongo-db", default="market_data", help="MongoDB database name")
    p.add_argument("--pg-dsn", required=True, help="PostgreSQL DSN")
    p.add_argument("--batch-size", type=int, default=1000, help="Cursor batch size")
    return p.parse_args()


def to_text(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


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


def to_int(v: Any) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        if not math.isfinite(v):
            return None
        return int(v)
    s = to_text(v)
    if not s:
        return None
    try:
        return int(float(s))
    except Exception:
        return None


def to_number(v: Any) -> Optional[float]:
    if v is None:
        return None
    if isinstance(v, bool):
        return float(v)
    if isinstance(v, (int, float)):
        try:
            f = float(v)
            return f if math.isfinite(f) else None
        except Exception:
            return None
    if isinstance(v, decimal.Decimal):
        try:
            f = float(v)
            return f if math.isfinite(f) else None
        except Exception:
            return None
    s = to_text(v)
    if not s:
        return None
    try:
        f = float(s)
        return f if math.isfinite(f) else None
    except Exception:
        return None


def to_dt(v: Any) -> Optional[dt.datetime]:
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        return v
    if isinstance(v, dt.date):
        return dt.datetime.combine(v, dt.time.min, tzinfo=dt.timezone.utc)
    if isinstance(v, dict) and "$date" in v:
        return to_dt(v.get("$date"))
    s = str(v).strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return dt.datetime.fromisoformat(s)
    except Exception:
        return None


def to_date(v: Any) -> Optional[dt.date]:
    parsed = to_dt(v)
    if parsed is not None:
        return parsed.date()
    s = to_text(v)
    if not s:
        return None
    try:
        return dt.date.fromisoformat(s[:10])
    except Exception:
        return None


def json_sanitize(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, decimal.Decimal):
        try:
            f = float(value)
            return f if math.isfinite(f) else None
        except Exception:
            return None
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, dict) and "$date" in value:
        parsed = to_dt(value)
        return parsed.isoformat() if parsed else value.get("$date")
    if isinstance(value, dict) and "$oid" in value:
        return to_text(value.get("$oid"))
    tname = type(value).__name__
    if tname == "ObjectId":
        return str(value)
    if isinstance(value, list):
        return [json_sanitize(x) for x in value]
    if isinstance(value, dict):
        return {str(k): json_sanitize(v) for k, v in value.items()}
    return str(value)


def to_object_id_text(v: Any) -> Optional[str]:
    if v is None:
        return None
    if isinstance(v, dict) and "$oid" in v:
        s = to_text(v.get("$oid"))
        return s or None
    tname = type(v).__name__
    if tname == "ObjectId":
        return str(v)
    s = to_text(v)
    return s or None


def to_object_id_hex24(v: Any, fallback_seed: str) -> str:
    candidate = to_object_id_text(v)
    if candidate and OBJECT_ID_24_RE.fullmatch(candidate):
        return candidate.lower()
    seed = candidate or fallback_seed or "marketlens"
    return hashlib.md5(seed.encode("utf-8")).hexdigest()[:24]


def to_jsonb(v: Any) -> Optional[Json]:
    if v is None:
        return None
    return Json(json_sanitize(v))


def to_json_object_or_none(v: Any) -> Optional[Json]:
    if not isinstance(v, dict):
        return None
    return to_jsonb(v)


def normalize_listings(v: Any) -> List[Dict[str, Any]]:
    if not isinstance(v, list):
        return []
    out: List[Dict[str, Any]] = []
    for raw in v:
        if not isinstance(raw, dict):
            continue
        exchange = to_text(raw.get("exchange") or raw.get("exchange_id"))
        segment = to_text(raw.get("segment") or raw.get("segment_id"))
        symbol = to_text(raw.get("symbol"))
        trading_symbol = to_text(raw.get("trading_symbol")) or symbol
        if not exchange or not segment or not symbol or not trading_symbol:
            continue
        item: Dict[str, Any] = {
            "active": to_bool(raw.get("active"), True),
            "exchange": exchange,
            "segment": segment,
            "symbol": symbol,
            "trading_symbol": trading_symbol,
        }
        bse_code = to_text(raw.get("bse_code"))
        group = to_text(raw.get("group"))
        if bse_code:
            item["bse_code"] = bse_code
        if group:
            item["group"] = group
        out.append(item)
    return out


def parse_fiscal_period_label(period_text: Any) -> Tuple[Optional[int], Optional[int]]:
    s = to_text(period_text).upper()
    if not s:
        return None, None
    m = re.match(r"^\s*(\d{4})-Q([1-4])\s*$", s)
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


def fiscal_period_to_report_date(period_text: Any) -> Optional[dt.date]:
    year, quarter = parse_fiscal_period_label(period_text)
    if year is None or quarter is None:
        return None
    if quarter == 1:
        return dt.date(year, 3, 31)
    if quarter == 2:
        return dt.date(year, 6, 30)
    if quarter == 3:
        return dt.date(year, 9, 30)
    return dt.date(year, 12, 31)


def parse_earnings_availability(v: Any) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, bool):
        return 1 if v else 0
    if isinstance(v, (int, float)):
        return int(v)
    s = to_text(v).lower()
    if s in {"true", "yes", "available", "full", "high"}:
        return 1
    if s in {"false", "no", "none", "missing", "low"}:
        return 0
    try:
        return int(float(s))
    except Exception:
        return None


def json_object_or_empty(v: Any) -> Dict[str, Any]:
    return v if isinstance(v, dict) else {}


def iter_collection(coll, batch_size: int) -> Iterable[Dict[str, Any]]:
    for doc in coll.find({}).batch_size(batch_size):
        yield doc


def get_table_columns(cur, table_name: str) -> Set[str]:
    if table_name in TABLE_COLUMNS_CACHE:
        return TABLE_COLUMNS_CACHE[table_name]
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s
        """,
        (table_name,),
    )
    cols = {row[0] for row in cur.fetchall()}
    TABLE_COLUMNS_CACHE[table_name] = cols
    return cols


def upsert_row(
    cur,
    table_name: str,
    row: Dict[str, Any],
    conflict_cols: Sequence[str],
    update_exclude: Optional[Sequence[str]] = None,
    include_nulls: bool = False,
) -> bool:
    table_cols = get_table_columns(cur, table_name)
    # Do not explicitly insert NULL values; this allows DB defaults/NOT NULL columns
    # with defaults to work as intended on strict schemas.
    insert_cols = [
        c for c in row.keys() if c in table_cols and (include_nulls or row.get(c) is not None)
    ]
    if not insert_cols:
        return False

    used_conflict_cols = [c for c in conflict_cols if c in insert_cols]
    if not used_conflict_cols:
        return False

    exclude = set(update_exclude or [])
    update_cols = [c for c in insert_cols if c not in used_conflict_cols and c not in exclude]

    query = sql.SQL("INSERT INTO {table} ({cols}) VALUES ({vals})").format(
        table=sql.Identifier(table_name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in insert_cols),
        vals=sql.SQL(", ").join(sql.Placeholder() for _ in insert_cols),
    )

    if update_cols:
        query += sql.SQL(" ON CONFLICT ({conf}) DO UPDATE SET {updates}").format(
            conf=sql.SQL(", ").join(sql.Identifier(c) for c in used_conflict_cols),
            updates=sql.SQL(", ").join(
                sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c)) for c in update_cols
            ),
        )
    else:
        query += sql.SQL(" ON CONFLICT ({conf}) DO NOTHING").format(
            conf=sql.SQL(", ").join(sql.Identifier(c) for c in used_conflict_cols),
        )

    cur.execute(query, [row[c] for c in insert_cols])
    return True


def dedupe_identifier_isin(cur, row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Keep UNIQUE(isin) valid:
    if an ISIN already belongs to a different instrument_id in Postgres,
    drop ISIN on the incoming row (set to NULL).
    """
    if not row:
        return row
    instrument_id = to_text(row.get("instrument_id"))
    isin = to_text(row.get("isin"))
    if not instrument_id or not isin:
        return row

    cur.execute(
        "SELECT instrument_id FROM instrument_identifiers WHERE isin = %s LIMIT 1",
        (isin,),
    )
    existing = cur.fetchone()
    if existing and to_text(existing[0]) != instrument_id:
        row = dict(row)
        row["isin"] = None
    return row


def exchange_row(d: Dict[str, Any]) -> Dict[str, Any]:
    exchange_id = to_text(d.get("exchange_id")) or None
    name = to_text(d.get("name")) or exchange_id
    full_name = to_text(d.get("full_name")) or name
    timezone = to_text(d.get("timezone")) or "Asia/Kolkata"
    country = to_text(d.get("country")) or "IN"
    currency = to_text(d.get("currency")) or ("INR" if timezone == "Asia/Kolkata" else "USD")
    sessions = d.get("sessions")
    if isinstance(sessions, dict):
        regular = to_text(sessions.get("regular")) or "0000-2359"
        pre_raw = sessions.get("pre")
        post_raw = sessions.get("post")
        pre = to_text(pre_raw) if pre_raw is not None else ""
        post = to_text(post_raw) if post_raw is not None else ""
        sessions = {"regular": regular, "pre": pre, "post": post}
    else:
        sessions = {"regular": "0000-2359", "pre": "", "post": ""}
    segments: List[str] = []
    raw_segments = d.get("segments")
    if isinstance(raw_segments, list):
        segments = [s for s in (to_text(x) for x in raw_segments) if s]
    return {
        "_id": to_object_id_hex24(d.get("_id"), exchange_id or ""),
        "exchange_id": exchange_id,
        "name": name,
        "full_name": full_name,
        "country": country,
        "currency": currency,
        "mic": to_text(d.get("mic")) or exchange_id,
        "timezone": timezone,
        "segments": to_jsonb(segments),
        "session_format": to_text(d.get("session_format")) or "HHMM-HHMM",
        "sessions": to_jsonb(sessions),
        "weekmask": to_text(d.get("weekmask")) or "Mon Tue Wed Thu Fri",
        "active": to_bool(d.get("active"), True),
        "created_at": to_dt(d.get("created_at")) or dt.datetime.now(dt.timezone.utc),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def segment_row(d: Dict[str, Any]) -> Dict[str, Any]:
    segment_id = to_text(d.get("segment_id")) or None
    exchange = to_text(d.get("exchange")) or None
    if not exchange and segment_id:
        sid = segment_id.upper()
        if sid.startswith("NSE_"):
            exchange = "XNSE"
        elif sid.startswith("BSE_"):
            exchange = "XBOM"
    seg_type = to_text(d.get("type")) or "equity"
    return {
        "_id": to_object_id_hex24(d.get("_id"), segment_id or ""),
        "segment_id": segment_id,
        "exchange": exchange,
        "type": seg_type,
        "created_at": to_dt(d.get("created_at")) or dt.datetime.now(dt.timezone.utc),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def instrument_row(d: Dict[str, Any]) -> Dict[str, Any]:
    raw_id = d.get("_id")
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(raw_id)
    symbol = to_text(d.get("symbol"))
    if not symbol:
        symbol = instrument_id
    asset_class = to_text(d.get("asset_class") or d.get("security_type")) or "UNKNOWN"
    security_type = to_text(d.get("security_type") or d.get("asset_class")) or "UNKNOWN"
    country = to_text(d.get("country")) or "IN"
    market = to_text(d.get("market")) or country
    name = to_text(d.get("name")) or symbol
    return {
        "_id": to_text(raw_id) or instrument_id or None,
        "instrument_id": instrument_id or None,
        "active": to_bool(d.get("active"), True),
        "asset_class": asset_class,
        "country": country,
        "created_at": to_dt(d.get("created_at")) or dt.datetime.now(dt.timezone.utc),
        "market": market,
        "name": name,
        "security_type": security_type,
        "symbol": symbol,
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def identifier_row(d: Dict[str, Any]) -> Dict[str, Any]:
    raw_id = d.get("_id")
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(raw_id)
    isin = to_text(d.get("isin")) or None
    return {
        "_id": to_text(raw_id) or instrument_id or None,
        "instrument_id": instrument_id or None,
        "name": to_text(d.get("name")) or instrument_id,
        "isin": isin,
        "cusip": to_text(d.get("cusip")) or None,
        "figi_exchange_level": to_text(d.get("figi_exchange_level")) or None,
        "figi_country_composite": to_text(d.get("figi_country_composite")) or None,
        "listings": to_jsonb(normalize_listings(d.get("listings"))),
        "created_at": to_dt(d.get("created_at")),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def build_known_instrument_ids(mdb, batch_size: int) -> Set[str]:
    ids: Set[str] = set()
    coll = mdb["instruments"]
    for d in iter_collection(coll, batch_size):
        iid = to_text(d.get("instrument_id"))
        raw_id = to_text(d.get("_id"))
        if iid:
            ids.add(iid)
        if raw_id:
            ids.add(raw_id)
    return ids


def normalize_identifier_instrument_id(row: Dict[str, Any], known_ids: Set[str]) -> Dict[str, Any]:
    """Map identifier rows onto valid instruments.instrument_id values."""
    if not row:
        return row
    iid = to_text(row.get("instrument_id"))
    if iid in known_ids:
        return row

    rid = to_text(row.get("_id"))
    if rid and rid in known_ids:
        row = dict(row)
        row["instrument_id"] = rid
        return row

    isin = to_text(row.get("isin"))
    if isin and isin in known_ids:
        row = dict(row)
        row["instrument_id"] = isin
        return row
    return row


def build_instrument_asset_class_map(mdb, batch_size: int) -> Dict[str, str]:
    out: Dict[str, str] = {}
    coll = mdb["instruments"]
    for d in iter_collection(coll, batch_size):
        asset = to_text(d.get("asset_class")).upper()
        if not asset:
            continue
        iid = to_text(d.get("instrument_id"))
        _id = to_text(d.get("_id"))
        if iid:
            out[iid] = asset
        if _id:
            out[_id] = asset
    return out


def normalize_interval(value: Any) -> str:
    s = to_text(value).lower()
    if not s:
        return "1m"
    aliases = {
        "1min": "1m",
        "3min": "3m",
        "5min": "5m",
        "10min": "10m",
        "15min": "15m",
        "30min": "30m",
        "60min": "60m",
        "1hour": "60m",
        "1h": "60m",
    }
    return aliases.get(s, s)


def interval_duration(interval: str) -> dt.timedelta:
    mapping = {
        "1m": dt.timedelta(minutes=1),
        "3m": dt.timedelta(minutes=3),
        "5m": dt.timedelta(minutes=5),
        "10m": dt.timedelta(minutes=10),
        "15m": dt.timedelta(minutes=15),
        "30m": dt.timedelta(minutes=30),
        "60m": dt.timedelta(hours=1),
    }
    return mapping.get(interval, dt.timedelta(minutes=1))


def pick_trade_date(d: Dict[str, Any]) -> Optional[dt.date]:
    for key in ("trade_date", "date"):
        parsed = to_dt(d.get(key))
        if parsed is not None:
            return parsed.date()
    return None


def live_snapshot_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))
    updated_at = to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc)
    feed_meta = d.get("feed_meta")
    if not isinstance(feed_meta, dict):
        feed_meta = {}
    if not feed_meta.get("updatedAt"):
        feed_meta["updatedAt"] = updated_at.isoformat()

    return {
        "instrument_id": instrument_id or None,
        "symbol": to_text(d.get("symbol")) or None,
        "segment": to_text(d.get("segment")) or "EQUITY",
        "trading_status": to_text(d.get("trading_status")) or "Active",
        "prices": to_jsonb(d.get("prices") or {}),
        "change_metrics": to_jsonb(d.get("change_metrics") or d.get("change") or {}),
        "range_52_week": to_jsonb(d.get("range_52_week") or d.get("week_52_range") or {}),
        "day_range": to_jsonb(d.get("day_range") or {}),
        "circuit_limits": to_jsonb(d.get("circuit_limits") or {}),
        "market_depth": to_jsonb(d.get("market_depth") or {}),
        "pre_open": to_jsonb(d.get("pre_open") or {}),
        "feed_meta": to_jsonb(feed_meta),
        "created_at": to_dt(d.get("created_at")) or updated_at,
        "updated_at": updated_at,
    }


def daily_candle_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))

    trade_date = pick_trade_date(d)
    updated_at = to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc)

    return {
        "instrument_id": instrument_id or None,
        "symbol": to_text(d.get("symbol")) or None,
        "trade_date": trade_date,
        "open": d.get("open"),
        "high": d.get("high"),
        "low": d.get("low"),
        "close": d.get("close"),
        "previous_close": d.get("previous_close"),
        "volume": d.get("volume"),
        "turnover": d.get("turnover"),
        "vwap": d.get("vwap"),
        "change_abs": d.get("change_abs"),
        "change_pct": d.get("change_pct"),
        "range_52_week_high": d.get("range_52_week_high"),
        "range_52_week_low": d.get("range_52_week_low"),
        "source": to_jsonb(d.get("source") or {}),
        "created_at": to_dt(d.get("created_at")) or updated_at,
        "updated_at": updated_at,
    }


def intraday_candle_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))

    interval = normalize_interval(d.get("interval"))
    candle_start = (
        to_dt(d.get("candle_start"))
        or to_dt(d.get("bar_time"))
        or to_dt(d.get("time"))
        or to_dt(d.get("timestamp"))
    )
    candle_end = to_dt(d.get("candle_end"))
    if candle_start is not None and candle_end is None:
        candle_end = candle_start + interval_duration(interval)
    updated_at = to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc)

    return {
        "instrument_id": instrument_id or None,
        "symbol": to_text(d.get("symbol")) or None,
        "interval": interval,
        "candle_start": candle_start,
        "candle_end": candle_end,
        "open": d.get("open"),
        "high": d.get("high"),
        "low": d.get("low"),
        "close": d.get("close"),
        "volume": d.get("volume"),
        "turnover": d.get("turnover"),
        "vwap": d.get("vwap"),
        "is_closed": to_bool(d.get("is_closed"), True),
        "source": to_jsonb(d.get("source") or {}),
        "created_at": to_dt(d.get("created_at")) or updated_at,
        "updated_at": updated_at,
    }


def fundamentals_meta_row(d: Dict[str, Any], instrument_asset_class: Dict[str, str]) -> Dict[str, Any]:
    raw_id = d.get("_id")
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(raw_id)
    asset_class = to_text(d.get("asset_class")).upper()
    if not asset_class:
        asset_class = instrument_asset_class.get(instrument_id, "")

    # strict: only EQUITY and ETF are migrated
    if asset_class not in {"EQUITY", "ETF"}:
        return {
            "_id": to_text(raw_id) or None,
            "instrument_id": None,
            "asset_class": None,
            "updated_at": to_dt(d.get("updated_at")),
        }

    base = {
        "_id": to_text(raw_id) or instrument_id or None,
        "instrument_id": instrument_id or None,
        "asset_class": asset_class,
        "company_name": to_text(d.get("company_name") or d.get("name") or d.get("description")) or None,
        "short_name": to_text(d.get("short_name") or d.get("symbol")) or None,
        "description": to_text(d.get("description") or d.get("name")) or None,
        "business_summary": to_text(d.get("business_summary") or d.get("business_description")) or None,
        "business_description": to_text(d.get("business_description") or d.get("business_summary")) or None,
        "sector": to_text(d.get("sector")) or None,
        "industry": to_text(d.get("industry")) or None,
        "country_code": to_text(d.get("country_code") or d.get("country")) or None,
        "ceo": to_text(d.get("ceo")) or None,
        "website": to_text(d.get("website") or d.get("web_site_url")) or None,
        "headquarters": to_text(d.get("headquarters")) or None,
        "founded_year": to_int(d.get("founded_year") if d.get("founded_year") is not None else d.get("founded")),
        "ipo_date": to_date(d.get("ipo_date") if d.get("ipo_date") is not None else d.get("ipo_offer_date")),
        "quote_exchange": to_text(d.get("quote_exchange") or d.get("listing_exchange") or d.get("exchange")) or None,
        "market_cap": to_number(
            d.get("market_cap")
            if d.get("market_cap") is not None
            else (d.get("market_cap_calc") if d.get("market_cap_calc") is not None else d.get("market_cap_basic"))
        ),
        "dividend_yield": to_number(
            d.get("dividend_yield") if d.get("dividend_yield") is not None else d.get("dividends_yield")
        ),
        "beta_1y": to_number(d.get("beta_1y") if d.get("beta_1y") is not None else d.get("beta_1_year")),
        "shares_outstanding": to_number(
            d.get("shares_outstanding")
            if d.get("shares_outstanding") is not None
            else (
                d.get("shares_outstanding_current")
                if d.get("shares_outstanding_current") is not None
                else (
                    d.get("total_shares_outstanding_current")
                    if d.get("total_shares_outstanding_current") is not None
                    else (
                        d.get("shares_outstanding_calculated")
                        if d.get("shares_outstanding_calculated") is not None
                        else d.get("total_shares_outstanding_calculated")
                    )
                )
            )
        ),
        "all_time_high": to_number(d.get("all_time_high")),
        "all_time_low": to_number(d.get("all_time_low")),
        "is_tradable": to_bool(d.get("is_tradable"), False) if d.get("is_tradable") is not None else None,
        "provider_id": to_text(d.get("provider_id")) or None,
        "source_id": to_text(d.get("source_id")) or None,
        "fundamentals_last_update_at": (
            to_dt(d.get("fundamentals_last_update_at"))
            or to_dt(d.get("last_price_time"))
            or to_dt(d.get("last_update_time"))
        ),
        "fund_info": to_json_object_or_none(d.get("fund_info")),
        "fund_profile": to_json_object_or_none(d.get("fund_profile")),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }

    if asset_class == "EQUITY":
        if base.get("fund_info") is None:
            base["fund_info"] = to_jsonb({})
        if base.get("fund_profile") is None:
            base["fund_profile"] = to_jsonb({})
        return base

    if asset_class == "ETF":
        if base.get("fund_info") is None:
            base["fund_info"] = to_jsonb({})
        if base.get("fund_profile") is None:
            base["fund_profile"] = to_jsonb({})
        return base
    return base


def valuation_quality_snapshot_daily_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))
    as_of_date = to_date(d.get("as_of_date")) or to_date(d.get("date"))
    return {
        "instrument_id": instrument_id or None,
        "as_of_date": as_of_date,
        "pe": to_number(d.get("pe")),
        "pb": to_number(d.get("pb")),
        "ps": to_number(d.get("ps")),
        "ev_ebitda": to_number(d.get("ev_ebitda")),
        "roe": to_number(d.get("roe")),
        "roa": to_number(d.get("roa")),
        "debt_to_equity": to_number(d.get("debt_to_equity")),
        "current_ratio": to_number(d.get("current_ratio")),
        "quick_ratio": to_number(d.get("quick_ratio")),
        "gross_margin": to_number(d.get("gross_margin")),
        "operating_margin": to_number(d.get("operating_margin")),
        "net_margin": to_number(d.get("net_margin")),
        "revenue_growth": to_number(d.get("revenue_growth")),
        "eps_growth": to_number(d.get("eps_growth")),
        "dividend_yield": to_number(d.get("dividend_yield")),
        "extras": to_jsonb(json_object_or_empty(d.get("extras"))),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def financial_statement_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))
    report_date = to_date(d.get("report_date")) or to_date(d.get("date"))
    period = to_text(d.get("period"))
    year = to_int(d.get("year"))
    quarter = to_int(d.get("quarter"))
    parsed_year, parsed_quarter = parse_fiscal_period_label(period)
    if year is None:
        year = parsed_year or (report_date.year if report_date is not None else 0)
    if quarter is None:
        if parsed_quarter is not None:
            quarter = parsed_quarter
        elif report_date is not None:
            quarter = ((report_date.month - 1) // 3) + 1
        else:
            quarter = 0
    if not period and year and quarter in {1, 2, 3, 4}:
        period = f"{year}-Q{quarter}"
    return {
        "instrument_id": instrument_id or None,
        "report_date": report_date,
        "period": period or "",
        "year": year,
        "quarter": quarter,
        "income_statement": to_jsonb(json_object_or_empty(d.get("income_statement"))),
        "balance_sheet": to_jsonb(json_object_or_empty(d.get("balance_sheet"))),
        "cash_flow": to_jsonb(json_object_or_empty(d.get("cash_flow"))),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def earnings_meta_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))
    return {
        "instrument_id": instrument_id or None,
        "next_earnings_date": to_date(d.get("next_earnings_date")),
        "next_report_time": to_text(d.get("next_report_time")) or None,
        "next_fiscal_period": to_text(d.get("next_fiscal_period")) or None,
        "total_revenue": to_number(d.get("total_revenue")),
        "eps_ttm": to_number(d.get("eps_ttm")),
        "eps_fq": to_number(d.get("eps_fq")),
        "eps_forecast_next_fq": to_number(d.get("eps_forecast_next_fq")),
        "revenue_forecast_next_fq": to_number(d.get("revenue_forecast_next_fq")),
        "earnings_availability": parse_earnings_availability(d.get("earnings_availability")),
        "last_earnings_date": to_date(d.get("last_earnings_date")),
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def earnings_history_row(d: Dict[str, Any]) -> Dict[str, Any]:
    instrument_id = to_text(d.get("instrument_id"))
    if not instrument_id:
        instrument_id = to_text(d.get("_id"))
    fiscal_period = to_text(d.get("fiscal_period") or d.get("period"))
    report_date = to_date(d.get("report_date")) or fiscal_period_to_report_date(fiscal_period)
    fiscal_year = to_int(d.get("fiscal_year"))
    fiscal_quarter = to_int(d.get("fiscal_quarter"))
    parsed_year, parsed_quarter = parse_fiscal_period_label(fiscal_period)
    if fiscal_year is None:
        fiscal_year = parsed_year
    if fiscal_quarter is None:
        fiscal_quarter = parsed_quarter
    return {
        "instrument_id": instrument_id or None,
        "fiscal_period": fiscal_period or None,
        "fiscal_year": fiscal_year,
        "fiscal_quarter": fiscal_quarter,
        "report_date": report_date,
        "report_time": to_text(d.get("report_time")) or None,
        "actual_eps": to_number(d.get("actual_eps")),
        "estimate_eps": to_number(d.get("estimate_eps")),
        "surprise": to_number(d.get("surprise")),
        "surprise_percent": to_number(d.get("surprise_percent")),
        "revenue_actual": to_number(d.get("revenue_actual")),
        "revenue_estimate": to_number(d.get("revenue_estimate")),
        "number_of_estimates": to_int(d.get("number_of_estimates")),
        "source": to_text(d.get("source")) or "tradingview",
        "updated_at": to_dt(d.get("updated_at")) or dt.datetime.now(dt.timezone.utc),
    }


def migrate_collection(
    cur,
    mdb,
    mongo_collection: str,
    pg_table: str,
    batch_size: int,
    row_builder,
    conflict_cols: Sequence[str],
    required_fields: Optional[Sequence[str]] = None,
    known_instrument_ids: Optional[Set[str]] = None,
    include_nulls: bool = False,
) -> int:
    coll = mdb[mongo_collection]
    n = 0
    required = tuple(required_fields or ())
    for d in iter_collection(coll, batch_size):
        row = row_builder(d)
        if pg_table == "instrument_identifiers":
            row = normalize_identifier_instrument_id(row, known_instrument_ids or set())
            row = dedupe_identifier_isin(cur, row)
        if any(not row.get(f) for f in required):
            continue
        if upsert_row(cur, pg_table, row, conflict_cols, include_nulls=include_nulls):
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
            instrument_asset_class = build_instrument_asset_class_map(mdb, args.batch_size)
            known_instrument_ids = build_known_instrument_ids(mdb, args.batch_size)
            totals["exchanges"] = migrate_collection(
                cur,
                mdb,
                "exchanges",
                "exchanges",
                args.batch_size,
                exchange_row,
                ("exchange_id",),
                required_fields=("exchange_id",),
            )
            totals["segments"] = migrate_collection(
                cur,
                mdb,
                "segments",
                "segments",
                args.batch_size,
                segment_row,
                ("segment_id",),
                required_fields=("segment_id", "exchange", "type"),
            )
            totals["instruments"] = migrate_collection(
                cur,
                mdb,
                "instruments",
                "instruments",
                args.batch_size,
                instrument_row,
                ("instrument_id",),
                required_fields=("instrument_id", "symbol"),
            )
            totals["instrument_identifiers"] = migrate_collection(
                cur,
                mdb,
                "instrument_identifiers",
                "instrument_identifiers",
                args.batch_size,
                identifier_row,
                ("instrument_id",),
                required_fields=("instrument_id",),
                known_instrument_ids=known_instrument_ids,
            )
            totals["fundamentals_meta"] = migrate_collection(
                cur,
                mdb,
                "fundamentals_meta",
                "fundamentals_meta",
                args.batch_size,
                lambda d: fundamentals_meta_row(d, instrument_asset_class),
                ("instrument_id",),
                required_fields=("instrument_id", "asset_class"),
                include_nulls=True,
            )
            totals["valuation_quality_snapshot_daily"] = migrate_collection(
                cur,
                mdb,
                "valuation_quality_snapshot_daily",
                "valuation_quality_snapshot_daily",
                args.batch_size,
                valuation_quality_snapshot_daily_row,
                ("instrument_id", "as_of_date"),
                required_fields=("instrument_id", "as_of_date"),
            )
            totals["financial_statements"] = migrate_collection(
                cur,
                mdb,
                "financial_statements",
                "financial_statements",
                args.batch_size,
                financial_statement_row,
                ("instrument_id", "report_date"),
                required_fields=("instrument_id", "report_date", "period"),
                include_nulls=True,
            )
            totals["earnings_meta"] = migrate_collection(
                cur,
                mdb,
                "earnings_meta",
                "earnings_meta",
                args.batch_size,
                earnings_meta_row,
                ("instrument_id",),
                required_fields=("instrument_id",),
            )
            totals["earnings_history"] = migrate_collection(
                cur,
                mdb,
                "earnings",
                "earnings_history",
                args.batch_size,
                earnings_history_row,
                ("instrument_id", "fiscal_period", "report_date"),
                required_fields=("instrument_id", "fiscal_period", "report_date"),
                include_nulls=True,
            )
            totals["live_snapshot"] = migrate_collection(
                cur,
                mdb,
                "live_snapshot",
                "live_snapshot",
                args.batch_size,
                live_snapshot_row,
                ("instrument_id",),
                required_fields=("instrument_id",),
            )
            totals["daily_candles"] = migrate_collection(
                cur,
                mdb,
                "daily_candles",
                "daily_candles",
                args.batch_size,
                daily_candle_row,
                ("instrument_id", "trade_date"),
                required_fields=("instrument_id", "trade_date", "open", "high", "low", "close"),
            )
            totals["intraday_candles"] = migrate_collection(
                cur,
                mdb,
                "intraday_candles",
                "intraday_candles",
                args.batch_size,
                intraday_candle_row,
                ("instrument_id", "interval", "candle_start"),
                required_fields=("instrument_id", "interval", "candle_start", "candle_end", "open", "high", "low", "close"),
            )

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
