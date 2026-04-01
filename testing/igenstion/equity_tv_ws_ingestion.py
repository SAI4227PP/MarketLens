import json
import os
import re
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import websocket
from pymongo import MongoClient


# ==============================
# CONFIG
# ==============================

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb+srv://TrackEatFit:TrackEatFit2004@cluster0.k3klhct.mongodb.net/?retryWrites=true&w=majority&appName=Cluster0",
)
DB_NAME = os.getenv("MONGO_DB_NAME", "testing")

WS_URL = "wss://data.tradingview.com/socket.io/websocket"
# 0 or negative => no cap (process all pending symbols)
MAX_SYMBOLS = int(os.getenv("TV_MAX_SYMBOLS", "0"))
WS_TIMEOUT_SECONDS = int(os.getenv("TV_WS_TIMEOUT_SECONDS", "25"))
TV_QUOTE_ONLY_GRACE_SECONDS = float(os.getenv("TV_QUOTE_ONLY_GRACE_SECONDS", "2.0"))
INTRADAY_INTERVAL = "1m"
TV_LOCALE_LANG = os.getenv("TV_LOCALE_LANG", "en")
TV_LOCALE_COUNTRY = os.getenv("TV_LOCALE_COUNTRY", "IN")
TV_LOG_CALL_FLOW = os.getenv("TV_LOG_CALL_FLOW", "1").strip().lower() not in {"0", "false", "no", "off"}
TV_ONLY_MISSING = os.getenv("TV_ONLY_MISSING", "1").strip().lower() not in {"0", "false", "no", "off"}

QUOTE_FIELDS = [
    "short_name",
    "pro_name",
    "description",
    "short_description",
    "local_description",
    "type",
    "typespecs",
    "exchange",
    "listed_exchange",
    "source_id",
    "source2",
    "provider_id",
    "language",
    "country_code",
    "timezone",
    "is_tradable",
    "update_mode",
    "currency",
    "currency_code",
    "currency_id",
    "fundamental_currency_code",
    "pricescale",
    "minmov",
    "minmove2",
    "fractional",
    "variable_tick_size",
    "pointvalue",
    "measure",
    "isin",
    "isin-displayed",
    "cusip",
    "figi",
    "cfi_code",
    "sector",
    "industry",
    "ceo",
    "founded",
    "web_site_url",
    "business_description",
    "logo",
    "logoid",
    "market_cap_calc",
    "market_cap_basic",
    "enterprise_value_current",
    "total_revenue",
    "earnings_per_share_basic_ttm",
    "earnings_per_share_fq",
    "earnings_per_share_forecast_next_fq",
    "last_annual_eps",
    "price_earnings",
    "price_earnings_current",
    "price_earnings_ttm",
    "dividends_yield",
    "dps_common_stock_prim_issue_fy",
    "beta_1_year",
    "net_margin_fy",
    "recommendation_mark",
    "total_shares_outstanding_current",
    "total_shares_outstanding_calculated",
    "average_volume",
    "ipo_offer_date",
    "earnings_release_date",
    "earnings_release_next_date",
    "has_ipo_data",
    "has_ipo_details_visible",
    "earnings_availability",
    "financials_availability",
    "dividends_availability",
    "all_time_high",
    "all_time_high_day",
    "all_time_low",
    "all_time_low_day",
    "price_52_week_high",
    "price_52_week_low",
    "price_percent_change_52_week",
    "rtc",
    "rtc_time",
    "rch",
    "rchp",
    "bid",
    "bid_size",
    "ask",
    "ask_size",
    "trade_loaded",
    "session-display",
    "subsession_id",
    "subsessions",
    "visible-plots-set",
    "allowed_adjustment",
    # extended financials (financials-overview style)
    "price_book_fq",
    "price_book_current",
    "price_sales_fq",
    "price_sales_current",
    "enterprise_value_ebitda_fq",
    "enterprise_value_ebitda_current",
    "return_on_equity_fq",
    "return_on_assets_fq",
    "debt_to_equity",
    "current_ratio_fq",
    "current_ratio_current",
    "quick_ratio_fq",
    "quick_ratio_current",
    "gross_margin_fq",
    "gross_margin_current",
    "operating_margin_fq",
    "operating_margin_current",
    "net_margin_fq",
    "net_margin_current",
    "revenue_growth_fy",
    "earnings_per_share_diluted_ttm",
    "earnings_per_share_diluted_fq",
    "ebitda_ttm",
    "total_revenue_ttm",
    # historical statement arrays (transform to period rows)
    "earnings_fq_h",
    "earnings_fy_h",
    "fiscal_period_fq_h",
    "fiscal_period_end_fq_h",
    "total_revenue_fq_h",
    "net_income_fq_h",
    "earnings_per_share_diluted_fq_h",
    "gross_profit_fq_h",
    "oper_income_fq_h",
    "total_assets_fq_h",
    "total_liabilities_fq_h",
    "total_equity_fq_h",
    "cash_n_equivalents_fq_h",
    "long_term_debt_fq_h",
    "total_debt_fq_h",
    "cash_f_operating_activities_fq_h",
    "cash_f_investing_activities_fq_h",
    "cash_f_financing_activities_fq_h",
    "capital_expenditures_fq_h",
    "free_cash_flow_fq_h",
    "free_cash_flow_per_share_fq_h",
]


# ==============================
# HELPERS
# ==============================

def now_utc():
    return datetime.now(timezone.utc)


def safe_get(d, *keys, default=None):
    cur = d
    for k in keys:
        if not isinstance(cur, dict) or k not in cur:
            return default
        cur = cur[k]
    return cur


def ts_to_iso(ts):
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat()
    except Exception:
        return None


def ts_to_dt(ts):
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(float(ts), tz=timezone.utc)
    except Exception:
        return None


def iso_to_date(value):
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except Exception:
        return None


def parse_fiscal_period(period_text):
    """
    Parse TradingView period labels like '2026-Q1' into (year, quarter).
    """
    if not period_text:
        return None, None
    m = re.match(r"^\s*(\d{4})-Q([1-4])\s*$", str(period_text))
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


def list_at(values, idx):
    if isinstance(values, list) and 0 <= idx < len(values):
        return values[idx]
    return None


def ts_to_date(ts):
    dt = ts_to_dt(ts)
    return dt.date() if dt else None


def to_mongo_compatible(value):
    """
    PyMongo cannot encode datetime.date directly.
    Convert date -> UTC datetime, recursively for dict/list payloads.
    """
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    if isinstance(value, dict):
        return {k: to_mongo_compatible(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_mongo_compatible(v) for v in value]
    if isinstance(value, tuple):
        return [to_mongo_compatible(v) for v in value]
    return value


def print_write_result(collection_name: str, key_text: str, result):
    upserted = str(result.upserted_id) if result.upserted_id is not None else "-"
    print(
        f"WRITE {collection_name} | {key_text} | "
        f"matched={result.matched_count} modified={result.modified_count} upserted={upserted}"
    )


def print_call_flow(message: str):
    if TV_LOG_CALL_FLOW:
        print(f"CALL {message}")


def tv_frame_text(payload: str) -> str:
    return f"~m~{len(payload)}~m~{payload}"


def tv_frame_json(payload: dict) -> str:
    body = json.dumps(payload, separators=(",", ":"))
    return tv_frame_text(body)


def parse_tv_frames(raw: str):
    """
    Decode TradingView framed transport payloads: ~m~<len>~m~<payload>.

    This parser is intentionally tolerant, so it can decode:
    - clean websocket frames
    - captured logs that include tabs/timestamps/text between frames
    """
    frames = []
    i = 0
    n = len(raw)

    while i < n:
        start = raw.find("~m~", i)
        if start == -1:
            break

        len_start = start + 3
        len_end = raw.find("~m~", len_start)
        if len_end == -1:
            # In captures, a broken marker can appear; continue scanning.
            i = len_start
            continue

        length_text = raw[len_start:len_end]
        try:
            payload_len = int(length_text)
        except ValueError:
            # Skip malformed marker and continue scanning.
            i = len_start
            continue

        payload_start = len_end + 3
        payload_end = payload_start + payload_len
        if payload_end > n:
            # Truncated/malformed frame in capture dump.
            # Do not abort whole parse; continue from payload start.
            i = payload_start
            continue

        frames.append(raw[payload_start:payload_end])
        i = payload_end

    return frames


def decode_tv_capture_text(raw: str):
    """
    Utility for decoding captured TV transport dumps into JSON messages.
    Heartbeats (~h~) are excluded from output.
    """
    decoded = []
    for payload in parse_tv_frames(raw):
        if payload.startswith("~h~"):
            continue
        try:
            decoded.append(json.loads(payload))
        except Exception:
            decoded.append({"raw_payload": payload})
    return decoded


def normalize_symbol_key(tv_symbol_key: str) -> str:
    if not tv_symbol_key:
        return tv_symbol_key
    if tv_symbol_key.startswith("={"):
        try:
            obj = json.loads(tv_symbol_key[1:])
            return obj.get("symbol", tv_symbol_key)
        except Exception:
            return tv_symbol_key
    return tv_symbol_key


def extract_symbol_from_tv_url(tv_url: str) -> str:
    """
    Example:
      https://www.tradingview.com/symbols/NASDAQ-AAPL/ -> NASDAQ:AAPL
      https://in.tradingview.com/symbols/NSE_EQ-20MICRONS/ -> NSE_EQ:20MICRONS
    """
    text = (tv_url or "").strip()
    m = re.search(r"symbols/([A-Z0-9_]+)-([A-Z0-9._-]+)", text, re.IGNORECASE)
    if not m:
        raise ValueError(f"Invalid TradingView URL: {tv_url}")
    return f"{m.group(1).upper()}:{m.group(2).upper()}"


def build_tv_url_from_symbol(tv_symbol: str, financials: bool = False) -> str:
    ex, sym = (tv_symbol or "").split(":", 1)
    ex = normalize_tv_exchange(ex)
    base = f"https://in.tradingview.com/symbols/{ex}-{sym}/"
    if financials:
        return base + "financials-income-statement/"
    return base


def resolve_tv_symbol(tv_symbol_or_url: str) -> str:
    text = (tv_symbol_or_url or "").strip()
    if text.startswith("http://") or text.startswith("https://"):
        ex, sym = extract_symbol_from_tv_url(text).split(":", 1)
        return f"{normalize_tv_exchange(ex)}:{sym.upper()}"
    if ":" in text:
        ex, sym = text.split(":", 1)
        return f"{normalize_tv_exchange(ex)}:{sym.upper()}"
    return text.upper()


def to_tv_chart_interval(interval_text: str) -> str:
    """
    Convert app interval notation to TradingView chart interval token.
    Examples: 1m->1, 5m->5, 1h->60, 1d->1D
    """
    text = (interval_text or "").strip().lower()
    if text.endswith("m") and text[:-1].isdigit():
        return text[:-1]
    if text.endswith("h") and text[:-1].isdigit():
        return str(int(text[:-1]) * 60)
    if text == "1d":
        return "1D"
    if text == "1w":
        return "1W"
    if text == "1mo":
        return "1M"
    return text or "1"


def parse_candles_from_msg(msg: dict):
    candles = []
    try:
        payload = msg["p"][1]
        for series_name, series_data in payload.items():
            if not isinstance(series_data, dict):
                continue
            bars = series_data.get("s", [])
            for bar in bars:
                values = bar.get("v", [])
                if len(values) >= 5:
                    candles.append(
                        {
                            "timestamp": int(values[0]),
                            "time": ts_to_iso(values[0]),
                            "open": values[1],
                            "high": values[2],
                            "low": values[3],
                            "close": values[4],
                            "volume": values[5] if len(values) > 5 else None,
                            "index": bar.get("i"),
                            "series": series_name,
                        }
                    )
    except Exception:
        return []
    return candles


def map_quote_to_clean(raw_values: dict, requested_symbol: str) -> dict:
    figi_exchange = safe_get(raw_values, "figi", "exchange-level")
    figi_country = safe_get(raw_values, "figi", "country-composite")
    logo_obj = raw_values.get("logo") if isinstance(raw_values.get("logo"), dict) else {}
    logo_id = raw_values.get("logoid") or logo_obj.get("logoid")
    last_price = raw_values.get("rtc")
    if last_price is None:
        last_price = raw_values.get("lp")
    if last_price is None:
        last_price = raw_values.get("regular_close")

    last_price_time_ts = raw_values.get("rtc_time")
    if last_price_time_ts is None:
        last_price_time_ts = raw_values.get("lp_time")
    if last_price_time_ts is None:
        last_price_time_ts = raw_values.get("regular_close_time")

    change_abs = raw_values.get("rch")
    if change_abs is None:
        change_abs = raw_values.get("ch")
    change_pct = raw_values.get("rchp")
    if change_pct is None:
        change_pct = raw_values.get("chp")

    return {
        "instrument_id": raw_values.get("pro_name") or requested_symbol,
        "symbol": raw_values.get("short_name"),
        "name": raw_values.get("description") or raw_values.get("short_description") or raw_values.get("local_description"),
        "type": raw_values.get("type"),
        "typespecs": raw_values.get("typespecs", []),
        "listing_exchange": raw_values.get("listed_exchange"),
        "quote_exchange": raw_values.get("exchange"),
        "source_id": raw_values.get("source_id"),
        "source_name": safe_get(raw_values, "source2", "name"),
        "provider_id": raw_values.get("provider_id"),
        "country_code": raw_values.get("country_code"),
        "language": raw_values.get("language"),
        "timezone": raw_values.get("timezone"),
        "currency": raw_values.get("currency") or raw_values.get("currency_code"),
        "currency_code": raw_values.get("currency_code"),
        "fundamental_currency_code": raw_values.get("fundamental_currency_code"),
        "isin": raw_values.get("isin") or raw_values.get("isin-displayed"),
        "isin_displayed": raw_values.get("isin-displayed") or raw_values.get("isin"),
        "cusip": raw_values.get("cusip"),
        "figi_exchange_level": figi_exchange,
        "figi_country_composite": figi_country,
        "cfi_code": raw_values.get("cfi_code"),
        "sector": raw_values.get("sector"),
        "industry": raw_values.get("industry"),
        "ceo": raw_values.get("ceo"),
        "founded": raw_values.get("founded"),
        "website": raw_values.get("web_site_url"),
        "business_description": raw_values.get("business_description"),
        "logo_id": logo_id,
        "logo_style": logo_obj.get("style"),
        "market_cap": raw_values.get("market_cap_calc") or raw_values.get("market_cap_basic"),
        "market_cap_calc": raw_values.get("market_cap_calc"),
        "market_cap_basic": raw_values.get("market_cap_basic"),
        "enterprise_value": raw_values.get("enterprise_value_current"),
        "total_revenue": raw_values.get("total_revenue"),
        "eps_basic_ttm": raw_values.get("earnings_per_share_basic_ttm"),
        "eps_fq": raw_values.get("earnings_per_share_fq"),
        "eps_forecast_next_fq": raw_values.get("earnings_per_share_forecast_next_fq"),
        "last_annual_eps": raw_values.get("last_annual_eps"),
        "pe_ratio": raw_values.get("price_earnings") or raw_values.get("price_earnings_ttm"),
        "pe_ratio_current": raw_values.get("price_earnings_current"),
        "pe_ratio_ttm": raw_values.get("price_earnings_ttm"),
        "dividend_yield": raw_values.get("dividends_yield"),
        "beta_1y": raw_values.get("beta_1_year"),
        "net_margin_fy": raw_values.get("net_margin_fy"),
        "net_margin_current": raw_values.get("net_margin_current") or raw_values.get("net_margin_fq"),
        "recommendation_mark": raw_values.get("recommendation_mark"),
        "shares_outstanding_current": raw_values.get("total_shares_outstanding_current"),
        "shares_outstanding_calculated": raw_values.get("total_shares_outstanding_calculated"),
        "average_volume": raw_values.get("average_volume"),
        # extended ratios / factors
        "pb_ratio": raw_values.get("price_book_current") or raw_values.get("price_book_fq"),
        "ps_ratio": raw_values.get("price_sales_current") or raw_values.get("price_sales_fq"),
        "ev_ebitda": raw_values.get("enterprise_value_ebitda_current") or raw_values.get("enterprise_value_ebitda_fq"),
        "roe": raw_values.get("return_on_equity_fq"),
        "roa": raw_values.get("return_on_assets_fq"),
        "debt_to_equity": raw_values.get("debt_to_equity"),
        "current_ratio": raw_values.get("current_ratio_current") or raw_values.get("current_ratio_fq"),
        "quick_ratio": raw_values.get("quick_ratio_current") or raw_values.get("quick_ratio_fq"),
        "gross_margin": raw_values.get("gross_margin_current") or raw_values.get("gross_margin_fq"),
        "operating_margin": raw_values.get("operating_margin_current") or raw_values.get("operating_margin_fq"),
        "revenue_growth": raw_values.get("revenue_growth_fy"),
        "eps_diluted_ttm": raw_values.get("earnings_per_share_diluted_ttm"),
        "eps_diluted_fq": raw_values.get("earnings_per_share_diluted_fq"),
        "ebitda_ttm": raw_values.get("ebitda_ttm"),
        "total_revenue_ttm": raw_values.get("total_revenue_ttm"),
        "ipo_date": ts_to_iso(raw_values.get("ipo_offer_date")),
        "earnings_release_date": ts_to_iso(raw_values.get("earnings_release_date")),
        "earnings_release_next_date": ts_to_iso(raw_values.get("earnings_release_next_date")),
        "all_time_high": raw_values.get("all_time_high"),
        "all_time_low": raw_values.get("all_time_low"),
        "week_52_high": raw_values.get("price_52_week_high"),
        "week_52_low": raw_values.get("price_52_week_low"),
        "week_52_change_percent": raw_values.get("price_percent_change_52_week"),
        "last_price": last_price,
        "last_price_time_ts": last_price_time_ts,
        "last_price_time": ts_to_iso(last_price_time_ts),
        "change": change_abs,
        "change_percent": change_pct,
        "bid": raw_values.get("bid"),
        "bid_size": raw_values.get("bid_size"),
        "ask": raw_values.get("ask"),
        "ask_size": raw_values.get("ask_size"),
        "trade_loaded": raw_values.get("trade_loaded"),
        "is_tradable": raw_values.get("is_tradable"),
        "update_mode": raw_values.get("update_mode"),
        "session_display": raw_values.get("session-display"),
        "subsession_id": raw_values.get("subsession_id"),
        "subsessions": raw_values.get("subsessions"),
        "price_scale": raw_values.get("pricescale"),
        "min_move": raw_values.get("minmov"),
        "min_move2": raw_values.get("minmove2"),
        "fractional": raw_values.get("fractional"),
        "variable_tick_size": raw_values.get("variable_tick_size"),
        "point_value": raw_values.get("pointvalue"),
        "measure": raw_values.get("measure"),
    }


def normalize_tv_exchange(ex):
    e = (ex or "").upper().strip()
    alias = {
        "NSE_EQ": "NSE",
        "BSE_EQ": "BSE",
        "NSE": "NSE",
        "BSE": "BSE",
        "US_NASDAQ": "NASDAQ",
        "US_NYSE": "NYSE",
        "US_AMEX": "AMEX",
        "US_NYSE_AMERICAN": "AMEX",
        "US_NYSEMKT": "AMEX",
        "US_ARCX": "AMEX",
        "US_BATS": "BATS",
        "US_IEXG": "IEX",
        "US_XMEM": "MEMX",
        # US exchanges from your exchanges master
        "ARCX": "AMEX",
        "NYSE_ARCA": "AMEX",
        "NYSE ARCA": "AMEX",
        "BATS": "BATS",
        "CBOE": "BATS",
        "IEXG": "IEX",
        "IEX": "IEX",
        "XMEM": "MEMX",
        "MEMX": "MEMX",
        "XNAS": "NASDAQ",
        "NASDAQ": "NASDAQ",
        "XNYS": "NYSE",
        "NYSE": "NYSE",
        "XASE": "AMEX",
        "NYSEMKT": "AMEX",
        "NYSE_AMERICAN": "AMEX",
        "NYSE AMERICAN": "AMEX",
        "AMEX": "AMEX",
        "OTC": "OTC",
    }
    return alias.get(e, e)


def build_tv_symbol_from_listing(listing):
    if not isinstance(listing, dict):
        return None
    trading_symbol = (listing.get("trading_symbol") or "").strip()
    if ":" in trading_symbol:
        lhs, rhs = trading_symbol.split(":", 1)
        ex = normalize_tv_exchange(lhs)
        sym = rhs.strip().upper()
        if ex and sym:
            return f"{ex}:{sym}"
    ex = normalize_tv_exchange(
        listing.get("exchange")
        or listing.get("exchange_id")
        or listing.get("mic")
        or listing.get("name")
    )
    sym = (listing.get("symbol") or "").strip().upper()
    if ex and sym:
        return f"{ex}:{sym}"
    return None


def fetch_tv_snapshot(tv_symbol_or_url: str):
    tv_symbol = resolve_tv_symbol(tv_symbol_or_url)
    ws = websocket.create_connection(
        WS_URL,
        header=["Origin: https://www.tradingview.com", "User-Agent: Mozilla/5.0"],
        timeout=WS_TIMEOUT_SECONDS,
    )
    qs = "qs_" + uuid.uuid4().hex[:12]
    cs = "cs_" + uuid.uuid4().hex[:12]

    raw_store = defaultdict(dict)
    candles = []
    got_quote = False
    got_chart = False
    quote_completed_at = None
    started_at = now_utc()

    print_call_flow(
        f"input={tv_symbol_or_url} resolved_symbol={tv_symbol} "
        f"ws_opened timeout={WS_TIMEOUT_SECONDS}s qs={qs} cs={cs}"
    )

    payload = {"m": "set_auth_token", "p": ["unauthorized_user_token"]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "set_locale", "p": [TV_LOCALE_LANG, TV_LOCALE_COUNTRY]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "set_data_quality", "p": ["low"]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "quote_create_session", "p": [qs]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "quote_set_fields", "p": [qs] + QUOTE_FIELDS}
    print_call_flow(f"SEND {payload['m']} fields={len(QUOTE_FIELDS)}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "quote_add_symbols", "p": [qs, tv_symbol]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "quote_fast_symbols", "p": [qs, tv_symbol]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "chart_create_session", "p": [cs, ""]}
    print_call_flow(f"SEND {payload['m']} p={payload['p']}")
    ws.send(tv_frame_json(payload))

    payload = {"m": "resolve_symbol", "p": [cs, "symbol_1", json.dumps({"symbol": tv_symbol, "session": "extended"})]}
    print_call_flow(f"SEND {payload['m']} symbol={tv_symbol} session=extended")
    ws.send(tv_frame_json(payload))

    tv_interval = to_tv_chart_interval(INTRADAY_INTERVAL)
    payload = {"m": "create_series", "p": [cs, "s1", "s1", "symbol_1", tv_interval, 100]}
    print_call_flow(f"SEND {payload['m']} interval={tv_interval} bars=100")
    ws.send(tv_frame_json(payload))
    payload = {"m": "request_more_data", "p": [cs, "s1", 300]}
    print_call_flow(f"SEND {payload['m']} series=s1 bars=300")
    ws.send(tv_frame_json(payload))

    try:
        while True:
            if (now_utc() - started_at).total_seconds() > WS_TIMEOUT_SECONDS:
                break
            raw = ws.recv()
            for payload in parse_tv_frames(raw):
                if payload.startswith("~h~"):
                    ws.send(tv_frame_text(payload))
                    continue
                try:
                    msg = json.loads(payload)
                except Exception:
                    continue
                m = msg.get("m")
                if m == "qsd":
                    d = msg["p"][1]
                    symbol_key = normalize_symbol_key(d.get("n"))
                    values = d.get("v", {})
                    raw_store[symbol_key].update(values)
                elif m in {"du", "timescale_update"}:
                    new_c = parse_candles_from_msg(msg)
                    if new_c:
                        candles.extend(new_c)
                        got_chart = True
                elif m == "quote_completed":
                    completed_key = normalize_symbol_key(msg["p"][1])
                    got_quote = completed_key == tv_symbol
                    if got_quote:
                        quote_completed_at = now_utc()
                        print_call_flow(f"RECV quote_completed symbol={completed_key}")
                    if got_quote and got_chart:
                        break
            if got_quote and not got_chart and quote_completed_at is not None:
                waited_after_quote = (now_utc() - quote_completed_at).total_seconds()
                if waited_after_quote >= TV_QUOTE_ONLY_GRACE_SECONDS:
                    print_call_flow(
                        f"symbol={tv_symbol} quote_done_no_chart_break "
                        f"after={waited_after_quote:.2f}s"
                    )
                    break
            if got_quote and got_chart:
                break
    finally:
        print_call_flow(f"symbol={tv_symbol} ws_closed got_quote={got_quote} got_chart={got_chart} candles={len(candles)}")
        ws.close()

    raw_values = raw_store.get(tv_symbol, {})
    if not raw_values and not candles:
        raise RuntimeError(f"No websocket data received for {tv_symbol}")
    mapped = map_quote_to_clean(raw_values, tv_symbol)
    return mapped, candles, raw_values


def build_financial_statements_from_raw(instrument_id: str, raw_values: dict, updated_at: datetime):
    periods = raw_values.get("fiscal_period_fq_h") or []
    period_ends = raw_values.get("fiscal_period_end_fq_h") or []

    rev = raw_values.get("total_revenue_fq_h") or []
    net_income = raw_values.get("net_income_fq_h") or []
    eps_diluted = raw_values.get("earnings_per_share_diluted_fq_h") or []
    gross_profit = raw_values.get("gross_profit_fq_h") or []
    op_income = raw_values.get("oper_income_fq_h") or []

    total_assets = raw_values.get("total_assets_fq_h") or []
    total_liabilities = raw_values.get("total_liabilities_fq_h") or []
    total_equity = raw_values.get("total_equity_fq_h") or []
    cash_eq = raw_values.get("cash_n_equivalents_fq_h") or []
    long_term_debt = raw_values.get("long_term_debt_fq_h") or []
    total_debt = raw_values.get("total_debt_fq_h") or []

    cfo = raw_values.get("cash_f_operating_activities_fq_h") or []
    cfi = raw_values.get("cash_f_investing_activities_fq_h") or []
    cff = raw_values.get("cash_f_financing_activities_fq_h") or []
    capex = raw_values.get("capital_expenditures_fq_h") or []
    fcf = raw_values.get("free_cash_flow_fq_h") or []
    fcf_per_share = raw_values.get("free_cash_flow_per_share_fq_h") or []

    max_len = max(
        len(periods),
        len(period_ends),
        len(rev),
        len(net_income),
        len(total_assets),
        len(cfo),
    )
    if max_len <= 0:
        return []

    docs = []
    for i in range(max_len):
        period_text = list_at(periods, i)
        report_date = ts_to_date(list_at(period_ends, i))
        year, quarter = parse_fiscal_period(period_text)

        if report_date is None:
            continue

        income_statement = {
            "revenue": list_at(rev, i),
            "net_income": list_at(net_income, i),
            "eps_diluted": list_at(eps_diluted, i),
            "gross_profit": list_at(gross_profit, i),
            "operating_income": list_at(op_income, i),
        }
        balance_sheet = {
            "total_assets": list_at(total_assets, i),
            "total_liabilities": list_at(total_liabilities, i),
            "total_equity": list_at(total_equity, i),
            "cash_and_equivalents": list_at(cash_eq, i),
            "long_term_debt": list_at(long_term_debt, i),
            "total_debt": list_at(total_debt, i),
        }
        cash_flow = {
            "cash_from_operating": list_at(cfo, i),
            "cash_from_investing": list_at(cfi, i),
            "cash_from_financing": list_at(cff, i),
            "capex": list_at(capex, i),
            "free_cash_flow": list_at(fcf, i),
            "free_cash_flow_per_share": list_at(fcf_per_share, i),
        }

        docs.append(
            {
                "instrument_id": instrument_id,
                "report_date": report_date,
                "period": period_text or (f"{year}-Q{quarter}" if year and quarter else ""),
                "year": year or report_date.year,
                "quarter": quarter or (((report_date.month - 1) // 3) + 1),
                "income_statement": income_statement,
                "balance_sheet": balance_sheet,
                "cash_flow": cash_flow,
                "updated_at": updated_at,
            }
        )
    return docs


def build_earnings_docs_from_raw(instrument_id: str, raw_values: dict, updated_at: datetime):
    """
    Build normalized earnings rows for the `earnings` collection.
    Compatible with readers that expect:
    instrument_id, period, actual_eps, estimate_eps, surprise, surprise_percent, updated_at
    """
    by_period = {}
    for source_key in ("earnings_fq_h", "earnings_fy_h"):
        rows = raw_values.get(source_key) or []
        if not isinstance(rows, list):
            continue
        for item in rows:
            if not isinstance(item, dict):
                continue
            period = item.get("FiscalPeriod")
            actual_eps = item.get("Actual")
            estimate_eps = item.get("Estimate")
            if period is None and actual_eps is None and estimate_eps is None:
                continue

            surprise = item.get("surprise")
            surprise_percent = item.get("surprisePercent")
            if surprise is None and actual_eps is not None and estimate_eps is not None:
                try:
                    surprise = float(actual_eps) - float(estimate_eps)
                except Exception:
                    surprise = None
            if surprise_percent is None and actual_eps is not None and estimate_eps is not None:
                try:
                    est = float(estimate_eps)
                    if est != 0:
                        surprise_percent = ((float(actual_eps) - est) / abs(est)) * 100.0
                except Exception:
                    surprise_percent = None

            key = str(period or f"{source_key}:{len(by_period)}")
            candidate = {
                "instrument_id": instrument_id,
                "period": period or "",
                "actual_eps": actual_eps,
                "estimate_eps": estimate_eps,
                "surprise": surprise,
                "surprise_percent": surprise_percent,
                "updated_at": updated_at,
            }
            # Prefer the row that has actual EPS populated.
            existing = by_period.get(key)
            if existing is None or (existing.get("actual_eps") is None and candidate.get("actual_eps") is not None):
                by_period[key] = candidate
    return list(by_period.values())


def build_docs(instrument_id: str, fallback_symbol: str, mapped: dict, candles: list, raw_values: dict):
    last_candle = candles[-1] if candles else {}
    now = now_utc()
    last_price_dt = ts_to_dt(mapped.get("last_price_time_ts")) or now

    open_px = last_candle.get("open")
    high_px = last_candle.get("high")
    low_px = last_candle.get("low")
    close_px = mapped.get("last_price") if mapped.get("last_price") is not None else last_candle.get("close")
    prev_close = None
    if mapped.get("change") is not None and close_px is not None:
        try:
            prev_close = close_px - mapped.get("change")
        except Exception:
            prev_close = None

    fundamentals_doc = {
        "_id": instrument_id,
        "instrument_id": instrument_id,
        "asset_class": "EQUITY",
        "company_name": mapped.get("name"),
        "short_name": mapped.get("symbol") or fallback_symbol,
        "description": mapped.get("name"),
        "business_summary": mapped.get("business_description"),
        "business_description": mapped.get("business_description"),
        "sector": mapped.get("sector"),
        "industry": mapped.get("industry"),
        "country_code": mapped.get("country_code"),
        "ceo": mapped.get("ceo"),
        "website": mapped.get("website"),
        "headquarters": None,
        "founded_year": mapped.get("founded"),
        "ipo_date": iso_to_date(mapped.get("ipo_date")),
        "quote_exchange": mapped.get("quote_exchange"),
        "market_cap": mapped.get("market_cap"),
        "dividend_yield": mapped.get("dividend_yield"),
        "beta_1y": mapped.get("beta_1y"),
        "shares_outstanding": mapped.get("shares_outstanding_current"),
        "all_time_high": mapped.get("all_time_high"),
        "all_time_low": mapped.get("all_time_low"),
        "is_tradable": mapped.get("is_tradable"),
        "provider_id": mapped.get("provider_id"),
        "source_id": mapped.get("source_id"),
        "fundamentals_last_update_at": ts_to_dt(mapped.get("last_price_time_ts")),
        "fund_info": {},
        "fund_profile": {},
        "updated_at": now,
    }

    factor_doc = {
        "instrument_id": instrument_id,
        "as_of_date": last_price_dt.date(),
        "pe": mapped.get("pe_ratio_ttm") or mapped.get("pe_ratio"),
        "pb": mapped.get("pb_ratio"),
        "ps": mapped.get("ps_ratio"),
        "ev_ebitda": mapped.get("ev_ebitda"),
        "roe": mapped.get("roe"),
        "roa": mapped.get("roa"),
        "debt_to_equity": mapped.get("debt_to_equity"),
        "current_ratio": mapped.get("current_ratio"),
        "quick_ratio": mapped.get("quick_ratio"),
        "gross_margin": mapped.get("gross_margin"),
        "operating_margin": mapped.get("operating_margin"),
        "net_margin": mapped.get("net_margin_current") or mapped.get("net_margin_fy"),
        "revenue_growth": mapped.get("revenue_growth"),
        "eps_growth": None,
        "dividend_yield": mapped.get("dividend_yield"),
        "extras": {
            "pe_ratio_current": mapped.get("pe_ratio_current"),
            "recommendation_mark": mapped.get("recommendation_mark"),
            "eps_diluted_ttm": mapped.get("eps_diluted_ttm"),
            "eps_diluted_fq": mapped.get("eps_diluted_fq"),
            "ebitda_ttm": mapped.get("ebitda_ttm"),
            "total_revenue_ttm": mapped.get("total_revenue_ttm"),
        },
        "updated_at": now,
    }

    # Fill PS if source did not provide it and we have enough data.
    if factor_doc["ps"] is None:
        try:
            mc = mapped.get("market_cap")
            rev = mapped.get("total_revenue") or mapped.get("total_revenue_ttm")
            if mc is not None and rev:
                factor_doc["ps"] = mc / rev
        except Exception:
            pass

    live_snapshot_doc = {
        "instrument_id": instrument_id,
        "symbol": mapped.get("symbol") or fallback_symbol,
        "segment": "EQUITY",
        "trading_status": "Active" if mapped.get("is_tradable") else "Inactive",
        "prices": {"open": open_px, "high": high_px, "low": low_px, "lastPrice": close_px, "previousClose": prev_close, "close": close_px},
        "change_metrics": {"interdayAbs": mapped.get("change"), "interdayPct": mapped.get("change_percent")},
        "range_52_week": {"high": mapped.get("week_52_high"), "low": mapped.get("week_52_low")},
        "day_range": {"high": high_px, "low": low_px},
        "circuit_limits": {},
        "market_depth": {"bid": mapped.get("bid"), "ask": mapped.get("ask"), "bidSize": mapped.get("bid_size"), "askSize": mapped.get("ask_size")},
        "pre_open": {},
        "feed_meta": {"provider": mapped.get("provider_id") or "tradingview", "exchange": mapped.get("quote_exchange"), "currency": mapped.get("currency"), "lastUpdateTime": mapped.get("last_price_time")},
        "updated_at": now,
    }

    intraday_docs = []
    for c in candles:
        start = ts_to_dt(c.get("timestamp"))
        if not start:
            continue
        intraday_docs.append(
            {
                "instrument_id": instrument_id,
                "symbol": mapped.get("symbol") or fallback_symbol,
                "interval": INTRADAY_INTERVAL,
                "candle_start": start,
                "candle_end": start + timedelta(minutes=1),
                "open": c.get("open"),
                "high": c.get("high"),
                "low": c.get("low"),
                "close": c.get("close"),
                "volume": c.get("volume"),
                "turnover": None,
                "vwap": None,
                "is_closed": True,
                "source": {"provider": "tradingview", "exchange": mapped.get("quote_exchange"), "currency": mapped.get("currency")},
                "updated_at": now,
            }
        )

    identifier_doc = {
        "cusip": mapped.get("cusip"),
        "figi_exchange_level": mapped.get("figi_exchange_level"),
        "figi_country_composite": mapped.get("figi_country_composite"),
        "updated_at": now,
    }

    financial_statement_docs = build_financial_statements_from_raw(instrument_id, raw_values, now)
    earnings_meta_doc = {
        "instrument_id": instrument_id,
        "next_earnings_date": ts_to_date(raw_values.get("earnings_release_next_date")),
        "last_earnings_date": ts_to_date(raw_values.get("earnings_release_date")),
        "earnings_availability": raw_values.get("earnings_availability"),
        "total_revenue": mapped.get("total_revenue"),
        "eps_ttm": mapped.get("eps_basic_ttm"),
        "eps_fq": mapped.get("eps_fq"),
        "eps_forecast_next_fq": mapped.get("eps_forecast_next_fq"),
        "updated_at": now,
    }
    earnings_docs = build_earnings_docs_from_raw(instrument_id, raw_values, now)
    if not earnings_docs:
        print_call_flow(f"symbol={instrument_id} earnings_history_rows=0 (missing earnings_fq_h/earnings_fy_h or provider did not return history)")

    return (
        fundamentals_doc,
        identifier_doc,
        factor_doc,
        live_snapshot_doc,
        intraday_docs,
        financial_statement_docs,
        earnings_meta_doc,
        earnings_docs,
    )


def is_equity(asset_class: str):
    ac = (asset_class or "").strip().upper()
    return ac in {"EQUITY", "EQUITIES"}


def build_equity_base_filter():
    # Be tolerant to capitalization and missing `active` for fresh datasets.
    return {
        "$and": [
            {
                "$or": [
                    {"active": True},
                    {"active": {"$exists": False}},
                    {"active": "true"},
                    {"active": "True"},
                    {"active": 1},
                ]
            },
            {"asset_class": {"$regex": r"^equit(y|ies)$", "$options": "i"}},
        ]
    }


def main():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    instruments_col = db["instruments"]
    identifiers_col = db["instrument_identifiers"]
    fundamentals_meta_col = db["fundamentals_meta"]
    valuation_quality_snapshot_daily_col = db["valuation_quality_snapshot_daily"]
    financial_statements_col = db["financial_statements"]
    earnings_meta_col = db["earnings_meta"]
    earnings_col = db["earnings"]
    live_snapshot_col = db["live_snapshot"]
    intraday_candles_col = db["intraday_candles"]

    live_snapshot_col.create_index([("instrument_id", 1)], unique=True)
    valuation_quality_snapshot_daily_col.create_index([("instrument_id", 1), ("as_of_date", 1)], unique=True)
    financial_statements_col.create_index([("instrument_id", 1), ("report_date", 1)], unique=True)
    earnings_meta_col.create_index([("instrument_id", 1)], unique=True)
    earnings_col.create_index([("instrument_id", 1), ("period", 1)], unique=True)
    intraday_candles_col.create_index([("instrument_id", 1), ("interval", 1), ("candle_start", 1)], unique=True)

    base_filter = build_equity_base_filter()
    total_instruments = instruments_col.count_documents({})
    active_like_count = instruments_col.count_documents(
        {
            "$or": [
                {"active": True},
                {"active": {"$exists": False}},
                {"active": "true"},
                {"active": "True"},
                {"active": 1},
            ]
        }
    )
    asset_equity_like_count = instruments_col.count_documents(
        {"asset_class": {"$regex": r"^equit(y|ies)$", "$options": "i"}}
    )
    total_equities = instruments_col.count_documents(base_filter)

    instruments_to_process = []
    to_call_count = total_equities
    if TV_ONLY_MISSING:
        pipeline = [
            {"$match": base_filter},
            {"$addFields": {"lookup_instrument_id": {"$ifNull": ["$instrument_id", "$_id"]}}},
            {
                "$lookup": {
                    "from": "fundamentals_meta",
                    "localField": "lookup_instrument_id",
                    "foreignField": "_id",
                    "as": "fm",
                }
            },
            {"$match": {"fm": {"$size": 0}}},
            {"$project": {"_id": 1, "instrument_id": 1, "asset_class": 1, "symbol": 1}},
            {"$sort": {"instrument_id": 1}},
        ]
        instruments_to_process = list(instruments_col.aggregate(pipeline))
        to_call_count = len(instruments_to_process)
    else:
        instruments_to_process = list(
            instruments_col.find(
                base_filter,
                {"_id": 1, "instrument_id": 1, "asset_class": 1, "symbol": 1},
            ).sort("instrument_id", 1)
        )

    print(
        f"total_instruments={total_instruments} active_like={active_like_count} "
        f"asset_equity_like={asset_equity_like_count}"
    )
    print(f"total_equities={total_equities} missing_only={TV_ONLY_MISSING} to_call={to_call_count}")

    run_cap = MAX_SYMBOLS if MAX_SYMBOLS > 0 else to_call_count

    done = 0
    attempted_calls = 0
    skipped_existing = 0
    scanned_count = 0
    last_success_instrument_id = None
    next_batch_start_id = None
    for idx, inst in enumerate(instruments_to_process):
        scanned_count = idx + 1
        if done >= run_cap:
            next_batch_start_id = inst.get("instrument_id") or inst.get("_id")
            break

        instrument_id = inst.get("instrument_id") or inst.get("_id")
        fallback_symbol = (inst.get("symbol") or "").upper().strip()
        if not instrument_id:
            continue

        identifier = identifiers_col.find_one(
            {"$or": [{"instrument_id": instrument_id}, {"_id": instrument_id}]},
            {"listings": 1, "_id": 1, "instrument_id": 1},
        )
        listings = (identifier or {}).get("listings") or []
        tv_symbol = None
        for li in listings:
            if not li.get("active", True):
                continue
            candidate = build_tv_symbol_from_listing(li)
            if candidate and re.match(r"^[A-Z0-9_]+:[A-Z0-9._-]+$", candidate):
                tv_symbol = candidate
                break
        if not tv_symbol:
            continue

        attempted_calls += 1
        try:
            tv_url = build_tv_url_from_symbol(tv_symbol, financials=True)
            print_call_flow(f"REQUEST URL {tv_url}")
            mapped, candles, raw_values = fetch_tv_snapshot(tv_url)
            if not mapped or not mapped.get("instrument_id"):
                continue
            (
                fundamentals_doc,
                identifier_doc,
                factor_doc,
                live_doc,
                intraday_docs,
                financial_docs,
                earnings_meta_doc,
                earnings_docs,
            ) = build_docs(
                instrument_id,
                fallback_symbol,
                mapped,
                candles,
                raw_values,
            )
        except Exception as exc:
            print(f"FAILED {instrument_id} {tv_symbol}: {exc}")
            continue

        try:
            res = fundamentals_meta_col.update_one(
                {"_id": instrument_id},
                {
                    "$set": to_mongo_compatible(fundamentals_doc),
                    "$unset": {
                        "company_profile_extra": "",
                        "raw_provider_payload": "",
                        "volume": "",
                        "average_volume": "",
                        "total_revenue": "",
                        "eps_ttm": "",
                        "eps_forecast_next_fq": "",
                        "next_earnings_date": "",
                        "last_earnings_date": "",
                        "pe_ratio": "",
                        "week_52_high": "",
                        "week_52_low": "",
                    },
                },
                upsert=True,
            )
            print_write_result("fundamentals_meta", f"instrument_id={instrument_id}", res)

            identifier_set = {k: v for k, v in identifier_doc.items() if v is not None}
            if identifier_set:
                res = identifiers_col.update_one(
                    {"$or": [{"instrument_id": instrument_id}, {"_id": instrument_id}]},
                    {"$set": to_mongo_compatible(identifier_set)},
                    upsert=False,
                )
                print_write_result("instrument_identifiers", f"instrument_id={instrument_id}", res)

            factor_doc_mongo = to_mongo_compatible(factor_doc)
            res = valuation_quality_snapshot_daily_col.update_one(
                {"instrument_id": factor_doc_mongo["instrument_id"], "as_of_date": factor_doc_mongo["as_of_date"]},
                {"$set": factor_doc_mongo},
                upsert=True,
            )
            print_write_result(
                "valuation_quality_snapshot_daily",
                f"instrument_id={factor_doc_mongo['instrument_id']} as_of_date={factor_doc_mongo['as_of_date']}",
                res,
            )

            res = live_snapshot_col.update_one(
                {"instrument_id": instrument_id},
                {"$set": to_mongo_compatible(live_doc)},
                upsert=True,
            )
            print_write_result("live_snapshot", f"instrument_id={instrument_id}", res)

            for fs in financial_docs:
                fs_mongo = to_mongo_compatible(fs)
                res = financial_statements_col.update_one(
                    {"instrument_id": fs_mongo["instrument_id"], "report_date": fs_mongo["report_date"]},
                    {"$set": fs_mongo},
                    upsert=True,
                )
                print_write_result(
                    "financial_statements",
                    f"instrument_id={fs_mongo['instrument_id']} report_date={fs_mongo['report_date']} period={fs_mongo.get('period')}",
                    res,
                )

            res = earnings_meta_col.update_one(
                {"instrument_id": instrument_id},
                {"$set": to_mongo_compatible(earnings_meta_doc)},
                upsert=True,
            )
            print_write_result("earnings_meta", f"instrument_id={instrument_id}", res)

            for er in earnings_docs:
                er_mongo = to_mongo_compatible(er)
                res = earnings_col.update_one(
                    {"instrument_id": er_mongo["instrument_id"], "period": er_mongo["period"]},
                    {"$set": er_mongo},
                    upsert=True,
                )
                print_write_result(
                    "earnings",
                    f"instrument_id={er_mongo['instrument_id']} period={er_mongo['period']}",
                    res,
                )

            for row in intraday_docs:
                row_mongo = to_mongo_compatible(row)
                res = intraday_candles_col.update_one(
                    {"instrument_id": row["instrument_id"], "interval": row["interval"], "candle_start": row["candle_start"]},
                    {"$set": row_mongo},
                    upsert=True,
                )
                print_write_result(
                    "intraday_candles",
                    f"instrument_id={row_mongo['instrument_id']} interval={row_mongo['interval']} candle_start={row_mongo['candle_start']}",
                    res,
                )
        except Exception as exc:
            print(f"FAILED WRITE {instrument_id} {tv_symbol}: {exc}")
            continue

        done += 1
        last_success_instrument_id = instrument_id
        print(f"OK {done}/{run_cap}: {instrument_id} -> {tv_symbol}")

    remaining_missing_estimate = max(to_call_count - done, 0)
    print(
        f"done. equities_success={done} attempted_calls={attempted_calls} "
        f"skipped_existing={skipped_existing} total={total_equities} to_call_start={to_call_count} "
        f"remaining_missing_estimate={remaining_missing_estimate} scanned={scanned_count} "
        f"last_success_instrument_id={last_success_instrument_id} next_batch_start_id={next_batch_start_id}"
    )


if __name__ == "__main__":
    main()