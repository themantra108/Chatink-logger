"""Free Yahoo Finance access. Live quotes are delayed and must be labelled."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd
import requests

from .calendar import IST

YAHOO_CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
HEADERS = {"User-Agent": "Mozilla/5.0"}


def yahoo_symbol(symbol: str) -> str:
    if symbol.startswith("^") or symbol.endswith(".NS") or symbol.endswith(".BO"):
        return symbol
    return f"{symbol}.NS"


def _chart(symbol: str, interval: str, range_: str, timeout: int = 20) -> dict[str, Any]:
    url = YAHOO_CHART.format(symbol=requests.utils.quote(yahoo_symbol(symbol), safe=""))
    last_err = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            resp = requests.get(
                url.replace("query1.finance.yahoo.com", host),
                params={"interval": interval, "range": range_},
                headers=HEADERS,
                timeout=timeout,
            )
            if resp.status_code == 200:
                payload = resp.json()
                result = (payload.get("chart") or {}).get("result") or []
                if result:
                    return result[0]
                last_err = "empty_result"
            else:
                last_err = f"HTTP {resp.status_code}"
        except (requests.RequestException, ValueError) as exc:
            last_err = str(exc)
    raise RuntimeError(f"{symbol}: {last_err}")


def chart_to_daily(result: dict[str, Any]) -> pd.DataFrame:
    ts = result.get("timestamp") or []
    quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
    rows = []
    for i, stamp in enumerate(ts):
        close = (quote.get("close") or [None])[i] if quote.get("close") else None
        high = (quote.get("high") or [None])[i] if quote.get("high") else None
        low = (quote.get("low") or [None])[i] if quote.get("low") else None
        if close is None or high is None or low is None:
            continue
        dt = datetime.fromtimestamp(stamp, IST)
        rows.append(
            {
                "Date": pd.Timestamp(dt.date()),
                "Open": (quote.get("open") or [None])[i],
                "High": high,
                "Low": low,
                "Close": close,
                "Volume": (quote.get("volume") or [0])[i] or 0.0,
            }
        )
    if not rows:
        return pd.DataFrame(columns=["Open", "High", "Low", "Close", "Volume"])
    df = pd.DataFrame(rows).drop_duplicates("Date", keep="last").set_index("Date").sort_index()
    return df


def fetch_daily(symbol: str, range_: str = "15mo", min_bars: int = 25) -> pd.DataFrame:
    df = chart_to_daily(_chart(symbol, "1d", range_))
    if len(df) < min_bars:
        raise RuntimeError(f"{symbol}: short_history({len(df)})")
    return df


def fetch_intraday(symbol: str, interval: str = "5m", range_: str = "1d") -> tuple[pd.DataFrame, dict[str, Any]]:
    result = _chart(symbol, interval, range_)
    ts = result.get("timestamp") or []
    quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
    rows = []
    for i, stamp in enumerate(ts):
        close = (quote.get("close") or [None])[i] if quote.get("close") else None
        if close is None:
            continue
        dt = datetime.fromtimestamp(stamp, IST)
        rows.append(
            {
                "Datetime": pd.Timestamp(dt),
                "Open": (quote.get("open") or [None])[i],
                "High": (quote.get("high") or [None])[i],
                "Low": (quote.get("low") or [None])[i],
                "Close": close,
                "Volume": (quote.get("volume") or [0])[i] or 0.0,
            }
        )
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.set_index("Datetime").sort_index()
    return df, result.get("meta") or {}


def fetch_m30(symbol: str) -> tuple[pd.DataFrame, dict[str, Any]]:
    return fetch_intraday(symbol, interval="30m", range_="1d")


def quote_from_meta(meta: dict[str, Any]) -> dict[str, Any]:
    price = meta.get("regularMarketPrice")
    stamp = meta.get("regularMarketTime")
    quote_time = datetime.fromtimestamp(stamp, IST).isoformat() if stamp else None
    return {
        "ltp": float(price) if price is not None else None,
        "quote_time": quote_time,
        "day_high": meta.get("regularMarketDayHigh"),
        "day_low": meta.get("regularMarketDayLow"),
        "prev_close": meta.get("chartPreviousClose") or meta.get("previousClose"),
        "open": meta.get("regularMarketOpen") or meta.get("regularMarketPrice"),
        "delay_seconds": meta.get("exchangeDataDelayedBy"),
    }
