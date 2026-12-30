"""Live-window compute: scanner metrics, PVol, day high/low, M30 ORH, Nifty context."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

import pandas as pd

from .calendar import IST, in_trading_hours, minutes_since_open, now_ist
from .fetch_cache import cached_daily_fetcher, load_eod_bars, load_eod_cache, map_symbols, polite_call
from .indicators import atr14, compute_metrics, projected_volume, sma_last
from .yahoo import fetch_intraday, fetch_m30, quote_from_meta


def _m30_orh(bars: pd.DataFrame, day: str) -> dict[str, Any]:
    if bars is None or bars.empty:
        return {"ok": False, "error": "no 30m bars"}
    target = None
    later = False
    for ts, row in bars.iterrows():
        local = ts.tz_convert(IST) if ts.tzinfo else ts.tz_localize(IST)
        if local.strftime("%Y-%m-%d") == day and local.strftime("%H:%M") == "09:15":
            target = row
        if local.strftime("%Y-%m-%d") == day and local.strftime("%H:%M") >= "09:45":
            later = True
    if target is None:
        return {"ok": False, "error": "09:15 bar not present"}
    if not later:
        return {"ok": False, "error": "09:15 bar not yet confirmed by a later bar"}
    high, low, close, vol = target.High, target.Low, target.Close, target.Volume
    if any(pd.isna(x) for x in (high, low, close, vol)) or float(high) < float(low) or float(low) <= 0:
        return {"ok": False, "error": "invalid 09:15 OHLCV"}
    return {
        "ok": True,
        "m30_orh": float(high),
        "m30_orl": float(low),
        "m30_close": float(close),
        "m30_volume": float(vol),
    }


def _scanner_tier(metrics: dict, category: str, cfg: dict) -> str:
    regime = cfg["rules"]["active_regime"]
    if "ETF" in category:
        key = f"ETF|{regime}"
    elif "MegaCap" in category:
        key = f"MegaCap|{regime}"
    else:
        key = f"Equity|{regime}"
    dispatch = cfg["dispatch"][key]
    if not metrics.get("Stage2"):
        return "AVOID"
    if metrics.get("Avg_TO_Cr") is not None and metrics["Avg_TO_Cr"] < dispatch["min_liq_cr"]:
        return "LOW LIQ"
    if metrics.get("ADR20_pct") is not None and metrics["ADR20_pct"] < dispatch["min_adr20_pct"]:
        return "LOW ADR"
    ext = metrics.get("Ext_50MA_ATR")
    if ext is not None and ext > 5.5:
        return "AUTO-PASS"
    if ext is not None and ext > dispatch["max_ext_50ma_atr"]:
        return "STALK"
    return "FOCUS READY"


def build_live_payload(
    cfg: dict,
    symbols: list[str],
    categories: dict[str, str] | None = None,
    daily_fetcher: Callable[[str], pd.DataFrame] | None = None,
    quote_fetcher: Callable[[str], tuple[pd.DataFrame, dict]] | None = None,
    m30_fetcher: Callable[[str], tuple[pd.DataFrame, dict]] | None = None,
    now: datetime | None = None,
    holidays: list[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    current = now_ist(now)
    holidays = holidays if holidays is not None else list(cfg["holidays"])
    if not force and not in_trading_hours(cfg, holidays, current):
        return {
            "job": "live",
            "version": cfg["version"],
            "status": "SKIPPED",
            "reason": "Outside NSE trading hours or holiday/weekend",
            "run_ist": current.strftime("%Y-%m-%d %H:%M") + " IST",
            "delay_label": cfg["live"]["delay_label"],
        }

    if daily_fetcher is None:
        cached = cached_daily_fetcher(load_eod_bars(), load_eod_cache())

        def daily_fetcher(symbol: str, _fetch=cached):
            return polite_call(_fetch, symbol)

    if quote_fetcher is None:
        def quote_fetcher(symbol: str):
            return polite_call(fetch_intraday, symbol, "5m", "1d")

    if m30_fetcher is None:
        def m30_fetcher(symbol: str):
            return polite_call(fetch_m30, symbol)
    categories = categories or {}
    elapsed = minutes_since_open(cfg, current)
    day = current.strftime("%Y-%m-%d")

    scanner = []
    quotes = []
    failed = []
    prefetched: dict[str, pd.DataFrame | Exception] = {}
    if quote_fetcher is not None and m30_fetcher is not None:
        def _daily_one(sym: str):
            try:
                return daily_fetcher(sym)
            except Exception as exc:
                return exc
        prefetched = map_symbols(["^NSEI", *symbols], _daily_one)

    nifty_daily = None
    try:
        cached_nifty = prefetched.get("^NSEI")
        if isinstance(cached_nifty, Exception):
            raise cached_nifty
        nifty_daily = cached_nifty if cached_nifty is not None else daily_fetcher("^NSEI")
    except Exception as exc:
        failed.append(["^NSEI", str(exc)[:80]])

    niftybees_ret = None
    for sym in symbols:
        try:
            cached_daily = prefetched.get(sym)
            if isinstance(cached_daily, Exception):
                raise cached_daily
            daily = cached_daily if cached_daily is not None else daily_fetcher(sym)
            metrics = compute_metrics(sym, "", daily)
            bars, meta = quote_fetcher(sym)
            quote = quote_from_meta(meta)
            ltp = quote["ltp"] if quote["ltp"] is not None else float(daily["Close"].iloc[-1])
            day_high = quote["day_high"]
            day_low = quote["day_low"]
            volume = None
            if bars is not None and not bars.empty:
                day_high = float(bars["High"].max()) if day_high is None else float(day_high)
                day_low = float(bars["Low"].min()) if day_low is None else float(day_low)
                volume = float(bars["Volume"].sum())
                if quote["ltp"] is None:
                    ltp = float(bars["Close"].iloc[-1])
            avg_vol = metrics.get("AvgVol20")
            pvol = projected_volume(volume or 0.0, avg_vol or 0.0, elapsed, cfg) if volume is not None else None
            m30 = {"ok": False, "error": "not fetched"}
            try:
                m30_bars, _ = m30_fetcher(sym)
                m30 = _m30_orh(m30_bars, day)
            except Exception as exc:
                m30 = {"ok": False, "error": str(exc)[:80]}
            category = categories.get(sym, "")
            # Live LTP replaces the daily close for extension / 1M / 52w displays.
            live_metrics = dict(metrics)
            live_metrics["Close"] = ltp
            if live_metrics.get("SMA50") and live_metrics.get("ATR14"):
                live_metrics["Ext_50MA_ATR"] = (ltp - live_metrics["SMA50"]) / live_metrics["ATR14"]
            if len(daily) >= 22:
                live_metrics["Ret_1M_pct"] = (ltp / float(daily["Close"].iloc[-22]) - 1.0) * 100.0
            if live_metrics.get("High52w"):
                live_metrics["Off_52W_High_pct"] = (ltp / live_metrics["High52w"] - 1.0) * 100.0
            avg_rupee_cr = None
            if avg_vol and ltp:
                avg_rupee_cr = (avg_vol * ltp) / 1e7
            live_metrics["Avg_TO_Cr"] = avg_rupee_cr
            tier = _scanner_tier(live_metrics, category, cfg)
            vars_ = None
            if live_metrics.get("Ret_1M_pct") is not None and live_metrics.get("ADR20_pct"):
                vars_ = live_metrics["Ret_1M_pct"] / live_metrics["ADR20_pct"]
            row = {
                "symbol": sym,
                "category": category,
                "tier": tier,
                "stage2": "YES" if live_metrics.get("Stage2") else "NO",
                "ext_50": live_metrics.get("Ext_50MA_ATR"),
                "adr20_pct": live_metrics.get("ADR20_pct"),
                "ret_1m_pct": live_metrics.get("Ret_1M_pct"),
                "off_52w_pct": live_metrics.get("Off_52W_High_pct"),
                "ltp": ltp,
                "avg_rupee_cr": avg_rupee_cr,
                "sma50": live_metrics.get("SMA50"),
                "sma10": sma_last(daily["Close"], 10),
                "sma200": live_metrics.get("SMA200"),
                "prev_close": float(daily["Close"].iloc[-2]) if len(daily) >= 2 else None,
                "above_50": bool(live_metrics.get("Above_50DMA")),
                "above_200": bool(live_metrics.get("Above_200DMA")),
                "rising_200": bool(
                    live_metrics.get("SMA200") is not None
                    and sma_last(daily["Close"], 200, 20) is not None
                    and live_metrics["SMA200"] > sma_last(daily["Close"], 200, 20)
                ),
                "atr14": live_metrics.get("ATR14"),
                "vars": vars_,
                "day_high": day_high,
                "day_low": day_low,
                "volume": volume,
                "pvol": pvol,
                "quote_time": quote.get("quote_time"),
                "m30": m30,
            }
            scanner.append(row)
            quotes.append(row)
            if sym == "NIFTYBEES" and live_metrics.get("Ret_1M_pct") is not None:
                niftybees_ret = live_metrics["Ret_1M_pct"]
        except Exception as exc:
            failed.append([sym, str(exc)[:80]])

    if niftybees_ret is not None:
        for row in scanner:
            if row.get("vars") is None or row.get("atr14") in (None, 0) or not row.get("ltp"):
                row["vars_vs_nifty"] = None
                continue
            # Sheet N: ROUND((sr/(sa/sp)) - (nr/(na/np)), 2) with 1M return and ATR as vol proxy.
            sr = (row.get("ret_1m_pct") or 0) / 100.0
            nr = niftybees_ret / 100.0
            sa = row["atr14"]
            sp = row["ltp"]
            nifty_row = next((r for r in scanner if r["symbol"] == "NIFTYBEES"), None)
            if not nifty_row or not nifty_row.get("atr14") or not nifty_row.get("ltp"):
                row["vars_vs_nifty"] = None
                continue
            na, np_ = nifty_row["atr14"], nifty_row["ltp"]
            row["vars_vs_nifty"] = round((sr / (sa / sp)) - (nr / (na / np_)), 2)

    nifty = {}
    if nifty_daily is not None and len(nifty_daily):
        close = nifty_daily["Close"]
        nifty = {
            "ltp": float(close.iloc[-1]),
            "sma10": sma_last(close, 10),
            "sma20": sma_last(close, 20),
            "sma50": sma_last(close, 50),
            "atr14": atr14(nifty_daily),
            "prev_close": float(close.iloc[-2]) if len(close) >= 2 else None,
            "open": float(nifty_daily["Open"].iloc[-1]) if "Open" in nifty_daily else None,
        }
        if nifty["sma50"] and nifty["atr14"]:
            nifty["ext_atr"] = (nifty["ltp"] - nifty["sma50"]) / nifty["atr14"]
        if nifty.get("open") and nifty.get("prev_close"):
            nifty["gap_pct"] = nifty["open"] / nifty["prev_close"] - 1.0
        try:
            bars, meta = quote_fetcher("^NSEI")
            q = quote_from_meta(meta)
            if q["ltp"] is not None:
                nifty["ltp"] = q["ltp"]
                if nifty.get("sma50") and nifty.get("atr14"):
                    nifty["ext_atr"] = (nifty["ltp"] - nifty["sma50"]) / nifty["atr14"]
            if q.get("open"):
                nifty["open"] = float(q["open"])
            if q.get("prev_close"):
                nifty["prev_close"] = float(q["prev_close"])
            if nifty.get("open") and nifty.get("prev_close"):
                nifty["gap_pct"] = nifty["open"] / nifty["prev_close"] - 1.0
        except Exception as exc:
            failed.append(["^NSEI-quote", str(exc)[:80]])

    status = "OK" if scanner and not failed else ("PARTIAL" if scanner else "FAILED")
    return {
        "job": "live",
        "version": cfg["version"],
        "status": status,
        "run_ist": current.strftime("%Y-%m-%d %H:%M") + " IST",
        "delay_label": cfg["live"]["delay_label"],
        "minutes_since_open": elapsed,
        "scanner": scanner,
        "nifty": nifty,
        "failed": failed,
        "pause_new_risk": bool(
            nifty.get("ext_atr") is not None and nifty["ext_atr"] > cfg["rules"]["nifty_extension_pause_atr"]
        ),
        "gap_caution": bool(nifty.get("gap_pct") is not None and nifty["gap_pct"] > cfg["rules"]["nifty_gap_caution"]),
    }
