"""Daily metrics ported from Apps Script Code.gs. ATR is a 14-bar SMA of true range."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd


def _finite(value: Any) -> bool:
    try:
        return value is not None and np.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def sma_last(series: pd.Series, window: int, offset_from_end: int = 0) -> float | None:
    end = len(series) - offset_from_end
    if end < window:
        return None
    chunk = series.iloc[end - window : end]
    if chunk.isna().any():
        return None
    return float(chunk.mean())


def ema_last(series: pd.Series, period: int) -> float | None:
    if len(series) < period or series.iloc[:period].isna().any():
        return None
    ema = float(series.iloc[:period].mean())
    k = 2.0 / (period + 1.0)
    for value in series.iloc[period:]:
        if not _finite(value):
            return None
        ema = float(value) * k + ema * (1.0 - k)
    return ema


def true_range(df: pd.DataFrame) -> pd.Series:
    high, low, close = df["High"], df["Low"], df["Close"]
    prev = close.shift(1)
    tr = pd.concat([(high - low), (high - prev).abs(), (low - prev).abs()], axis=1).max(axis=1)
    tr.iloc[0] = float(high.iloc[0] - low.iloc[0])
    return tr


def atr14(df: pd.DataFrame) -> float | None:
    if len(df) < 15:
        return None
    return sma_last(true_range(df), 14)


def adr20_pct(df: pd.DataFrame) -> float | None:
    if len(df) < 20:
        return None
    hl = df["High"] / df["Low"] - 1.0
    mean = sma_last(hl, 20)
    return None if mean is None else mean * 100.0


def compute_metrics(symbol: str, industry: str, df: pd.DataFrame) -> dict[str, Any]:
    df = df.dropna(subset=["Close", "High", "Low"]).copy()
    if df.empty:
        raise ValueError(f"{symbol}: empty history")
    close, high, low, volume = df["Close"], df["High"], df["Low"], df["Volume"].fillna(0.0)
    n = len(df)
    last_c = float(close.iloc[-1])
    last_h = float(high.iloc[-1])
    last_l = float(low.iloc[-1])
    last_v = float(volume.iloc[-1])
    atr = atr14(df)
    adr = adr20_pct(df)
    sma20 = sma_last(close, 20)
    sma50 = sma_last(close, 50)
    sma200 = sma_last(close, 200)
    sma200_20 = sma_last(close, 200, 20)
    avg_vol20 = sma_last(volume, 20)
    avg_to_cr = None
    if n >= 20:
        avg_to_cr = float((close * volume).iloc[-20:].mean()) / 1e7
    rvol20 = (last_v / avg_vol20) if avg_vol20 and avg_vol20 > 0 else None
    ext_50 = ((last_c - sma50) / atr) if sma50 is not None and atr and atr > 0 else None
    ret_1m = ((last_c / float(close.iloc[-22]) - 1.0) * 100.0) if n >= 22 else None
    ret_3m = ((last_c / float(close.iloc[-64]) - 1.0) * 100.0) if n >= 64 else None
    w_len = min(252, n)
    high_52w = float(high.iloc[-w_len:].max())
    low_52w = float(low.iloc[-w_len:].min())
    as_of = df.index[-1]
    date_str = as_of.strftime("%Y-%m-%d") if hasattr(as_of, "strftime") else str(as_of)[:10]
    return {
        "Symbol": symbol,
        "Industry": industry,
        "Date": date_str,
        "Close": last_c,
        "ADR20_pct": adr,
        "ATR14": atr,
        "Ext_50MA_ATR": ext_50,
        "Avg_TO_Cr": avg_to_cr,
        "RVOL20": rvol20,
        "Ret_1M_pct": ret_1m,
        "Ret_3M_pct": ret_3m,
        "Off_52W_High_pct": ((last_c / high_52w - 1.0) * 100.0) if high_52w > 0 else None,
        "Above_20DMA": bool(sma20 is not None and last_c > sma20),
        "Above_50DMA": bool(sma50 is not None and last_c > sma50),
        "Above_200DMA": bool(sma200 is not None and last_c > sma200),
        "Is_52W_NH": bool(n >= 200 and last_h >= high_52w * 0.9999),
        "Is_52W_NL": bool(n >= 200 and last_l <= low_52w * 1.0001),
        "Stage2": bool(
            sma50 is not None
            and sma200 is not None
            and sma200_20 is not None
            and last_c > sma50
            and sma50 > sma200
            and sma200 > sma200_20
        ),
        "SMA50": sma50,
        "SMA200": sma200,
        "SMA10": sma_last(close, 10),
        "SMA20": sma20,
        "AvgVol20": avg_vol20,
        "AvgRupeeVol20": None if avg_to_cr is None else avg_to_cr * 1e7,
        "High52w": high_52w,
        "Low52w": low_52w,
        "history": df,
    }


def pct_rank_last(series: list[float | None], window: int) -> float | None:
    clean = [float(x) for x in series if _finite(x)]
    if len(clean) < window:
        return None
    window_vals = clean[-window:]
    last = window_vals[-1]
    return sum(1 for x in window_vals if x <= last) / window


def rs_rankings(stock: pd.DataFrame, nifty: pd.DataFrame) -> tuple[float | None, float | None]:
    joined = stock[["Close"]].join(nifty[["Close"]], suffixes=("_s", "_n"), how="inner").dropna()
    if len(joined) < 50:
        return None, None
    s = joined["Close_s"].tolist()
    n = joined["Close_n"].tolist()
    rs_line = [a / b for a, b in zip(s, n)]
    sts = pct_rank_last(rs_line, 25)

    def rs_window(k: int) -> list[float | None]:
        out: list[float | None] = []
        for i in range(len(s)):
            if i < k:
                out.append(None)
            else:
                out.append((s[i] / s[i - k] - 1.0) - (n[i] / n[i - k] - 1.0))
        return out

    rs1w = rs_window(5)
    rs1m = rs_window(21)
    p1w = pct_rank_last(rs1w, 25)
    p1m = pct_rank_last(rs1m, 25)
    p1w3 = pct_rank_last(rs1w[:-3], 25)
    if None in (p1w, p1m, p1w3):
        return sts, None
    return sts, 0.6 * p1w + 0.4 * p1m + 0.1 * (p1w - p1w3)


def nifty_up_streak(nifty_close: pd.Series) -> int | None:
    if nifty_close is None or len(nifty_close) < 2:
        return None
    n = 0
    values = nifty_close.tolist()
    for i in range(len(values) - 1, 0, -1):
        if _finite(values[i]) and _finite(values[i - 1]) and values[i] > values[i - 1]:
            n += 1
        else:
            break
    return n


def projected_volume(volume: float, avg_volume: float, minutes_elapsed: float, cfg: dict) -> float | None:
    """Sheet PVol: raw RVOL, and during the session raw * (375 / max(15, m)) * 0.5."""
    if not _finite(volume) or not _finite(avg_volume) or avg_volume <= 0:
        return None
    raw = float(volume) / float(avg_volume)
    rules = cfg["rules"]
    if 1 <= minutes_elapsed <= rules["session_minutes"]:
        return raw * (rules["session_minutes"] / max(rules["pvol_min_elapsed_minutes"], minutes_elapsed)) * rules["pvol_haircut"]
    return raw
