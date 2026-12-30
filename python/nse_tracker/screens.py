"""Jeff Sun screen flags R84 / R90 / R95 / R85, ported from Code.gs."""

from __future__ import annotations

import pandas as pd

from .indicators import adr20_pct, ema_last, sma_last


def _num(value) -> bool:
    try:
        return value is not None and pd.notna(value)
    except TypeError:
        return False


def compute_screens(df: pd.DataFrame) -> dict[str, str]:
    if len(df) < 2:
        return {"r84": "", "r90": "", "r95": "", "r85": ""}
    c, v = df["Close"], df["Volume"].fillna(0.0)
    low = df["Low"]
    n = len(df)
    last_c = float(c.iloc[-1])
    last_v = float(v.iloc[-1])
    ema5 = ema_last(c, 5)
    sma10 = sma_last(c, 10)
    sma20 = sma_last(c, 20)
    adr20 = adr20_pct(df)
    avg_vol60 = sma_last(v, 60)
    ret1w = ((last_c / float(c.iloc[-6]) - 1.0) * 100.0) if n >= 6 and float(c.iloc[-6]) > 0 else None
    ret6m = ((last_c / float(c.iloc[-127]) - 1.0) * 100.0) if n >= 127 and float(c.iloc[-127]) > 0 else None
    ema5_dist = ((last_c - ema5) / last_c) if ema5 is not None and last_c > 0 else None
    w_len = min(252, n)
    low_52w = float(low.iloc[-w_len:].min())
    above_52w_low_50 = low_52w > 0 and last_c >= low_52w * 1.5

    r84 = bool(
        ema5_dist is not None
        and 0 <= ema5_dist <= 0.05
        and sma10 is not None
        and sma20 is not None
        and sma10 > sma20
        and ret1w is not None
        and ret1w < 5.0
        and adr20 is not None
        and adr20 > 3.5
    )
    r90 = bool(
        above_52w_low_50
        and avg_vol60 is not None
        and avg_vol60 > 300000
        and last_v > 100000
        and ema5_dist is not None
        and 0 <= ema5_dist <= 0.03
        and sma10 is not None
        and sma20 is not None
        and sma10 > sma20
        and ret1w is not None
        and ret1w < 5.0
        and adr20 is not None
        and adr20 > 3.5
    )

    patterns: list[str] = []
    harami = False
    prev = df.iloc[-2]
    curr = df.iloc[-1]
    vals = [prev.Open, prev.High, prev.Low, prev.Close, curr.Open, curr.High, curr.Low, curr.Close]
    if all(_num(x) for x in vals):
        p_o, p_h, p_l, p_c = map(float, (prev.Open, prev.High, prev.Low, prev.Close))
        c_o, c_h, c_l, c_c = map(float, (curr.Open, curr.High, curr.Low, curr.Close))
        p_range, c_range = p_h - p_l, c_h - c_l
        p_body, c_body = abs(p_c - p_o), abs(c_c - c_o)
        c_upper = c_h - max(c_o, c_c)
        c_lower = min(c_o, c_c) - c_l
        prev_red, curr_green = p_c < p_o, c_c > c_o
        if c_range > 0:
            if prev_red and curr_green and c_o <= p_c and c_c >= p_o and c_body > p_body:
                patterns.append("Bullish Engulfing")
            if prev_red and curr_green and c_o >= p_c and c_c <= p_o and c_h <= p_h and c_l >= p_l:
                harami = True
                patterns.append("Bullish Harami")
            if c_body <= 0.1 * c_range:
                patterns.append("Doji")
            if (
                c_body > 0
                and c_lower >= 2.0 * c_body
                and c_upper <= 0.15 * c_range
                and (min(c_o, c_c) - c_l) / c_range >= 0.6
                and c_l <= p_l
            ):
                patterns.append("Hammer")
            if (
                c_body > 0
                and c_upper >= 2.0 * c_body
                and c_lower <= 0.15 * c_range
                and (c_h - max(c_o, c_c)) / c_range >= 0.6
                and c_l <= p_l
            ):
                patterns.append("Inverted Hammer")
            if (
                p_range > 0
                and prev_red
                and curr_green
                and (p_h - p_o) <= 0.05 * p_range
                and (p_c - p_l) <= 0.05 * p_range
                and (c_h - c_c) <= 0.05 * c_range
                and (c_o - c_l) <= 0.05 * c_range
                and c_o > p_o
            ):
                patterns.append("Kicking Bullish")
            if c_lower >= 0.66 * c_range and c_lower >= 2.0 * c_body and "Hammer" not in patterns:
                patterns.append("Long Lower Shadow")

    r95 = bool(
        above_52w_low_50
        and ret6m is not None
        and ret6m >= 60.0
        and avg_vol60 is not None
        and avg_vol60 > 500000
        and last_v > 100000
        and adr20 is not None
        and adr20 > 3.0
        and harami
    )
    return {
        "r84": "YES" if r84 else "",
        "r90": "YES" if r90 else "",
        "r95": "YES" if r95 else "",
        "r85": ", ".join(patterns),
    }
