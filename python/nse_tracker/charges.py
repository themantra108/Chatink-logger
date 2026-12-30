"""Zerodha CNC cash charges used by the backtest. Brokerage on equity delivery is ₹0."""

from __future__ import annotations


def cnc_charges(buy_value: float, sell_value: float, cfg: dict, sell_days: int = 1) -> float:
    ch = cfg["charges"]
    brokerage = ch["brokerage_cnc_inr"] * 2
    stt = buy_value * ch["stt_buy_pct"] + sell_value * ch["stt_sell_pct"]
    exchange = (buy_value + sell_value) * ch["exchange_txn_pct"]
    sebi = (buy_value + sell_value) * ch["sebi_pct"]
    stamp = buy_value * ch["stamp_buy_pct"]
    gst = (brokerage + exchange + sebi) * ch["gst_pct"]
    dp = ch["dp_charge_per_sell_day_inr"] * max(1, sell_days)
    return brokerage + stt + exchange + sebi + stamp + gst + dp


def net_pnl(buy_value: float, sell_value: float, cfg: dict, sell_days: int = 1) -> float:
    return sell_value - buy_value - cnc_charges(buy_value, sell_value, cfg, sell_days=sell_days)
