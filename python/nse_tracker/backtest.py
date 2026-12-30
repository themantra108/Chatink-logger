"""On-demand Nifty 500 backtest sweep. Daily-bar approximation, net of Zerodha CNC charges."""

from __future__ import annotations

import csv
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

from .charges import net_pnl
from .indicators import atr14, compute_metrics, sma_last
from .universe import load_universe
from .yahoo import fetch_daily

ROOT = Path(__file__).resolve().parents[2]
REPORT_DIR = ROOT / "docs" / "backtests"


def _r_multiple(entry: float, stop: float, price: float) -> float | None:
    risk = entry - stop
    if risk <= 0:
        return None
    return (price - entry) / risk


def simulate_symbol(
    df: pd.DataFrame,
    nifty: pd.DataFrame,
    cfg: dict,
    stall_days: int,
    stall_r: float,
    gap_caution: float,
    nifty_ext_cap: float,
    start: str = "2021-01-01",
) -> list[dict[str, Any]]:
    trades: list[dict[str, Any]] = []
    if df is None or nifty is None or len(df) < 220 or len(nifty) < 60:
        return trades
    df = df[df.index >= pd.Timestamp(start)].copy()
    nifty = nifty.copy()
    position = None
    dates = list(df.index)
    for i in range(200, len(dates) - 1):
        day = dates[i]
        hist = df.loc[:day]
        n_hist = nifty.loc[:day]
        if len(n_hist) < 60:
            continue
        metrics = compute_metrics("X", "", hist)
        n_close = n_hist["Close"]
        n_sma50 = sma_last(n_close, 50)
        n_atr = atr14(n_hist)
        n_ext = ((float(n_close.iloc[-1]) - n_sma50) / n_atr) if n_sma50 and n_atr else None
        gap = None
        if day in nifty.index:
            loc = nifty.index.get_loc(day)
            if isinstance(loc, int) and loc > 0:
                prev_c = float(nifty["Close"].iloc[loc - 1])
                opn = float(nifty["Open"].iloc[loc]) if "Open" in nifty else prev_c
                if prev_c:
                    gap = opn / prev_c - 1.0

        if position:
            held = i - position["entry_i"]
            price = float(hist["Close"].iloc[-1])
            r_now = _r_multiple(position["entry"], position["stop"], price)
            exit_reason = None
            if float(hist["Low"].iloc[-1]) <= position["stop"]:
                price = position["stop"]
                exit_reason = "stop"
            elif held >= stall_days and r_now is not None and r_now < stall_r:
                exit_reason = "stall"
            elif held >= 20:
                exit_reason = "time"
            if exit_reason:
                buy_val = position["entry"] * position["qty"]
                sell_val = price * position["qty"]
                pnl = net_pnl(buy_val, sell_val, cfg)
                trades.append(
                    {
                        **position,
                        "exit_date": str(day.date()),
                        "exit": price,
                        "held_days": held,
                        "exit_reason": exit_reason,
                        "net_pnl": pnl,
                        "r": _r_multiple(position["entry"], position["stop"], price),
                    }
                )
                position = None
            continue

        dispatch = cfg["dispatch"]["Equity|Selective"]
        if not metrics.get("Stage2"):
            continue
        if metrics.get("ADR20_pct") is None or metrics["ADR20_pct"] < dispatch["min_adr20_pct"]:
            continue
        if metrics.get("Avg_TO_Cr") is None or metrics["Avg_TO_Cr"] < dispatch["min_liq_cr"]:
            continue
        ext = metrics.get("Ext_50MA_ATR")
        if ext is None or ext < 0 or ext > dispatch["max_ext_50ma_atr"]:
            continue
        if n_ext is not None and n_ext > nifty_ext_cap:
            continue
        if gap is not None and gap > gap_caution:
            continue
        entry = float(hist["Close"].iloc[-1])
        atr = metrics.get("ATR14") or 0
        stop = entry - cfg["rules"]["lod_cap_atr"] * atr
        if stop <= 0 or entry <= stop:
            continue
        risk_inr = cfg["rules"]["capital_inr"] * cfg["rules"]["risk_pct"]["Selective"]
        qty = int(risk_inr / (entry - stop))
        max_qty = int((cfg["rules"]["capital_inr"] * cfg["rules"]["max_single_pos_pct"]) / entry)
        qty = max(0, min(qty, max_qty))
        if qty < 1:
            continue
        position = {
            "entry_date": str(day.date()),
            "entry_i": i,
            "entry": entry,
            "stop": stop,
            "qty": qty,
        }
    return trades


def sweep(
    histories: dict[str, pd.DataFrame],
    nifty: pd.DataFrame,
    cfg: dict,
) -> list[dict[str, Any]]:
    stall_days = cfg["rules"]["stall_min_days"]
    stall_r = cfg["rules"]["stall_max_r"]
    gap = cfg["rules"]["nifty_gap_caution"]
    caps = [4.0, 6.0, 7.0]
    stall_opts = [(stall_days, stall_r), (3, 0.5), (4, 0.5), (3, 0.25)]
    gap_opts = [gap, 0.015, 0.02]
    # Unique combinations around the live defaults.
    combos = []
    seen = set()
    for sd, sr in stall_opts:
        for g in gap_opts:
            for cap in caps:
                key = (sd, sr, g, cap)
                if key not in seen:
                    seen.add(key)
                    combos.append(key)

    rows = []
    for sd, sr, g, cap in combos:
        all_trades = []
        for sym, df in histories.items():
            all_trades.extend(
                simulate_symbol(df, nifty, cfg, stall_days=sd, stall_r=sr, gap_caution=g, nifty_ext_cap=cap)
            )
        n = len(all_trades)
        wins = [t for t in all_trades if (t.get("net_pnl") or 0) > 0]
        net = sum(t.get("net_pnl") or 0 for t in all_trades)
        avg_r = (sum(t["r"] for t in all_trades if t.get("r") is not None) / n) if n else 0.0
        rows.append(
            {
                "stall_days": sd,
                "stall_r": sr,
                "gap_caution": g,
                "nifty_ext_cap": cap,
                "trades": n,
                "wins": len(wins),
                "win_rate": (len(wins) / n) if n else 0.0,
                "net_pnl": round(net, 2),
                "avg_r": round(avg_r, 3),
                "live_default": sd == stall_days and sr == stall_r and abs(g - gap) < 1e-12 and cap == 4.0,
            }
        )
    return rows


def write_reports(rows: list[dict[str, Any]], meta: dict[str, Any], out_dir: Path | None = None) -> dict[str, str]:
    out = out_dir or REPORT_DIR
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d")
    csv_path = out / f"sweep_{stamp}.csv"
    md_path = out / f"sweep_{stamp}.md"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()) if rows else ["stall_days"])
        writer.writeheader()
        writer.writerows(rows)
    lines = [
        f"# Nifty 500 backtest sweep ({stamp})",
        "",
        "Daily-bar approximation of the Jeff Sun NSE rules, net of Zerodha CNC charges.",
        "This is research output. It does not change live thresholds.",
        "",
        f"- Universe: {meta.get('universe')}",
        f"- Range: {meta.get('start')} to {meta.get('end')}",
        f"- Symbols with history: {meta.get('symbols')}",
        "- Charges: CNC brokerage ₹0, STT 0.1% each side, DP ₹15.34 per sell day, plus exchange/SEBI/stamp/GST.",
        "",
        "| Stall days | Stall R | Gap caution | Nifty ext cap | Trades | Win rate | Net P&L | Avg R | Live default |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(
            f"| {r['stall_days']} | {r['stall_r']} | {r['gap_caution']:.3%} | {r['nifty_ext_cap']:.1f}x | "
            f"{r['trades']} | {r['win_rate']:.1%} | {r['net_pnl']} | {r['avg_r']} | {'YES' if r['live_default'] else ''} |"
        )
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    latest = out / "LATEST.md"
    latest.write_text(md_path.read_text(encoding="utf-8"), encoding="utf-8")
    return {"csv": str(csv_path), "md": str(md_path), "latest": str(latest)}


def run_backtest(
    cfg: dict,
    fetcher: Callable[[str], pd.DataFrame] | None = None,
    universe: list[tuple[str, str]] | None = None,
    start: str = "2021-01-01",
    max_symbols: int | None = None,
    write_csv: bool = True,
) -> dict[str, Any]:
    fetch = fetcher or (lambda s: fetch_daily(s, "10y"))
    if universe is None:
        universe, source = load_universe(prefer_nse=True)
    else:
        source = "provided universe"
    if max_symbols:
        universe = universe[:max_symbols]
    nifty = fetch("^NSEI")
    histories = {}
    failed = []
    for sym, _industry in universe:
        try:
            histories[sym] = fetch(sym)
        except Exception as exc:
            failed.append([sym, str(exc)[:80]])
    rows = sweep(histories, nifty, cfg)
    paths = {}
    if write_csv:
        paths = write_reports(
            rows,
            {
                "universe": source,
                "start": start,
                "end": str(nifty.index[-1].date()) if len(nifty) else "",
                "symbols": len(histories),
            },
        )
    return {"rows": rows, "failed": failed, "reports": paths, "symbols": len(histories)}
