"""Journal computed columns and summary blocks. Inputs stay on the sheet."""

from __future__ import annotations

from datetime import date
from typing import Any

from .queue import _parse_day, trading_days_between


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value or "").strip().replace(",", "").replace("₹", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _cell(row: list[Any], idx: int) -> Any:
    return row[idx] if len(row) > idx else ""


def asset_type(ticker: str, scanner_cats: dict[str, str], focus_screens: dict[str, str]) -> str:
    if not ticker:
        return ""
    cat = scanner_cats.get(ticker, "")
    screen = focus_screens.get(ticker, "")
    upper = ticker.upper()
    if "ETF" in cat or "ETF" in screen or upper.endswith("BEES") or upper.endswith("ETF") or upper in {"MON100", "EQUAL50ADD"}:
        return "ETF"
    return "Stock"


def industry_for(ticker: str, scan_industry: dict[str, str], focus_industry: dict[str, str]) -> str:
    if not ticker:
        return ""
    return scan_industry.get(ticker) or focus_industry.get(ticker) or ""


def journal_computed_row(
    row: list[Any],
    today: date,
    holidays: list[str],
    scanner: dict[str, dict[str, Any]],
    scan_industry: dict[str, str],
    focus_industry: dict[str, str],
    focus_screens: dict[str, str],
) -> dict[str, Any]:
    ticker = str(_cell(row, 2) or "").strip().upper()
    entry = _num(_cell(row, 4))
    stop = _num(_cell(row, 5))
    qty = _num(_cell(row, 7))
    exit_px = _num(_cell(row, 9))
    entry_day = _parse_day(_cell(row, 1))
    exit_day = _parse_day(_cell(row, 8))
    one_r = "" if entry is None or stop is None else entry - stop
    days = ""
    if entry_day:
        end = exit_day or today
        days = max(0, trading_days_between(entry_day, end, holidays) - 1)
    pnl = ""
    if entry is not None and exit_px is not None and qty is not None:
        pnl = round((exit_px - entry) * qty - ((entry + exit_px) * qty * 0.0022 + 15.34), 2)
    realized = ""
    if pnl != "" and one_r not in ("", None) and qty:
        realized = pnl / (one_r * qty) if one_r * qty else 0
    quote = scanner.get(ticker) or {}
    t3 = ""
    if str(_cell(row, 13)).strip() == "Open":
        sma50, atr = quote.get("sma50"), quote.get("atr14")
        if isinstance(sma50, (int, float)) and isinstance(atr, (int, float)):
            t3 = sma50 + 8 * atr
    cats = {sym: str(item.get("category") or "") for sym, item in scanner.items()}
    return {
        "one_r": one_r,
        "days": days,
        "pnl": pnl,
        "realized": realized,
        "t3": t3,
        "asset": asset_type(ticker, cats, focus_screens) if ticker else "",
        "industry": industry_for(ticker, scan_industry, focus_industry),
    }


def _closed(rows: list[list[Any]]) -> list[list[Any]]:
    return [row for row in rows if str(_cell(row, 13)).strip() == "Closed" and str(_cell(row, 2)).strip()]


def _month_key(row: list[Any]) -> str:
    day = _parse_day(_cell(row, 8)) or _parse_day(_cell(row, 1))
    return day.strftime("%Y-%m") if day else ""


def _pf(gross_win: float, gross_loss: float) -> Any:
    if gross_loss == 0:
        return "∞" if gross_win > 0 else "—"
    return gross_win / gross_loss


def month_stats(rows: list[list[Any]], label: str) -> list[Any]:
    picked = []
    for row in _closed(rows):
        if label == "ALL" or _month_key(row) == label:
            picked.append(row)
    n = len(picked)
    if n == 0:
        return [0, 0, 0, "—", 0, "—", "—", "—", "—", "—", "—", "—", "—", 0]
    stocks = sum(1 for row in picked if str(_cell(row, 19)) == "Stock")
    pnls = [_num(_cell(row, 11)) for row in picked]
    rs = [_num(_cell(row, 12)) for row in picked]
    days = [_num(_cell(row, 10)) for row in picked]
    wins = [p for p in pnls if p is not None and p > 0]
    win_r = [r for r in rs if r is not None and r > 0]
    loss_r = [r for r in rs if r is not None and r <= 0]
    win_days = [d for p, d in zip(pnls, days) if p is not None and p > 0 and d is not None]
    loss_days = [d for p, d in zip(pnls, days) if p is not None and p <= 0 and d is not None]
    gw = sum(wins)
    gl = abs(sum(p for p in pnls if p is not None and p <= 0))
    gw_r = sum(win_r)
    gl_r = abs(sum(loss_r))
    streak = best = 0
    for p in pnls:
        if p is not None and p <= 0:
            streak += 1
            best = max(best, streak)
        else:
            streak = 0
    net = sum(p for p in pnls if p is not None)
    return [
        n,
        stocks,
        n - stocks,
        len(wins) / n,
        net,
        max(win_r) if win_r else "—",
        min(loss_r) if loss_r else "—",
        (sum(win_days) / len(win_days)) if win_days else "—",
        (sum(loss_days) / len(loss_days)) if loss_days else "—",
        _pf(gw, gl),
        _pf(gw_r, gl_r),
        (sum(r for r in rs if r is not None) / n),
        net / n,
        best,
    ]


def grade_stats(rows: list[list[Any]], grade: str | None) -> list[Any]:
    closed = _closed(rows)
    if grade == "A+B":
        picked = [row for row in closed if str(_cell(row, 18)).strip() in {"A", "B"}]
    elif grade:
        picked = [row for row in closed if str(_cell(row, 18)).strip() == grade]
    else:
        picked = closed
    n = len(picked)
    wins = sum(1 for row in picked if (_num(_cell(row, 11)) or 0) > 0)
    if n == 0:
        return [0, 0, "—", "—", 0]
    avg_r = sum(_num(_cell(row, 12)) or 0 for row in picked) / n
    pnl = sum(_num(_cell(row, 11)) or 0 for row in picked)
    return [n, wins, wins / n, avg_r, pnl]


def rs_ranks(symbols: list[Any], scores: list[Any]) -> list[Any]:
    numeric = []
    for symbol, score in zip(symbols, scores):
        value = _num(score)
        numeric.append(value if str(symbol or "").strip() and value is not None else None)
    ranks = []
    for value in numeric:
        if value is None:
            ranks.append("")
        else:
            ranks.append(1 + sum(1 for other in numeric if other is not None and other > value))
    return ranks
