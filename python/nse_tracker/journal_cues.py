"""Journal exit cues. Values stay on the private sheet and are never written to data/."""

from __future__ import annotations

from datetime import date
from typing import Any

from .calendar import is_trading_day
from .queue import _parse_day


def trading_days_held(entry: date, today: date, holidays: list[str]) -> int:
    if today < entry:
        return 0
    count = 0
    cursor = entry
    from datetime import timedelta

    while cursor <= today:
        if is_trading_day(cursor, holidays):
            count += 1
        cursor += timedelta(days=1)
    return max(0, count - 1)


def cue_for_row(row: list[Any], quote: dict[str, Any], today: date, holidays: list[str], cfg: dict[str, Any]) -> dict[str, Any]:
    status = str(row[13]).strip().upper() if len(row) > 13 else ""
    ticker = str(row[2]).strip().upper() if len(row) > 2 else ""
    if not ticker or status != "OPEN":
        return {"cue": "", "t3": "", "trail": "", "stall": ""}
    entry = _num(row[4] if len(row) > 4 else None)
    stop = _num(row[5] if len(row) > 5 else None)
    entry_day = _parse_day(row[1] if len(row) > 1 else None)
    days = trading_days_held(entry_day, today, holidays) if entry_day else _int(row[10] if len(row) > 10 else 0)
    ltp = quote.get("ltp")
    trail = quote.get("sma10")
    prev = quote.get("prev_close")
    sma50 = quote.get("sma50")
    atr = quote.get("atr14")
    t3 = (sma50 + 8 * atr) if isinstance(sma50, (int, float)) and isinstance(atr, (int, float)) else ""
    cue = ""
    if isinstance(prev, (int, float)) and isinstance(trail, (int, float)) and prev < trail:
        cue = "EXIT — <10-DMA BREACH!"
    elif days <= 0:
        cue = "Day-0: cut 50% if LoD breached"
    elif days <= 2:
        cue = "T+1/T+2: trim 1/3 at +2R"
    elif days == 3:
        cue = "T+3: cut 1/3 if flat; move stop to BE"
    else:
        cue = "T+4+ Durable: Trail 10-DMA / Add on Strength"
    stall = ""
    risk = (entry - stop) if isinstance(entry, (int, float)) and isinstance(stop, (int, float)) else None
    if risk and risk > 0 and isinstance(ltp, (int, float)):
        gained = (ltp - entry) / risk
        if days >= cfg["rules"]["stall_min_days"] and gained < cfg["rules"]["stall_max_r"]:
            stall = "Consider early trim — stalled"
    return {
        "cue": cue,
        "t3": t3,
        "trail": trail if isinstance(trail, (int, float)) else "",
        "stall": stall,
        "ltp": ltp if isinstance(ltp, (int, float)) else "",
    }


def journal_columns(rows: list[list[Any]], quotes: dict[str, dict[str, Any]], today: date, holidays: list[str], cfg: dict[str, Any]) -> dict[str, list[list[Any]]]:
    cue, t3, trail, stall = [], [], [], []
    for i in range(30):
        row = rows[i] if i < len(rows) else []
        ticker = str(row[2]).strip().upper() if len(row) > 2 else ""
        built = cue_for_row(row, quotes.get(ticker) or {}, today, holidays, cfg)
        cue.append([built["cue"]])
        t3.append([built["t3"]])
        trail.append([built["trail"]])
        stall.append([built["stall"]])
    return {"cue": cue, "t3": t3, "trail": trail, "stall": stall}


def _num(value: Any) -> float | None:
    try:
        if value in ("", None):
            return None
        return float(str(value).replace(",", ""))
    except (TypeError, ValueError):
        return None


def _int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0
