"""9:45 queue computed in Python for TODAY A32:O46. Same gates as the retired sheet formulas."""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any

from .calendar import is_trading_day, now_ist
from .layout import QUEUE_HEADERS


def _floor(value: float) -> int:
    return int(math.floor(value))


def _parse_day(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%d/%m/%y"):
        try:
            return datetime.strptime(text[:10], fmt).date()
        except ValueError:
            continue
    return None


def trading_days_between(start: date, end: date, holidays: list[str]) -> int:
    if end < start:
        return 0
    count = 0
    cursor = start
    from datetime import timedelta

    while cursor <= end:
        if is_trading_day(cursor, holidays):
            count += 1
        cursor += timedelta(days=1)
    return count


def earnings_ok(item: dict[str, Any], today: date, holidays: list[str]) -> tuple[bool, str]:
    text = str(item.get("earnings") or "").strip()
    upper = text.upper()
    checked = _parse_day(item.get("earnings_checked"))
    earn_day = _parse_day(text)
    if upper == "NONE IN 10D":
        if checked and checked <= today and trading_days_between(checked, today, holidays) <= 5:
            return True, ""
        return False, "BLOCK — EARNINGS DATE"
    if earn_day and (earn_day < today or earn_day > today.fromordinal(today.toordinal() + 10)):
        return True, ""
    if earn_day:
        return False, "WARN — EARNINGS"
    return False, "BLOCK — EARNINGS DATE"


def macro_blocks(events: list[list[Any]], today: date, holidays: list[str]) -> bool:
    from .calendar import next_trading_day

    nxt = next_trading_day(today, holidays)
    for row in events or []:
        if not row:
            continue
        day = _parse_day(row[0])
        market = str(row[2]).strip().upper() if len(row) > 2 else ""
        if day is None:
            continue
        if market == "IN" and day in {today, nxt}:
            return True
        if market == "US":
            session = day if is_trading_day(day, holidays) else day
            # US release is after the NSE close; the block applies to the NSE session on that date,
            # or the prior session when the US date is not an NSE trading day.
            if not is_trading_day(day, holidays):
                cursor = day
                from datetime import timedelta

                while not is_trading_day(cursor, holidays):
                    cursor -= timedelta(days=1)
                session = cursor
            if session == today:
                return True
    return False


def death_cross_text(sma10: float | None, sma20: float | None, channel: str) -> str:
    if sma10 is None or sma20 is None:
        return "DATA_MISSING — CHECK NIFTY FEED"
    if sma10 < sma20 and str(channel).upper() == "YES":
        return "STAND ASIDE — DEATH CROSS"
    return "CLEAR"


def queue_symbols(focus: list[dict[str, Any]], scanner: list[dict[str, Any]], cfg: dict[str, Any]) -> list[str]:
    names = [item["symbol"] for item in focus]
    regime = cfg["rules"]["active_regime"]
    equity_cap = cfg["dispatch"].get(f"Equity|{regime}", {}).get("max_ext_50ma_atr")
    for row in scanner:
        cat = str(row.get("category") or "")
        if "ETF" not in cat or row.get("tier") != "FOCUS READY":
            continue
        if row.get("symbol") in names:
            continue
        ext = row.get("ext_50")
        if equity_cap is not None and isinstance(ext, (int, float)) and ext > equity_cap:
            continue
        names.append(row["symbol"])
    return names[:15]


def build_queue_row(
    symbol: str,
    quote: dict[str, Any] | None,
    focus_item: dict[str, Any] | None,
    cfg: dict[str, Any],
    context: dict[str, Any],
) -> list[Any]:
    run_ist = context.get("run_ist") or ""
    blank = ["", "", "", "", "", "", "", "", "", "", "", "", "", "", run_ist]
    if not quote:
        blank[0] = symbol
        blank[1] = "NOT IN SCANNER"
        return blank
    category = str(quote.get("category") or "")
    is_etf = "ETF" in category
    tier = quote.get("tier") or ""
    m30 = quote.get("m30") or {}
    trigger = m30.get("m30_orh") if m30.get("ok") else None
    proxy = trigger is None
    if trigger is None:
        trigger = quote.get("day_high")
    lod = quote.get("day_low")
    atr = quote.get("atr14")
    ltp = quote.get("ltp")
    lod_cap = cfg["rules"]["lod_cap_atr"]
    max_entry = (lod + lod_cap * atr) if isinstance(lod, (int, float)) and isinstance(atr, (int, float)) else None
    lod_pct = ((trigger - lod) / atr) if isinstance(trigger, (int, float)) and isinstance(lod, (int, float)) and atr else None
    one_r = context.get("one_r")
    max_pos = context.get("max_pos_inr")
    qty = ""
    s1 = s2 = t1 = gtt = ""
    if isinstance(trigger, (int, float)) and isinstance(lod, (int, float)) and trigger > lod and one_r and max_pos:
        risk = trigger - lod
        qty = min(_floor(one_r / risk), _floor(max_pos / trigger))
        s1 = trigger - risk / 3.0
        s2 = trigger - 2.0 * risk / 3.0
        t1 = trigger + 2.0 * risk
        gtt = min(round(trigger * 1.005, 1), max_entry) if isinstance(max_entry, (int, float)) else round(trigger * 1.005, 1)

    verdict = _verdict(
        symbol,
        quote,
        focus_item,
        cfg,
        context,
        is_etf=is_etf,
        tier=tier,
        trigger=trigger,
        lod=lod,
        lod_pct=lod_pct,
        qty=qty,
        proxy=proxy,
    )
    kite = "—"
    if str(verdict).startswith("GO — KITE CNC") and qty not in ("", None) and isinstance(trigger, (int, float)):
        third = _floor(qty / 3) if isinstance(qty, (int, float)) else ""
        if context.get("exec_mode") == "3:15 PM EOD":
            kite = f"BUY {qty} @ MKT/LMT <=₹{gtt:.1f} | OCO SL:₹{lod:.1f} T1:₹{t1:.1f}"
        else:
            kite = (
                f"BUY {qty} TRIG:₹{trigger:.1f} CAP:₹{float(gtt):.1f} | "
                f"S1:₹{s1:.1f} S2:₹{s2:.1f} S3:₹{lod:.1f} | 1/3({third}) T1:₹{t1:.1f}"
            )
    return [
        symbol,
        verdict,
        qty,
        s1,
        s2,
        lod if isinstance(lod, (int, float)) else "",
        t1,
        kite,
        quote.get("pvol") if isinstance(quote.get("pvol"), (int, float)) else "",
        lod_pct if isinstance(lod_pct, (int, float)) else "",
        ltp if isinstance(ltp, (int, float)) else "",
        max_entry if isinstance(max_entry, (int, float)) else "",
        trigger if isinstance(trigger, (int, float)) else "",
        gtt,
        run_ist,
    ]


def _verdict(symbol, quote, focus_item, cfg, context, *, is_etf, tier, trigger, lod, lod_pct, qty, proxy) -> str:
    today = context["today"]
    holidays = context["holidays"]
    if not quote:
        return "NOT IN SCANNER"
    if not is_etf and tier != "FOCUS READY":
        verdict = f"SCANNER: {tier or 'UNSCANNED'}"
    elif not is_etf:
        ok, reason = earnings_ok(focus_item or {}, today, holidays)
        if not ok:
            verdict = reason
        else:
            verdict = ""
    else:
        verdict = ""
    if not verdict:
        if not isinstance(trigger, (int, float)) or not isinstance(lod, (int, float)):
            verdict = "WARN — PRICE FEED"
        elif trigger <= lod:
            verdict = "CHECK <= LoD"
        elif str(context.get("death_cross") or "").startswith("DATA_MISSING"):
            verdict = "WARN — NIFTY FEED"
        elif str(context.get("death_cross") or "").startswith("STAND ASIDE"):
            verdict = "HOLD — DEATH CROSS"
        elif isinstance(lod_pct, (int, float)) and lod_pct > cfg["rules"]["lod_cap_atr"]:
            verdict = f"ABORT (>{cfg['rules']['lod_cap_atr']:.0%})"
        else:
            regime = cfg["rules"]["active_regime"]
            key_type = "ETF" if is_etf else ("MegaCap" if "MegaCap" in str(quote.get("category") or "") else "Equity")
            require = cfg["dispatch"].get(f"{key_type}|{regime}", {}).get("require_rvol", True)
            pvol = quote.get("pvol")
            if require and (not isinstance(pvol, (int, float)) or pvol < cfg["rules"]["min_rvol"]):
                verdict = "WAIT RVOL"
            elif qty in ("", None) or (isinstance(qty, (int, float)) and qty < 1):
                verdict = "SKIP (TICKET)"
            elif not is_etf and focus_item is None:
                verdict = "NOT IN FOCUS LIST"
            elif not is_etf and str((focus_item or {}).get("chart_gate") or "") != "A-Rated (VCP+Linear)":
                verdict = "SKIP — CHART GATE"
            else:
                verdict = "GO — KITE CNC"
    now = context.get("now") or now_ist()
    outside = (not is_trading_day(today, holidays)) or now.timetz().replace(tzinfo=None) < datetime.strptime("09:15", "%H:%M").time() or now.timetz().replace(tzinfo=None) > datetime.strptime("15:30", "%H:%M").time()
    if proxy and outside:
        if str(verdict).startswith("ABORT"):
            verdict = "FULL-DAY PROXY " + verdict
        elif verdict == "GO — KITE CNC":
            verdict = "FULL-DAY PROXY — NO ORDER"
    ext = context.get("nifty_ext")
    if verdict in {"GO — KITE CNC", "FULL-DAY PROXY — NO ORDER"} and isinstance(ext, (int, float)) and ext > cfg["rules"]["nifty_extension_pause_atr"]:
        verdict = "PAUSE NEW RISK (NIFTY >4x ATR)"
    go = verdict in {"GO — KITE CNC", "FULL-DAY PROXY — NO ORDER"}
    if go and is_trading_day(today, holidays) and now.hour * 100 + now.minute < 945:
        verdict = "WAIT — BEFORE 09:45"
    elif go and context.get("entries_today", 0) >= cfg["rules"]["max_new_entries_per_session"]:
        verdict = "3/3 — NO NEW ENTRIES"
    elif go and str((focus_item or {}).get("gap_resistance") or "") == "Y":
        verdict = "NO GO — GAP RESISTANCE"
    if proxy and is_trading_day(today, holidays) and datetime.strptime("09:15", "%H:%M").time() <= now.timetz().replace(tzinfo=None) <= datetime.strptime("15:30", "%H:%M").time():
        verdict = verdict + " (DAY-HIGH PROXY)"
    if context.get("macro_block") and (str(verdict).startswith("GO — KITE CNC") or str(verdict).startswith("FULL-DAY PROXY — NO ORDER")):
        verdict = "NO NEW — MACRO EVENT"
    return verdict


def build_queue(focus, scanner, cfg, context) -> list[list[Any]]:
    by_sym = {str(row.get("symbol") or "").upper(): row for row in scanner}
    focus_by = {item["symbol"]: item for item in focus}
    rows = []
    for symbol in queue_symbols(focus, scanner, cfg):
        rows.append(build_queue_row(symbol, by_sym.get(symbol), focus_by.get(symbol), cfg, context))
    while len(rows) < 15:
        rows.append([""] * len(QUEUE_HEADERS))
    return rows[:15]
