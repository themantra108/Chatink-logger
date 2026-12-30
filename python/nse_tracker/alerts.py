"""Gmail alerts ported from the archived Apps Script Alerts.gs and Weekly.gs."""

from __future__ import annotations

import re
from typing import Any

from .calendar import is_trading_day, now_ist
from .schedule import hhmm

FORMULA_ERR = re.compile(r"^#(REF!|N/A|VALUE!|ERROR!|NAME\?|DIV/0!|NUM!)$", re.I)


def classify_verdict(verdict: str) -> dict[str, Any]:
    text = str(verdict or "").strip()
    upper = text.upper()
    proxy = "(DAY-HIGH PROXY)" in upper
    if not text or FORMULA_ERR.match(text):
        return {"kind": "ERROR", "is_go": False, "proxy": proxy, "tag": "[ERR]", "text": text or "Missing verdict"}
    if upper.startswith("GO — KITE CNC") or upper.startswith("GO - KITE CNC"):
        return {"kind": "GO", "is_go": True, "proxy": proxy, "tag": "[GO*PROXY]" if proxy else "[GO]", "text": text}
    if upper.startswith("WAIT"):
        return {"kind": "WAIT", "is_go": False, "proxy": proxy, "tag": "[WAIT]", "text": text}
    if upper.startswith("3/3") or "NO NEW ENTRIES" in upper:
        return {"kind": "LIMIT", "is_go": False, "proxy": proxy, "tag": "[LIMIT]", "text": text}
    if upper.startswith(("NO GO", "PAUSE", "ABORT", "SCANNER:")):
        return {"kind": "BLOCKED", "is_go": False, "proxy": proxy, "tag": "[BLOCKED]", "text": text}
    return {"kind": "OTHER", "is_go": False, "proxy": proxy, "tag": "[INFO]", "text": text}


def morning_gate(now=None) -> str:
    """Return run, wait_0948, or skip. The morning alert does not send before 09:50 IST."""
    stamp = hhmm(now)
    if stamp < 950:
        return "wait_0948"
    if stamp > 1015:
        return "skip"
    return "run"


def close_gate(now=None) -> str:
    stamp = hhmm(now)
    if stamp < 1510:
        return "wait_1508"
    if stamp > 1525:
        return "skip"
    return "run"


def _price(value) -> str:
    try:
        number = float(str(value).replace("₹", "").replace(",", ""))
    except (TypeError, ValueError):
        return "NA"
    return f"₹{number:.2f}"


def build_morning_email(exec_rows: list[list[Any]], live_rows: list[list[Any]], cfg_map: dict[str, Any], today: str, year_warning: str = "") -> tuple[str, str] | None:
    quotes = {}
    for row in live_rows[1:]:
        if not row:
            continue
        sym = str(row[0]).strip().upper()
        quotes[sym] = {
            "ltp": row[1] if len(row) > 1 else "",
            "orh": row[14] if len(row) > 14 else "",
            "orl": row[15] if len(row) > 15 else "",
        }
    lines = []
    go = 0
    proxy = 0
    for row in exec_rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym or sym == "—" or sym.startswith("=") or FORMULA_ERR.match(sym):
            continue
        verdict = classify_verdict(row[1] if len(row) > 1 else "")
        if verdict["is_go"]:
            go += 1
        if verdict["proxy"]:
            proxy += 1
        quote = quotes.get(sym) or {}
        orh_ok = isinstance(quote.get("orh"), (int, float)) or str(quote.get("orh") or "").replace(".", "", 1).isdigit()
        if orh_ok and quote.get("orh") not in ("", None):
            lines.append(
                f"• {sym} {verdict['tag']}: M30 ORH {_price(quote.get('orh'))} | M30 ORL {_price(quote.get('orl'))} | "
                f"LTP {_price(quote.get('ltp'))} (Yahoo delayed) | Verdict: {verdict['text']}"
            )
        else:
            lines.append(
                f"• {sym} {verdict['tag']}: Verify on Kite (Live_Feed M30 ORH missing) | LTP {_price(quote.get('ltp'))} | Verdict: {verdict['text']}"
            )
    if not lines:
        return None
    lod = cfg_map.get("lod_cap_atr_active", "")
    body = [
        f"Date: {today} | Time: {now_ist().strftime('%H:%M:%S')} IST",
        f"Regime: {cfg_map.get('market_regime', 'NA')} | LoD Cap: {lod} | Gate: {cfg_map.get('nifty_death_cross_gate', 'NA')}",
        f"Summary: {go} GO / {len(lines)} Focus" + (f" ({proxy} using DAY-HIGH PROXY — paste Kite M30 ORH into Col G)" if proxy else ""),
    ]
    if year_warning:
        body.append(year_warning)
    body.append("")
    body.extend(lines)
    body.append("\nGmail brief: confirm exact M30 ORH & LoD on Zerodha Kite CNC before entry. Yahoo quotes are delayed.")
    subject = f"NSE 09:48 M30 Brief ({go} GO / {len(lines)} Focus)"
    return subject, "\n".join(body)


def build_close_email(journal_rows: list[list[Any]], year_warning: str = "") -> tuple[str, str] | None:
    lines = []
    for row in journal_rows:
        ticker = str(row[2]).strip() if len(row) > 2 else ""
        status = str(row[13]).strip().upper() if len(row) > 13 else ""
        if not ticker or status != "OPEN":
            continue
        entry = str(row[4]).strip() if len(row) > 4 else "NA"
        init_stop = str(row[5]).strip() if len(row) > 5 else "NA"
        curr = str(row[25]).strip() if len(row) > 25 else ""
        stop = f"{curr} (Init {init_stop})" if curr and curr != init_stop else init_stop
        trimmed = str(row[24]).strip() if len(row) > 24 else ""
        days = str(row[10]).strip() if len(row) > 10 else "0"
        cue = str(row[15]).strip() if len(row) > 15 else "—"
        t3 = str(row[16]).strip() if len(row) > 16 else "—"
        trail = str(row[17]).strip() if len(row) > 17 else "—"
        lines.append(
            f"• {ticker} (D{days}{', Trim:' + trimmed if trimmed else ''}): Entry {entry} | Stop {stop} | Cue: {cue} | T3: {t3} | 10-DMA: {trail}"
        )
    if not lines:
        return None
    header = (year_warning + "\n\n") if year_warning else ""
    body = header + f"Open CNC Positions ({len(lines)}) — Check before 15:25 IST:\n\n" + "\n".join(lines)
    return f"NSE 15:10 Close-Check ({len(lines)} Open)", body


def build_weekly_email(dash: dict[str, str], journal_rows: list[list[Any]], checklist: list[list[Any]], today: str, sheet_url: str) -> tuple[str, str]:
    closed = []
    open_count = 0
    for row in journal_rows:
        ticker = str(row[2]).strip() if len(row) > 2 else ""
        status = str(row[13]).strip().upper() if len(row) > 13 else ""
        if not ticker:
            continue
        if status == "OPEN":
            open_count += 1
            continue
        if status == "CLOSED":
            try:
                pnl = float(str(row[11]).replace("₹", "").replace(",", ""))
            except (TypeError, ValueError, IndexError):
                pnl = None
            try:
                rr = float(str(row[12]).replace("R", ""))
            except (TypeError, ValueError, IndexError):
                rr = None
            closed.append({"pnl": pnl, "r": rr})
    n = len(closed)
    wins = [x for x in closed if x["pnl"] is not None and x["pnl"] > 0]
    win_rate = f"{(len(wins) / n) * 100:.1f}% ({len(wins)}/{n})" if n else "No closed trades yet"
    r_vals = [x["r"] for x in closed if x["r"] is not None]
    avg_r = sum(r_vals) / len(r_vals) if r_vals else None
    checklist_lines = []
    for row in checklist:
        num = str(row[0]).strip() if row else ""
        question = str(row[1]).strip() if len(row) > 1 else ""
        journal = str(row[2]).strip() if len(row) > 2 else ""
        note = str(row[3]).strip() if len(row) > 3 else ""
        if num or question:
            checklist_lines.append(f"{num}. {question}")
            checklist_lines.append(f"   Journal: {journal or '—'}{(' | Your note: ' + note) if note else ''}")
    if not checklist_lines:
        checklist_lines = [
            f"1. What is my win rate? -> {win_rate}",
            "2. What is my WLSR? -> Need at least 1 win and 1 loss",
            "3. Which one underperformed? -> Review win rate vs WLSR above",
            "4. Deep review of trades: reasons for underperformance & plan for improvement -> (Manual)",
            "5. Define your goal for the coming week -> (Manual)",
            "6. Target it relentlessly in the coming week -> (Manual)",
        ]
    lines = [
        f"NSE SWING TRADING TRACKER — WEEKEND REVIEW ({today})",
        "============================================================",
        "",
        f"1. JOURNAL STATS (Closed: {n} | Open: {open_count})",
        f"   - Win Rate:        {win_rate}",
        f"   - Avg Realized R:  {avg_r:.2f}R" if avg_r is not None else "   - Avg Realized R:  —",
        f"   - Win-Rate Audit:  {dash.get('win_audit') or '—'}",
        "",
        "2. NIFTY REGIME & EXTENSION",
        f"   - Active Regime:   {dash.get('regime') or 'NA'}",
        f"   - Nifty 50D Ext:   {dash.get('nifty_ext') or 'NA'} ({dash.get('nifty_ext_status') or 'NA'})",
        f"   - Breadth >20-DMA: {dash.get('breadth') or 'NA'}",
        f"   - Death Cross Gate: {dash.get('death_cross') or 'NA'}",
        f"   - Up-Day Streak:   {dash.get('up_streak') or 'NA'}",
        "",
        "3. JEFF SUN WEEKEND CHECKLIST (Guide R220 — Trade Journal A66:D73)",
        *checklist_lines,
        "",
        "4. TAX RESERVE REMINDER",
        f"   {dash.get('stcg') or 'Keep cash aside for Indian short-term capital gains tax on realized CNC gains before treating profits as free capital. (Text note only; no rate is assumed.)'}",
        "",
        f"Sheet: {sheet_url}",
    ]
    return f"[NSE Tracker] Weekend Review — {today} (Guide R220)", "\n".join(lines)


def trading_day_or_reason(holidays: list[str], now=None) -> tuple[bool, str]:
    current = now_ist(now)
    if not holidays:
        return False, "HOLIDAYS range contains no valid dates (fail-closed)."
    if not is_trading_day(current.date(), holidays):
        return False, "Weekend or NSE holiday"
    return True, ""
