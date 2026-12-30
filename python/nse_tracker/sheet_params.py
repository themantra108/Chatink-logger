"""Read Focus list, journal, and P_* parameters from the sheet."""

from __future__ import annotations

from typing import Any

from .layout import DISPATCH, FOCUS_LIST, GATES, JOURNAL_ROWS, MACRO_EVENTS, PARAMS, SCANNER_SYMBOLS, SECTION_C_SYMBOLS
from .sheets import read_range


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value or "").strip().replace(",", "").replace("%", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def read_named(spreadsheet, name: str, fallback_a1: str) -> list[list[Any]]:
    try:
        rows = read_range(spreadsheet, name)
        if rows:
            return rows
    except Exception:
        pass
    return read_range(spreadsheet, fallback_a1)


def read_focus_list(spreadsheet) -> list[dict[str, Any]]:
    rows = read_named(spreadsheet, "FOCUS_LIST", FOCUS_LIST)
    # FOCUS_LIST is A3:L7. Industry, guardrail and gap live in M:O, so prefer the wider read.
    wide = read_range(spreadsheet, FOCUS_LIST)
    if wide:
        rows = wide
    out = []
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym or sym == "TOTAL FOCUS LIST":
            continue
        out.append(
            {
                "symbol": sym,
                "screen": row[1] if len(row) > 1 else "",
                "close": _num(row[2]) if len(row) > 2 else None,
                "trigger": _num(row[4]) if len(row) > 4 else None,
                "max_r": _num(row[5]) if len(row) > 5 else None,
                "earnings": row[8] if len(row) > 8 else "",
                "chart_gate": str(row[10]).strip() if len(row) > 10 else "",
                "earnings_checked": row[11] if len(row) > 11 else "",
                "gap_resistance": str(row[14]).strip().upper() if len(row) > 14 else "",
            }
        )
    return out


def _ticker(value: Any) -> str:
    text = str(value or "").strip().upper()
    if not text or " " in text or text.startswith("TOTAL") or text in {"TICKER", "SYMBOL"}:
        return ""
    if not all(ch.isalnum() or ch in {"&", "-"} for ch in text):
        return ""
    return text


def read_watchlist_symbols(spreadsheet) -> tuple[list[str], dict[str, str]]:
    """Scanner universe from Focus & Watchlist. IPO names and headers are skipped."""
    symbols: list[str] = []
    cats: dict[str, str] = {}
    focus = read_range(spreadsheet, "'Focus & Watchlist'!A3:B7")
    for row in focus:
        sym = _ticker(row[0] if row else "")
        if not sym or sym in cats:
            continue
        symbols.append(sym)
        cats[sym] = "Focus"
    watch = read_range(spreadsheet, "'Focus & Watchlist'!A10:B40")
    for row in watch:
        sym = _ticker(row[0] if row else "")
        if not sym or sym in cats:
            continue
        tier = str(row[1]).strip() if len(row) > 1 else ""
        symbols.append(sym)
        cats[sym] = tier or "Stalk"
    return symbols, cats


def read_scanner_symbols(spreadsheet) -> tuple[list[str], dict[str, str]]:
    watch_symbols, watch_cats = read_watchlist_symbols(spreadsheet)
    if watch_symbols:
        return watch_symbols, watch_cats
    rows = read_range(spreadsheet, SECTION_C_SYMBOLS) or read_range(spreadsheet, SCANNER_SYMBOLS)
    symbols, cats = [], {}
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym:
            continue
        symbols.append(sym)
        cats[sym] = str(row[1]).strip() if len(row) > 1 else ""
    if symbols:
        return symbols, cats
    rows = read_range(spreadsheet, SCANNER_SYMBOLS)
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym:
            continue
        symbols.append(sym)
        cats[sym] = str(row[1]).strip() if len(row) > 1 else ""
    return symbols, cats


def read_journal(spreadsheet) -> list[list[Any]]:
    return read_range(spreadsheet, JOURNAL_ROWS)


def overlay_sheet_params(cfg: dict[str, Any], spreadsheet) -> dict[str, Any]:
    """Copy live sheet parameters onto a config dict. Thresholds stay whatever the sheet holds."""
    updated = {**cfg, "rules": dict(cfg["rules"]), "dispatch": dict(cfg["dispatch"])}
    # Touch the named ranges so a missing P_* name falls back to the mapped block.
    read_named(spreadsheet, "P_CAPITAL", PARAMS)
    read_named(spreadsheet, "P_RISK_PCT", "'Dashboard & Sizing'!B4")
    read_named(spreadsheet, "P_REGIME", "'Dashboard & Sizing'!B11")
    read_named(spreadsheet, "P_LOD_CAP", "'Dashboard & Sizing'!B13")
    block = read_range(spreadsheet, PARAMS)
    values = [row[0] if row else "" for row in block]
    # B3:B15 -> index 0 is B3.
    def cell(offset: int):
        return values[offset] if offset < len(values) else ""

    capital = _num(cell(0))
    risk = _num(cell(1))
    max_pos = _num(cell(2))
    max_entries = _num(cell(3))
    regime = str(cell(8) or updated["rules"]["active_regime"]).strip()
    lod = _num(cell(10))
    strict = str(cell(11) or "").strip().upper()
    channel = str(cell(12) or "NO").strip().upper()
    if capital:
        updated["rules"]["capital_inr"] = capital
    if max_pos:
        updated["rules"]["max_single_pos_pct"] = max_pos
    if max_entries:
        updated["rules"]["max_new_entries_per_session"] = int(max_entries)
    if regime in {"Aggressive", "Selective", "Defensive"}:
        updated["rules"]["active_regime"] = regime
    if lod:
        updated["rules"]["lod_cap_atr"] = lod
    if strict == "ON" and regime in {"Selective", "Defensive"}:
        updated["rules"]["lod_cap_atr"] = updated["rules"]["lod_cap_atr_strict"]
    if risk:
        updated["rules"]["risk_pct"] = {**updated["rules"]["risk_pct"], regime: risk}
    updated["channel"] = channel
    updated["one_r"] = _num(cell(4))
    updated["max_pos_inr"] = _num(cell(5))
    updated["exec_mode"] = str(cell(9) or "9:45 AM ORH")

    dispatch_rows = read_named(spreadsheet, "P_DISPATCH", DISPATCH)
    dispatch = dict(updated["dispatch"])
    for row in dispatch_rows:
        if not row or "|" not in str(row[0]):
            continue
        key = str(row[0]).strip()
        dispatch[key] = {
            "max_ext_50ma_atr": _num(row[1]) if len(row) > 1 else None,
            "min_adr20_pct": (_num(row[2]) or 0) * (100.0 if (_num(row[2]) or 0) <= 1 else 1.0) if len(row) > 2 else None,
            "min_liq_cr": _num(row[3]) if len(row) > 3 else None,
            "require_rvol": str(row[4]).strip().lower() in {"true", "yes", "1"} if len(row) > 4 else True,
        }
    updated["dispatch"] = dispatch

    gates = read_range(spreadsheet, GATES)
    gate_vals = [_num(row[0]) if row else None for row in gates]
    if len(gate_vals) >= 5:
        if gate_vals[0] is not None:
            updated["rules"]["nifty_gap_caution"] = gate_vals[0]
        if gate_vals[1] is not None:
            updated["rules"]["stall_min_days"] = int(gate_vals[1])
        if gate_vals[2] is not None:
            updated["rules"]["stall_max_r"] = gate_vals[2]
    updated["macro_events"] = read_named(spreadsheet, "MACRO_EVENTS", MACRO_EVENTS)
    return updated
