"""Google Sheets read/write via a service-account JSON key. Writes are batched."""

from __future__ import annotations

import json
import os
from typing import Any

from .config import output_enabled, tracker_sheet_id

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
CREDENTIAL_ENV_NAMES = ("GCP_SERVICE_ACCOUNT", "GOOGLE_SERVICE_ACCOUNT_JSON")


def service_account_json() -> str:
    """Prefer the existing repository secret, then the documented fallback name."""
    for name in CREDENTIAL_ENV_NAMES:
        raw = os.environ.get(name, "")
        if raw.strip():
            return raw
    return ""


def _client():
    import gspread
    from google.oauth2.service_account import Credentials

    raw = service_account_json()
    if not raw:
        raise RuntimeError("GCP_SERVICE_ACCOUNT or GOOGLE_SERVICE_ACCOUNT_JSON is not set.")
    info = json.loads(raw)
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds)


def open_sheet(sheet_id: str | None = None, cfg: dict[str, Any] | None = None):
    resolved = sheet_id or tracker_sheet_id(cfg)
    return _client().open_by_key(resolved)


def read_range(spreadsheet, a1: str) -> list[list[Any]]:
    return spreadsheet.values_get(a1).get("values", [])


def batch_write(spreadsheet, updates: list[dict[str, Any]]) -> None:
    """updates: [{"range": "Tab!A1:B2", "values": [[...], ...]}, ...]"""
    if not updates:
        return
    spreadsheet.values_batch_update(
        {
            "valueInputOption": "USER_ENTERED",
            "data": [{"range": item["range"], "values": item["values"]} for item in updates],
        }
    )


def ensure_tab(spreadsheet, title: str, hidden: bool = False):
    try:
        ws = spreadsheet.worksheet(title)
    except Exception:
        ws = spreadsheet.add_worksheet(title=title, rows=200, cols=26)
    if hidden:
        try:
            spreadsheet.batch_update(
                {
                    "requests": [
                        {
                            "updateSheetProperties": {
                                "properties": {"sheetId": ws.id, "hidden": True},
                                "fields": "hidden",
                            }
                        }
                    ]
                }
            )
        except Exception:
            pass
    return ws


def read_holidays(spreadsheet) -> list[str]:
    rows = read_range(spreadsheet, "'Rules & Screens'!A80:A89")
    out = []
    for row in rows:
        if row and str(row[0]).strip():
            out.append(str(row[0]).strip()[:10])
    return out


def read_scanner(spreadsheet) -> tuple[list[str], dict[str, str]]:
    from .sheet_params import read_scanner_symbols

    return read_scanner_symbols(spreadsheet)


def state_get(spreadsheet, key: str) -> str:
    ensure_tab(spreadsheet, "Automation_State", hidden=True)
    rows = read_range(spreadsheet, "Automation_State!A2:B50")
    for row in rows:
        if row and str(row[0]) == key:
            return str(row[1]) if len(row) > 1 else ""
    return ""


def state_set(spreadsheet, key: str, value: str) -> None:
    ensure_tab(spreadsheet, "Automation_State", hidden=True)
    rows = read_range(spreadsheet, "Automation_State!A1:B50")
    if not rows:
        rows = [["Key", "Value"]]
    found = False
    for row in rows[1:]:
        if row and str(row[0]) == key:
            if len(row) < 2:
                row.append(value)
            else:
                row[1] = value
            found = True
            break
    if not found:
        rows.append([key, value])
    batch_write(spreadsheet, [{"range": "Automation_State!A1:B50", "values": _pad(rows, 2)}])


def write_status(
    spreadsheet,
    job: str,
    status: str,
    detail: str,
    run_ist: str,
    delay_label: str,
    version: str,
    cfg: dict[str, Any] | None = None,
) -> None:
    if not output_enabled(cfg, "compute_status", "sheet_api"):
        return
    ensure_tab(spreadsheet, "Compute_Status", hidden=True)
    rows = read_range(spreadsheet, "Compute_Status!A1:F30")
    if not rows:
        rows = [["Job", "Last Updated (IST)", "Status", "Detail", "Delay label", "Version"]]
    found = False
    for row in rows[1:]:
        if row and str(row[0]) == job:
            row[:] = [job, run_ist, status, detail[:300], delay_label, version]
            found = True
            break
    if not found:
        rows.append([job, run_ist, status, detail[:300], delay_label, version])
    batch_write(spreadsheet, [{"range": "Compute_Status!A1:F30", "values": _pad(rows, 6)}])


def _pad(rows: list[list[Any]], width: int) -> list[list[Any]]:
    out = []
    for row in rows:
        item = list(row) + [""] * width
        out.append(item[:width])
    return out


def _num(value):
    return value if isinstance(value, (int, float)) else ""


def write_live(spreadsheet, payload: dict[str, Any], cfg: dict[str, Any] | None = None) -> None:
    if not output_enabled(cfg, "live_quotes", "sheet_api"):
        write_status(
            spreadsheet,
            "live",
            payload.get("status") or "OK",
            f"{len(payload.get('scanner') or [])} symbols | failed {len(payload.get('failed') or [])}",
            payload.get("run_ist") or "",
            payload.get("delay_label") or "",
            payload.get("version") or "",
            cfg=cfg,
        )
        return
    ensure_tab(spreadsheet, "Live_Feed", hidden=True)
    header = [
        "Symbol", "LTP", "Day High", "Day Low", "Volume", "PVol", "ATR14", "SMA50", "ADR20%",
        "Stage2", "1M%", "Off 52W%", "Avg ₹ Cr", "Tier", "M30 ORH", "M30 ORL", "Quote Time", "VARS", "VARS vs Nifty",
    ]
    rows = [header]
    by_sym = {}
    for item in payload.get("scanner") or []:
        m30 = item.get("m30") or {}
        by_sym[str(item.get("symbol", "")).upper()] = item
        rows.append([
            item.get("symbol"), _num(item.get("ltp")), _num(item.get("day_high")), _num(item.get("day_low")),
            _num(item.get("volume")), _num(item.get("pvol")), _num(item.get("atr14")), _num(item.get("sma50")),
            _num(item.get("adr20_pct")), item.get("stage2") or "", _num(item.get("ret_1m_pct")),
            _num(item.get("off_52w_pct")), _num(item.get("avg_rupee_cr")), item.get("tier") or "",
            _num(m30.get("m30_orh")) if m30.get("ok") else "", _num(m30.get("m30_orl")) if m30.get("ok") else "",
            item.get("quote_time") or "", _num(item.get("vars")), _num(item.get("vars_vs_nifty")),
        ])
    nifty = payload.get("nifty") or {}
    updates = [
        {"range": "Live_Feed!A1:S40", "values": _pad(rows, 19)},
        {
            "range": "Live_Feed!U1:V12",
            "values": [
                ["nifty_ltp", _num(nifty.get("ltp"))],
                ["nifty_sma10", _num(nifty.get("sma10"))],
                ["nifty_sma20", _num(nifty.get("sma20"))],
                ["nifty_sma50", _num(nifty.get("sma50"))],
                ["nifty_atr14", _num(nifty.get("atr14"))],
                ["nifty_ext_atr", _num(nifty.get("ext_atr"))],
                ["nifty_open", _num(nifty.get("open"))],
                ["nifty_prev_close", _num(nifty.get("prev_close"))],
                ["nifty_gap_pct", _num(nifty.get("gap_pct"))],
                ["pause_new_risk", "YES" if payload.get("pause_new_risk") else "NO"],
                ["gap_caution", "YES" if payload.get("gap_caution") else "NO"],
                ["delay_label", payload.get("delay_label") or ""],
            ],
        },
    ]

    payload_symbols = [
        [str(item.get("symbol") or "").upper(), str(item.get("category") or "")]
        for item in payload.get("scanner") or []
        if str(item.get("symbol") or "").strip()
    ]
    if payload_symbols:
        padded = payload_symbols + [["", ""]] * max(0, 36 - len(payload_symbols))
        updates.append({"range": "'Live Auto-Scanner'!A3:B38", "values": padded[:36]})
        updates.append({"range": "'Scan Candidates'!A71:B96", "values": (payload_symbols + [["", ""]] * max(0, 26 - len(payload_symbols)))[:26]})
        scanner_rows = [[row[0]] for row in payload_symbols]
    else:
        scanner_rows = read_range(spreadsheet, "'Live Auto-Scanner'!A3:A38")
    stage, adr, ret, off, ltp, avg, sma, atr = [], [], [], [], [], [], [], []
    for row in scanner_rows:
        sym = str(row[0]).strip().upper() if row else ""
        item = by_sym.get(sym)
        if not item:
            stage.append([""])
            adr.append([""])
            ret.append([""])
            off.append([""])
            ltp.append([""])
            avg.append([""])
            sma.append([""])
            atr.append([""])
            continue
        stage.append([item.get("stage2") or ""])
        adr.append([item["adr20_pct"] / 100.0 if isinstance(item.get("adr20_pct"), (int, float)) else ""])
        ret.append([item["ret_1m_pct"] / 100.0 if isinstance(item.get("ret_1m_pct"), (int, float)) else ""])
        off.append([item["off_52w_pct"] / 100.0 if isinstance(item.get("off_52w_pct"), (int, float)) else ""])
        ltp.append([_num(item.get("ltp"))])
        avg.append([_num(item.get("avg_rupee_cr"))])
        sma.append([_num(item.get("sma50"))])
        atr.append([_num(item.get("atr14"))])
    if scanner_rows:
        n = len(scanner_rows)
        tier, ext, vars_, vars_n = [], [], [], []
        section = []
        for row in scanner_rows:
            sym = str(row[0]).strip().upper() if row else ""
            item = by_sym.get(sym) or {}
            tier.append([item.get("tier") or ""])
            ext.append([_num(item.get("ext_50"))])
            vars_.append([_num(item.get("vars"))])
            vars_n.append([_num(item.get("vars_vs_nifty"))])
            section.append([
                item.get("tier") or "",
                item.get("stage2") or "",
                _num(item.get("ext_50")),
                item["adr20_pct"] / 100.0 if isinstance(item.get("adr20_pct"), (int, float)) else "",
                item["ret_1m_pct"] / 100.0 if isinstance(item.get("ret_1m_pct"), (int, float)) else "",
                item["off_52w_pct"] / 100.0 if isinstance(item.get("off_52w_pct"), (int, float)) else "",
                _num(item.get("ltp")),
                _num(item.get("avg_rupee_cr")),
                _num(item.get("sma50")),
                _num(item.get("atr14")),
                _num(item.get("vars")),
                _num(item.get("vars_vs_nifty")),
            ])
        updates.extend([
            {"range": f"'Live Auto-Scanner'!C3:C{2+n}", "values": tier},
            {"range": f"'Live Auto-Scanner'!D3:D{2+n}", "values": stage},
            {"range": f"'Live Auto-Scanner'!E3:E{2+n}", "values": ext},
            {"range": f"'Live Auto-Scanner'!F3:L{2+n}", "values": [
                [adr[i][0], ret[i][0], off[i][0], ltp[i][0], avg[i][0], sma[i][0], atr[i][0]] for i in range(n)
            ]},
            {"range": f"'Live Auto-Scanner'!M3:N{2+n}", "values": [
                [vars_[i][0], vars_n[i][0]] for i in range(n)
            ]},
            {"range": "'Scan Candidates'!C71:N96", "values": _section_c_values(spreadsheet, by_sym)},
        ])

    updates.extend(_v4_live_updates(spreadsheet, payload, cfg, by_sym))
    batch_write(spreadsheet, updates)
    write_status(
        spreadsheet,
        "live",
        payload.get("status") or "OK",
        f"{len(payload.get('scanner') or [])} symbols | failed {len(payload.get('failed') or [])}",
        payload.get("run_ist") or "",
        payload.get("delay_label") or "",
        payload.get("version") or "",
        cfg=cfg,
    )


def _v4_live_updates(spreadsheet, payload, cfg, by_sym) -> list[dict[str, Any]]:
    from .journal_cues import journal_columns
    from .layout import (
        DASH_BREADTH_PROXY,
        DASH_DEATH_CROSS,
        DASH_EQUAL_WEIGHT,
        DASH_EXT,
        DASH_GAP,
        DASH_NIFTY,
        DASH_SECTORS,
        DASH_UNIVERSE_BREADTH,
        JOURNAL_CUE,
        JOURNAL_STALL,
        JOURNAL_T3,
        JOURNAL_TRAIL,
        SCANNER_STAGE,
        SECTION_C_STATUS,
        SECTOR_ROWS,
        TODAY_QUEUE,
        TODAY_STATUS,
        TODAY_UPDATED,
    )
    from .queue import build_queue, death_cross_text, macro_blocks
    from .sheet_params import overlay_sheet_params, read_focus_list, read_journal

    cfg = cfg or {}
    try:
        cfg = overlay_sheet_params(cfg, spreadsheet)
    except Exception:
        pass
    run_ist = payload.get("run_ist") or ""
    nifty = payload.get("nifty") or {}
    scanner = payload.get("scanner") or []
    updates: list[dict[str, Any]] = []

    if isinstance(nifty.get("ltp"), (int, float)) or isinstance(nifty.get("sma20"), (int, float)):
        updates.append({
            "range": DASH_NIFTY,
            "values": [[_num(nifty.get("ltp"))], [_num(nifty.get("sma20"))], [_num(nifty.get("sma50"))]],
        })
    if isinstance(nifty.get("ext_atr"), (int, float)):
        updates.append({"range": DASH_EXT, "values": [[nifty["ext_atr"]]]})
    breadth = payload.get("breadth_proxy")
    if isinstance(breadth, (int, float)):
        updates.append({"range": DASH_BREADTH_PROXY, "values": [[breadth]]})
    updates.append({
        "range": DASH_DEATH_CROSS,
        "values": [[death_cross_text(nifty.get("sma10"), nifty.get("sma20"), cfg.get("channel") or "NO")]],
    })
    scanned = [row for row in scanner if isinstance(row.get("ltp"), (int, float))]
    if scanned:
        above_50 = sum(1 for row in scanned if row.get("above_50")) / len(scanned)
        near_high = sum(1 for row in scanned if isinstance(row.get("off_52w_pct"), (int, float)) and row["off_52w_pct"] >= -5) / len(scanned)
        rising = sum(1 for row in scanned if row.get("rising_200")) / len(scanned)
        plus_1m = sum(1 for row in scanned if isinstance(row.get("ret_1m_pct"), (int, float)) and row["ret_1m_pct"] > 0) / len(scanned)
        updates.append({
            "range": DASH_UNIVERSE_BREADTH,
            "values": [
                [f"{above_50:.0%} >50D | {near_high:.0%} near 52W high"],
                [f"{rising:.0%} rising 200D | {plus_1m:.0%} +1M"],
            ],
        })
    if isinstance(nifty.get("open"), (int, float)) and isinstance(nifty.get("prev_close"), (int, float)) and nifty["prev_close"]:
        gap = nifty["open"] / nifty["prev_close"] - 1
        text = (
            f"{gap * 100:.2f}% (open {nifty['open']} vs prev close {nifty['prev_close']})"
            + (" — CAUTION: NIFTY GAP UP > threshold (R426)" if payload.get("gap_caution") else " — no gap-up caution")
        )
        updates.append({"range": DASH_GAP, "values": [[text]]})
    sector_quotes = payload.get("sector_quotes") or {}
    sector_values = []
    for _row, symbol in SECTOR_ROWS:
        item = sector_quotes.get(symbol) or by_sym.get(symbol) or {}
        ret = item.get("ret_1m_pct")
        sector_values.append([
            _num(item.get("ltp")),
            (ret / 100.0) if isinstance(ret, (int, float)) else "",
        ])
    if any(row[0] != "" for row in sector_values):
        updates.append({"range": DASH_SECTORS, "values": sector_values})
    equal = payload.get("equal_weight") or {}
    if isinstance(equal.get("ltp"), (int, float)):
        updates.append({"range": DASH_EQUAL_WEIGHT, "values": [[equal.get("ltp"), _num(equal.get("close_1m_ago"))]]})

    holidays = payload.get("holidays") or list(cfg.get("holidays") or [])
    focus = []
    journal = []
    try:
        focus = read_focus_list(spreadsheet)
        journal = read_journal(spreadsheet)
    except Exception:
        focus, journal = [], []
    today = payload.get("today")
    if today is None:
        from .calendar import now_ist
        today = now_ist().date()
    entries_today = 0
    for row in journal:
        raw = str(row[1])[:10] if len(row) > 1 else ""
        if raw == str(today):
            entries_today += 1
    context = {
        "run_ist": run_ist,
        "today": today,
        "holidays": holidays,
        "death_cross": death_cross_text(nifty.get("sma10"), nifty.get("sma20"), cfg.get("channel") or "NO"),
        "nifty_ext": nifty.get("ext_atr"),
        "entries_today": entries_today,
        "one_r": cfg.get("one_r"),
        "max_pos_inr": cfg.get("max_pos_inr"),
        "exec_mode": cfg.get("exec_mode") or "9:45 AM ORH",
        "macro_block": macro_blocks(cfg.get("macro_events") or [], today, holidays),
        "now": payload.get("now"),
    }
    if context["one_r"] is None and cfg.get("rules"):
        capital = cfg["rules"].get("capital_inr") or 0
        risk = (cfg["rules"].get("risk_pct") or {}).get(cfg["rules"].get("active_regime"), 0)
        context["one_r"] = capital * risk
        context["max_pos_inr"] = capital * (cfg["rules"].get("max_single_pos_pct") or 0)
    queue = build_queue(focus, scanner, cfg, context)
    updates.append({"range": TODAY_QUEUE, "values": queue})
    updates.append({"range": TODAY_STATUS, "values": [[f"GitHub live job {payload.get('status') or 'OK'}"]]})
    updates.append({"range": TODAY_UPDATED, "values": [[run_ist]]})
    updates.append({"range": SECTION_C_STATUS, "values": [[f"Live metrics written {run_ist}"]]})
    updates.append({"range": SCANNER_STAGE, "values": _scanner_stage_column(spreadsheet, by_sym)})

    quotes = dict(by_sym)
    quotes.update(payload.get("journal_quotes") or {})
    cols = journal_columns(journal, quotes, today, holidays, cfg if cfg.get("rules") else {"rules": {"stall_min_days": 3, "stall_max_r": 0.5}})
    updates.extend([
        {"range": JOURNAL_CUE, "values": cols["cue"]},
        {"range": JOURNAL_T3, "values": cols["t3"]},
        {"range": JOURNAL_TRAIL, "values": cols["trail"]},
        {"range": JOURNAL_STALL, "values": cols["stall"]},
    ])
    updates.extend(_journal_value_updates(spreadsheet, journal, by_sym, today, holidays))
    return updates


def _section_c_values(spreadsheet, by_sym) -> list[list[Any]]:
    rows = read_range(spreadsheet, "'Scan Candidates'!A71:A96")
    out = []
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        item = by_sym.get(sym) or {}
        out.append([
            item.get("tier") or "",
            item.get("stage2") or "",
            _num(item.get("ext_50")),
            item["adr20_pct"] / 100.0 if isinstance(item.get("adr20_pct"), (int, float)) else "",
            item["ret_1m_pct"] / 100.0 if isinstance(item.get("ret_1m_pct"), (int, float)) else "",
            item["off_52w_pct"] / 100.0 if isinstance(item.get("off_52w_pct"), (int, float)) else "",
            _num(item.get("ltp")),
            _num(item.get("avg_rupee_cr")),
            _num(item.get("sma50")),
            _num(item.get("atr14")),
            _num(item.get("vars")),
            _num(item.get("vars_vs_nifty")),
        ])
    while len(out) < 26:
        out.append([""] * 12)
    return out[:26]


def _history_metrics(histories: dict, symbol: str) -> dict[str, Any]:
    from .indicators import compute_metrics

    frame = histories.get(symbol)
    if frame is None and not symbol.endswith(".NS"):
        frame = histories.get(f"{symbol}.NS")
    if frame is None:
        return {}
    try:
        return compute_metrics(symbol, "", frame)
    except Exception:
        return {}


def _evening_dashboard_updates(spreadsheet, payload, cfg) -> list[dict[str, Any]]:
    """Fill the overnight dashboard and TODAY inputs from the evening EOD bars."""
    from .indicators import atr14, sma_last
    from .layout import (
        DASH_BREADTH_PROXY,
        DASH_DEATH_CROSS,
        DASH_EXT,
        DASH_NIFTY,
        DASH_SECTORS,
        DASH_UNIVERSE_BREADTH,
        SECTOR_ROWS,
    )
    from .queue import death_cross_text

    histories = payload.get("histories") or {}
    nifty = histories.get("^NSEI")
    updates: list[dict[str, Any]] = []
    if nifty is not None and len(nifty):
        close = nifty["Close"]
        ltp = float(close.iloc[-1])
        sma20 = sma_last(close, 20)
        sma50 = sma_last(close, 50)
        sma10 = sma_last(close, 10)
        atr = atr14(nifty)
        updates.append({"range": DASH_NIFTY, "values": [[_num(ltp)], [_num(sma20)], [_num(sma50)]]})
        if isinstance(sma50, (int, float)) and isinstance(atr, (int, float)) and atr:
            updates.append({"range": DASH_EXT, "values": [[(ltp - sma50) / atr]]})
        channel = "NO"
        try:
            channel_rows = read_range(spreadsheet, "'Dashboard & Sizing'!B15")
            if channel_rows and channel_rows[0]:
                channel = str(channel_rows[0][0] or "NO")
        except Exception:
            channel = "NO"
        updates.append({"range": DASH_DEATH_CROSS, "values": [[death_cross_text(sma10, sma20, channel)]]})

    mid = _history_metrics(histories, "MID150BEES")
    bees = _history_metrics(histories, "NIFTYBEES")
    if isinstance(mid.get("Ret_1M_pct"), (int, float)) and isinstance(bees.get("Ret_1M_pct"), (int, float)):
        updates.append({"range": DASH_BREADTH_PROXY, "values": [[(mid["Ret_1M_pct"] - bees["Ret_1M_pct"]) / 100.0]]})

    scanner = payload.get("scanner_rows") or []
    scanned = [row for row in scanner if isinstance(row.get("Close"), (int, float))]
    if scanned:
        above_50 = sum(1 for row in scanned if row.get("Above_50DMA")) / len(scanned)
        near_high = sum(
            1 for row in scanned if isinstance(row.get("Off_52W_High_pct"), (int, float)) and row["Off_52W_High_pct"] >= -5
        ) / len(scanned)
        rising = 0
        plus_1m = sum(1 for row in scanned if isinstance(row.get("Ret_1M_pct"), (int, float)) and row["Ret_1M_pct"] > 0) / len(scanned)
        for row in scanned:
            frame = histories.get(row.get("Symbol"))
            if frame is None or len(frame) < 220:
                continue
            now_sma = sma_last(frame["Close"], 200)
            prev_sma = sma_last(frame["Close"], 200, 20)
            if now_sma is not None and prev_sma is not None and now_sma > prev_sma:
                rising += 1
        rising_pct = rising / len(scanned)
        updates.append({
            "range": DASH_UNIVERSE_BREADTH,
            "values": [
                [f"{above_50:.0%} >50D | {near_high:.0%} near 52W high"],
                [f"{rising_pct:.0%} rising 200D | {plus_1m:.0%} +1M"],
            ],
        })

    sector_values = []
    for _row, symbol in SECTOR_ROWS:
        item = _history_metrics(histories, symbol)
        ret = item.get("Ret_1M_pct")
        sector_values.append([
            _num(item.get("Close")),
            (ret / 100.0) if isinstance(ret, (int, float)) else "",
        ])
    if any(row[0] != "" for row in sector_values):
        updates.append({"range": DASH_SECTORS, "values": sector_values})

    by_sym = {str(row.get("Symbol") or "").upper(): row for row in scanner}
    preview = []
    try:
        focus_rows = read_range(spreadsheet, "'Focus & Watchlist'!A3:A5")
    except Exception:
        focus_rows = []
    for row in focus_rows:
        sym = str(row[0]).strip().upper() if row else ""
        item = by_sym.get(sym) or {}
        preview.append([_num(item.get("Close")), _num(item.get("Ext_50MA_ATR"))])
    if preview and any(cell != "" for row in preview for cell in row):
        updates.append({"range": f"'Focus & Watchlist'!C3:D{2 + len(preview)}", "values": preview})

    status = f"Evening EOD written {payload.get('run_ist') or ''}".strip()
    updates.append({"range": "'Scan Candidates'!B69", "values": [[status]]})
    updates.append({"range": "TODAY!B30", "values": [[status]]})
    updates.append({"range": "TODAY!D30", "values": [[payload.get("run_ist") or ""]]})
    return updates


def _journal_value_updates(spreadsheet, journal, by_sym, today, holidays) -> list[dict[str, Any]]:
    from .journal_stats import grade_stats, journal_computed_row, month_stats

    focus_rows = read_range(spreadsheet, "'Focus & Watchlist'!A3:M5")
    focus_industry = {}
    focus_screens = {}
    for row in focus_rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym:
            continue
        focus_screens[sym] = str(row[1]).strip() if len(row) > 1 else ""
        focus_industry[sym] = str(row[12]).strip() if len(row) > 12 else ""
    scan_rows = read_range(spreadsheet, "'Scan Candidates'!B6:C65")
    scan_industry = {}
    for row in scan_rows:
        sym = str(row[0]).strip().upper() if row else ""
        if sym:
            scan_industry[sym] = str(row[1]).strip() if len(row) > 1 else ""
    computed_rows = []
    one_r, days, pnl, realized, asset, industry = [], [], [], [], [], []
    for i in range(30):
        row = list(journal[i]) if i < len(journal) else []
        built = journal_computed_row(row, today, holidays, by_sym, scan_industry, focus_industry, focus_screens)
        one_r.append([built["one_r"]])
        days.append([built["days"]])
        pnl.append([built["pnl"]])
        realized.append([built["realized"]])
        asset.append([built["asset"]])
        industry.append([built["industry"]])
        while len(row) < 23:
            row.append("")
        row[6] = built["one_r"]
        row[10] = built["days"]
        row[11] = built["pnl"]
        row[12] = built["realized"]
        row[19] = built["asset"]
        row[22] = built["industry"]
        computed_rows.append(row)
    updates = [
        {"range": "'Trade Journal'!G3:G32", "values": one_r},
        {"range": "'Trade Journal'!K3:K32", "values": days},
        {"range": "'Trade Journal'!L3:L32", "values": pnl},
        {"range": "'Trade Journal'!M3:M32", "values": realized},
        {"range": "'Trade Journal'!T3:T32", "values": asset},
        {"range": "'Trade Journal'!W3:W32", "values": industry},
    ]
    tickers = [str(_safe(row, 2)) for row in computed_rows if str(_safe(row, 2)).strip()]
    day_vals = [built for built in (_num_or_none(_safe(row, 10)) for row in computed_rows) if built is not None]
    pnl_vals = [built for built in (_num_or_none(_safe(row, 11)) for row in computed_rows) if built is not None]
    r_vals = [built for built in (_num_or_none(_safe(row, 12)) for row in computed_rows) if built is not None]
    updates.append({"range": "'Trade Journal'!C33", "values": [[len(tickers)]]})
    updates.append({"range": "'Trade Journal'!K33:M33", "values": [[
        (sum(day_vals) / len(day_vals)) if day_vals else 0,
        sum(pnl_vals) if pnl_vals else 0,
        (sum(r_vals) / len(r_vals)) if r_vals else 0,
    ]]})
    grade_rows = []
    for grade in ("A", "B", "C", "A+B", None):
        grade_rows.append(grade_stats(computed_rows, grade))
    updates.append({"range": "'Trade Journal'!B37:F41", "values": grade_rows})
    month_labels = read_range(spreadsheet, "'Trade Journal'!A45:A58")
    month_values = []
    for row in month_labels:
        label = str(row[0]).strip() if row else ""
        month_values.append(month_stats(computed_rows, label or "ALL"))
    if month_values:
        updates.append({"range": f"'Trade Journal'!B45:O{44 + len(month_values)}", "values": month_values})
    split_rows = []
    for label in ("Stock", "ETF", "All"):
        picked = [
            row for row in computed_rows
            if str(_safe(row, 13)).strip() == "Closed" and (label == "All" or str(_safe(row, 19)) == label)
        ]
        stats = month_stats(picked, "ALL")
        split_rows.append([stats[0], stats[3], stats[4], stats[5], stats[6], stats[7], stats[8], stats[9], stats[10], stats[11], stats[12]])
    updates.append({"range": "'Trade Journal'!B62:L64", "values": split_rows})
    updates.append({"range": "'Trade Journal'!M62:M64", "values": [[month_stats(
        [row for row in computed_rows if str(_safe(row, 13)).strip() == "Closed" and (label == "All" or str(_safe(row, 19)) == label)],
        "ALL",
    )[13]] for label in ("Stock", "ETF", "All")]})
    buckets = [
        ("<=-1", lambda r: r is not None and r <= -1),
        (">-1", lambda r: r is not None and -1 < r <= 0),
        (">0", lambda r: r is not None and 0 < r <= 1),
        (">1", lambda r: r is not None and 1 < r <= 2),
        (">2", lambda r: r is not None and 2 < r <= 3),
        (">3", lambda r: r is not None and r > 3),
    ]
    closed = [row for row in computed_rows if str(_safe(row, 13)).strip() == "Closed"]
    bucket_counts = []
    for _label, pred in buckets:
        bucket_counts.append(sum(1 for row in closed if pred(_num_or_none(_safe(row, 12)))))
    total = sum(bucket_counts)
    bucket_rows = []
    for count in bucket_counts:
        bucket_rows.append(["—" if total == 0 else count / total, 0])
    bucket_rows.append(["—" if total == 0 else 1, total])
    updates.append({"range": "'Trade Journal'!I77:I82", "values": [[count] for count in bucket_counts]})
    updates.append({"range": "'Trade Journal'!J77:K83", "values": bucket_rows})
    return updates


def _safe(row: list[Any], idx: int) -> Any:
    return row[idx] if len(row) > idx else ""


def _num_or_none(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) else None


def _rs_rank_column(rs_mat: list[list[Any]], cand_mat: list[list[Any]]) -> list[list[Any]]:
    from .journal_stats import rs_ranks

    symbols = []
    scores = []
    for i in range(60):
        cand = cand_mat[i] if i < len(cand_mat) else []
        rs = rs_mat[i + 1] if i + 1 < len(rs_mat) else []
        symbols.append(cand[1] if len(cand) > 1 else "")
        scores.append(rs[0] if rs else "")
    return [[rank] for rank in rs_ranks(symbols, scores)]


def _scanner_stage_column(spreadsheet, by_sym) -> list[list[Any]]:
    rows = read_range(spreadsheet, "'Live Auto-Scanner'!A3:A38")
    out = []
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        item = by_sym.get(sym) or {}
        out.append([item.get("stage2") or ""])
    while len(out) < 36:
        out.append([""])
    return out[:36]


CSV_DATA_BLOCKS = (
    ("compute_status.csv", "A2", "A2:X19"),
    ("scan_candidates.csv", "A21", "A21:X420"),
    ("market_diary.csv", "Y2", "Y2:AN420"),
)


def write_csv_data_tab(spreadsheet, data_dir=None) -> list[str]:
    """Replace IMPORTDATA blocks on hidden CSV Data with plain values. The sheet does not fetch."""
    from pathlib import Path

    from .csv_export import DATA_DIR, read_csv

    root = Path(data_dir) if data_dir else DATA_DIR
    ensure_tab(spreadsheet, "CSV Data", hidden=True)
    written = []
    for filename, start, clear_range in CSV_DATA_BLOCKS:
        path = root / filename
        if not path.exists():
            continue
        headers, rows = read_csv(path)
        if not headers:
            continue
        values = [headers] + rows
        needed_rows = int("".join(ch for ch in start if ch.isdigit()) or "2") + len(values) + 2
        _ensure_rows(spreadsheet, "CSV Data", max(420, needed_rows))
        spreadsheet.values_clear(f"'CSV Data'!{clear_range}")
        end_col = _col_letter(len(headers))
        start_col = "".join(ch for ch in start if ch.isalpha())
        start_row = int("".join(ch for ch in start if ch.isdigit()))
        # Market diary starts at Y, so its width is measured from Y.
        if start_col != "A":
            end_col = _col_letter(_col_index(start_col) + len(headers) - 1)
        spreadsheet.values_update(
            f"'CSV Data'!{start_col}{start_row}:{end_col}{start_row + len(values) - 1}",
            params={"valueInputOption": "RAW"},
            body={"values": values},
        )
        written.append(filename)
    return written


def _col_index(letters: str) -> int:
    value = 0
    for char in letters:
        value = value * 26 + (ord(char) - 64)
    return value


def _col_letter(index: int) -> str:
    out = ""
    while index:
        index, rem = divmod(index - 1, 26)
        out = chr(65 + rem) + out
    return out


def _ensure_rows(spreadsheet, title: str, rows: int) -> None:
    ws = spreadsheet.worksheet(title)
    current = int(getattr(ws, "row_count", 0) or 0)
    if current >= rows:
        return
    spreadsheet.batch_update(
        {
            "requests": [
                {
                    "updateSheetProperties": {
                        "properties": {"sheetId": ws.id, "gridProperties": {"rowCount": rows}},
                        "fields": "gridProperties.rowCount",
                    }
                }
            ]
        }
    )


def now_ist_date():
    from .calendar import now_ist

    return now_ist().date()


def write_evening(spreadsheet, payload: dict[str, Any], cfg: dict[str, Any] | None = None) -> None:
    analysis = payload.get("analysis") or {}
    run_ist = payload.get("run_ist") or ""
    if payload.get("status") != "OK":
        write_status(
            spreadsheet,
            "evening",
            payload.get("status") or "FAILED",
            payload.get("reason") or "",
            run_ist,
            payload.get("delay_label") or "",
            payload.get("version") or "",
            cfg=cfg,
        )
        return

    diary = read_range(spreadsheet, "'Market Diary'!A3:J32") if output_enabled(cfg, "market_diary", "sheet_api") else []
    target = None
    first_blank = None
    for i, row in enumerate(diary):
        raw = row[0] if row else ""
        key = str(raw)[:10]
        if key == str(analysis.get("asOf")):
            target = i
            break
        if (raw == "" or raw is None) and first_blank is None:
            first_blank = i
    if target is None:
        target = first_blank
    updates = []
    if target is not None and output_enabled(cfg, "market_diary", "sheet_api"):
        rownum = target + 3
        existing = diary[target] if target < len(diary) else []
        def blank(idx):
            return idx >= len(existing) or existing[idx] in ("", None)
        mapping = [
            (0, analysis.get("asOf")),
            (1, analysis.get("niftyClose")),
            (2, analysis.get("regime")),
            (3, (analysis.get("pct20") or 0) / 100.0),
            (4, analysis.get("nh")),
            (5, analysis.get("nl")),
            (7, analysis.get("ewRatio")),
            (8, f"GitHub Actions/Yahoo EOD (n={analysis.get('valid_n')}/{analysis.get('uniN')})"),
            (9, analysis.get("notes")),
        ]
        for idx, value in mapping:
            if value not in (None, "") and blank(idx):
                col = chr(ord("A") + idx)
                updates.append({"range": f"'Market Diary'!{col}{rownum}", "values": [[value]]})
        if analysis.get("niftyStreak") is not None:
            updates.append({"range": f"'Market Diary'!K{rownum}", "values": [[analysis.get("niftyStreak")]]})

    if output_enabled(cfg, "scan_candidates", "sheet_api"):
        updates.extend([
            {"range": "'Scan Candidates'!A2:J2", "values": [[
                "Data As-Of", analysis.get("asOf"), "Run Time (IST)", run_ist, "Universe Coverage",
                f"{analysis.get('valid_n')}/{analysis.get('uniN')} ({analysis.get('failNote') or ''})",
                "Active Regime", analysis.get("regime"), "Source", payload.get("source") or "GitHub Actions + Yahoo EOD",
            ]]},
            {"range": "'Scan Candidates'!A6:N65", "values": analysis.get("candMat") or []},
            {"range": "'Scan Candidates'!P6:V30", "values": analysis.get("indMat") or []},
            {"range": "'Scan Candidates'!W5:X65", "values": analysis.get("rsMat") or []},
            {"range": "'Scan Candidates'!Y6:Y65", "values": _rs_rank_column(analysis.get("rsMat") or [], analysis.get("candMat") or [])},
            {"range": "'Scan Candidates'!Z4", "values": [["Jeff Sun Screen Flags (v4.0.0 — *R90/R95 exclude float & mcap; unavailable in Yahoo chart API)"]]},
            {"range": "'Scan Candidates'!Z5:AC65", "values": analysis.get("screenMat") or []},
            {"range": "'Config_Export'!A30:F31", "values": [
                ["Evening Breadth & Market Diary (GitHub Actions)", run_ist, analysis.get("asOf"), "OK",
                 f"{analysis.get('valid_n')}/{analysis.get('uniN')} fetched | >20D {analysis.get('pct20')}% | >50D {analysis.get('pct50')}% | Net NH/NL {(analysis.get('nh') or 0) - (analysis.get('nl') or 0)}",
                 payload.get("source") or ""],
                ["Nifty 500 Industry & Candidate Scan (GitHub Actions)", run_ist, analysis.get("asOf"), "OK",
                 f"{len(analysis.get('candidates') or [])} Stage-2 candidates | {len(analysis.get('industries') or [])} industries ranked ({analysis.get('failNote') or ''})",
                 payload.get("source") or ""],
            ]},
        ])
    cache_rows = [[
        "EOD CACHE — written by GitHub Actions v4.0.0. Do not edit.",
    ], [
        "Updated (IST)", run_ist, "Data As-Of", analysis.get("asOf"), "Coverage", f"{analysis.get('valid_n')}/{analysis.get('uniN')}",
    ], [
        "Symbol", "Industry", "Last Bar Date", "Close", "50-DMA", "200-DMA", "ATR14", "20D ADR%", "Avg Volume 20D", "Avg ₹ Volume 20D", "Status",
    ]]
    for item in payload.get("cache") or []:
        cache_rows.append([
            item.get("Symbol") or "", item.get("Industry") or "", item.get("Date") or "",
            _num(item.get("Close")), _num(item.get("SMA50")), _num(item.get("SMA200")), _num(item.get("ATR14")),
            (item["ADR20_pct"] / 100.0) if isinstance(item.get("ADR20_pct"), (int, float)) else "",
            _num(item.get("AvgVol20")), _num(item.get("AvgRupeeVol20")), item.get("Status") or "",
        ])
    if output_enabled(cfg, "eod_cache", "sheet_api"):
        ensure_tab(spreadsheet, "EOD_Cache", hidden=True)
        updates.append({"range": "EOD_Cache!A1:K600", "values": _pad(cache_rows, 11)})
    try:
        journal = read_range(spreadsheet, "'Trade Journal'!A3:AA32")
        updates.extend(_journal_value_updates(spreadsheet, journal, {}, now_ist_date(), list(cfg.get("holidays") or []) if cfg else []))
    except Exception:
        pass
    scanner_symbols = [
        [str(row.get("Symbol") or "").upper(), str(row.get("Industry") or "")]
        for row in payload.get("scanner_rows") or []
        if str(row.get("Symbol") or "").strip()
    ]
    if scanner_symbols:
        updates.append({
            "range": "'Scan Candidates'!A71:B96",
            "values": (scanner_symbols + [["", ""]] * max(0, 26 - len(scanner_symbols)))[:26],
        })
    updates.extend(_evening_dashboard_updates(spreadsheet, payload, cfg))
    batch_write(spreadsheet, updates)
    write_status(
        spreadsheet, "evening", "OK",
        f"Coverage {analysis.get('valid_n')}/{analysis.get('uniN')} | candidates {len(analysis.get('candidates') or [])}",
        run_ist, payload.get("delay_label") or "", payload.get("version") or "",
        cfg=cfg,
    )
