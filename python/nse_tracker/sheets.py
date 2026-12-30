"""Google Sheets read/write via a service-account JSON key. Writes are batched."""

from __future__ import annotations

import json
import os
from typing import Any

from .config import tracker_sheet_id

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]


def _client():
    import gspread
    from google.oauth2.service_account import Credentials

    raw = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "")
    if not raw:
        raise RuntimeError("GOOGLE_SERVICE_ACCOUNT_JSON is not set.")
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
    rows = read_range(spreadsheet, "'Live Auto-Scanner'!A3:B38")
    symbols, cats = [], {}
    for row in rows:
        sym = str(row[0]).strip().upper() if row else ""
        if not sym:
            continue
        symbols.append(sym)
        cats[sym] = str(row[1]).strip() if len(row) > 1 else ""
    return symbols, cats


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


def write_status(spreadsheet, job: str, status: str, detail: str, run_ist: str, delay_label: str, version: str) -> None:
    ensure_tab(spreadsheet, "Compute_Status", hidden=False)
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


def write_live(spreadsheet, payload: dict[str, Any]) -> None:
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
        updates.extend([
            {"range": f"'Live Auto-Scanner'!D3:D{2+n}", "values": stage},
            {"range": f"'Live Auto-Scanner'!F3:L{2+n}", "values": [
                [adr[i][0], ret[i][0], off[i][0], ltp[i][0], avg[i][0], sma[i][0], atr[i][0]] for i in range(n)
            ]},
        ])

    exec_rows = read_range(spreadsheet, "'9:45 AM Execution'!A4:A18")
    pvol_col, high_col, low_col = [], [], []
    for row in exec_rows:
        sym = str(row[0]).strip().upper() if row else ""
        item = by_sym.get(sym) or {}
        pvol_col.append([_num(item.get("pvol"))])
        high_col.append([_num(item.get("day_high"))])
        low_col.append([_num(item.get("day_low"))])
    if exec_rows:
        updates.extend([
            {"range": "'9:45 AM Execution'!C4:C18", "values": pvol_col},
            {"range": "'9:45 AM Execution'!H4:I18", "values": [[high_col[i][0], low_col[i][0]] for i in range(len(high_col))]},
        ])

    dash = []
    if isinstance(nifty.get("ltp"), (int, float)):
        dash.append({"range": "'Dashboard & Sizing'!B18", "values": [[nifty["ltp"]]]})
    if isinstance(nifty.get("sma20"), (int, float)):
        dash.append({"range": "'Dashboard & Sizing'!B19", "values": [[nifty["sma20"]]]})
    if isinstance(nifty.get("sma50"), (int, float)):
        dash.append({"range": "'Dashboard & Sizing'!B20", "values": [[nifty["sma50"]]]})
    if isinstance(nifty.get("ext_atr"), (int, float)):
        dash.append({"range": "'Dashboard & Sizing'!B22", "values": [[nifty["ext_atr"]]]})
    if isinstance(nifty.get("open"), (int, float)) and isinstance(nifty.get("prev_close"), (int, float)) and nifty["prev_close"]:
        gap = nifty["open"] / nifty["prev_close"] - 1
        text = (
            f"{gap * 100:.2f}% (open {nifty['open']} vs prev close {nifty['prev_close']})"
            + (" — CAUTION: NIFTY GAP UP > threshold (R426)" if payload.get("gap_caution") else " — no gap-up caution")
        )
        dash.append({"range": "'Dashboard & Sizing'!B58", "values": [[text]]})
    updates.extend(dash)
    batch_write(spreadsheet, updates)
    write_status(
        spreadsheet,
        "live",
        payload.get("status") or "OK",
        f"{len(payload.get('scanner') or [])} symbols | failed {len(payload.get('failed') or [])}",
        payload.get("run_ist") or "",
        payload.get("delay_label") or "",
        payload.get("version") or "",
    )


def write_evening(spreadsheet, payload: dict[str, Any]) -> None:
    analysis = payload.get("analysis") or {}
    run_ist = payload.get("run_ist") or ""
    if payload.get("status") != "OK":
        write_status(spreadsheet, "evening", payload.get("status") or "FAILED", payload.get("reason") or "", run_ist, payload.get("delay_label") or "", payload.get("version") or "")
        return

    diary = read_range(spreadsheet, "'Market Diary'!A3:J32")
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
    if target is not None:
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

    updates.extend([
        {"range": "'Scan Candidates'!A2:J2", "values": [[
            "Data As-Of", analysis.get("asOf"), "Run Time (IST)", run_ist, "Universe Coverage",
            f"{analysis.get('valid_n')}/{analysis.get('uniN')} ({analysis.get('failNote') or ''})",
            "Active Regime", analysis.get("regime"), "Source", payload.get("source") or "GitHub Actions + Yahoo EOD",
        ]]},
        {"range": "'Scan Candidates'!A6:N65", "values": analysis.get("candMat") or []},
        {"range": "'Scan Candidates'!P6:V30", "values": analysis.get("indMat") or []},
        {"range": "'Scan Candidates'!W5:X65", "values": analysis.get("rsMat") or []},
        {"range": "'Scan Candidates'!Z4", "values": [["Jeff Sun Screen Flags (v3.9.0 — *R90/R95 exclude float & mcap; unavailable in Yahoo chart API)"]]},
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
        "EOD CACHE — written by GitHub Actions v3.9.0. Do not edit.",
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
    ensure_tab(spreadsheet, "EOD_Cache", hidden=True)
    updates.append({"range": "EOD_Cache!A1:K600", "values": _pad(cache_rows, 11)})
    batch_write(spreadsheet, updates)
    write_status(
        spreadsheet, "evening", "OK",
        f"Coverage {analysis.get('valid_n')}/{analysis.get('uniN')} | candidates {len(analysis.get('candidates') or [])}",
        run_ist, payload.get("delay_label") or "", payload.get("version") or "",
    )
    if payload.get("chartink"):
        write_chartink(spreadsheet, payload["chartink"], run_ist, payload.get("version") or "")


def _chartink_summary_rows(chartink: dict[str, Any], run_ist: str) -> list[list[Any]]:
    breadth = chartink.get("breadth") or {}
    screens = chartink.get("screens") or {}
    cross = chartink.get("crosscheck") or {}
    rows = [
        ["Chartink input (read-only extra; trading rules unchanged)", run_ist],
        ["Breadth source", breadth.get("source_file") or breadth.get("reason") or ""],
        ["Breadth timestamp", breadth.get("timestamp") or ""],
        ["Breadth date", breadth.get("date_label") or ""],
        ["% stocks > 20-SMA", breadth.get("pct_above_20sma") if breadth.get("ok") else ""],
        ["% stocks > 50-SMA", breadth.get("pct_above_50sma") if breadth.get("ok") else ""],
        ["% stocks > 200-SMA", breadth.get("pct_above_200sma") if breadth.get("ok") else ""],
        ["52w new highs %", breadth.get("new_highs_pct") if breadth.get("ok") else ""],
        ["52w new lows %", breadth.get("new_lows_pct") if breadth.get("ok") else ""],
        ["Universe size", breadth.get("total_stocks") if breadth.get("ok") else ""],
        ["Screen files used", len(screens.get("screens") or [])],
        ["Chartink screen symbols", len(screens.get("symbols") or [])],
        ["Yahoo ∩ Chartink", len(cross.get("both") or [])],
        ["Yahoo only", len(cross.get("yahoo_only") or [])],
        ["Chartink only (not promoted)", len(cross.get("chartink_only") or [])],
        ["Note", breadth.get("note") or cross.get("note") or ""],
    ]
    return rows


def write_chartink(spreadsheet, chartink: dict[str, Any], run_ist: str, version: str) -> None:
    ensure_tab(spreadsheet, "Chartink_Breadth", hidden=False)
    summary = _chartink_summary_rows(chartink, run_ist)
    cross_header = ["Symbol", "Yahoo Stage 2", "Chartink screens", "Cross-check"]
    cross_rows = [cross_header]
    for item in (chartink.get("crosscheck") or {}).get("rows") or []:
        cross_rows.append([
            item.get("symbol") or "",
            item.get("yahoo_stage2") or "",
            item.get("chartink_screens") or "",
            item.get("crosscheck") or "",
        ])
    if len(cross_rows) == 1:
        screens = chartink.get("screens") or {}
        for sym in screens.get("symbols") or []:
            hits = (screens.get("by_symbol") or {}).get(sym) or []
            cross_rows.append([sym, "", ", ".join(hits), "CHARTINK_SCREEN"])
    batch_write(
        spreadsheet,
        [
            {"range": "Chartink_Breadth!A1:B16", "values": _pad(summary, 2)},
            {"range": "Chartink_Breadth!D1:G200", "values": _pad(cross_rows[:200], 4)},
        ],
    )
    write_status(
        spreadsheet,
        "chartink",
        "OK" if (chartink.get("breadth") or {}).get("ok") else "PARTIAL",
        f"{(chartink.get('breadth') or {}).get('source_file') or 'no breadth'} | screens {len((chartink.get('screens') or {}).get('screens') or [])}",
        run_ist,
        "Chartink CSV from this repo",
        version,
    )


def write_chartink_dashboard(spreadsheet, chartink: dict[str, Any], run_ist: str) -> None:
    ensure_tab(spreadsheet, "Breadth Summary", hidden=False)
    summary = _chartink_summary_rows(chartink, run_ist)
    history = [["Timestamp", "Date", "% >20sma", "% >50sma", "% >200sma", "52w NH %", "52w NL %", "Total stocks", "Source file"]]
    breadth = chartink.get("breadth") or {}
    if breadth.get("ok"):
        history.append([
            breadth.get("timestamp") or "",
            breadth.get("date_label") or "",
            breadth.get("pct_above_20sma") if breadth.get("pct_above_20sma") is not None else "",
            breadth.get("pct_above_50sma") if breadth.get("pct_above_50sma") is not None else "",
            breadth.get("pct_above_200sma") if breadth.get("pct_above_200sma") is not None else "",
            breadth.get("new_highs_pct") if breadth.get("new_highs_pct") is not None else "",
            breadth.get("new_lows_pct") if breadth.get("new_lows_pct") is not None else "",
            breadth.get("total_stocks") if breadth.get("total_stocks") is not None else "",
            breadth.get("source_file") or "",
        ])
    batch_write(
        spreadsheet,
        [
            {"range": "'Breadth Summary'!A1:B16", "values": _pad(summary, 2)},
            {"range": "'Breadth Summary'!A18:I19", "values": _pad(history, 9)},
        ],
    )
