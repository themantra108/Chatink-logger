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
    return updates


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
    if output_enabled(cfg, "eod_cache", "sheet_api"):
        ensure_tab(spreadsheet, "EOD_Cache", hidden=True)
        updates.append({"range": "EOD_Cache!A1:K600", "values": _pad(cache_rows, 11)})
    batch_write(spreadsheet, updates)
    write_status(
        spreadsheet, "evening", "OK",
        f"Coverage {analysis.get('valid_n')}/{analysis.get('uniN')} | candidates {len(analysis.get('candidates') or [])}",
        run_ist, payload.get("delay_label") or "", payload.get("version") or "",
        cfg=cfg,
    )
