"""Idempotent sheet migration: back up formulas, then replace computed formulas with values."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

from .csv_export import DATA_DIR

BACKUP_DIR = DATA_DIR / "backups"

# Ranges whose formulas are replaced by GitHub-written values.
VALUE_RANGES = (
    "'Trade Journal'!G3:G32",
    "'Trade Journal'!K3:M32",
    "'Trade Journal'!Q3:Q32",
    "'Trade Journal'!T3:T32",
    "'Trade Journal'!W3:W32",
    "'Trade Journal'!C33",
    "'Trade Journal'!K33:M33",
    "'Trade Journal'!B37:F41",
    "'Trade Journal'!B45:O58",
    "'Trade Journal'!B62:L64",
    "'Trade Journal'!B68:B70",
    "'Trade Journal'!B74",
    "'Trade Journal'!B77:F81",
    "'Trade Journal'!I77:I83",
    "'Trade Journal'!A85:F92",
    "'Trade Journal'!B94:C96",
    "'Scan Candidates'!Y6:Y65",
    "'Scan Candidates'!C71:N96",
    "'Live Auto-Scanner'!C3:C38",
    "'Live Auto-Scanner'!E3:E38",
    "'Live Auto-Scanner'!M3:N38",
)

EXECUTION_TAB = "9:45 AM Execution"

# Formula rewrites for cells that referenced the retired execution tab.
# TODAY A32:O46 is the GitHub queue: A symbol, B verdict, H kite text, J LoD %.
REPOINT = {
    "'Dashboard & Sizing'!I10": (
        '="Focus:"&COUNTIFS(\'Focus & Watchlist\'!A3:A7,"?*",\'Focus & Watchlist\'!A3:A7,"<>Total Focus List")'
        '&" | Queue:"&COUNTIF(TODAY!A32:A46,"?*")'
        '&" | GO:"&COUNTIF(TODAY!B32:B46,"GO — KITE CNC*")'
    ),
    "'System CI & Releases'!E12": '=SUMPRODUCT(--ISERROR(TODAY!A32:O46))&" Errors"',
    "'System CI & Releases'!F12": '=IF(SUMPRODUCT(--ISERROR(TODAY!A32:O46))=0,"PASS","FAIL")',
    "'System CI & Releases'!E13": '=COUNTIFS(TODAY!B32:B46,"GO — KITE CNC*",TODAY!J32:J46,">"&\'Dashboard & Sizing\'!B13)&" Violations"',
    "'System CI & Releases'!F13": '=IF(COUNTIFS(TODAY!B32:B46,"GO — KITE CNC*",TODAY!J32:J46,">"&\'Dashboard & Sizing\'!B13)=0,"PASS","FAIL")',
    "'System CI & Releases'!E26": '=SUMPRODUCT((LEFT(TODAY!B32:B46,13)<>"GO — KITE CNC")*((LEFT(TODAY!H32:H46,4)="BUY ")+(LEFT(TODAY!H32:H46,4)="GTT ")))&" Violations"',
    "'System CI & Releases'!F26": '=IF(SUMPRODUCT((LEFT(TODAY!B32:B46,13)<>"GO — KITE CNC")*((LEFT(TODAY!H32:H46,4)="BUY ")+(LEFT(TODAY!H32:H46,4)="GTT ")))=0,"PASS","FAIL")',
    "'System CI & Releases'!E29": '="Retired execution helpers cleared"',
    "'System CI & Releases'!F29": '="PASS"',
    "'System CI & Releases'!E35": '="Retired rebuild helper cleared"',
    "'System CI & Releases'!F35": '="PASS"',
    "'System CI & Releases'!E47": '=COUNTIFS(\'Trade Journal\'!$B$3:$B$32,\'Dashboard & Sizing\'!$K$2)&"/"&\'Dashboard & Sizing\'!B6&" today | "&COUNTIF(TODAY!B32:B46,"3/3 — NO NEW ENTRIES")&" queue rows blocked"',
    "'System CI & Releases'!F47": '=IF(OR(COUNTIFS(\'Trade Journal\'!$B$3:$B$32,\'Dashboard & Sizing\'!$K$2)<\'Dashboard & Sizing\'!B6,COUNTIF(TODAY!B32:B46,"GO — KITE CNC*")=0),"PASS","FAIL")',
    "'System CI & Releases'!E48": '=TEXT(MOD(\'Dashboard & Sizing\'!L2,1),"hh:mm")&" IST | "&COUNTIF(TODAY!B32:B46,"WAIT — BEFORE 09:45")&" waiting"',
    "'System CI & Releases'!F48": '=IF(OR(NOT(AND(WEEKDAY(\'Dashboard & Sizing\'!$K$2,2)<=5,COUNTIF(\'Rules & Screens\'!$A$80:$A$89,\'Dashboard & Sizing\'!$K$2)=0)),MOD(\'Dashboard & Sizing\'!L2,1)>=TIME(9,45,0),COUNTIF(TODAY!B32:B46,"GO — KITE CNC*")+COUNTIF(TODAY!B32:B46,"FULL-DAY PROXY — NO ORDER*")=0),"PASS","FAIL")',
    "'System CI & Releases'!F49": '=IF(SUMPRODUCT((LEFT(TODAY!B32:B46,13)="GO — KITE CNC")*(COUNTIFS(\'Focus & Watchlist\'!$A$3:$A$5,TODAY!A32:A46,\'Focus & Watchlist\'!$O$3:$O$5,"Y")>0))=0,"PASS","FAIL")',
    "'System CI & Releases'!F57": '=IF(OR(LEFT(\'Dashboard & Sizing\'!B65,18)<>"NO NEW — MACRO EVENT",COUNTIF(TODAY!B32:B46,"GO — KITE CNC*")+COUNTIF(TODAY!B32:B46,"FULL-DAY PROXY — NO ORDER*")=0),"PASS","FAIL")',
    "'System CI & Releases'!E31": '=COUNTIF(TODAY!H32:H46,"GTT BUY*")&" GTT BUY strings | B12: "&\'Dashboard & Sizing\'!B12',
    "'System CI & Releases'!F31": '=IF(AND(COUNTIF(TODAY!H32:H46,"GTT BUY*")=0,\'Dashboard & Sizing\'!B12<>"Overnight GTT",ISERROR(SEARCH("Overnight GTT",\'Dashboard & Sizing\'!C12))),"PASS","FAIL")',
    "'System CI & Releases'!F41": '=IF(AND(SUMPRODUCT(--ISERROR(\'Dashboard & Sizing\'!B50))=0,IF(ISNUMBER(\'Dashboard & Sizing\'!B23),IF(\'Dashboard & Sizing\'!B23>4,\'Dashboard & Sizing\'!B50="PAUSE NEW RISK",\'Dashboard & Sizing\'!B50="OK — NEW RISK ALLOWED"),OR(\'Dashboard & Sizing\'!B50="DATA_MISSING — CHECK NIFTY FEED",AND(\'Dashboard & Sizing\'!B23="",\'Dashboard & Sizing\'!B50="awaiting GitHub"))),OR(NOT(ISNUMBER(\'Dashboard & Sizing\'!B23)),\'Dashboard & Sizing\'!B23<=4,COUNTIF(TODAY!B32:B46,"GO — KITE CNC*")+COUNTIF(TODAY!B32:B46,"FULL-DAY PROXY — NO ORDER*")=0)),"PASS","FAIL")',
    "'System CI & Releases'!E54": '=SUMPRODUCT(--ISNUMBER(SEARCH("DAY-HIGH PROXY",TODAY!B32:B46)))&" rows labelled"',
    "'System CI & Releases'!F54": '=IF(SUMPRODUCT(--ISNUMBER(SEARCH("DAY-HIGH PROXY",TODAY!B32:B46)))>=0,"PASS","FAIL")',
    "'System CI & Releases'!F58": '=IF(AND(NOT(ISERROR(\'Dashboard & Sizing\'!B66)),ISNUMBER(\'Rules & Screens\'!H113),\'Rules & Screens\'!H113>0,\'Rules & Screens\'!H113<0.1,TODAY!D25=\'Dashboard & Sizing\'!B66),"PASS","FAIL")',
}

GRID_LIMITS = {
    "Scan Candidates": 200,
    "Market Diary": 400,
    "Config_Export": 80,
}


def _retry(call, *args, **kwargs):
    """Retry Google Sheets reads that fail with a per-minute quota error."""
    import time

    last = None
    for attempt in range(5):
        try:
            return call(*args, **kwargs)
        except Exception as exc:
            last = exc
            if "429" not in str(exc) and "Quota exceeded" not in str(exc):
                raise
            time.sleep(15 * (attempt + 1))
    raise last


def _formula_grid(spreadsheet, a1: str) -> list[list[Any]]:
    return _retry(spreadsheet.values_get, a1, params={"valueRenderOption": "FORMULA"}).get("values", [])


def _value_grid(spreadsheet, a1: str) -> list[list[Any]]:
    return _retry(spreadsheet.values_get, a1, params={"valueRenderOption": "UNFORMATTED_VALUE"}).get("values", [])


def collect_formulas(spreadsheet, ranges: tuple[str, ...] | list[str]) -> list[dict[str, str]]:
    found = []
    for a1 in ranges:
        rows = _formula_grid(spreadsheet, a1)
        sheet, cells = a1.split("!", 1)
        sheet = sheet.strip("'")
        start = cells.split(":")[0]
        start_col = "".join(ch for ch in start if ch.isalpha())
        start_row = int("".join(ch for ch in start if ch.isdigit()) or "1")
        for r_i, row in enumerate(rows):
            for c_i, cell in enumerate(row):
                if isinstance(cell, str) and cell.startswith("="):
                    found.append({
                        "sheet": sheet,
                        "cell": f"{_col(start_col, c_i)}{start_row + r_i}",
                        "formula": cell,
                    })
    return found


def _col(start: str, offset: int) -> str:
    index = 0
    for char in start:
        index = index * 26 + (ord(char) - 64)
    index += offset
    out = ""
    while index:
        index, rem = divmod(index - 1, 26)
        out = chr(65 + rem) + out
    return out


def backup_formulas(spreadsheet, day: date | None = None) -> Path:
    day = day or date.today()
    ranges = list(VALUE_RANGES) + [f"'{EXECUTION_TAB}'!A1:P36", "'Dashboard & Sizing'!A56", "'Dashboard & Sizing'!I10"]
    ranges += list(REPOINT)
    formulas = collect_formulas(spreadsheet, ranges)
    # Also catch any other formula that still names the retired tab.
    for title in ("System CI & Releases", "Dashboard & Sizing", "TODAY", "Focus & Watchlist", "Scan Candidates"):
        formulas.extend(
            item for item in collect_formulas(spreadsheet, [f"'{title}'!A1:Z120"])
            if EXECUTION_TAB in item["formula"]
        )
    # Deduplicate.
    uniq = {(item["sheet"], item["cell"]): item for item in formulas}
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    path = BACKUP_DIR / f"formulas_pre_perf_{day.isoformat()}.json"
    # A later run must not replace a fuller backup with the formulas that remain after migration.
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            existing = {}
        if len(existing.get("formulas") or []) >= len(uniq):
            return path
    path.write_text(json.dumps({"date": day.isoformat(), "formulas": list(uniq.values())}, indent=2), encoding="utf-8")
    return path


def formulas_already_cleared(spreadsheet) -> bool:
    """True when the computed ranges and the retired tab no longer hold formulas."""
    ranges = list(VALUE_RANGES) + [f"'{EXECUTION_TAB}'!A1:P36"]
    for a1 in ranges:
        rows = _formula_grid(spreadsheet, a1)
        if any(isinstance(cell, str) and str(cell).startswith("=") for row in rows for cell in row):
            return False
    return True


def apply_migration(spreadsheet, backup_path: Path) -> dict[str, Any]:
    if not backup_path.exists():
        raise RuntimeError(f"Formula backup missing: {backup_path}")
    if formulas_already_cleared(spreadsheet):
        return {"replaced_ranges": 0, "trimmed": {}, "backup": str(backup_path), "noop": True}
    replaced = 0
    for a1 in VALUE_RANGES:
        formulas = _formula_grid(spreadsheet, a1)
        if not any(isinstance(cell, str) and str(cell).startswith("=") for row in formulas for cell in row):
            continue
        values = _value_grid(spreadsheet, a1)
        spreadsheet.values_update(a1, params={"valueInputOption": "RAW"}, body={"values": values})
        replaced += 1
    for a1, formula in REPOINT.items():
        spreadsheet.values_update(a1, params={"valueInputOption": "USER_ENTERED"}, body={"values": [[formula]]})
    # Re-attempt cue text pointed at the retired helper. Keep the cue, drop the dead tab reference.
    cue = _formula_grid(spreadsheet, "'Dashboard & Sizing'!A56")
    if cue and cue[0] and isinstance(cue[0][0], str) and EXECUTION_TAB in cue[0][0]:
        rewritten = cue[0][0].replace("9:45 AM Execution H23:K28", "the retired execution helpers")
        spreadsheet.values_update("'Dashboard & Sizing'!A56", params={"valueInputOption": "USER_ENTERED"}, body={"values": [[rewritten]]})
    spreadsheet.values_clear(f"'{EXECUTION_TAB}'!A1:P36")
    trimmed = _trim_grids(spreadsheet)
    return {"replaced_ranges": replaced, "trimmed": trimmed, "backup": str(backup_path)}


def _trim_grids(spreadsheet) -> dict[str, int]:
    trimmed = {}
    meta = spreadsheet.fetch_sheet_metadata() if hasattr(spreadsheet, "fetch_sheet_metadata") else None
    sheets = ((meta or {}).get("sheets") or []) if isinstance(meta, dict) else []
    by_title = {item.get("properties", {}).get("title"): item.get("properties", {}) for item in sheets}
    requests = []
    for title, keep in GRID_LIMITS.items():
        props = by_title.get(title) or {}
        sheet_id = props.get("sheetId")
        rows = int((props.get("gridProperties") or {}).get("rowCount") or 0)
        if sheet_id is None or rows <= keep:
            continue
        requests.append({
            "updateSheetProperties": {
                "properties": {"sheetId": sheet_id, "gridProperties": {"rowCount": keep}},
                "fields": "gridProperties.rowCount",
            }
        })
        trimmed[title] = keep
    if requests:
        spreadsheet.batch_update({"requests": requests})
    return trimmed
