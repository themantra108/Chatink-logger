"""v4.0.0 sheet ranges. The checked-in map is the source of truth."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = ROOT / "config" / "layout_v4.json"

# Live and evening write targets.
TODAY_QUEUE = "TODAY!A32:O46"
TODAY_STATUS = "TODAY!B30"
TODAY_UPDATED = "TODAY!D30"
SCANNER_STAGE = "'Live Auto-Scanner'!D3:D38"
SCANNER_METRICS = "'Live Auto-Scanner'!F3:L38"
SCANNER_SYMBOLS = "'Live Auto-Scanner'!A3:B38"
SECTION_C_SYMBOLS = "'Scan Candidates'!A71:B96"
SECTION_C_STATUS = "'Scan Candidates'!B69"
JOURNAL_ROWS = "'Trade Journal'!A3:AA32"
JOURNAL_CUE = "'Trade Journal'!P3:P32"
JOURNAL_T3 = "'Trade Journal'!Q3:Q32"
JOURNAL_TRAIL = "'Trade Journal'!R3:R32"
JOURNAL_STALL = "'Trade Journal'!AA3:AA32"
FOCUS_LIST = "'Focus & Watchlist'!A3:O7"
DASH_NIFTY = "'Dashboard & Sizing'!B19:B21"
DASH_EXT = "'Dashboard & Sizing'!B23"
DASH_BREADTH_PROXY = "'Dashboard & Sizing'!B24"
DASH_DEATH_CROSS = "'Dashboard & Sizing'!B32"
DASH_UNIVERSE_BREADTH = "'Dashboard & Sizing'!B33:B34"
DASH_GAP = "'Dashboard & Sizing'!B66"
DASH_SECTORS = "'Dashboard & Sizing'!J20:K25"
DASH_EQUAL_WEIGHT = "'Dashboard & Sizing'!I29:J29"
PARAMS = "'Dashboard & Sizing'!B3:B15"
DISPATCH = "'Dashboard & Sizing'!A39:F47"
HOLIDAYS = "'Rules & Screens'!A80:A89"
MACRO_EVENTS = "'Rules & Screens'!G80:I110"
GATES = "'Rules & Screens'!H113:H117"
CONFIG_EXPORT = "Config_Export!A3:F25"
EVENING_HEARTBEAT = "'Config_Export'!A30:F31"

# Weekly email reads. These replaced the v3.9.0 cells.
WEEKLY_READS = {
    "regime": "'Dashboard & Sizing'!B11",
    "nifty_ext": "'Dashboard & Sizing'!B23",
    "nifty_ext_status": "'Dashboard & Sizing'!D23",
    "breadth": "'Dashboard & Sizing'!B51",
    "death_cross": "'Dashboard & Sizing'!B32",
    "up_streak": "'TODAY'!B24",
    "stcg": "'Dashboard & Sizing'!A62",
    "win_audit": "'Dashboard & Sizing'!B67",
}
WEEKLY_CHECKLIST = "'Trade Journal'!A66:D73"
MORNING_QUEUE = "TODAY!A32:O46"

QUEUE_HEADERS = [
    "Symbol",
    "Verdict (GitHub)",
    "Qty",
    "S1",
    "S2",
    "S3 (LoD)",
    "T1 +2R",
    "Kite Order Text",
    "PVol",
    "LoD %",
    "LTP",
    "Max Entry",
    "Trigger (M30 ORH)",
    "GTT Limit Cap",
    "Updated (IST)",
]

SECTOR_ROWS = [
    (20, "BANKBEES"),
    (21, "ITBEES"),
    (22, "PHARMABEES"),
    (23, "AUTOBEES"),
    (24, "PSUBNKBEES"),
    (25, "INFRABEES"),
]

# Ranges the v3.9.0 engine wrote or read. v4.0.0 must not use them.
STALE_RANGES = [
    "'Dashboard & Sizing'!B18",
    "'Dashboard & Sizing'!B22",
    "'Dashboard & Sizing'!B58",
    "'Dashboard & Sizing'!B49",
    "'Dashboard & Sizing'!A54",
    "'Dashboard & Sizing'!B59",
    "'TODAY'!B15",
    "'9:45 AM Execution'!C4:C18",
    "'9:45 AM Execution'!H4:I18",
    "'9:45 AM Execution'!A4:P18",
]


def load_layout_map(path: str | Path | None = None) -> dict[str, Any]:
    map_path = Path(path) if path else MAP_PATH
    with map_path.open(encoding="utf-8") as fh:
        data = json.load(fh)
    if data.get("version") != "v4.0.0":
        raise ValueError(f"Unexpected layout map version: {data.get('version')}")
    return data


def a1(tab: str, range_: str) -> str:
    quoted = f"'{tab}'" if (" " in tab or "&" in tab) else tab
    return f"{quoted}!{range_}"
