import json
from pathlib import Path

from nse_tracker import layout
from nse_tracker.journal_cues import cue_for_row
from nse_tracker.layout import QUEUE_HEADERS, STALE_RANGES, WEEKLY_READS, a1, load_layout_map
from nse_tracker.queue import build_queue, death_cross_text

ROOT = Path(__file__).resolve().parents[2]
ENGINE_FILES = [
    ROOT / "python" / "nse_tracker" / "sheets.py",
    ROOT / "python" / "nse_tracker" / "cli.py",
    ROOT / "python" / "nse_tracker" / "layout.py",
]


def test_layout_map_matches_engine_ranges_and_headers():
    mapped = load_layout_map()
    writes = {(item["tab"], item["range"]): item for item in mapped["github_writes"]}
    assert ("TODAY", "A32:O46") in writes
    assert list(writes[("TODAY", "A32:O46")]["columns"].values()) == QUEUE_HEADERS
    assert layout.TODAY_QUEUE == a1("TODAY", "A32:O46")
    assert layout.TODAY_UPDATED == a1("TODAY", "D30")
    assert layout.SCANNER_STAGE == a1("Live Auto-Scanner", "D3:D38")
    assert layout.SCANNER_METRICS == a1("Live Auto-Scanner", "F3:L38")
    assert layout.DASH_NIFTY == a1("Dashboard & Sizing", "B19:B21")
    assert layout.DASH_EXT == a1("Dashboard & Sizing", "B23")
    assert layout.DASH_GAP == a1("Dashboard & Sizing", "B66")
    assert layout.DASH_SECTORS == a1("Dashboard & Sizing", "J20:K25")
    assert layout.DASH_EQUAL_WEIGHT == a1("Dashboard & Sizing", "I29:J29")
    assert layout.JOURNAL_CUE == a1("Trade Journal", "P3:P32")
    assert layout.JOURNAL_TRAIL == a1("Trade Journal", "R3:R32")
    assert layout.JOURNAL_STALL == a1("Trade Journal", "AA3:AA32")
    assert layout.JOURNAL_T3 == a1("Trade Journal", "Q3:Q32")
    assert layout.SECTION_C_STATUS == a1("Scan Candidates", "B69")
    reads = {(item["tab"], item["range"]) for item in mapped["github_reads"]}
    assert ("Focus & Watchlist", "A3:O7") in reads
    assert ("Dashboard & Sizing", "B3:B15") in reads
    assert ("Dashboard & Sizing", "A39:F47") in reads
    assert ("Trade Journal", "A66:D73") in reads
    assert WEEKLY_READS["nifty_ext"] == a1("Dashboard & Sizing", "B23")
    assert WEEKLY_READS["breadth"] == a1("Dashboard & Sizing", "B51")
    assert WEEKLY_READS["up_streak"] in {a1("TODAY", "B24"), "'TODAY'!B24"}
    assert WEEKLY_READS["win_audit"] == a1("Dashboard & Sizing", "B67")
    assert WEEKLY_READS["stcg"] == a1("Dashboard & Sizing", "A62")
    sector = writes[("Dashboard & Sizing", "J20:K25")]
    assert sector["rows"]["20"] == "BANKBEES"
    assert sector["columns"]["J"] == "LTP"
    scanner = writes[("Live Auto-Scanner", "F3:L38")]
    assert scanner["columns"]["F"] == "20D ADR%"
    assert scanner["columns"]["L"] == "ATR(14)"


def test_missing_compute_status_does_not_stop_the_evening_guard():
    from nse_tracker.cli import _recent_ok

    class MissingTab:
        def values_get(self, _a1):
            raise RuntimeError("Unable to parse range: Compute_Status!A2:C20")

        def worksheet(self, _title):
            raise RuntimeError("missing")

        def add_worksheet(self, title, rows, cols):
            raise RuntimeError("Unable to parse range: Compute_Status!A2:C20")

    assert _recent_ok(MissingTab(), "evening", 40) is False


def test_csv_data_blocks_and_hidden_status_tab():
    from nse_tracker.sheets import CSV_DATA_BLOCKS

    assert CSV_DATA_BLOCKS[0][1] == "A2"
    assert CSV_DATA_BLOCKS[1][1] == "A21"
    assert CSV_DATA_BLOCKS[2][1] == "Y2"
    source = (ROOT / "python" / "nse_tracker" / "sheets.py").read_text(encoding="utf-8")
    assert 'ensure_tab(spreadsheet, "Compute_Status", hidden=True)' in source
    assert "=IMPORTDATA(" not in source


def test_engine_sources_do_not_use_stale_v39_ranges():
    blob = "\n".join(path.read_text(encoding="utf-8") for path in ENGINE_FILES)
    # layout.py lists the stale ranges on purpose so this test can name them.
    engine = (ROOT / "python" / "nse_tracker" / "sheets.py").read_text(encoding="utf-8")
    engine += (ROOT / "python" / "nse_tracker" / "cli.py").read_text(encoding="utf-8")
    for stale in STALE_RANGES:
        assert stale not in engine
    assert "9:45 AM Execution" not in engine
    assert json.loads((ROOT / "config" / "layout_v4.json").read_text(encoding="utf-8"))["version"] == "v4.0.0"
    assert blob


def test_queue_and_journal_cues_use_sheet_parameters():
    cfg = {
        "rules": {
            "active_regime": "Selective",
            "lod_cap_atr": 0.60,
            "min_rvol": 1.5,
            "nifty_extension_pause_atr": 4.0,
            "max_new_entries_per_session": 3,
            "stall_min_days": 3,
            "stall_max_r": 0.5,
        },
        "dispatch": {"Equity|Selective": {"max_ext_50ma_atr": 3.5, "require_rvol": True}, "ETF|Selective": {"max_ext_50ma_atr": 3.5}},
    }
    focus = [{"symbol": "AAA", "chart_gate": "A-Rated (VCP+Linear)", "earnings": "None in 10d", "earnings_checked": "2026-12-30", "gap_resistance": ""}]
    scanner = [{
        "symbol": "AAA",
        "category": "Focus",
        "tier": "FOCUS READY",
        "ltp": 110.0,
        "day_high": 112.0,
        "day_low": 104.0,
        "atr14": 10.0,
        "pvol": 1.8,
        "m30": {"ok": True, "m30_orh": 108.0, "m30_orl": 101.0},
    }]
    from datetime import date, datetime

    from nse_tracker.calendar import IST

    rows = build_queue(
        focus,
        scanner,
        cfg,
        {
            "run_ist": "2026-12-30 10:00 IST",
            "today": date(2026, 12, 30),
            "holidays": [],
            "death_cross": death_cross_text(100, 99, "NO"),
            "nifty_ext": 1.0,
            "entries_today": 0,
            "one_r": 193,
            "max_pos_inr": 13750,
            "exec_mode": "9:45 AM ORH",
            "macro_block": False,
            "now": datetime(2026, 12, 30, 10, 0, tzinfo=IST),
        },
    )
    assert len(rows) == 15
    assert len(rows[0]) == len(QUEUE_HEADERS)
    assert rows[0][0] == "AAA"
    assert rows[0][1].startswith("GO — KITE CNC")
    assert rows[0][5] == 104.0
    cue = cue_for_row(
        ["", "2026-12-20", "AAA", "", 100, 95, "", 10, "", "", 5, "", "", "Open"],
        {"ltp": 101, "sma10": 102, "prev_close": 101, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        cfg,
    )
    assert cue["trail"] == 102
    assert cue["stall"].startswith("Consider")
    assert cue["t3"] == 106
