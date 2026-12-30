"""Existing queue and config branches. No threshold changes."""

from datetime import date, datetime

from nse_tracker.calendar import IST
from nse_tracker.config import load_config, output_enabled, tracker_sheet_id
from nse_tracker.queue import build_queue_row, death_cross_text, earnings_ok, macro_blocks, queue_symbols


def _cfg():
    return load_config()


def test_earnings_warn_and_missing_check():
    today = date(2026, 12, 30)
    ok, reason = earnings_ok({"earnings": "2027-01-05", "earnings_checked": "2026-12-30"}, today, [])
    assert ok is False and reason == "WARN — EARNINGS"
    ok, reason = earnings_ok({"earnings": "", "earnings_checked": ""}, today, [])
    assert ok is False and reason == "BLOCK — EARNINGS DATE"
    ok, _reason = earnings_ok({"earnings": "2026-12-01"}, today, [])
    assert ok is True


def test_macro_us_event_blocks_same_session():
    assert macro_blocks([["2026-12-30", "FOMC", "US"]], date(2026, 12, 30), []) is True
    # Saturday US date maps back to the prior NSE session, Friday 25 Dec 2026.
    assert macro_blocks([["2026-12-26", "CPI", "US"]], date(2026, 12, 25), []) is True
    assert macro_blocks([["2026-12-26", "CPI", "US"]], date(2026, 12, 28), []) is False


def test_death_cross_missing_feed():
    assert death_cross_text(None, 100, "YES").startswith("DATA_MISSING")


def test_queue_edge_verdicts():
    cfg = _cfg()
    context = {
        "run_ist": "2026-12-30 10:00 IST",
        "today": date(2026, 12, 30),
        "holidays": [],
        "death_cross": "CLEAR",
        "nifty_ext": 1.0,
        "entries_today": 0,
        "one_r": 193.0,
        "max_pos_inr": 13750.0,
        "exec_mode": "9:45 AM ORH",
        "macro_block": False,
        "now": datetime(2026, 12, 30, 10, 0, tzinfo=IST),
    }
    missing = build_queue_row("AAA", None, None, cfg, context)
    assert missing[1] == "NOT IN SCANNER"
    quote = {
        "symbol": "AAA",
        "category": "Focus",
        "tier": "FOCUS READY",
        "ltp": 110.0,
        "day_high": 112.0,
        "day_low": 104.0,
        "atr14": 10.0,
        "pvol": 1.8,
        "m30": {"ok": False},
    }
    focus = {
        "symbol": "AAA",
        "chart_gate": "A-Rated (VCP+Linear)",
        "earnings": "None in 10d",
        "earnings_checked": "2026-12-30",
        "gap_resistance": "",
    }
    proxy = build_queue_row("AAA", quote, focus, cfg, context)
    assert "DAY-HIGH PROXY" in proxy[1]
    feed = build_queue_row("AAA", {**quote, "day_low": None, "m30": {"ok": True, "m30_orh": 108}}, focus, cfg, context)
    assert feed[1] == "WARN — PRICE FEED"
    nifty = build_queue_row("AAA", {**quote, "m30": {"ok": True, "m30_orh": 108}}, focus, cfg, {**context, "death_cross": "DATA_MISSING — CHECK NIFTY FEED"})
    assert nifty[1] == "WARN — NIFTY FEED"
    tiny = build_queue_row(
        "AAA",
        {**quote, "m30": {"ok": True, "m30_orh": 108}},
        focus,
        cfg,
        {**context, "one_r": 0.1, "max_pos_inr": 1},
    )
    assert tiny[1] == "SKIP (TICKET)"
    absent = build_queue_row("AAA", {**quote, "m30": {"ok": True, "m30_orh": 108}}, None, cfg, context)
    assert absent[1] == "NOT IN FOCUS LIST"


def test_queue_symbols_include_ready_etf_inside_cap():
    cfg = _cfg()
    names = queue_symbols(
        [{"symbol": "AAA"}],
        [{"symbol": "NIFTYBEES", "category": "Fixed ETF", "tier": "FOCUS READY", "ext_50": 1.0}],
        cfg,
    )
    assert names == ["AAA", "NIFTYBEES"]


def test_watchlist_symbols_skip_ipo_names_and_keep_focus_order():
    from nse_tracker.sheet_params import read_watchlist_symbols
    from tests.fakes import FakeSpreadsheet

    sheet = FakeSpreadsheet({
        "'Focus & Watchlist'!A3:B7": [
            ["ENGINERSIN", "Strongest Movers"],
            ["WELSPUNLIV", "Pullback"],
            ["CYIENT", "IT"],
            ["Total Focus List", "3"],
        ],
        "'Focus & Watchlist'!A10:B40": [
            ["STYLEBAAZA", "Stalk"],
            ["Lalbaba Engineering", "IPO Stalk"],
            ["PRIVISCL", "Auto-Pass"],
            ["CYIENT", "Auto-Pass"],
        ],
    })
    symbols, cats = read_watchlist_symbols(sheet)
    assert symbols == ["ENGINERSIN", "WELSPUNLIV", "CYIENT", "STYLEBAAZA", "PRIVISCL"]
    assert cats["CYIENT"] == "Focus"
    assert "TCPLPACK" not in symbols
    from nse_tracker.sheet_params import read_scanner_symbols
    live_symbols, live_cats = read_scanner_symbols(sheet)
    assert live_symbols == symbols
    assert live_cats["ENGINERSIN"] == "Focus"


def test_config_helpers(monkeypatch):
    cfg = load_config()
    assert tracker_sheet_id(cfg)
    monkeypatch.delenv("SHEET_ID", raising=False)
    monkeypatch.setenv("GOOGLE_SHEET_ID", "sheet-from-env")
    assert tracker_sheet_id(cfg) == "sheet-from-env"
    monkeypatch.setenv("SHEET_ID", "sheet-from-sheet-id")
    assert tracker_sheet_id(cfg) == "sheet-from-sheet-id"
    assert output_enabled(cfg, "scan_candidates", "csv") is True
    assert output_enabled({"outputs": {"scan_candidates": {"csv": False}}}, "scan_candidates", "csv") is False
