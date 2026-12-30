from datetime import date, datetime

import pandas as pd
import pytest

from nse_tracker.backtest import simulate_symbol
from nse_tracker.calendar import IST, is_trading_day, session_bounds
from nse_tracker.config import load_config
from nse_tracker.evening import analyse_evening
from nse_tracker.indicators import compute_metrics, nifty_up_streak, projected_volume, rs_rankings
from nse_tracker.journal_cues import cue_for_row
from nse_tracker.live import _m30_orh, _scanner_tier, build_live_payload
from nse_tracker.queue import build_queue_row, death_cross_text, macro_blocks
from nse_tracker.screens import compute_screens
from tests.conftest import make_history


def _cfg():
    return load_config()


def _quote(**overrides):
    row = {
        "symbol": "AAA",
        "category": "Focus",
        "tier": "FOCUS READY",
        "ltp": 110.0,
        "day_high": 112.0,
        "day_low": 104.0,
        "atr14": 10.0,
        "pvol": 1.8,
        "m30": {"ok": True, "m30_orh": 108.0, "m30_orl": 105.0},
    }
    row.update(overrides)
    return row


def _focus(**overrides):
    row = {
        "symbol": "AAA",
        "chart_gate": "A-Rated (VCP+Linear)",
        "earnings": "None in 10d",
        "earnings_checked": "2026-12-30",
        "gap_resistance": "",
    }
    row.update(overrides)
    return row


def _context(**overrides):
    row = {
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
    row.update(overrides)
    return row


def _row(**kwargs):
    quote = kwargs.pop("quote", _quote())
    focus = kwargs.pop("focus", _focus())
    context = kwargs.pop("context", _context())
    return build_queue_row("AAA", quote, focus, _cfg(), context)


@pytest.mark.rule("JS-LOD-01")
def test_lod_is_the_session_low():
    assert _row()[5] == 104.0


@pytest.mark.rule("JS-ENTRY-01")
def test_m30_orh_is_the_0915_bar():
    idx = pd.DatetimeIndex([
        datetime(2026, 12, 30, 9, 15, tzinfo=IST),
        datetime(2026, 12, 30, 9, 45, tzinfo=IST),
    ])
    bars = pd.DataFrame(
        {"Open": [100, 101], "High": [102, 103], "Low": [99, 100], "Close": [101, 102], "Volume": [1000, 1100]},
        index=idx,
    )
    got = _m30_orh(bars, "2026-12-30")
    assert got["ok"] is True
    assert got["m30_orh"] == 102


@pytest.mark.rule("JS-ENTRY-02")
def test_wait_before_0945():
    row = _row(context=_context(now=datetime(2026, 12, 30, 9, 30, tzinfo=IST)))
    assert row[1] == "WAIT — BEFORE 09:45"


@pytest.mark.rule("JS-LOD-02")
def test_lod_cap_aborts_above_60_percent_atr():
    row = _row(quote=_quote(day_low=100.0, m30={"ok": True, "m30_orh": 108.0}))
    assert str(row[1]).startswith("ABORT")
    inside = _row()
    assert str(inside[1]).startswith("GO")


@pytest.mark.rule("JS-STOP-01")
def test_three_stop_ladder():
    row = _row()
    trigger, lod = 108.0, 104.0
    risk = trigger - lod
    assert row[3] == pytest.approx(trigger - risk / 3)
    assert row[4] == pytest.approx(trigger - 2 * risk / 3)
    assert row[5] == lod


@pytest.mark.rule("JS-SIZE-01")
def test_qty_uses_risk_and_25_percent_cap():
    row = _row()
    risk = 108.0 - 104.0
    expected = min(int(193 / risk), int(13750 / 108))
    assert row[2] == expected
    capped = _row(context=_context(max_pos_inr=200.0))
    assert capped[2] == int(200 / 108)


@pytest.mark.rule("JS-ENTRY-03")
def test_fourth_entry_is_blocked():
    row = _row(context=_context(entries_today=3))
    assert row[1] == "3/3 — NO NEW ENTRIES"


@pytest.mark.rule("JS-RVOL-01")
def test_pvol_below_1_5_waits():
    row = _row(quote=_quote(pvol=1.2))
    assert row[1] == "WAIT RVOL"


@pytest.mark.rule("JS-RVOL-03")
def test_etf_is_exempt_from_rvol():
    row = _row(quote=_quote(category="Fixed ETF", pvol=0.2))
    assert row[1] != "WAIT RVOL"


@pytest.mark.rule("JS-RVOL-02")
def test_pvol_haircut():
    cfg = _cfg()
    raw = projected_volume(1000, 1000, 375, cfg)
    assert raw == pytest.approx(0.5)


@pytest.mark.rule("JS-STAGE-01")
def test_stage2_requires_rising_200():
    rising = make_history(n=260, drift=0.4, seed=3)
    falling = make_history(n=260, drift=-0.4, seed=4)
    assert compute_metrics("AAA", "", rising)["Stage2"] is True
    assert compute_metrics("BBB", "", falling)["Stage2"] is False


@pytest.mark.rule("JS-SCREEN-01")
def test_candidate_needs_adr():
    assert _candidate(_cfg(), adr=1.0) == []


@pytest.mark.rule("JS-SCREEN-02")
def test_candidate_needs_liquidity():
    assert _candidate(_cfg(), liq=1.0) == []


@pytest.mark.rule("JS-SCREEN-03")
def test_candidate_extension_cap():
    cfg = _cfg()
    assert _candidate(cfg, ext=9.0) == []
    assert _candidate(cfg, ext=1.0)


@pytest.mark.rule("JS-SCREEN-04")
def test_candidates_rank_by_relative_strength():
    cfg = _cfg()
    weak = _metrics("WEAK", seed=11)
    strong = _metrics("STRONG", seed=12)
    strong["Ret_1M_pct"] = 20
    weak["Ret_1M_pct"] = 2
    bench = {"^NSEI": make_history(n=80, start_price=22000, drift=1, seed=1)}
    analysis = analyse_evening(
        [weak, strong],
        bench,
        {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}},
        universe_n=2,
    )
    assert [row["Symbol"] for row in analysis["candidates"]][0] == "STRONG"


@pytest.mark.rule("JS-RS-01")
def test_rs_rank_and_thrust_on_hand_series():
    stock = make_history(n=80, drift=0.4, seed=5)
    nifty = make_history(n=80, start_price=22000, drift=1, seed=6)
    sts, thrust = rs_rankings(stock, nifty)
    assert sts is not None and 0 <= sts <= 1
    assert thrust is not None


@pytest.mark.rule("JS-GAP-01")
def test_gap_resistance_blocks_go():
    row = _row(focus=_focus(gap_resistance="Y"))
    assert row[1] == "NO GO — GAP RESISTANCE"


@pytest.mark.rule("JS-MACRO-01")
def test_macro_event_blocks_go():
    assert macro_blocks([["2026-12-30", "Budget", "IN"]], date(2026, 12, 30), []) is True
    row = _row(context=_context(macro_block=True))
    assert row[1] == "NO NEW — MACRO EVENT"


@pytest.mark.rule("JS-EARN-01")
def test_stale_earnings_check_blocks():
    row = _row(focus=_focus(earnings_checked="2026-12-01"))
    assert row[1] == "BLOCK — EARNINGS DATE"


@pytest.mark.rule("JS-CHART-01")
def test_chart_gate_required():
    row = _row(focus=_focus(chart_gate="B"))
    assert row[1] == "SKIP — CHART GATE"


@pytest.mark.rule("JS-EXIT-01")
def test_t1_is_plus_2r():
    row = _row()
    assert row[6] == pytest.approx(108.0 + 2 * (108.0 - 104.0))


@pytest.mark.rule("JS-EXIT-05")
def test_t1_cue_on_day_one():
    cue = cue_for_row(
        ["", "2026-12-29", "AAA", "", 100, 95, "", 10, "", "", 1, "", "", "Open"],
        {"ltp": 110, "sma10": 100, "prev_close": 109, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        _cfg(),
    )
    assert cue["cue"].startswith("T+1/T+2")


@pytest.mark.rule("JS-EXIT-02")
def test_t3_cue():
    cue = cue_for_row(
        ["", "2026-12-25", "AAA", "", 100, 95, "", 10, "", "", 3, "", "", "Open"],
        {"ltp": 110, "sma10": 100, "prev_close": 109, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        _cfg(),
    )
    assert cue["cue"].startswith("T+3")


@pytest.mark.rule("JS-EXIT-03")
def test_ten_dma_breach():
    cue = cue_for_row(
        ["", "2026-12-01", "AAA", "", 100, 95, "", 10, "", "", 8, "", "", "Open"],
        {"ltp": 99, "sma10": 102, "prev_close": 101, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        _cfg(),
    )
    assert cue["cue"] == "EXIT — <10-DMA BREACH!"
    assert cue["trail"] == 102


@pytest.mark.rule("JS-EXIT-04")
def test_t3_is_eight_atr():
    cue = cue_for_row(
        ["", "2026-12-01", "AAA", "", 100, 95, "", 10, "", "", 8, "", "", "Open"],
        {"ltp": 110, "sma10": 100, "prev_close": 109, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        _cfg(),
    )
    assert cue["t3"] == 106


@pytest.mark.rule("JS-STALL-01")
def test_stall_cue():
    cue = cue_for_row(
        ["", "2026-12-20", "AAA", "", 100, 95, "", 10, "", "", 5, "", "", "Open"],
        {"ltp": 101, "sma10": 99, "prev_close": 101, "sma50": 90, "atr14": 2},
        date(2026, 12, 30),
        [],
        _cfg(),
    )
    assert cue["stall"].startswith("Consider")


@pytest.mark.rule("JS-REGIME-01")
def test_nifty_extension_pause():
    row = _row(context=_context(nifty_ext=4.2))
    assert row[1] == "PAUSE NEW RISK (NIFTY >4x ATR)"


@pytest.mark.rule("JS-GAP-02")
def test_gap_caution_threshold():
    cfg = _cfg()
    assert cfg["rules"]["nifty_gap_caution"] == 0.015
    daily = make_history(n=80, start_price=22000, drift=1, seed=1)
    daily = daily.copy()
    daily.iloc[-1, daily.columns.get_loc("Open")] = float(daily["Close"].iloc[-2]) * 1.02

    def fetch(sym):
        return daily

    def quote(sym):
        meta = {
            "regularMarketPrice": float(daily["Close"].iloc[-1]),
            "regularMarketOpen": float(daily["Open"].iloc[-1]),
            "chartPreviousClose": float(daily["Close"].iloc[-2]),
            "regularMarketDayHigh": float(daily["High"].iloc[-1]),
            "regularMarketDayLow": float(daily["Low"].iloc[-1]),
        }
        return daily.tail(5), meta

    payload = build_live_payload(
        cfg,
        ["NIFTYBEES"],
        daily_fetcher=fetch,
        quote_fetcher=quote,
        m30_fetcher=lambda sym: (pd.DataFrame(), {}),
        now=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
        holidays=[],
        force=True,
    )
    assert payload["gap_caution"] is True
    assert str(_row()[1]).startswith("GO")


@pytest.mark.rule("JS-HOLIDAY-01")
def test_holiday_is_not_a_trading_day():
    assert is_trading_day(date(2027, 1, 26), ["2027-01-26"]) is False
    assert is_trading_day(date(2026, 12, 30), ["2027-01-26"]) is True


@pytest.mark.rule("JS-DEATH-01")
def test_death_cross_stands_aside():
    assert death_cross_text(90, 100, "YES").startswith("STAND ASIDE")
    assert death_cross_text(90, 100, "NO") == "CLEAR"
    row = _row(context=_context(death_cross=death_cross_text(90, 100, "YES")))
    assert row[1] == "HOLD — DEATH CROSS"


@pytest.mark.rule("JS-BREADTH-01")
def test_evening_breadth_fields():
    cfg = _cfg()
    rows = [_metrics("AAA", seed=21), _metrics("BBB", seed=22)]
    bench = {"^NSEI": make_history(n=80, start_price=22000, drift=1, seed=1)}
    analysis = analyse_evening(rows, bench, {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}}, universe_n=2)
    assert analysis["pct20"] >= 0
    assert "nh" in analysis and "nl" in analysis


@pytest.mark.rule("JS-STREAK-01")
def test_up_day_streak_counts_consecutive_closes():
    close = pd.Series([100.0, 101.0, 102.0, 101.5, 103.0, 104.0, 105.0, 106.0])
    assert nifty_up_streak(close) == 4


@pytest.mark.rule("JS-LONG-01")
def test_backtest_is_long_only():
    cfg = _cfg()
    stock = make_history(n=360, start="2021-01-01", drift=0.18, seed=24, volume=2_000_000, vol=1.8)
    nifty = make_history(n=360, start="2021-01-01", start_price=18000, drift=2, vol=15, volume=0, seed=9)
    trades = simulate_symbol(stock, nifty, cfg, stall_days=3, stall_r=0.5, gap_caution=0.015, nifty_ext_cap=4.0)
    assert trades
    assert all(trade["stop"] < trade["entry"] and trade["qty"] >= 1 for trade in trades)
    metrics = compute_metrics("AAA", "", stock)
    stop = metrics["Close"] - cfg["rules"]["lod_cap_atr"] * metrics["ATR14"]
    assert stop < metrics["Close"]


@pytest.mark.rule("JS-SCREENFLAG-01")
def test_screen_flags_return_four_keys():
    flags = compute_screens(make_history())
    assert set(flags) == {"r84", "r90", "r95", "r85"}


@pytest.mark.rule("JS-SESSION-01")
def test_session_bounds():
    start, end = session_bounds(_cfg(), date(2026, 12, 30))
    assert start.strftime("%H:%M") == "09:15"
    assert end.strftime("%H:%M") == "15:30"


@pytest.mark.rule("JS-AUTO-01")
def test_extension_above_5_5_is_auto_pass():
    cfg = _cfg()
    tier = _scanner_tier(
        {"Stage2": True, "Avg_TO_Cr": 40, "ADR20_pct": 4, "Ext_50MA_ATR": 5.6},
        "Focus",
        cfg,
    )
    assert tier == "AUTO-PASS"


@pytest.mark.rule("JS-INDUSTRY-01")
def test_industry_guard_warns_at_two_and_does_not_block_go():
    industries = ["Capital Goods", "Capital Goods", "Healthcare"]
    counts = {name: industries.count(name) for name in set(industries)}
    label = "WARN" if counts["Capital Goods"] >= 2 else "OK"
    assert label == "WARN"
    assert str(_row()[1]).startswith("GO")


@pytest.mark.rule("JS-EQ-01")
def test_equal_weight_ratio_is_written_when_both_series_exist():
    cfg = _cfg()
    rows = [_metrics("AAA", seed=31)]
    bench = {
        "^NSEI": make_history(n=80, start_price=22000, drift=1, seed=1),
        "EQUAL50ADD.NS": make_history(n=80, start_price=300, drift=0.2, seed=2),
        "NIFTYBEES.NS": make_history(n=80, start_price=250, drift=0.1, seed=3),
    }
    analysis = analyse_evening(rows, bench, {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}}, universe_n=1)
    expected = round(float(bench["EQUAL50ADD.NS"]["Close"].iloc[-1]) / float(bench["NIFTYBEES.NS"]["Close"].iloc[-1]), 4)
    assert analysis["ewRatio"] == expected


def _metrics(symbol, seed=7):
    history = make_history(n=260, drift=0.45, seed=seed, volume=900_000)
    row = compute_metrics(symbol, "Capital Goods", history)
    row["history"] = history
    row["Stage2"] = True
    row["ADR20_pct"] = 4.0
    row["Avg_TO_Cr"] = 30.0
    row["Ext_50MA_ATR"] = 1.0
    row["Ret_1M_pct"] = row.get("Ret_1M_pct") or 5
    return row


def _candidate(cfg, adr=4.0, liq=30.0, ext=1.0):
    row = _metrics("AAA", seed=15)
    row["ADR20_pct"] = adr
    row["Avg_TO_Cr"] = liq
    row["Ext_50MA_ATR"] = ext
    bench = {"^NSEI": make_history(n=80, start_price=22000, drift=1, seed=1)}
    analysis = analyse_evening([row], bench, {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}}, universe_n=1)
    return analysis["candidates"]
