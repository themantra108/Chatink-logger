from datetime import date, datetime

import pandas as pd

from nse_tracker.calendar import IST
from nse_tracker.config import load_config
from nse_tracker.evening import run_evening
from nse_tracker.fetch_cache import cached_daily_fetcher, merge_bars
from nse_tracker.indicators import compute_metrics
from nse_tracker.journal_stats import journal_computed_row, month_stats, rs_ranks
from nse_tracker.live import build_live_payload
from tests.conftest import make_history
from tests.test_evening_live_backtest import _universe_histories


def test_cached_fetch_matches_full_history_metrics():
    full = make_history(n=260, drift=0.3, seed=4, volume=800_000)
    cached = full.iloc[:-3]
    recent = full.iloc[-5:]
    merged = merge_bars(cached, recent)
    assert list(merged["Close"]) == list(full["Close"])
    left = compute_metrics("AAA", "", full)
    right = compute_metrics("AAA", "", merged)
    for key in ("Close", "SMA50", "SMA200", "ATR14", "ADR20_pct", "Stage2", "Ext_50MA_ATR"):
        assert left[key] == right[key]


def test_cached_fetcher_uses_short_range_when_cache_is_current():
    full = make_history(n=80, seed=2)
    calls = []

    def full_fetch(symbol):
        calls.append(("full", symbol))
        return full

    def recent_fetch(symbol):
        calls.append(("recent", symbol))
        return full.iloc[-5:]

    fetch = cached_daily_fetcher(
        {"AAA": full.iloc[:-2]},
        {"AAA": {"Symbol": "AAA", "Last Bar Date": "2026-12-29"}},
        full_fetch=full_fetch,
        recent_fetch=recent_fetch,
    )
    got = fetch("AAA")
    assert calls == [("recent", "AAA")]
    assert len(got) >= 25


def test_evening_and_live_fixture_outputs_stay_stable():
    cfg = load_config()
    universe, histories = _universe_histories()

    def fetch(sym):
        key = sym.replace(".NS", "") if sym.endswith(".NS") and not sym.startswith("^") else sym
        if sym in histories:
            return histories[sym]
        if key in histories:
            return histories[key]
        raise RuntimeError(sym)

    evening = run_evening(cfg, fetcher=fetch, universe=universe, scanner_symbols=["AAA", "NIFTYBEES"], prefer_nse=False)
    assert evening["status"] == "OK"
    assert evening["analysis"]["valid_n"] == 8
    assert evening["histories"]

    def quote(sym):
        df = fetch(sym).tail(20).copy()
        df.index = df.index.tz_localize(IST) if df.index.tz is None else df.index
        meta = {
            "regularMarketPrice": float(fetch(sym)["Close"].iloc[-1]),
            "regularMarketDayHigh": float(fetch(sym)["High"].iloc[-1]),
            "regularMarketDayLow": float(fetch(sym)["Low"].iloc[-1]),
            "chartPreviousClose": float(fetch(sym)["Close"].iloc[-2]),
            "regularMarketOpen": float(fetch(sym)["Open"].iloc[-1]),
        }
        return df, meta

    def m30(sym):
        idx = pd.DatetimeIndex([datetime(2026, 12, 30, 9, 15, tzinfo=IST), datetime(2026, 12, 30, 9, 45, tzinfo=IST)])
        bars = pd.DataFrame(
            {"Open": [100, 101], "High": [102, 103], "Low": [99, 100], "Close": [101, 102], "Volume": [1000, 1100]},
            index=idx,
        )
        return bars, {}

    live = build_live_payload(
        cfg,
        ["AAA", "NIFTYBEES"],
        categories={"AAA": "Focus", "NIFTYBEES": "Fixed ETF"},
        daily_fetcher=fetch,
        quote_fetcher=quote,
        m30_fetcher=m30,
        now=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
        holidays=cfg["holidays"],
    )
    assert live["status"] == "OK"
    assert live["scanner"][0]["m30"]["ok"] is True
    assert live["scanner"][0]["tier"]


def test_journal_pnl_and_rs_rank_match_sheet_rules():
    row = ["", "2026-12-01", "AAA", "", 100, 95, "", 10, "2026-12-10", 110, "", "", "", "Closed"]
    built = journal_computed_row(row, date(2026, 12, 30), [], {}, {}, {}, {})
    assert built["one_r"] == 5
    assert built["pnl"] == round((110 - 100) * 10 - ((100 + 110) * 10 * 0.0022 + 15.34), 2)
    stats = month_stats(
        [["", "2026-12-01", "AAA", "", 100, 95, 5, 10, "2026-12-10", 110, 7, built["pnl"], built["pnl"] / 50, "Closed", "", "", "", "", "A", "Stock"]],
        "ALL",
    )
    assert stats[0] == 1
    assert rs_ranks(["AAA", "BBB", "CCC"], [0.2, 0.9, 0.2]) == [2, 1, 2]


def test_live_cron_and_backtest_concurrency():
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    live = (root / ".github/workflows/live.yml").read_text(encoding="utf-8")
    backtest = (root / ".github/workflows/backtest.yml").read_text(encoding="utf-8")
    assert "*/5 3-10" not in live
    assert "45,50,55 3 * * 1-5" in live
    assert "0 10 * * 1-5" in live
    assert "group: nse-backtest" in backtest
    assert "group: nse-data-branch" not in backtest
    for name in ("live.yml", "evening.yml", "watchdog.yml", "backtest.yml", "alerts.yml", "ci.yml"):
        text = (root / ".github/workflows" / name).read_text(encoding="utf-8")
        assert "fetch-depth: 1" in text
        if name == "alerts.yml":
            assert "cache: pip" in text
        else:
            assert "./.github/actions/python-setup" in text
    setup = (root / ".github/actions/python-setup/action.yml").read_text(encoding="utf-8")
    assert "cache: pip" in setup
    for name in ("live.yml", "evening.yml"):
        text = (root / ".github/workflows" / name).read_text(encoding="utf-8")
        assert "require_published_backup.sh" in text
        assert "steps.backup_publish.outcome == 'success'" in text
        assert 'NSE_BACKUP_PUBLISHED: "1"' in text
