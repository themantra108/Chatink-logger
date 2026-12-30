"""Performance budgets. About 2x the measured fixture baseline."""

from datetime import datetime

import pandas as pd
import pytest

from nse_tracker.calendar import IST
from nse_tracker.config import load_config
from nse_tracker.evening import analyse_evening
from nse_tracker.indicators import compute_metrics
from nse_tracker.live import build_live_payload
from tests.conftest import make_history

# Local fixture means were about 0.4 ms (evening analyse) and 12 ms (one live tick).
# Budgets are about 2x the slowest observed local run, with headroom for a slower CI runner.
EVENING_BUDGET_SECONDS = 0.05
LIVE_TICK_BUDGET_SECONDS = 0.06


def _evening_inputs():
    cfg = load_config()
    rows = []
    for i, sym in enumerate(["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"]):
        history = make_history(start_price=80 + i * 10, drift=0.35, seed=10 + i, volume=800_000)
        row = compute_metrics(sym, "Capital Goods", history)
        row["history"] = history
        rows.append(row)
    bench = {"^NSEI": make_history(start_price=22000, drift=6, vol=30, volume=0, seed=1)}
    analysis_cfg = {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}}
    return rows, bench, analysis_cfg


@pytest.mark.benchmark(group="evening")
def test_evening_compute_budget(benchmark):
    rows, bench, cfg = _evening_inputs()
    benchmark(analyse_evening, rows, bench, cfg, universe_n=8)
    assert benchmark.stats.stats.mean < EVENING_BUDGET_SECONDS


@pytest.mark.benchmark(group="live")
def test_live_tick_budget(benchmark):
    cfg = load_config()
    history = make_history(n=260, drift=0.35, seed=10, volume=800_000)
    nifty = make_history(n=260, start_price=22000, drift=6, vol=30, volume=0, seed=1)

    def daily(sym):
        return nifty if sym == "^NSEI" else history

    def quote(sym):
        df = daily(sym).tail(20).copy()
        df.index = df.index.tz_localize(IST) if df.index.tz is None else df.index
        meta = {
            "regularMarketPrice": float(daily(sym)["Close"].iloc[-1]),
            "regularMarketDayHigh": float(daily(sym)["High"].iloc[-1]),
            "regularMarketDayLow": float(daily(sym)["Low"].iloc[-1]),
            "chartPreviousClose": float(daily(sym)["Close"].iloc[-2]),
            "regularMarketOpen": float(daily(sym)["Open"].iloc[-1]),
        }
        return df, meta

    def m30(sym):
        idx = pd.DatetimeIndex(
            [
                datetime(2026, 12, 30, 9, 15, tzinfo=IST),
                datetime(2026, 12, 30, 9, 45, tzinfo=IST),
            ]
        )
        bars = pd.DataFrame(
            {"Open": [100, 101], "High": [102, 103], "Low": [99, 100], "Close": [101, 102], "Volume": [1000, 1100]},
            index=idx,
        )
        return bars, {}

    def tick():
        return build_live_payload(
            cfg,
            ["AAA"],
            categories={"AAA": "Focus"},
            daily_fetcher=daily,
            quote_fetcher=quote,
            m30_fetcher=m30,
            now=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
            holidays=[],
            force=True,
        )

    payload = benchmark(tick)
    assert payload["status"] in {"OK", "PARTIAL"}
    assert benchmark.stats.stats.mean < LIVE_TICK_BUDGET_SECONDS
