from datetime import datetime

from nse_tracker.backtest import simulate_symbol, sweep, write_reports
from nse_tracker.calendar import IST
from nse_tracker.charges import cnc_charges, net_pnl
from nse_tracker.config import load_config
from nse_tracker.evening import analyse_evening, run_evening
from nse_tracker.indicators import compute_metrics
from nse_tracker.live import build_live_payload
from tests.conftest import make_history


def _universe_histories():
    histories = {}
    universe = []
    for i, sym in enumerate(["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"]):
        histories[sym] = make_history(start_price=80 + i * 10, drift=0.35, seed=10 + i, volume=800_000)
        universe.append((sym, "Capital Goods" if i < 4 else "Healthcare"))
    histories["^NSEI"] = make_history(start_price=22000, drift=6, vol=30, volume=0, seed=1)
    histories["NIFTYBEES"] = make_history(start_price=250, drift=0.05, vol=1, volume=900_000, seed=2)
    histories["NIFTYBEES.NS"] = histories["NIFTYBEES"]
    histories["EQUAL50ADD.NS"] = make_history(start_price=300, drift=0.04, vol=1, volume=100_000, seed=4)
    return universe, histories


def test_evening_pipeline_on_sample_universe():
    cfg = load_config()
    universe, histories = _universe_histories()

    def fetch(sym):
        key = sym.replace(".NS", "") if sym.endswith(".NS") and not sym.startswith("^") else sym
        if sym in histories:
            return histories[sym]
        if key in histories:
            return histories[key]
        raise RuntimeError(sym)

    payload = run_evening(
        cfg,
        fetcher=fetch,
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=False,
    )
    assert payload["status"] == "OK"
    assert payload["analysis"]["valid_n"] == 8
    assert len(payload["analysis"]["candMat"]) == 60
    assert payload["cache"]

    last_day = histories["AAA"].index[-1].strftime("%Y-%m-%d")
    previous = run_evening(
        cfg,
        fetcher=fetch,
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=False,
        drop_session=last_day,
    )
    assert previous["status"] == "OK"
    assert previous["analysis"]["asOf"] < last_day
    assert "previous-session" in previous["source"]


def test_analyse_evening_candidate_filter():
    cfg = load_config()
    universe, histories = _universe_histories()
    rows = []
    for sym, industry in universe:
        met = compute_metrics(sym, industry, histories[sym])
        rows.append(met)
    bench = {"^NSEI": histories["^NSEI"], "NIFTYBEES.NS": histories["NIFTYBEES"], "EQUAL50ADD.NS": histories["EQUAL50ADD.NS"]}
    analysis_cfg = {**cfg, "evening": {**cfg["evening"], "min_coverage": 1}}
    analysis = analyse_evening(rows, bench, analysis_cfg, universe_n=8)
    assert analysis["pct20"] >= 0
    assert "candMat" in analysis


def test_live_payload_from_fixtures():
    cfg = load_config()
    universe, histories = _universe_histories()

    def daily(sym):
        key = "NIFTYBEES" if "NIFTYBEES" in sym else sym.replace(".NS", "")
        if key in histories:
            return histories[key]
        if sym in histories:
            return histories[sym]
        raise RuntimeError(sym)

    def quote(sym):
        df = daily(sym).tail(20).copy()
        df.index = df.index.tz_localize(IST) if df.index.tz is None else df.index
        meta = {
            "regularMarketPrice": float(daily(sym)["Close"].iloc[-1]),
            "regularMarketTime": int(datetime(2026, 12, 30, 10, 0, tzinfo=IST).timestamp()),
            "regularMarketDayHigh": float(daily(sym)["High"].iloc[-1]),
            "regularMarketDayLow": float(daily(sym)["Low"].iloc[-1]),
            "chartPreviousClose": float(daily(sym)["Close"].iloc[-2]),
            "regularMarketOpen": float(daily(sym)["Open"].iloc[-1]),
        }
        return df, meta

    def m30(sym):
        import pandas as pd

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

    payload = build_live_payload(
        cfg,
        ["AAA", "NIFTYBEES"],
        categories={"AAA": "Focus", "NIFTYBEES": "Fixed ETF"},
        daily_fetcher=daily,
        quote_fetcher=quote,
        m30_fetcher=m30,
        now=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
        holidays=cfg["holidays"],
    )
    assert payload["status"] in {"OK", "PARTIAL"}
    assert payload["scanner"]
    assert "DELAYED" in payload["delay_label"]
    assert payload["scanner"][0]["m30"]["ok"] is True
    assert payload["scanner"][0]["pvol"] is not None


def test_live_skips_outside_session():
    cfg = load_config()
    payload = build_live_payload(
        cfg,
        ["AAA"],
        now=datetime(2026, 12, 30, 18, 0, tzinfo=IST),
        holidays=cfg["holidays"],
    )
    assert payload["status"] == "SKIPPED"


def test_charges_and_backtest_sweep(tmp_path, nifty_history):
    cfg = load_config()
    charges = cnc_charges(10_000, 10_500, cfg)
    assert charges > 15.34  # DP plus statutory charges
    assert net_pnl(10_000, 10_500, cfg) < 500
    stock = make_history(n=320, start="2021-01-01", drift=0.3, seed=21, volume=900_000)
    nifty = make_history(n=320, start="2021-01-01", start_price=18000, drift=5, vol=25, volume=0, seed=9)
    trades = simulate_symbol(stock, nifty, cfg, stall_days=3, stall_r=0.5, gap_caution=0.015, nifty_ext_cap=4.0)
    assert isinstance(trades, list)
    rows = sweep({"AAA": stock, "BBB": make_history(n=320, start="2021-01-01", seed=22, volume=900_000)}, nifty, cfg)
    assert rows
    assert any(r["live_default"] for r in rows)
    paths = write_reports(rows, {"universe": "fixture", "start": "2021-01-01", "end": "2022-01-01", "symbols": 2}, tmp_path)
    assert (tmp_path / "LATEST.md").exists()
    assert paths["csv"]
