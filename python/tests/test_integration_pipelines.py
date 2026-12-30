from datetime import datetime
from pathlib import Path

import pandas as pd

from nse_tracker.calendar import IST
from nse_tracker.config import load_config
from nse_tracker.csv_export import (
    COMPUTE_STATUS_HEADERS,
    MARKET_DIARY_HEADERS,
    SCAN_CANDIDATE_HEADERS,
    read_csv,
    write_evening_csvs,
    write_live_csvs,
)
from nse_tracker.evening import run_evening
from nse_tracker.layout import TODAY_QUEUE
from nse_tracker.live import build_live_payload
from nse_tracker.sheets import write_csv_data_tab, write_evening, write_live
from tests.fakes import FakeSpreadsheet
from tests.test_evening_live_backtest import _universe_histories


def _fetch_map(histories):
    def fetch(sym):
        key = sym.replace(".NS", "") if sym.endswith(".NS") and not sym.startswith("^") else sym
        if sym in histories:
            return histories[sym]
        if key in histories:
            return histories[key]
        raise RuntimeError(sym)

    return fetch


def test_evening_pipeline_writes_scan_csv_data_and_status(tmp_path: Path):
    cfg = load_config()
    universe, histories = _universe_histories()
    payload = run_evening(
        cfg,
        fetcher=_fetch_map(histories),
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=False,
    )
    assert payload["status"] == "OK"
    write_evening_csvs(cfg, payload, data_dir=tmp_path)
    headers, rows = read_csv(tmp_path / "scan_candidates.csv")
    assert headers == SCAN_CANDIDATE_HEADERS
    diary_headers, diary_rows = read_csv(tmp_path / "market_diary.csv")
    assert diary_headers == MARKET_DIARY_HEADERS
    assert diary_rows
    status_headers, status_rows = read_csv(tmp_path / "compute_status.csv")
    assert status_headers == COMPUTE_STATUS_HEADERS
    assert any(row[0] == "evening" and row[2] == "OK" for row in status_rows)

    sheet = FakeSpreadsheet({
        "'Market Diary'!A3:J32": [],
        "'Focus & Watchlist'!A3:A5": [["AAA"], ["BBB"]],
        "'Dashboard & Sizing'!B15": [["NO"]],
    })
    write_evening(sheet, payload, cfg=cfg)
    assert "'Scan Candidates'!A6:N65" in sheet.updated
    assert "Compute_Status!A1:F30" in sheet.updated
    assert "'Dashboard & Sizing'!B19:B21" in sheet.updated
    assert "'Dashboard & Sizing'!B23" in sheet.updated
    assert "'Dashboard & Sizing'!B32" in sheet.updated
    assert "'Dashboard & Sizing'!B33:B34" in sheet.updated
    assert "TODAY!B30" in sheet.updated
    written = write_csv_data_tab(sheet, data_dir=tmp_path)
    assert set(written) >= {"compute_status.csv", "scan_candidates.csv", "market_diary.csv"}
    assert any(item.startswith("'CSV Data'!A2") for item in sheet.updated)
    assert any(item.startswith("'CSV Data'!A21") for item in sheet.updated)
    assert any(item.startswith("'CSV Data'!Y2") for item in sheet.updated)
    assert "'CSV Data'!A2:X19" in sheet.cleared
    assert "'CSV Data'!A21:X420" in sheet.cleared
    assert "'CSV Data'!Y2:AN420" in sheet.cleared


def test_live_pipeline_writes_queue_scanner_and_status(tmp_path: Path):
    cfg = load_config()
    _universe, histories = _universe_histories()
    fetch = _fetch_map(histories)

    def quote(sym):
        df = fetch(sym).tail(20).copy()
        df.index = df.index.tz_localize(IST) if df.index.tz is None else df.index
        meta = {
            "regularMarketPrice": float(fetch(sym)["Close"].iloc[-1]),
            "regularMarketTime": int(datetime(2026, 12, 30, 10, 0, tzinfo=IST).timestamp()),
            "regularMarketDayHigh": float(fetch(sym)["High"].iloc[-1]),
            "regularMarketDayLow": float(fetch(sym)["Low"].iloc[-1]),
            "chartPreviousClose": float(fetch(sym)["Close"].iloc[-2]),
            "regularMarketOpen": float(fetch(sym)["Open"].iloc[-1]),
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

    payload = build_live_payload(
        cfg,
        ["AAA", "NIFTYBEES"],
        categories={"AAA": "Focus", "NIFTYBEES": "Fixed ETF"},
        daily_fetcher=fetch,
        quote_fetcher=quote,
        m30_fetcher=m30,
        now=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
        holidays=cfg["holidays"],
    )
    payload["today"] = datetime(2026, 12, 30).date()
    payload["now"] = datetime(2026, 12, 30, 10, 0, tzinfo=IST)
    payload["holidays"] = cfg["holidays"]
    assert payload["status"] in {"OK", "PARTIAL"}
    write_live_csvs(cfg, payload, data_dir=tmp_path)
    status_headers, status_rows = read_csv(tmp_path / "compute_status.csv")
    assert status_headers == COMPUTE_STATUS_HEADERS
    assert any(row[0] == "live" for row in status_rows)

    focus = [[
        "AAA", "Strongest Movers", 110, 1.2, 108, 4, 116, 10,
        "None in 10d", "", "A-Rated (VCP+Linear)", "2026-12-30", "Capital Goods", "OK", "",
    ]]
    sheet = FakeSpreadsheet({
        "'Focus & Watchlist'!A3:O7": focus,
        "FOCUS_LIST": focus,
        "'Live Auto-Scanner'!A3:A38": [["AAA"], ["NIFTYBEES"]],
        "'Trade Journal'!A3:AA32": [],
        "'Dashboard & Sizing'!B3:B15": [],
        "'Dashboard & Sizing'!A39:F47": [],
        "'Rules & Screens'!H113:H117": [],
        "'Rules & Screens'!G80:I110": [],
    })
    write_live(sheet, payload, cfg=cfg)
    assert TODAY_QUEUE in sheet.updated
    assert TODAY_QUEUE == "TODAY!A32:O46"
    queue = sheet.ranges[TODAY_QUEUE]
    assert len(queue) == 15
    assert queue[0][0] == "AAA"
    assert any(item.startswith("'Live Auto-Scanner'!D3") for item in sheet.updated)
    assert any(item.startswith("'Live Auto-Scanner'!F3") for item in sheet.updated)
    assert "Compute_Status!A1:F30" in sheet.updated
    write_csv_data_tab(sheet, data_dir=tmp_path)
    assert any(item.startswith("'CSV Data'!A2") for item in sheet.updated)
