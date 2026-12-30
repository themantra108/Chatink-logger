from nse_tracker.config import load_config, output_enabled
from nse_tracker.csv_export import (
    COMPUTE_STATUS_HEADERS,
    LIVE_QUOTE_HEADERS,
    SCAN_CANDIDATE_HEADERS,
    live_quote_rows,
    read_csv,
    write_evening_csvs,
    write_live_csvs,
)
from nse_tracker.mailer import send_gmail


def _evening_payload():
    return {
        "status": "OK",
        "run_ist": "2026-12-30 16:45 IST",
        "source": "Yahoo EOD",
        "analysis": {
            "asOf": "2026-12-30",
            "niftyClose": 24000.5,
            "regime": "Selective",
            "pct20": 55.0,
            "nh": 12,
            "nl": 3,
            "ewRatio": 1.02,
            "notes": "breadth ok",
            "niftyStreak": 2,
            "valid_n": 490,
            "uniN": 500,
            "candidates": [{"Symbol": "AAA"}],
            "candMat": [
                [1, "AAA", "Capital Goods", 120.5, "3.10%", 2.2, "1.10x", 18.0, "1.60x", 0.02, 0.08, -0.04, "OK (<=₹1,500)", "Yahoo EOD (2026-12-30)"],
                [""] * 14,
            ],
            "rsMat": [["RS_STS% (25D)", "RS Thrust Rate %"], [0.7, 0.1]],
            "screenMat": [["R84 Tight (5EMA)", "R90 Daily Tight*", "R95 Harami+ADR*", "R85 Reversal"], ["YES", "", "", ""]],
        },
        "cache": [
            {
                "Symbol": "AAA",
                "Industry": "Capital Goods",
                "Date": "2026-12-30",
                "Close": 120.5,
                "SMA50": 110.0,
                "SMA200": 100.0,
                "ATR14": 2.2,
                "ADR20_pct": 3.1,
                "AvgVol20": 100000,
                "AvgRupeeVol20": 12000000,
                "Status": "OK",
            }
        ],
    }


def test_config_outputs_are_independently_switchable():
    cfg = load_config()
    for name in ("scan_candidates", "market_diary", "compute_status", "live_quotes", "eod_cache"):
        assert output_enabled(cfg, name, "csv") is True
        assert output_enabled(cfg, name, "sheet_api") is True
    assert output_enabled(cfg, "backtests", "csv") is True
    off = {**cfg, "outputs": {**cfg["outputs"], "live_quotes": {"csv": False, "sheet_api": True}}}
    assert output_enabled(off, "live_quotes", "csv") is False
    assert output_enabled(off, "live_quotes", "sheet_api") is True


def test_evening_csvs_are_public_market_data(tmp_path):
    cfg = load_config()
    write_evening_csvs(cfg, _evening_payload(), tmp_path)
    headers, rows = read_csv(tmp_path / "scan_candidates.csv")
    assert headers == SCAN_CANDIDATE_HEADERS
    assert len(rows) == 1
    assert rows[0][1] == "AAA"
    diary_headers, diary_rows = read_csv(tmp_path / "market_diary.csv")
    assert diary_rows[0][0] == "2026-12-30"
    assert "Run IST" in diary_headers
    status_headers, status_rows = read_csv(tmp_path / "compute_status.csv")
    assert status_headers == COMPUTE_STATUS_HEADERS
    assert status_rows[0][0] == "evening"
    cache_headers, cache_rows = read_csv(tmp_path / "eod_cache.csv")
    assert cache_rows[0][0] == "AAA"
    blob = " ".join(headers + diary_headers + status_headers + cache_headers).lower()
    for banned in ("journal", "position", "p&l", "pnl", "capital", "risk"):
        assert banned not in blob
    raw = (tmp_path / "scan_candidates.csv").read_bytes()
    assert raw.startswith(b"Rank,")
    assert b"\r\n" not in raw


def test_live_csv_skips_rewrite_when_quotes_are_unchanged(tmp_path):
    cfg = load_config()
    payload = {
        "status": "OK",
        "run_ist": "2026-12-30 10:00 IST",
        "scanner": [
            {
                "symbol": "AAA",
                "ltp": 101.5,
                "day_high": 102.0,
                "day_low": 99.0,
                "volume": 1000,
                "pvol": 1.2,
                "atr14": 2.0,
                "sma50": 98.0,
                "adr20_pct": 3.0,
                "stage2": "YES",
                "ret_1m_pct": 4.0,
                "off_52w_pct": -2.0,
                "avg_rupee_cr": 12.0,
                "tier": "FOCUS READY",
                "quote_time": "2026-12-30 10:00 IST",
                "vars": 1.3,
                "vars_vs_nifty": 0.2,
                "m30": {"ok": True, "m30_orh": 100.5, "m30_orl": 99.5},
            }
        ],
        "failed": [],
    }
    write_live_csvs(cfg, payload, tmp_path)
    first = (tmp_path / "live_quotes.csv").read_text(encoding="utf-8")
    payload["run_ist"] = "2026-12-30 10:05 IST"
    written = write_live_csvs(cfg, payload, tmp_path)
    assert written == []
    assert (tmp_path / "live_quotes.csv").read_text(encoding="utf-8") == first
    headers, rows = read_csv(tmp_path / "live_quotes.csv")
    assert headers == LIVE_QUOTE_HEADERS
    assert rows[0][0] == "AAA"
    assert live_quote_rows(payload)[0][0] == "AAA"


def test_docs_point_importdata_at_the_data_branch():
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    readme = (root / "README.md").read_text(encoding="utf-8")
    setup = (root / "docs" / "SETUP.md").read_text(encoding="utf-8")
    pointer = (root / "data" / "README.md").read_text(encoding="utf-8")
    url = "https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/scan_candidates.csv"
    assert url in readme and url in setup and url in pointer
    assert "main/data/scan_candidates.csv" not in readme
    assert "main/data/scan_candidates.csv" not in setup
    assert "=IMPORTDATA(" not in setup
    assert "=IMPORTDATA(" not in readme
    script = (root / "scripts" / "commit_csv.sh").read_text(encoding="utf-8")
    assert "HEAD:data" in script
    assert "HEAD:main" not in script


def test_missing_gmail_secrets_skip_send(monkeypatch):
    monkeypatch.delenv("GMAIL_ADDRESS", raising=False)
    monkeypatch.delenv("GMAIL_APP_PASSWORD", raising=False)
    monkeypatch.delenv("ALERT_EMAIL", raising=False)
    assert send_gmail("subject", "body") is False
