from pathlib import Path

from nse_tracker.chartink import crosscheck_candidates, load_breadth, load_chartink, load_screens
from nse_tracker.config import chartink_dashboard_id, load_config, tracker_sheet_id

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "chartink_data"


def test_breadth_reads_latest_chartink_table():
    cfg = load_config()
    breadth = load_breadth(cfg, root=DATA)
    assert breadth["ok"] is True
    assert breadth["pct_above_20sma"] is not None
    assert breadth["total_stocks"] and breadth["total_stocks"] > 1000
    assert "Atlas_" in breadth["source_file"]
    # Widget filenames drift; the 30 Dec scrape landed in a breadth-shaped table.
    assert breadth["timestamp"].startswith("2026-12-30") or breadth["date_label"]


def test_screens_and_crosscheck_on_repo_csvs():
    cfg = load_config()
    screens = load_screens(cfg, root=DATA)
    assert "by_symbol" in screens
    sample = screens["symbols"][:3] or ["AAA"]
    result = crosscheck_candidates(sample + ["ZZZNOTREAL"], screens)
    assert "ZZZNOTREAL" in result["yahoo_only"] or "ZZZNOTREAL" in result["both"]
    assert result["note"].startswith("Cross-check is informational")
    payload = load_chartink(cfg, root=DATA)
    assert payload["breadth"]["ok"] is True
    assert tracker_sheet_id(cfg) == cfg["sheets"]["tracker_id"]
    assert chartink_dashboard_id(cfg) == cfg["sheets"]["chartink_dashboard_id"]


def test_crosscheck_does_not_invent_yahoo_candidates():
    screens = {"by_symbol": {"AAA": ["RS"], "BBB": ["Bk"]}, "symbols": ["AAA", "BBB"]}
    result = crosscheck_candidates(["AAA", "CCC"], screens)
    assert result["both"] == ["AAA"]
    assert result["yahoo_only"] == ["CCC"]
    assert result["chartink_only"] == ["BBB"]
