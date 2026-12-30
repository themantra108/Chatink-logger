from datetime import datetime

from nse_tracker.calendar import IST, in_trading_hours, is_trading_day, minutes_since_open
from nse_tracker.config import load_config
from nse_tracker.universe import load_bundled_universe


def test_config_keeps_live_thresholds():
    cfg = load_config()
    rules = cfg["rules"]
    assert rules["lod_cap_atr"] == 0.60
    assert rules["min_rvol"] == 1.5
    assert rules["nifty_extension_pause_atr"] == 4.0
    assert rules["max_new_entries_per_session"] == 3
    assert rules["max_single_pos_pct"] == 0.25
    assert rules["nifty_gap_caution"] == 0.015
    assert rules["stall_min_days"] == 3
    assert rules["stall_max_r"] == 0.5
    assert rules["risk_pct"]["Selective"] == 0.0035
    assert cfg["holidays"] == [
        "2027-01-26",
        "2027-03-10",
        "2027-03-22",
        "2027-03-26",
        "2027-04-14",
        "2027-04-15",
        "2027-04-19",
        "2027-05-17",
        "2027-06-16",
        "2027-10-29",
    ]
    assert "TCPLPACK" not in cfg["scanner_symbols"]
    assert "CYIENT" in cfg["scanner_symbols"]
    assert cfg["version"] == "v4.0.0"
    assert "tracker_id" not in (cfg.get("sheets") or {})
    assert "chartink_dashboard_id" not in cfg["sheets"]
    assert "chartink" not in cfg
    assert cfg["rules"]["lod_cap_atr"] == 0.60
    assert cfg["dispatch"]["Equity|Selective"]["max_ext_50ma_atr"] == 3.5


def test_bundled_universe_has_500_names():
    rows = load_bundled_universe()
    assert len(rows) == 500
    assert rows[0][0] == "360ONE"


def test_holiday_and_session_gates():
    cfg = load_config()
    holidays = cfg["holidays"]
    assert is_trading_day(datetime(2026, 12, 30).date(), holidays)
    assert not is_trading_day(datetime(2027, 1, 26).date(), holidays)
    assert not is_trading_day(datetime(2026, 12, 27).date(), holidays)  # Sunday
    open_now = datetime(2026, 12, 30, 10, 0, tzinfo=IST)
    closed_now = datetime(2026, 12, 30, 16, 0, tzinfo=IST)
    assert in_trading_hours(cfg, holidays, open_now)
    assert not in_trading_hours(cfg, holidays, closed_now)
    assert abs(minutes_since_open(cfg, open_now) - 45) < 0.01
