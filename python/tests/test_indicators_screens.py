from nse_tracker.config import load_config
from nse_tracker.indicators import atr14, compute_metrics, projected_volume, rs_rankings
from nse_tracker.screens import compute_screens


def test_metrics_on_sample_history(sample_history):
    met = compute_metrics("TEST", "Capital Goods", sample_history)
    assert met["ATR14"] and met["ATR14"] > 0
    assert met["ADR20_pct"] and met["ADR20_pct"] > 0
    assert met["SMA50"] is not None
    assert isinstance(met["Stage2"], bool)
    assert atr14(sample_history) == met["ATR14"]


def test_pvol_matches_sheet_haircut():
    cfg = load_config()
    # At 45 minutes: raw * (375/45) * 0.5
    pvol = projected_volume(volume=150_000, avg_volume=100_000, minutes_elapsed=45, cfg=cfg)
    assert abs(pvol - (1.5 * (375 / 45) * 0.5)) < 1e-9
    # Before the open the sheet uses raw RVOL.
    assert projected_volume(150_000, 100_000, 0, cfg) == 1.5


def test_rs_rankings_need_history(sample_history, nifty_history):
    sts, thrust = rs_rankings(sample_history, nifty_history)
    assert sts is None or 0 <= sts <= 1
    assert thrust is None or isinstance(thrust, float)


def test_screens_return_flags(sample_history):
    flags = compute_screens(sample_history)
    assert set(flags) == {"r84", "r90", "r95", "r85"}
