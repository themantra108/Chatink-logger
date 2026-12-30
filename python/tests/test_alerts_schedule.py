from datetime import datetime

from nse_tracker.alerts import build_close_email, build_morning_email, classify_verdict, close_gate, morning_gate
from nse_tracker.calendar import IST
from nse_tracker.schedule import wait_until_ist


def test_morning_and_close_gates():
    assert morning_gate(datetime(2026, 12, 30, 9, 40, tzinfo=IST)) == "wait_0948"
    assert morning_gate(datetime(2026, 12, 30, 9, 48, tzinfo=IST)) == "wait_0948"
    assert morning_gate(datetime(2026, 12, 30, 9, 50, tzinfo=IST)) == "run"
    assert morning_gate(datetime(2026, 12, 30, 10, 16, tzinfo=IST)) == "skip"
    assert close_gate(datetime(2026, 12, 30, 15, 0, tzinfo=IST)) == "wait_1508"
    assert close_gate(datetime(2026, 12, 30, 15, 9, tzinfo=IST)) == "wait_1508"
    assert close_gate(datetime(2026, 12, 30, 15, 10, tzinfo=IST)) == "run"
    assert close_gate(datetime(2026, 12, 30, 15, 26, tzinfo=IST)) == "skip"


def test_verdict_and_morning_email():
    assert classify_verdict("GO — KITE CNC")["is_go"] is True
    subject, body = build_morning_email(
        [["ENGINERSIN", "GO — KITE CNC", "1.6"]],
        [["Symbol"], ["ENGINERSIN", 340, "", "", "", "", "", "", "", "", "", "", "", "", 345, 330]],
        {"market_regime": "Selective", "lod_cap_atr_active": "60%", "nifty_death_cross_gate": "CLEAR"},
        "2026-12-30",
    )
    assert "1 GO" in subject
    assert "ENGINERSIN" in body
    assert "Yahoo delayed" in body


def test_close_email_silent_when_flat():
    assert build_close_email([["", "", "", "", "", "", "", "", "", "", "", "", "", "Closed"]]) is None
    built = build_close_email([["", "", "ENGINERSIN", "", "340", "330", "", "", "", "", "1", "", "", "Open", "", "T+1", "8x", "hold", "", "", "", "", "", "", "N", "330"]])
    assert built is not None
    assert "ENGINERSIN" in built[1]


def test_wait_until_skips_when_already_past():
    calls = []
    now = datetime(2026, 12, 30, 9, 50, tzinfo=IST)
    wait_until_ist("09:48:00", now=now, sleeper=calls.append)
    assert calls == []
