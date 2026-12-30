"""CLI entry points for GitHub Actions jobs."""

from __future__ import annotations

import argparse
import json
import os
import sys

from .alerts import (
    build_close_email,
    build_morning_email,
    build_weekly_email,
    close_gate,
    morning_gate,
    trading_day_or_reason,
)
from .backtest import run_backtest
from .calendar import is_trading_day, now_ist
from .chartink import crosscheck_candidates, load_chartink
from .config import chartink_dashboard_id, load_config, tracker_sheet_id
from .evening import run_evening
from .live import build_live_payload
from .mailer import send_gmail
from .schedule import wait_until_ist
from .sheets import (
    open_sheet,
    read_holidays,
    read_range,
    read_scanner,
    state_get,
    state_set,
    write_chartink,
    write_chartink_dashboard,
    write_evening,
    write_live,
    write_status,
)


def _dry() -> bool:
    return os.environ.get("NSE_DRY_RUN") == "1"


def _sheet(cfg=None):
    if _dry() or not os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON"):
        return None
    return open_sheet(cfg=cfg)


def _publish_chartink(cfg, spreadsheet, yahoo_symbols: list[str] | None = None) -> dict:
    chartink = load_chartink(cfg)
    yahoo_symbols = yahoo_symbols or []
    chartink["crosscheck"] = crosscheck_candidates(yahoo_symbols, chartink.get("screens") or {})
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    if spreadsheet is not None:
        write_chartink(spreadsheet, chartink, run_ist, cfg["version"])
        sheets_cfg = cfg.get("sheets") or {}
        dash_id = chartink_dashboard_id(cfg)
        if sheets_cfg.get("write_chartink_dashboard") and dash_id:
            try:
                write_chartink_dashboard(open_sheet(dash_id, cfg=cfg), chartink, run_ist)
            except Exception as exc:
                print(f"Chartink Dashboard write skipped: {exc}")
    return chartink


def _holidays(cfg, spreadsheet) -> list[str]:
    if spreadsheet is None:
        return list(cfg["holidays"])
    found = read_holidays(spreadsheet)
    return found or list(cfg["holidays"])


def run_live(cfg, force: bool, wait: bool, until: str | None = None) -> int:
    if wait and until:
        wait_until_ist(until, max_wait_seconds=420)
    spreadsheet = _sheet(cfg)
    skip_minutes = int((cfg.get("live") or {}).get("skip_if_updated_within_minutes") or 4)
    if spreadsheet is not None and not force and _recent_ok(spreadsheet, "live", minutes=skip_minutes):
        print(f"Live window already updated in the last {skip_minutes} minutes; overlapping poll skipped.")
        return 0
    holidays = _holidays(cfg, spreadsheet)
    symbols, cats = (cfg["scanner_symbols"], {})
    if spreadsheet is not None:
        live_symbols, cats = read_scanner(spreadsheet)
        if live_symbols:
            symbols = live_symbols
    payload = build_live_payload(cfg, symbols, categories=cats, holidays=holidays, force=force)
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "status": payload.get("status"), "job": "live"}))
        return 0 if payload.get("status") in {"OK", "PARTIAL", "SKIPPED"} else 1
    if payload.get("status") == "SKIPPED":
        write_status(spreadsheet, "live", "SKIPPED", payload.get("reason") or "", payload.get("run_ist") or "", payload.get("delay_label") or "", cfg["version"])
        return 0
    write_live(spreadsheet, payload)
    _publish_chartink(cfg, spreadsheet, [row.get("symbol") for row in payload.get("scanner") or []])
    return 0 if payload.get("status") in {"OK", "PARTIAL"} else 1


def run_evening_job(cfg, force: bool, wait: bool, until: str | None = None) -> int:
    if wait:
        wait_until_ist(until or "16:45:00", max_wait_seconds=420)
    spreadsheet = _sheet(cfg)
    if spreadsheet is not None and not force and _recent_ok(spreadsheet, "evening", minutes=40):
        print("Evening scan already updated; backup skipped.")
        return 0
    holidays = _holidays(cfg, spreadsheet)
    today = now_ist().date()
    if not force and not is_trading_day(today, holidays):
        if spreadsheet is not None:
            write_status(spreadsheet, "evening", "SKIPPED", "Weekend or NSE holiday", now_ist().strftime("%Y-%m-%d %H:%M") + " IST", "", cfg["version"])
        print(json.dumps({"status": "SKIPPED", "job": "evening"}))
        return 0
    payload = run_evening(cfg, prefer_nse=True)
    yahoo_symbols = [row.get("Symbol") for row in (payload.get("analysis") or {}).get("candidates") or []]
    payload["chartink"] = _publish_chartink(cfg, None, yahoo_symbols)
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "status": payload.get("status"), "job": "evening"}))
        return 0 if payload.get("status") == "OK" else 1
    write_evening(spreadsheet, payload)
    _publish_chartink(cfg, spreadsheet, yahoo_symbols)
    return 0 if payload.get("status") == "OK" else 1


def run_morning_alert(cfg, force: bool) -> int:
    gate = morning_gate()
    if gate == "wait_0948" and not force:
        wait_until_ist("09:48:00", max_wait_seconds=180)
        gate = morning_gate()
    if gate == "skip" and not force:
        print("Morning alert skipped: past 10:15 IST cutoff.")
        return 0
    spreadsheet = _sheet(cfg)
    holidays = _holidays(cfg, spreadsheet)
    ok, reason = trading_day_or_reason(holidays)
    if not ok:
        if reason.startswith("HOLIDAYS"):
            if not _dry():
                send_gmail("NSE Alert Aborted (Fail-Closed)", reason)
            return 1
        return 0
    today = now_ist().strftime("%Y-%m-%d")
    if spreadsheet is not None and not force and state_get(spreadsheet, "morning_alert_date") == today:
        print("Morning alert already sent today.")
        return 0
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "alert-morning"}))
        return 0
    # Refresh delayed quotes before the brief so a late live cron does not leave the alert empty.
    run_live(cfg, force=True, wait=False)
    exec_rows = read_range(spreadsheet, "'9:45 AM Execution'!A4:P18")
    live_rows = read_range(spreadsheet, "Live_Feed!A1:S40")
    cfg_rows = read_range(spreadsheet, "Config_Export!A3:B25")
    cfg_map = {str(r[0]).strip(): r[1] for r in cfg_rows if r}
    built = build_morning_email(exec_rows, live_rows, cfg_map, today)
    if not built:
        return 0
    if morning_gate() == "skip" and not force:
        return 0
    send_gmail(*built)
    state_set(spreadsheet, "morning_alert_date", today)
    write_status(spreadsheet, "alert-morning", "OK", built[0], now_ist().strftime("%Y-%m-%d %H:%M") + " IST", "Yahoo delayed", cfg["version"])
    return 0


def run_close_alert(cfg, force: bool) -> int:
    gate = close_gate()
    if gate == "wait_1508" and not force:
        wait_until_ist("15:08:00", max_wait_seconds=240)
        gate = close_gate()
    if gate == "skip" and not force:
        print("Close check skipped: past 15:25 IST cutoff.")
        return 0
    spreadsheet = _sheet(cfg)
    holidays = _holidays(cfg, spreadsheet)
    ok, reason = trading_day_or_reason(holidays)
    if not ok:
        if reason.startswith("HOLIDAYS") and not _dry():
            send_gmail("NSE 15:10 Close-Check Aborted (Fail-Closed)", reason)
            return 1
        return 0
    today = now_ist().strftime("%Y-%m-%d")
    if spreadsheet is not None and not force and state_get(spreadsheet, "close_alert_date") == today:
        print("Close check already sent today.")
        return 0
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "alert-close"}))
        return 0
    journal = read_range(spreadsheet, "'Trade Journal'!A3:Z32")
    built = build_close_email(journal)
    if not built:
        print("No open positions; close check silent.")
        state_set(spreadsheet, "close_alert_date", today)
        return 0
    if close_gate() == "skip" and not force:
        return 0
    send_gmail(*built)
    state_set(spreadsheet, "close_alert_date", today)
    write_status(spreadsheet, "alert-close", "OK", built[0], now_ist().strftime("%Y-%m-%d %H:%M") + " IST", "", cfg["version"])
    return 0


def run_weekly(cfg, force: bool, wait: bool) -> int:
    if wait:
        wait_until_ist("19:00:00", max_wait_seconds=420)
    spreadsheet = _sheet(cfg)
    today = now_ist().strftime("%Y-%m-%d")
    if spreadsheet is not None and not force and state_get(spreadsheet, "weekly_date") == today:
        print("Weekly review already sent today.")
        return 0
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "weekly"}))
        return 0
    journal = read_range(spreadsheet, "'Trade Journal'!A3:Z32")
    checklist = read_range(spreadsheet, "'Trade Journal'!A68:D73")
    dash = {
        "regime": _cell(spreadsheet, "'Dashboard & Sizing'!B11"),
        "nifty_ext": _cell(spreadsheet, "'Dashboard & Sizing'!B22"),
        "nifty_ext_status": _cell(spreadsheet, "'Dashboard & Sizing'!D22"),
        "breadth": _cell(spreadsheet, "'Dashboard & Sizing'!B49"),
        "death_cross": _cell(spreadsheet, "'Dashboard & Sizing'!B32"),
        "up_streak": _cell(spreadsheet, "'TODAY'!B15"),
        "stcg": _cell(spreadsheet, "'Dashboard & Sizing'!A54"),
        "win_audit": _cell(spreadsheet, "'Dashboard & Sizing'!B59"),
    }
    subject, body = build_weekly_email(dash, journal, checklist, today, f"https://docs.google.com/spreadsheets/d/{tracker_sheet_id(cfg)}/edit")
    send_gmail(subject, body)
    state_set(spreadsheet, "weekly_date", today)
    write_status(spreadsheet, "weekly", "OK", subject, now_ist().strftime("%Y-%m-%d %H:%M") + " IST", "", cfg["version"])
    return 0


def _recent_ok(spreadsheet, job: str, minutes: int) -> bool:
    rows = read_range(spreadsheet, "Compute_Status!A2:C20")
    now = now_ist()
    for row in rows:
        if len(row) < 3 or str(row[0]) != job or str(row[2]) not in {"OK", "PARTIAL"}:
            continue
        stamp = str(row[1]).replace(" IST", "")
        try:
            from datetime import datetime
            parsed = datetime.strptime(stamp, "%Y-%m-%d %H:%M").replace(tzinfo=now.tzinfo)
        except ValueError:
            return False
        return (now - parsed).total_seconds() <= minutes * 60
    return False


def _cell(spreadsheet, a1: str) -> str:
    rows = read_range(spreadsheet, a1)
    if not rows or not rows[0]:
        return ""
    return str(rows[0][0])


def run_watchdog(cfg) -> int:
    spreadsheet = _sheet(cfg)
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "watchdog"}))
        return 0
    rows = read_range(spreadsheet, "Compute_Status!A2:C20")
    now = now_ist()
    for row in rows:
        if len(row) < 3:
            continue
        job, stamp, status = str(row[0]), str(row[1]), str(row[2])
        if status != "DISPATCHED" and status != "RUNNING":
            continue
        write_status(spreadsheet, job, "MISSED", f"No successful write after {stamp}", now.strftime("%Y-%m-%d %H:%M") + " IST", "", cfg["version"])
    # Also mark live/evening missed if today's trading day has no OK stamp after the window.
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NSE Jeff Sun tracker jobs")
    parser.add_argument("job", choices=["live", "evening", "backtest", "alert-morning", "alert-close", "weekly", "watchdog", "chartink"])
    parser.add_argument("--config", default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--until", default=None, help="IST HH:MM:SS to wait for when --wait is set")
    parser.add_argument("--max-symbols", type=int, default=None)
    parser.add_argument("--out", default=None)
    args = parser.parse_args(argv)
    if args.dry_run:
        os.environ["NSE_DRY_RUN"] = "1"
    cfg = load_config(args.config)

    if args.job == "live":
        return run_live(cfg, args.force, args.wait, args.until)
    if args.job == "evening":
        return run_evening_job(cfg, args.force, args.wait, args.until)
    if args.job == "alert-morning":
        return run_morning_alert(cfg, args.force)
    if args.job == "alert-close":
        return run_close_alert(cfg, args.force)
    if args.job == "weekly":
        return run_weekly(cfg, args.force, args.wait)
    if args.job == "watchdog":
        return run_watchdog(cfg)
    if args.job == "chartink":
        spreadsheet = _sheet(cfg)
        chartink = _publish_chartink(cfg, spreadsheet)
        print(json.dumps({
            "job": "chartink",
            "breadth_ok": (chartink.get("breadth") or {}).get("ok"),
            "source": (chartink.get("breadth") or {}).get("source_file"),
            "screens": len((chartink.get("screens") or {}).get("screens") or []),
        }))
        return 0 if (chartink.get("breadth") or {}).get("ok") else 1
    result = run_backtest(cfg, max_symbols=args.max_symbols)
    print(json.dumps({"symbols": result["symbols"], "reports": result["reports"], "failed": len(result["failed"])}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
