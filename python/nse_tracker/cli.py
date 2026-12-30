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
from .config import load_config, output_enabled, tracker_sheet_id
from .csv_export import csv_outputs_ready, write_evening_csvs, write_job_status_csv, write_live_csvs
from .evening import run_evening
from .layout import MORNING_QUEUE, WEEKLY_CHECKLIST, WEEKLY_READS
from .live import build_live_payload
from .mailer import gmail_configured, send_gmail
from .schedule import wait_until_ist
from .sheet_params import overlay_sheet_params, read_journal
from .sheets import (
    ensure_tab,
    open_sheet,
    read_holidays,
    read_range,
    read_scanner,
    service_account_json,
    state_get,
    state_set,
    write_evening,
    write_live,
    write_status,
)


def _dry() -> bool:
    return os.environ.get("NSE_DRY_RUN") == "1"


def _sheet(cfg=None):
    if _dry() or not service_account_json():
        return None
    return open_sheet(cfg=cfg)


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
        try:
            cfg = overlay_sheet_params(cfg, spreadsheet)
        except Exception as exc:
            print(f"Sheet parameters unavailable; using config/tracker.json ({exc}).")
        live_symbols, cats = read_scanner(spreadsheet)
        if live_symbols:
            symbols = live_symbols
        journal = read_journal(spreadsheet)
        for row in journal:
            sym = str(row[2]).strip().upper() if len(row) > 2 else ""
            status = str(row[13]).strip().upper() if len(row) > 13 else ""
            if sym and status == "OPEN" and sym not in symbols:
                symbols.append(sym)
    payload = build_live_payload(cfg, symbols, categories=cats, holidays=holidays, force=force)
    payload["holidays"] = holidays
    payload["today"] = now_ist().date()
    if payload.get("status") in {"OK", "PARTIAL"}:
        _attach_dashboard_quotes(payload)
    if not _dry():
        write_live_csvs(cfg, payload)
    if spreadsheet is not None and not _dry():
        _publish_csv_data(spreadsheet)
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "status": payload.get("status"), "job": "live"}))
        return 0 if payload.get("status") in {"OK", "PARTIAL", "SKIPPED"} else 1
    if payload.get("status") == "SKIPPED":
        write_status(
            spreadsheet,
            "live",
            "SKIPPED",
            payload.get("reason") or "",
            payload.get("run_ist") or "",
            payload.get("delay_label") or "",
            cfg["version"],
            cfg=cfg,
        )
        return 0
    write_live(spreadsheet, payload, cfg=cfg)
    return 0 if payload.get("status") in {"OK", "PARTIAL"} else 1


def run_evening_job(cfg, force: bool, wait: bool, until: str | None = None) -> int:
    if wait:
        wait_until_ist(until or "16:45:00", max_wait_seconds=420)
    spreadsheet = _sheet(cfg)
    csv_ready = csv_outputs_ready(cfg)
    if spreadsheet is not None and not force and _recent_ok(spreadsheet, "evening", minutes=40) and csv_ready:
        print("Evening scan already updated; backup skipped.")
        return 0
    holidays = _holidays(cfg, spreadsheet)
    today = now_ist().date()
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    if not force and not is_trading_day(today, holidays):
        if not _dry():
            write_job_status_csv(cfg, "evening", run_ist, "SKIPPED", "Weekend or NSE holiday")
        if spreadsheet is not None:
            write_status(spreadsheet, "evening", "SKIPPED", "Weekend or NSE holiday", run_ist, "", cfg["version"], cfg=cfg)
        print(json.dumps({"status": "SKIPPED", "job": "evening"}))
        return 0
    drop_session = None
    now = now_ist()
    if not force and is_trading_day(today, holidays) and (now.hour, now.minute) < (15, 45):
        drop_session = today.isoformat()
        print(f"Before 15:45 IST; using the previous session EOD and dropping {drop_session} bars.")
    scanner_symbols = None
    if spreadsheet is not None:
        try:
            from .sheet_params import read_watchlist_symbols

            watch_symbols, _cats = read_watchlist_symbols(spreadsheet)
            if watch_symbols:
                scanner_symbols = watch_symbols
        except Exception as exc:
            print(f"Focus & Watchlist unavailable; using config scanner_symbols ({exc}).")
    payload = run_evening(cfg, prefer_nse=True, drop_session=drop_session, scanner_symbols=scanner_symbols)
    gmail_note = ""
    if not gmail_configured():
        gmail_note = "Gmail secrets missing; email skipped."
        print(gmail_note)
    if gmail_note and payload.get("status") == "OK":
        payload["delay_label"] = ((payload.get("delay_label") or "") + " " + gmail_note).strip()
    if not _dry():
        write_evening_csvs(cfg, payload)
    if spreadsheet is not None and not _dry():
        _publish_csv_data(spreadsheet)
    if spreadsheet is None:
        print(json.dumps({"csv": True, "status": payload.get("status"), "job": "evening", "gmail": gmail_note or "configured"}))
        return 0 if payload.get("status") == "OK" else 1
    try:
        write_evening(spreadsheet, payload, cfg=cfg)
    except Exception as exc:
        print(f"Sheets write failed: {exc}")
        if not _dry():
            write_job_status_csv(cfg, "evening", payload.get("run_ist") or run_ist, "FAILED", f"Sheets write failed: {exc}")
        return 1
    return 0 if payload.get("status") == "OK" else 1


def run_morning_alert(cfg, force: bool) -> int:
    gate = morning_gate()
    if gate == "wait_0948" and not force:
        wait_until_ist("09:50:00", max_wait_seconds=180)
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
            return 1 if gmail_configured() else 0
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
    exec_rows = read_range(spreadsheet, MORNING_QUEUE)
    live_rows = read_range(spreadsheet, "Live_Feed!A1:S40")
    cfg_rows = read_range(spreadsheet, "Config_Export!A3:B25")
    cfg_map = {str(r[0]).strip(): r[1] for r in cfg_rows if r}
    built = build_morning_email(exec_rows, live_rows, cfg_map, today)
    if not built:
        return 0
    if morning_gate() == "skip" and not force:
        return 0
    if not send_gmail(*built):
        return 0
    state_set(spreadsheet, "morning_alert_date", today)
    write_status(
        spreadsheet,
        "alert-morning",
        "OK",
        built[0],
        now_ist().strftime("%Y-%m-%d %H:%M") + " IST",
        "Yahoo delayed",
        cfg["version"],
        cfg=cfg,
    )
    return 0


def run_close_alert(cfg, force: bool) -> int:
    gate = close_gate()
    if gate == "wait_1508" and not force:
        wait_until_ist("15:10:00", max_wait_seconds=240)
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
            return 1 if gmail_configured() else 0
        return 0
    today = now_ist().strftime("%Y-%m-%d")
    if spreadsheet is not None and not force and state_get(spreadsheet, "close_alert_date") == today:
        print("Close check already sent today.")
        return 0
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "alert-close"}))
        return 0
    journal = read_range(spreadsheet, "'Trade Journal'!A3:AA32")
    built = build_close_email(journal)
    if not built:
        print("No open positions; close check silent.")
        state_set(spreadsheet, "close_alert_date", today)
        return 0
    if close_gate() == "skip" and not force:
        return 0
    if not send_gmail(*built):
        return 0
    state_set(spreadsheet, "close_alert_date", today)
    write_status(
        spreadsheet,
        "alert-close",
        "OK",
        built[0],
        now_ist().strftime("%Y-%m-%d %H:%M") + " IST",
        "",
        cfg["version"],
        cfg=cfg,
    )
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
    journal = read_range(spreadsheet, "'Trade Journal'!A3:AA32")
    checklist = read_range(spreadsheet, WEEKLY_CHECKLIST)
    dash = {key: _cell(spreadsheet, a1) for key, a1 in WEEKLY_READS.items()}
    subject, body = build_weekly_email(dash, journal, checklist, today, f"https://docs.google.com/spreadsheets/d/{tracker_sheet_id(cfg)}/edit")
    if not send_gmail(subject, body):
        return 0
    state_set(spreadsheet, "weekly_date", today)
    write_status(
        spreadsheet,
        "weekly",
        "OK",
        subject,
        now_ist().strftime("%Y-%m-%d %H:%M") + " IST",
        "",
        cfg["version"],
        cfg=cfg,
    )
    return 0


def _publish_csv_data(spreadsheet) -> None:
    from .sheets import write_csv_data_tab

    written = write_csv_data_tab(spreadsheet)
    if written:
        print("CSV Data values written: " + ", ".join(written))


def _status_rows(spreadsheet) -> list:
    """The v4 sheet may not have Compute_Status yet. Create it before reading."""
    try:
        ensure_tab(spreadsheet, "Compute_Status", hidden=True)
        return read_range(spreadsheet, "Compute_Status!A2:C20")
    except Exception as exc:
        print(f"Compute_Status read failed: {exc}")
        return []


def _recent_ok(spreadsheet, job: str, minutes: int) -> bool:
    rows = _status_rows(spreadsheet)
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


def _attach_dashboard_quotes(payload: dict) -> None:
    """Fetch the dashboard proxies the live scanner list does not already cover."""
    from .indicators import compute_metrics

    by_sym = {str(row.get("symbol") or "").upper(): row for row in payload.get("scanner") or []}

    def quote_row(symbol: str) -> dict:
        if symbol in by_sym:
            return by_sym[symbol]
        from .fetch_cache import cached_daily_fetcher, load_eod_bars, load_eod_cache, polite_call

        daily = polite_call(cached_daily_fetcher(load_eod_bars(), load_eod_cache()), symbol)
        metrics = compute_metrics(symbol, "", daily)
        return {
            "symbol": symbol,
            "ltp": metrics.get("Close"),
            "ret_1m_pct": metrics.get("Ret_1M_pct"),
            "close_1m_ago": float(daily["Close"].iloc[-22]) if len(daily) >= 22 else None,
        }

    sectors = {}
    for symbol in ("BANKBEES", "ITBEES", "PHARMABEES", "AUTOBEES", "PSUBNKBEES", "INFRABEES"):
        try:
            sectors[symbol] = quote_row(symbol)
        except Exception:
            continue
    payload["sector_quotes"] = sectors
    try:
        mid = quote_row("MID150BEES")
        nifty = quote_row("NIFTYBEES")
        if isinstance(mid.get("ret_1m_pct"), (int, float)) and isinstance(nifty.get("ret_1m_pct"), (int, float)):
            payload["breadth_proxy"] = (mid["ret_1m_pct"] - nifty["ret_1m_pct"]) / 100.0
    except Exception:
        pass
    try:
        equal = quote_row("EQUAL50ADD")
        payload["equal_weight"] = {"ltp": equal.get("ltp"), "close_1m_ago": equal.get("close_1m_ago")}
    except Exception:
        pass
    journal_quotes = {}
    for row in payload.get("scanner") or []:
        journal_quotes[str(row.get("symbol") or "").upper()] = row
    payload["journal_quotes"] = journal_quotes


def _cell(spreadsheet, a1: str) -> str:
    rows = read_range(spreadsheet, a1)
    if not rows or not rows[0]:
        return ""
    return str(rows[0][0])


def run_csv_publish_failed(cfg) -> int:
    """Record a CSV publish failure. The workflow still fails the run after this."""
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    detail = "CSV publish to the data branch failed"
    if not _dry():
        write_job_status_csv(cfg, "csv-publish", run_ist, "FAILED", detail)
    spreadsheet = _sheet(cfg)
    if spreadsheet is None:
        print(detail)
        return 0
    write_status(spreadsheet, "csv-publish", "FAILED", detail, run_ist, "", cfg["version"], cfg=cfg)
    print(detail)
    return 0


def run_watchdog(cfg) -> int:
    spreadsheet = _sheet(cfg)
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "watchdog"}))
        if _dry():
            return 0
        write_job_status_csv(cfg, "sheet-health", run_ist, "FAILED", "Sheet credentials missing or sheet could not be opened")
        return 1
    try:
        ensure_tab(spreadsheet, "Compute_Status", hidden=True)
        write_status(spreadsheet, "sheet-health", "OK", "Sheet opened", run_ist, "", cfg["version"], cfg=cfg)
        if not _dry():
            write_job_status_csv(cfg, "sheet-health", run_ist, "OK", "Sheet opened")
        _publish_csv_data(spreadsheet)
    except Exception as exc:
        print(f"Sheet health failed: {exc}")
        if not _dry():
            write_job_status_csv(cfg, "sheet-health", run_ist, "FAILED", str(exc)[:300])
        return 1
    rows = _status_rows(spreadsheet)
    now = now_ist()
    for row in rows:
        if len(row) < 3:
            continue
        job, stamp, status = str(row[0]), str(row[1]), str(row[2])
        if status != "DISPATCHED" and status != "RUNNING":
            continue
        run_ist = now.strftime("%Y-%m-%d %H:%M") + " IST"
        detail = f"No successful write after {stamp}"
        write_status(spreadsheet, job, "MISSED", detail, run_ist, "", cfg["version"], cfg=cfg)
        if not _dry():
            write_job_status_csv(cfg, job, run_ist, "MISSED", detail)
    # Also mark live/evening missed if today's trading day has no OK stamp after the window.
    return 0


def run_sheet_migrate(cfg) -> int:
    """Back up formulas, then replace them. Errors are recorded and do not stop the scan."""
    from datetime import date

    from .sheet_migrate import apply_migration, backup_formulas, formulas_already_cleared

    spreadsheet = _sheet(cfg)
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    if spreadsheet is None:
        print(json.dumps({"dry_run": True, "job": "sheet-migrate"}))
        return 0
    try:
        if formulas_already_cleared(spreadsheet):
            detail = "Formulas already cleared; migration skipped"
            print(detail)
            write_status(spreadsheet, "sheet-migrate", "OK", detail, run_ist, "", cfg["version"], cfg=cfg)
            return 0
        path = backup_formulas(spreadsheet, date.today())
        print(f"Formula backup written: {path}")
        if os.environ.get("NSE_BACKUP_PUBLISHED") != "1":
            print("Backup is local until the data-branch publish step finishes. Re-run with NSE_BACKUP_PUBLISHED=1 to apply.")
            write_status(spreadsheet, "sheet-migrate", "OK", "Formula backup written", run_ist, "", cfg["version"], cfg=cfg)
            return 0
        result = apply_migration(spreadsheet, path)
        print(json.dumps(result))
        write_status(spreadsheet, "sheet-migrate", "OK", json.dumps(result)[:300], run_ist, "", cfg["version"], cfg=cfg)
        return 0
    except Exception as exc:
        detail = f"Sheet migration failed: {exc}"
        print(detail)
        try:
            write_status(spreadsheet, "sheet-migrate", "FAILED", detail[:300], run_ist, "", cfg["version"], cfg=cfg)
        except Exception as status_exc:
            print(f"Compute_Status write failed: {status_exc}")
        return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NSE Jeff Sun tracker jobs")
    parser.add_argument("job", choices=["live", "evening", "backtest", "alert-morning", "alert-close", "weekly", "watchdog", "csv-publish-failed", "sheet-migrate"])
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
    if args.job == "csv-publish-failed":
        return run_csv_publish_failed(cfg)
    if args.job == "sheet-migrate":
        return run_sheet_migrate(cfg)
    result = run_backtest(cfg, max_symbols=args.max_symbols, write_csv=output_enabled(cfg, "backtests", "csv"))
    print(json.dumps({"symbols": result["symbols"], "reports": result["reports"], "failed": len(result["failed"])}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
