"""Public CSV outputs for Google Sheets IMPORTDATA. Market data and scan results only."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from .config import output_enabled

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"

FORBIDDEN_HEADER_TOKENS = (
    "journal",
    "position",
    "p&l",
    "pnl",
    "capital",
    "risk",
    "qty",
    "quantity",
)

SCAN_CANDIDATE_HEADERS = [
    "Rank",
    "Symbol",
    "Industry",
    "Close",
    "ADR20%",
    "ATR14",
    "Ext 50MA (ATR)",
    "Avg ₹ Cr",
    "RVOL20",
    "RS 1M vs Nifty",
    "3M Return",
    "Off 52W High",
    "Ticket",
    "Source",
    "RS_STS%",
    "RS Thrust Rate %",
    "R84 Tight (5EMA)",
    "R90 Daily Tight",
    "R95 Harami+ADR",
    "R85 Reversal",
    "Data As-Of",
    "Run IST",
]

MARKET_DIARY_HEADERS = [
    "Date",
    "Nifty Close",
    "Regime",
    "Pct Above 20DMA",
    "New Highs",
    "New Lows",
    "EW Ratio",
    "Source",
    "Notes",
    "Nifty Up-Day Streak",
    "Run IST",
]

COMPUTE_STATUS_HEADERS = ["job", "last run IST", "status", "message"]

LIVE_QUOTE_HEADERS = [
    "Symbol",
    "LTP",
    "Day High",
    "Day Low",
    "Volume",
    "PVol",
    "ATR14",
    "SMA50",
    "ADR20%",
    "Stage2",
    "1M%",
    "Off 52W%",
    "Avg ₹ Cr",
    "Tier",
    "M30 ORH",
    "M30 ORL",
    "Quote Time",
    "VARS",
    "VARS vs Nifty",
    "Run IST",
]

EOD_CACHE_HEADERS = [
    "Symbol",
    "Industry",
    "Last Bar Date",
    "Close",
    "50-DMA",
    "200-DMA",
    "ATR14",
    "20D ADR%",
    "Avg Volume 20D",
    "Avg ₹ Volume 20D",
    "Status",
    "Data As-Of",
    "Updated IST",
]


def _cell(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def _assert_public_headers(headers: list[str]) -> None:
    for header in headers:
        lowered = header.lower()
        for token in FORBIDDEN_HEADER_TOKENS:
            if token in lowered:
                raise ValueError(f"Refusing to write private column {header!r} into public CSV output")


def write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> None:
    _assert_public_headers(headers)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(headers)
        for row in rows:
            padded = list(row) + [""] * len(headers)
            writer.writerow([_cell(value) for value in padded[: len(headers)]])


def read_csv(path: Path) -> tuple[list[str], list[list[str]]]:
    if not path.exists():
        return [], []
    with path.open(encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return [], []
    return rows[0], rows[1:]


def _num(value: Any) -> Any:
    return value if isinstance(value, (int, float)) else ""


def scan_candidate_rows(payload: dict[str, Any]) -> list[list[Any]]:
    analysis = payload.get("analysis") or {}
    cand_mat = analysis.get("candMat") or []
    rs_mat = analysis.get("rsMat") or []
    screen_mat = analysis.get("screenMat") or []
    as_of = analysis.get("asOf") or ""
    run_ist = payload.get("run_ist") or ""
    rows = []
    for i, cand in enumerate(cand_mat):
        if not cand or not str(cand[1] if len(cand) > 1 else "").strip():
            continue
        rs = rs_mat[i + 1] if i + 1 < len(rs_mat) else ["", ""]
        screen = screen_mat[i + 1] if i + 1 < len(screen_mat) else ["", "", "", ""]
        rows.append(list(cand[:14]) + list(rs[:2]) + list(screen[:4]) + [as_of, run_ist])
    return rows


def market_diary_row(payload: dict[str, Any]) -> list[Any]:
    analysis = payload.get("analysis") or {}
    return [
        analysis.get("asOf") or "",
        analysis.get("niftyClose") if analysis.get("niftyClose") is not None else "",
        analysis.get("regime") or "",
        analysis.get("pct20") if analysis.get("pct20") is not None else "",
        analysis.get("nh") if analysis.get("nh") is not None else "",
        analysis.get("nl") if analysis.get("nl") is not None else "",
        analysis.get("ewRatio") if analysis.get("ewRatio") is not None else "",
        payload.get("source") or "GitHub Actions + Yahoo EOD",
        analysis.get("notes") or "",
        analysis.get("niftyStreak") if analysis.get("niftyStreak") is not None else "",
        payload.get("run_ist") or "",
    ]


def upsert_market_diary(path: Path, payload: dict[str, Any]) -> None:
    _headers, existing = read_csv(path)
    new_row = [str(value) if value is not None else "" for value in market_diary_row(payload)]
    date_key = new_row[0][:10]
    kept = []
    replaced = False
    for row in existing:
        key = (row[0] if row else "")[:10]
        if key and key == date_key:
            kept.append(new_row)
            replaced = True
        else:
            kept.append(row)
    if not replaced:
        kept.append(new_row)
    kept.sort(key=lambda row: (row[0] if row else ""))
    write_csv(path, MARKET_DIARY_HEADERS, kept)


def live_quote_rows(payload: dict[str, Any]) -> list[list[Any]]:
    run_ist = payload.get("run_ist") or ""
    rows = []
    for item in payload.get("scanner") or []:
        m30 = item.get("m30") or {}
        rows.append(
            [
                item.get("symbol") or "",
                _num(item.get("ltp")),
                _num(item.get("day_high")),
                _num(item.get("day_low")),
                _num(item.get("volume")),
                _num(item.get("pvol")),
                _num(item.get("atr14")),
                _num(item.get("sma50")),
                _num(item.get("adr20_pct")),
                item.get("stage2") or "",
                _num(item.get("ret_1m_pct")),
                _num(item.get("off_52w_pct")),
                _num(item.get("avg_rupee_cr")),
                item.get("tier") or "",
                _num(m30.get("m30_orh")) if m30.get("ok") else "",
                _num(m30.get("m30_orl")) if m30.get("ok") else "",
                item.get("quote_time") or "",
                _num(item.get("vars")),
                _num(item.get("vars_vs_nifty")),
                run_ist,
            ]
        )
    return rows


def live_quotes_unchanged(path: Path, rows: list[list[Any]]) -> bool:
    headers, existing = read_csv(path)
    if headers != LIVE_QUOTE_HEADERS or len(existing) != len(rows):
        return False
    stamp_idx = LIVE_QUOTE_HEADERS.index("Run IST")
    for old, new in zip(existing, rows, strict=True):
        old_vals = list(old) + [""] * len(LIVE_QUOTE_HEADERS)
        new_vals = [_cell(value) for value in list(new) + [""] * len(LIVE_QUOTE_HEADERS)]
        if old_vals[:stamp_idx] != new_vals[:stamp_idx] or old_vals[stamp_idx + 1 :] != new_vals[stamp_idx + 1 :]:
            return False
    return True


def eod_cache_rows(payload: dict[str, Any]) -> list[list[Any]]:
    analysis = payload.get("analysis") or {}
    as_of = analysis.get("asOf") or ""
    run_ist = payload.get("run_ist") or ""
    rows = []
    for item in payload.get("cache") or []:
        adr = item.get("ADR20_pct")
        rows.append(
            [
                item.get("Symbol") or "",
                item.get("Industry") or "",
                item.get("Date") or "",
                _num(item.get("Close")),
                _num(item.get("SMA50")),
                _num(item.get("SMA200")),
                _num(item.get("ATR14")),
                (adr / 100.0) if isinstance(adr, (int, float)) else "",
                _num(item.get("AvgVol20")),
                _num(item.get("AvgRupeeVol20")),
                item.get("Status") or "",
                as_of,
                run_ist,
            ]
        )
    return rows


def upsert_compute_status(
    path: Path,
    job: str,
    run_ist: str,
    status: str,
    message: str,
    *,
    keep_timestamp_if_unchanged: bool = False,
) -> bool:
    """Update one job row. Returns True when the file content changed."""
    _headers, existing = read_csv(path)
    rows = [list(row) + [""] * 4 for row in existing]
    rows = [row[:4] for row in rows if row and row[0]]
    message = (message or "")[:300]
    found = False
    changed = True
    for row in rows:
        if row[0] != job:
            continue
        found = True
        same_status = row[2] == status and row[3] == message
        if keep_timestamp_if_unchanged and same_status:
            changed = False
        elif row == [job, run_ist, status, message]:
            changed = False
        else:
            row[:] = [job, run_ist, status, message]
            changed = True
        break
    if not found:
        rows.append([job, run_ist, status, message])
        changed = True
    if changed:
        write_csv(path, COMPUTE_STATUS_HEADERS, rows)
    return changed


def csv_outputs_ready(cfg: dict[str, Any], data_dir: Path | None = None) -> bool:
    root = data_dir or DATA_DIR
    needed = []
    if output_enabled(cfg, "scan_candidates", "csv"):
        needed.append(root / "scan_candidates.csv")
    if output_enabled(cfg, "market_diary", "csv"):
        needed.append(root / "market_diary.csv")
    if output_enabled(cfg, "eod_cache", "csv"):
        needed.append(root / "eod_cache.csv")
    return all(path.exists() and path.stat().st_size > 0 for path in needed)


def write_evening_csvs(cfg: dict[str, Any], payload: dict[str, Any], data_dir: Path | None = None) -> list[Path]:
    root = data_dir or DATA_DIR
    written: list[Path] = []
    status = payload.get("status") or "FAILED"
    run_ist = payload.get("run_ist") or ""
    if status == "OK":
        if output_enabled(cfg, "scan_candidates", "csv"):
            path = root / "scan_candidates.csv"
            write_csv(path, SCAN_CANDIDATE_HEADERS, scan_candidate_rows(payload))
            written.append(path)
        if output_enabled(cfg, "market_diary", "csv"):
            path = root / "market_diary.csv"
            upsert_market_diary(path, payload)
            written.append(path)
        if output_enabled(cfg, "eod_cache", "csv"):
            path = root / "eod_cache.csv"
            write_csv(path, EOD_CACHE_HEADERS, eod_cache_rows(payload))
            written.append(path)
            histories = payload.get("histories") or {}
            if histories:
                from .fetch_cache import write_eod_bars

                written.append(write_eod_bars(histories, root))
        analysis = payload.get("analysis") or {}
        message = (
            f"Coverage {analysis.get('valid_n')}/{analysis.get('uniN')} | "
            f"candidates {len(analysis.get('candidates') or [])}"
        )
    else:
        message = payload.get("reason") or status
    if output_enabled(cfg, "compute_status", "csv"):
        path = root / "compute_status.csv"
        upsert_compute_status(path, "evening", run_ist, status, message)
        written.append(path)
    return written


def write_live_csvs(cfg: dict[str, Any], payload: dict[str, Any], data_dir: Path | None = None) -> list[Path]:
    root = data_dir or DATA_DIR
    written: list[Path] = []
    status = payload.get("status") or "FAILED"
    run_ist = payload.get("run_ist") or ""
    quotes_changed = status in {"OK", "PARTIAL"}
    if status in {"OK", "PARTIAL"} and output_enabled(cfg, "live_quotes", "csv"):
        path = root / "live_quotes.csv"
        rows = live_quote_rows(payload)
        quotes_changed = not live_quotes_unchanged(path, rows)
        if quotes_changed:
            write_csv(path, LIVE_QUOTE_HEADERS, rows)
            written.append(path)
    if status == "SKIPPED":
        message = payload.get("reason") or "SKIPPED"
    elif status in {"OK", "PARTIAL"}:
        message = f"{len(payload.get('scanner') or [])} symbols | failed {len(payload.get('failed') or [])}"
    else:
        message = payload.get("reason") or status
    if output_enabled(cfg, "compute_status", "csv"):
        path = root / "compute_status.csv"
        # Live polls every 5 minutes. Keep the previous timestamp when quotes and status did not change.
        changed = upsert_compute_status(
            path,
            "live",
            run_ist,
            status,
            message,
            keep_timestamp_if_unchanged=(status == "SKIPPED") or (status in {"OK", "PARTIAL"} and not quotes_changed),
        )
        if changed:
            written.append(path)
    return written


def write_job_status_csv(
    cfg: dict[str, Any],
    job: str,
    run_ist: str,
    status: str,
    message: str,
    data_dir: Path | None = None,
) -> Path | None:
    if not output_enabled(cfg, "compute_status", "csv"):
        return None
    path = (data_dir or DATA_DIR) / "compute_status.csv"
    upsert_compute_status(path, job, run_ist, status, message)
    return path
