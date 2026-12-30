"""Read Chartink CSVs already scraped into chartink_data/. Extra input only; no rule changes."""

from __future__ import annotations

import csv
import re
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
INDEX_PREFIXES = ("NIFTY", "CNX", "INDIAVIX", "SENSEX")
NUMBERED_SCREEN = re.compile(r"^\d+_stocks\.csv$", re.I)
SKIP_SCREEN_FILES = {
    "funda.csv",
    "no_matching_stock.csv",
    "mkt_condition.csv",
    "swing_setup.csv",
}


def data_root(cfg: dict[str, Any] | None = None) -> Path:
    rel = ((cfg or {}).get("chartink") or {}).get("data_root") or "chartink_data"
    path = Path(rel)
    return path if path.is_absolute() else ROOT / path


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        header = list(reader.fieldnames or [])
        rows = [{k: (v or "").strip() for k, v in row.items() if k} for row in reader]
    return header, rows


def _is_breadth(header: list[str]) -> bool:
    cols = set(header)
    return ">20sma" in cols and "52wh" in cols and "52wl" in cols and "Total stocks" in cols


def _num(value: str) -> float | None:
    try:
        return float(str(value).replace(",", "").replace("%", ""))
    except (TypeError, ValueError):
        return None


def _parse_ts(value: str) -> datetime | None:
    text = (value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:26], fmt)
        except ValueError:
            continue
    return None


def _latest_row(rows: list[dict[str, str]], key: str) -> dict[str, str] | None:
    dated = [(_parse_ts(row.get(key, "")), row) for row in rows]
    dated = [(ts, row) for ts, row in dated if ts is not None]
    if not dated:
        return rows[0] if rows else None
    dated.sort(key=lambda item: item[0], reverse=True)
    return dated[0][1]


def _is_equity_symbol(symbol: str) -> bool:
    sym = symbol.strip().upper()
    if not sym or not re.fullmatch(r"[A-Z0-9][A-Z0-9&.-]{0,20}", sym):
        return False
    return not any(sym.startswith(prefix) for prefix in INDEX_PREFIXES)


def load_breadth(cfg: dict[str, Any] | None = None, root: Path | None = None) -> dict[str, Any]:
    """Pick the freshest Atlas_Breadth / Atlas_324 market-condition table."""
    base = root or data_root(cfg)
    folders = ((cfg or {}).get("chartink") or {}).get("breadth_dirs") or ["Atlas_Breadth", "Atlas_324"]
    best: dict[str, Any] | None = None
    scanned = []
    for folder in folders:
        directory = base / folder
        if not directory.is_dir():
            continue
        for path in sorted(directory.glob("*.csv")):
            try:
                header, rows = _read_csv(path)
            except OSError:
                continue
            if not _is_breadth(header) or not rows:
                continue
            latest = _latest_row(rows, "Timestamp") or rows[0]
            ts = _parse_ts(latest.get("Timestamp", ""))
            scanned.append(str(path.relative_to(base)))
            candidate = {
                "source_file": str(path.relative_to(base)),
                "timestamp": latest.get("Timestamp", ""),
                "date_label": latest.get("Date", ""),
                "pct_above_20sma": _num(latest.get(">20sma", "")),
                "pct_above_50sma": _num(latest.get(">50sma", "")),
                "pct_above_200sma": _num(latest.get(">200sma", "")),
                "pct_above_10sma": _num(latest.get(">10sma", "")),
                "new_highs_pct": _num(latest.get("52wh", "")),
                "new_lows_pct": _num(latest.get("52wl", "")),
                "advances_4_5_pct": _num(latest.get(">4.5+", "")),
                "declines_4_5_pct": _num(latest.get("<4.5-", "")),
                "total_stocks": _num(latest.get("Total stocks", "")),
                "parsed_ts": ts.isoformat() if ts else "",
            }
            if best is None:
                best = candidate
                continue
            best_ts = _parse_ts(best.get("timestamp", ""))
            if ts and (best_ts is None or ts > best_ts):
                best = candidate
    if best is None:
        return {"ok": False, "reason": "No Chartink breadth table found", "scanned": scanned}
    best["ok"] = True
    best["scanned"] = scanned
    best["note"] = (
        "Chartink breadth is situational awareness only. "
        "Yahoo Nifty 500 Market Diary values and trading gates are unchanged."
    )
    return best


def _screen_files(directory: Path, named: list[str]) -> list[Path]:
    files = []
    for name in named:
        path = directory / name
        if path.is_file():
            files.append(path)
    for path in sorted(directory.glob("*.csv")):
        if path in files:
            continue
        if path.name.lower() in SKIP_SCREEN_FILES:
            continue
        if NUMBERED_SCREEN.match(path.name):
            files.append(path)
    return files


def load_screens(cfg: dict[str, Any] | None = None, root: Path | None = None) -> dict[str, Any]:
    """Latest Atlas_324 screen hits. Full-universe dumps are ignored."""
    base = root or data_root(cfg)
    chartink_cfg = (cfg or {}).get("chartink") or {}
    folder = chartink_cfg.get("screen_dir") or "Atlas_324"
    named = list(chartink_cfg.get("named_screens") or [])
    max_names = int(chartink_cfg.get("max_screen_names") or 80)
    directory = base / folder
    by_symbol: dict[str, list[str]] = {}
    screens = []
    newest_ts: datetime | None = None
    if directory.is_dir():
        for path in directory.glob("*.csv"):
            try:
                _, rows = _read_csv(path)
            except OSError:
                continue
            for row in rows[:3]:
                ts = _parse_ts(row.get("Timestamp", "") or row.get("Scan_Date", ""))
                if ts and (newest_ts is None or ts > newest_ts):
                    newest_ts = ts
        for path in _screen_files(directory, named):
            try:
                header, rows = _read_csv(path)
            except OSError:
                continue
            if "Symbol" not in header or not rows:
                continue
            date_key = "Scan_Date" if "Scan_Date" in header else "Timestamp"
            latest_key = None
            latest_ts = None
            for row in rows:
                ts = _parse_ts(row.get(date_key, "") or row.get("Timestamp", ""))
                if ts and (latest_ts is None or ts > latest_ts):
                    latest_ts = ts
                    latest_key = row.get(date_key) or row.get("Timestamp")
            if latest_ts is None:
                continue
            numbered = bool(NUMBERED_SCREEN.match(path.name))
            if numbered and newest_ts and (newest_ts - latest_ts).days > 3:
                continue
            symbols = []
            seen = set()
            for row in rows:
                stamp = row.get(date_key) or row.get("Timestamp")
                if latest_key and stamp != latest_key:
                    continue
                sym = (row.get("Symbol") or "").strip().upper()
                if not _is_equity_symbol(sym) or sym in seen:
                    continue
                seen.add(sym)
                symbols.append(sym)
            if not symbols or len(symbols) > max_names:
                continue
            label = path.stem
            screens.append(
                {
                    "screen": label,
                    "file": str(path.relative_to(base)),
                    "as_of": latest_key or "",
                    "count": len(symbols),
                    "symbols": symbols,
                }
            )
            for sym in symbols:
                by_symbol.setdefault(sym, []).append(label)
    return {
        "ok": bool(screens),
        "screens": screens,
        "by_symbol": by_symbol,
        "symbols": sorted(by_symbol),
        "newest_ts": newest_ts.isoformat() if newest_ts else "",
        "reason": "" if screens else "No recent Atlas_324 screen hits",
    }


def crosscheck_candidates(yahoo_symbols: list[str], screens: dict[str, Any]) -> dict[str, Any]:
    yahoo = [str(s).strip().upper() for s in yahoo_symbols if str(s).strip()]
    yahoo_set = set(yahoo)
    chartink_set = set(screens.get("by_symbol") or {})
    both = sorted(yahoo_set & chartink_set)
    yahoo_only = sorted(yahoo_set - chartink_set)
    chartink_only = sorted(chartink_set - yahoo_set)
    rows = []
    for sym in yahoo:
        hits = (screens.get("by_symbol") or {}).get(sym) or []
        rows.append(
            {
                "symbol": sym,
                "yahoo_stage2": "YES",
                "chartink_screens": ", ".join(hits),
                "crosscheck": "BOTH" if hits else "YAHOO_ONLY",
            }
        )
    for sym in chartink_only:
        hits = (screens.get("by_symbol") or {}).get(sym) or []
        rows.append(
            {
                "symbol": sym,
                "yahoo_stage2": "NO",
                "chartink_screens": ", ".join(hits),
                "crosscheck": "CHARTINK_ONLY",
            }
        )
    return {
        "both": both,
        "yahoo_only": yahoo_only,
        "chartink_only": chartink_only,
        "rows": rows,
        "note": "Cross-check is informational. Chartink-only names are not promoted and Yahoo Stage 2 filters are unchanged.",
    }


def load_chartink(cfg: dict[str, Any] | None = None, root: Path | None = None) -> dict[str, Any]:
    breadth = load_breadth(cfg, root=root)
    screens = load_screens(cfg, root=root)
    return {"breadth": breadth, "screens": screens}
