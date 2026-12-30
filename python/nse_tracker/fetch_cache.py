"""Reuse evening daily bars and fetch only the missing days. Polite parallel Yahoo calls."""

from __future__ import annotations

import csv
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from .csv_export import DATA_DIR
from .yahoo import fetch_daily

EOD_BAR_HEADERS = ["Symbol", "Date", "Open", "High", "Low", "Close", "Volume"]
RAW_BARS = "https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_bars.csv"
RAW_CACHE = "https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_cache.csv"

_LOCK = threading.Lock()
_LAST_CALL = 0.0
MIN_INTERVAL_SECONDS = 0.12
MAX_WORKERS = 4


def polite_call(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Serialize the start of Yahoo calls so a thread pool stays polite."""
    global _LAST_CALL
    with _LOCK:
        wait = MIN_INTERVAL_SECONDS - (time.monotonic() - _LAST_CALL)
        if wait > 0:
            time.sleep(wait)
        _LAST_CALL = time.monotonic()
    return fn(*args, **kwargs)


def map_symbols(symbols: Iterable[str], fn: Callable[[str], Any], workers: int = MAX_WORKERS) -> dict[str, Any]:
    names = list(symbols)
    if not names:
        return {}
    out: dict[str, Any] = {}
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(names)))) as pool:
        futures = {pool.submit(fn, symbol): symbol for symbol in names}
        for future, symbol in futures.items():
            out[symbol] = future.result()
    return out


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _download(url: str, dest: Path) -> bool:
    try:
        resp = requests.get(url, timeout=20)
    except requests.RequestException:
        return False
    if resp.status_code != 200 or not resp.text.strip():
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(resp.text, encoding="utf-8")
    return True


def load_eod_cache(data_dir: Path | None = None, download: bool = True) -> dict[str, dict[str, str]]:
    root = data_dir or DATA_DIR
    path = root / "eod_cache.csv"
    if download and not path.exists():
        _download(RAW_CACHE, path)
    rows = {}
    for row in _read_csv_rows(path):
        symbol = str(row.get("Symbol") or "").strip().upper()
        if symbol:
            rows[symbol] = row
    return rows


def load_eod_bars(data_dir: Path | None = None, download: bool = True) -> dict[str, pd.DataFrame]:
    root = data_dir or DATA_DIR
    path = root / "eod_bars.csv"
    if download and not path.exists():
        _download(RAW_BARS, path)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in _read_csv_rows(path):
        symbol = str(row.get("Symbol") or "").strip().upper()
        if not symbol or not row.get("Date"):
            continue
        grouped.setdefault(symbol, []).append(row)
    frames = {}
    for symbol, rows in grouped.items():
        frame = pd.DataFrame(rows)
        frame["Date"] = pd.to_datetime(frame["Date"])
        for col in ("Open", "High", "Low", "Close", "Volume"):
            frame[col] = pd.to_numeric(frame[col], errors="coerce")
        frame = frame.dropna(subset=["Close", "High", "Low"]).drop_duplicates("Date", keep="last")
        frames[symbol] = frame.set_index("Date").sort_index()[["Open", "High", "Low", "Close", "Volume"]]
    return frames


def bars_from_histories(histories: dict[str, pd.DataFrame]) -> list[list[Any]]:
    rows = []
    for symbol, frame in histories.items():
        if frame is None or frame.empty:
            continue
        for stamp, row in frame.iterrows():
            day = stamp.strftime("%Y-%m-%d") if hasattr(stamp, "strftime") else str(stamp)[:10]
            rows.append([
                symbol,
                day,
                row.get("Open", ""),
                row.get("High", ""),
                row.get("Low", ""),
                row.get("Close", ""),
                row.get("Volume", ""),
            ])
    return rows


def write_eod_bars(histories: dict[str, pd.DataFrame], data_dir: Path | None = None) -> Path:
    root = data_dir or DATA_DIR
    root.mkdir(parents=True, exist_ok=True)
    path = root / "eod_bars.csv"
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(EOD_BAR_HEADERS)
        writer.writerows(bars_from_histories(histories))
    return path


def merge_bars(cached: pd.DataFrame, recent: pd.DataFrame) -> pd.DataFrame:
    if cached is None or cached.empty:
        return recent
    if recent is None or recent.empty:
        return cached
    combined = pd.concat([cached, recent])
    combined = combined[~combined.index.duplicated(keep="last")].sort_index()
    return combined


def cached_daily_fetcher(
    cache_bars: dict[str, pd.DataFrame],
    cache_rows: dict[str, dict[str, str]] | None = None,
    full_fetch: Callable[[str], pd.DataFrame] | None = None,
    recent_fetch: Callable[[str], pd.DataFrame] | None = None,
) -> Callable[[str], pd.DataFrame]:
    """Use cached daily bars when the evening cache has the symbol, and fetch only recent days."""
    full_fetch = full_fetch or (lambda symbol: fetch_daily(symbol, "15mo"))
    recent_fetch = recent_fetch or (lambda symbol: fetch_daily(symbol, "5d", min_bars=1))
    cache_rows = cache_rows or {}

    def fetch(symbol: str) -> pd.DataFrame:
        key = symbol.replace(".NS", "") if symbol.endswith(".NS") and not symbol.startswith("^") else symbol
        cached = cache_bars.get(symbol)
        if cached is None:
            cached = cache_bars.get(key)
        cached_row = cache_rows.get(key) or cache_rows.get(symbol)
        if cached is None or len(cached) < 25 or not cached_row:
            return full_fetch(symbol)
        recent = recent_fetch(symbol)
        merged = merge_bars(cached, recent)
        if len(merged) < 25:
            return full_fetch(symbol)
        return merged

    return fetch
