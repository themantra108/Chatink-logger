"""Nifty 500 universe: NSE public CSV, with config/nifty500.csv as fallback."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
UNIVERSE_CSV = ROOT / "config" / "nifty500.csv"
NSE_CSV_URLS = (
    "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    "https://archives.nseindia.com/content/indices/ind_nifty500list.csv",
)


def load_bundled_universe(path: Path | None = None) -> list[tuple[str, str]]:
    csv_path = path or UNIVERSE_CSV
    with csv_path.open(encoding="utf-8") as fh:
        rows = parse_nse_csv(fh.read())
    if len(rows) < 400:
        raise ValueError(f"Bundled universe looks short: {len(rows)} symbols")
    return rows


def parse_nse_csv(text: str) -> list[tuple[str, str]]:
    reader = csv.DictReader(io.StringIO(text))
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for row in reader:
        sym = (row.get("Symbol") or row.get("SYMBOL") or "").strip().upper()
        industry = (row.get("Industry") or row.get("INDUSTRY") or "").strip()
        if sym and sym not in seen:
            seen.add(sym)
            out.append((sym, industry))
    return out


def load_universe(prefer_nse: bool = True, timeout: int = 20) -> tuple[list[tuple[str, str]], str]:
    if prefer_nse:
        headers = {"User-Agent": "Mozilla/5.0", "Accept": "text/csv"}
        for url in NSE_CSV_URLS:
            try:
                resp = requests.get(url, headers=headers, timeout=timeout)
                if resp.status_code == 200 and "Symbol" in resp.text[:200]:
                    rows = parse_nse_csv(resp.text)
                    if len(rows) >= 400:
                        return rows, f"NSE public CSV ({url})"
            except requests.RequestException:
                continue
    return load_bundled_universe(), "Bundled config/nifty500.csv fallback"
