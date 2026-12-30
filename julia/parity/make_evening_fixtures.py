"""Write deterministic evening fixtures shared by the Python and Julia engines."""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))

from nse_tracker.config import load_config
from nse_tracker.evening import run_evening

OUT = ROOT / "julia" / "test" / "fixtures" / "evening"


def make_history(
    n: int = 260,
    start: str = "2024-01-01",
    start_price: float = 100.0,
    drift: float = 0.25,
    vol: float = 1.2,
    volume: float = 500_000,
    seed: int = 7,
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(start, periods=n)
    close = start_price + np.cumsum(rng.normal(drift, vol, size=n))
    close = np.maximum(close, 5.0)
    high = close + rng.uniform(1.8, 4.5, size=n)
    low = close - rng.uniform(1.8, 4.5, size=n)
    open_ = close + rng.normal(0, 0.3, size=n)
    volu = np.full(n, volume) + rng.integers(-20_000, 20_000, size=n)
    return pd.DataFrame(
        {"Open": open_, "High": high, "Low": np.minimum(low, open_), "Close": close, "Volume": volu},
        index=idx,
    )


def write_series(path: Path, frame: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["Date", "Open", "High", "Low", "Close", "Volume"])
        for stamp, row in frame.iterrows():
            writer.writerow(
                [
                    stamp.strftime("%Y-%m-%d"),
                    f"{float(row.Open):.10f}",
                    f"{float(row.High):.10f}",
                    f"{float(row.Low):.10f}",
                    f"{float(row.Close):.10f}",
                    f"{float(row.Volume):.10f}",
                ]
            )


def universe_histories():
    histories = {}
    universe = []
    for i, sym in enumerate(["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"]):
        histories[sym] = make_history(start_price=80 + i * 10, drift=0.35, seed=10 + i, volume=4_000_000)
        universe.append((sym, "Capital Goods" if i < 4 else "Healthcare"))
    histories["^NSEI"] = make_history(start_price=22000, drift=6, vol=30, volume=0, seed=1)
    histories["NIFTYBEES"] = make_history(start_price=250, drift=0.05, vol=1, volume=900_000, seed=2)
    histories["NIFTYBEES.NS"] = histories["NIFTYBEES"]
    histories["EQUAL50ADD.NS"] = make_history(start_price=300, drift=0.04, vol=1, volume=100_000, seed=4)
    return universe, histories


def jsonable(value):
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items() if k != "history" and k != "histories"}
    if isinstance(value, list):
        return [jsonable(v) for v in value]
    if isinstance(value, float):
        return value
    if hasattr(value, "item"):
        return value.item()
    return value


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    universe, histories = universe_histories()
    with (OUT / "universe.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["Symbol", "Industry"])
        writer.writerows(universe)
    for symbol, frame in histories.items():
        safe = symbol.replace("^", "IDX_").replace(".", "_")
        write_series(OUT / f"{safe}.csv", frame)

    def fetch(sym: str):
        key = sym.replace(".NS", "") if sym.endswith(".NS") and not sym.startswith("^") else sym
        if sym in histories:
            return histories[sym]
        if key in histories:
            return histories[key]
        raise RuntimeError(sym)

    cfg = load_config()
    payload = run_evening(
        cfg,
        fetcher=fetch,
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=False,
    )
    slim = jsonable(payload)
    (OUT / "python_evening.json").write_text(json.dumps(slim, indent=2, default=str), encoding="utf-8")
    print(f"Wrote fixtures to {OUT}")
    print("candidates", [row["Symbol"] for row in payload["analysis"]["candidates"]])


if __name__ == "__main__":
    main()
