from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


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
    high = close + rng.uniform(0.4, 1.8, size=n)
    low = close - rng.uniform(0.4, 1.8, size=n)
    open_ = close + rng.normal(0, 0.3, size=n)
    volu = np.full(n, volume) + rng.integers(-20_000, 20_000, size=n)
    return pd.DataFrame(
        {"Open": open_, "High": high, "Low": np.minimum(low, open_), "Close": close, "Volume": volu},
        index=idx,
    )


@pytest.fixture
def sample_history() -> pd.DataFrame:
    return make_history()


@pytest.fixture
def nifty_history() -> pd.DataFrame:
    return make_history(start_price=22000, drift=8, vol=40, volume=0, seed=3)
