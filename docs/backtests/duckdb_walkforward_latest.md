# DuckDB Walk-Forward Backtest — Jeff Sun Original vs Legacy Baseline

> Research output only (isolated `research/` environment — zero impact on `julia/Project.toml` or live thresholds).

- **Data source:** `data` branch `eod_bars.csv.gz` (`158365` rows, `519` equities + `^NSEI`, **`2025-09-30` .. `2026-12-30`**)
- **Warmup:** 220 trading bars (200-DMA + 20-bar rising 200-DMA slope), leaving ~85–90 out-of-sample walk-forward sessions in this 15-month cache window.
- **Engine:** `DuckDB.jl` (`1570.9 ms` direct gzip-CSV SQL load, `2.86 MB`) | **`Arrow.jl` (Zstd) benchmark:** `3780.7 ms` read (`2.81 MB`)
- **Costs:** Exact Zerodha Cash CNC charges (`0` brokerage, `0.1%` STT buy/sell, `0.00297%` exchange, `0.0001%` SEBI, `0.015%` stamp buy, `18%` GST, **`₹15.34` DP per sell day**).

| Scenario | Config | Trades | Win% | Avg Win R | Avg Loss R | WLSR | PF | Max Loss Streak | Net P&L (₹) | Expectancy R |
|---|---|---|---|---|---|---|---|---|---|---|
| Jeff Original (50D RVOL, Ch.1-16, -1.0R stop) | `jeff_original_guide.json` | 235 | 13.2% | +3.32R | -1.04R | 3.18 | 0.51 | 36 | ₹-18477.14 | -0.469R |
| Jeff Original (50D RVOL, 3-stop -0.67R) | `jeff_original_guide.json` | 235 | 13.2% | +3.32R | -0.78R | 4.26 | 0.68 | 36 | ₹-8930.24 | -0.238R |
| Jeff Original (no RVOL gate, -0.67R) | `jeff_original_guide.json` | 692 | 19.2% | +2.63R | -0.76R | 3.47 | 0.84 | 27 | ₹-11819.40 | -0.106R |
| Jeff Original (no JS-CHASE-01, -0.67R) | `jeff_original_guide.json` | 367 | 16.6% | +2.80R | -0.77R | 3.61 | 0.74 | 38 | ₹-10615.28 | -0.180R |
| Legacy tracker.json (20D RVOL, -1.0R stop) | `tracker.json` | 264 | 13.6% | +3.76R | -1.08R | 3.46 | 0.57 | 27 | ₹-18246.12 | -0.424R |
| Legacy tracker.json (no RVOL, -1.0R stop) | `tracker.json` | 799 | 17.3% | +2.37R | -1.02R | 2.32 | 0.49 | 36 | ₹-59897.02 | -0.434R |

## Caveats & Next Steps
- The public `data` branch holds a rolling **15-month** window (`2025-09-30`..`2026-12-30`), so the post-220-bar walk-forward sample is short (~4 months). Treat small-sample differences as directional until tested on a 5-year local Arrow-Zstd archive.
- Daily bars approximate intraday `09:45 IST` M30 ORH entries with end-of-day closes and LoD hard stops (`0.60× ATR14`); the `-0.67R` rows model Jeff's 3-stop staggered ladder target from Ch. 6.
- Private `Trade Journal`, live P&L, and credentials are never loaded or written here.
