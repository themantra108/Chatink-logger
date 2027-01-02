# DuckDB Causal Portfolio Walk-Forward (`v5.2` — NSE Cash CNC)

- **Dataset:** `158365` rows (`2025-09-30`..`2026-12-30`), **`518` non-T2T NSE+BSE survivors** + `^NSEI` (`DuckDB: 2469.0 ms`)
- **Execution:** Causal next-open fills (`0.10%` / `0.25%` slip/side), `0.222481%` RT statutory, `₹15.34` DP/sell day, **`20.8%` STCG** (Sec 196, Income-tax Act, 2025)
- **Portfolio caps:** `25%` slot (max 4), max `2`/industry, max `3` new/day, `-5%` DD risk-halve

| Group | Scenario | Trades | Win% | WLSR | PF | Net R | DP Drag | Max DD | Post-STCG CAGR |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| exits | 3-Exit (-0.67R) · 0.10% slip | 77 | 16.9% | 1.83 | 0.31 | **-0.483R** | -0.192R | -9.1% | -6.7% |
| exits | 1-Exit 10-DMA (-0.67R) · 0.10% slip | 72 | 12.5% | 2.52 | 0.25 | **-0.540R** | -0.168R | -9.7% | -7.2% |
| exits | 1-Exit 2.5x Chandelier (-0.67R) · 0.10% slip | 62 | 4.8% | 2.99 | 0.09 | **-0.794R** | -0.166R | -10.8% | -8.4% |
| exits | 1-Exit 10-DMA (-1.00R ctrl) · 0.10% slip | 72 | 12.5% | 1.88 | 0.20 | **-0.830R** | -0.181R | -12.3% | -9.4% |
| exits | 3-Exit (-0.67R) · 0.25% slip | 76 | 18.4% | 1.45 | 0.26 | **-0.562R** | -0.194R | -9.9% | -7.4% |
| exits | 1-Exit 10-DMA (-0.67R) · 0.25% slip | 73 | 13.7% | 2.21 | 0.25 | **-0.586R** | -0.170R | -10.3% | -7.6% |
| exits | 1-Exit 2.5x Chandelier (-0.67R) · 0.25% slip | 65 | 4.6% | 3.25 | 0.10 | **-0.855R** | -0.175R | -11.2% | -8.8% |
| exits | 1-Exit 10-DMA (-1.00R ctrl) · 0.25% slip | 73 | 13.7% | 1.68 | 0.20 | **-0.874R** | -0.182R | -13.0% | -9.9% |
| rankers | Rank: Tightest LoD/ATR | 72 | 12.5% | 2.52 | 0.25 | **-0.540R** | -0.168R | -9.7% | -7.2% |
| rankers | Rank: IBD RS >= 80 | 19 | 31.6% | 3.24 | 1.51 | **+0.303R** | -0.090R | -1.3% | +1.2% |
| rankers | Rank: Random (seed 42) | 71 | 14.1% | 2.38 | 0.29 | **-0.504R** | -0.168R | -9.1% | -6.6% |
| liquidity | Liquidity >= ₹5 Cr (BO RVOL>=1.5x) | 72 | 12.5% | 2.51 | 0.25 | **-0.541R** | -0.168R | -9.8% | -7.2% |
| liquidity | Liquidity >= ₹10 Cr (BO RVOL>=1.5x) | 72 | 12.5% | 2.52 | 0.25 | **-0.540R** | -0.168R | -9.7% | -7.2% |
| liquidity | Liquidity >= ₹15 Cr (BO RVOL>=1.5x) | 72 | 12.5% | 2.52 | 0.25 | **-0.540R** | -0.168R | -9.7% | -7.2% |
| liquidity | Liquidity >= ₹20 Cr (BO RVOL>=1.5x) | 71 | 12.7% | 2.52 | 0.26 | **-0.533R** | -0.167R | -9.6% | -7.1% |
| setup | JS-MR-01 Pullback (RVOL < 0.8x) | 145 | 23.4% | 1.85 | 0.52 | **-0.277R** | -0.176R | -9.5% | -6.6% |
| capital | ₹55K · 1-Exit 10-DMA (-0.67R) | 72 | 12.5% | 2.52 | 0.25 | **-0.540R** | -0.168R | -9.7% | -7.2% |
| capital | ₹55K · 3-Exit (-0.67R) | 77 | 16.9% | 1.83 | 0.31 | **-0.483R** | -0.192R | -9.1% | -6.7% |
| capital | ₹1.5L · 1-Exit 10-DMA (-0.67R) | 76 | 13.2% | 3.29 | 0.37 | **-0.377R** | -0.057R | -9.5% | -6.0% |
| capital | ₹1.5L · 3-Exit (-0.67R) | 79 | 20.3% | 2.14 | 0.44 | **-0.306R** | -0.067R | -8.3% | -5.4% |
| capital | ₹3.0L · 1-Exit 10-DMA (-0.67R) | 76 | 13.2% | 3.44 | 0.38 | **-0.347R** | -0.027R | -9.5% | -6.0% |
| capital | ₹3.0L · 3-Exit (-0.67R) | 79 | 20.3% | 2.33 | 0.47 | **-0.264R** | -0.034R | -8.2% | -5.1% |
| capital | ₹5.0L · 1-Exit 10-DMA (-0.67R) | 76 | 13.2% | 3.50 | 0.40 | **-0.335R** | -0.016R | -9.6% | -5.8% |
| capital | ₹5.0L · 3-Exit (-0.67R) | 84 | 20.2% | 2.17 | 0.46 | **-0.288R** | -0.021R | -8.1% | -5.4% |
| capital | ₹10.0L · 1-Exit 10-DMA (-0.67R) | 76 | 13.2% | 3.55 | 0.40 | **-0.327R** | -0.008R | -9.6% | -5.8% |
| capital | ₹10.0L · 3-Exit (-0.67R) | 84 | 20.2% | 2.18 | 0.47 | **-0.283R** | -0.010R | -8.1% | -5.3% |

## 10,000-Path `-3R` Circuit-Shock Monte Carlo (250 trades, `0.35%` risk, `2%` shock prob)
- **Win% / Avg Win R (from baseline):** `15.0%` / `+1.69R` (vs `-0.67R` / `-3R` shock)
- **Ending Equity Multiple:** P5 `0.66x` · Median **`0.72x`** · P95 `0.78x`
- **Max Drawdown:** Median **`-28.6%`** · P95 **`-33.9%`**

## Biases & Limitations
- **Survivorship bias:** Uses current active universe snapshot retrospectively; delisted stocks are absent.
- **Open proxy:** Next-day open approximates `09:45 IST` M30 ORH fills; circuit-lock gaps are stress-tested in the `-3R` Monte Carlo.
- **IBD RS warmup:** `IBD RS >= 80` requires `253` bars of history, so on shorter `15mo` archives it activates only during the final months (earlier bars default to neutral `50`).
