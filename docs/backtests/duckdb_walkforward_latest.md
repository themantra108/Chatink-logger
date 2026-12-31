# DuckDB Multi-Year Walk-Forward Backtest — DP Charges, Exit Structure & Regime Analysis

> Research output only (isolated `research/` env — zero impact on `julia/Project.toml`, `data` branch, or live thresholds).

- **Dataset:** Local 5-year daily NSE archive (`561010` rows, `499` equities + `^NSEI`, **`2021-12-31` .. `2026-12-31`**, split/dividend adjusted)
- **Survivorship bias note:** Uses current `config/nifty500.csv` membership retrospectively; delisted/removed constituents are absent, so long-run absolute returns are biased slightly upward.
- **Engine & I/O:** `DuckDB.jl` (`2797.5 ms` direct gzip-CSV SQL load, `11.94 MB`) | **`Arrow.jl` Zstd read:** `4072.5 ms` (`12.66 MB`)
- **Costs:** Exact Zerodha Cash CNC statutory charges (`0` brokerage, `0.1%` STT buy/sell, `0.00297%` exchange, `0.0001%` SEBI, `0.015%` stamp buy, `18%` GST) + **`₹15.34` CDSL DP charge per distinct sell day** (`₹55,000` capital, `0.35%` risk → `1R = ₹192.50`).

## 1. Full Multi-Year Exit-Structure & DP-Charge Ablation (`2021-12-31`..`2026-12-31`, post-220-bar warmup)

| Scenario | Exit Structure | Trades | Sell Days/Tr | Win% | Gross R | Stat Drag | DP Drag | **Net R** | Avg Win / Loss | WLSR | PF | Net P&L (₹) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| Jeff Original (50D, -1.0R stop) | 1-exit (10-DMA trail) | 3548 | 1.00 | 25.9% | +0.300R | -0.096R | -0.087R | **+0.117R** | +3.47R / -1.05R | 3.29 | 1.16 | ₹77606 |
| Jeff Original (50D, -1.0R stop) | 2-exit (50% @ +2R/T+3 + trail) | 3618 | 1.39 | 34.4% | +0.210R | -0.096R | -0.119R | **-0.005R** | +1.85R / -0.98R | 1.89 | 0.99 | ₹-3919 |
| Jeff Original (50D, -1.0R stop) | 3-exit (1/3+1/3+1/3 ladder) | 3617 | 1.47 | 33.9% | +0.202R | -0.096R | -0.126R | **-0.020R** | +1.85R / -0.98R | 1.89 | 0.97 | ₹-14053 |
| Jeff Original (50D, 3-stop -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 3617 | 1.47 | 33.9% | +0.364R | -0.096R | -0.126R | **+0.142R** | +1.85R / -0.74R | 2.52 | 1.29 | ₹90523 |
| Jeff Original (no RVOL, -0.67R) | 1-exit (10-DMA trail) | 12860 | 1.00 | 29.7% | +0.369R | -0.095R | -0.086R | **+0.188R** | +2.25R / -0.68R | 3.30 | 1.40 | ₹446506 |
| Jeff Original (no RVOL, -0.67R) | 2-exit (50% @ +2R/T+3 + trail) | 13292 | 1.27 | 34.2% | +0.286R | -0.095R | -0.109R | **+0.082R** | +1.50R / -0.66R | 2.29 | 1.19 | ₹199458 |
| Jeff Original (no RVOL, -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 13293 | 1.34 | 33.9% | +0.286R | -0.095R | -0.114R | **+0.077R** | +1.51R / -0.66R | 2.29 | 1.18 | ₹185402 |
| Jeff Original (no CHASE, -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 5825 | 1.44 | 34.0% | +0.331R | -0.094R | -0.123R | **+0.113R** | +1.75R / -0.73R | 2.40 | 1.24 | ₹120134 |
| Legacy tracker.json (20D, -1.0R) | 1-exit (10-DMA trail) | 4818 | 1.00 | 25.5% | +0.205R | -0.096R | -0.087R | **+0.022R** | +3.14R / -1.05R | 3.00 | 1.03 | ₹22836 |
| Legacy tracker.json (20D, -1.0R) | 3-exit (1/3+1/3+1/3 ladder) | 4977 | 1.44 | 33.3% | +0.154R | -0.096R | -0.124R | **-0.065R** | +1.79R / -0.99R | 1.81 | 0.90 | ₹-57823 |

## 2. Recent Sub-Window Check (`2025-09-30` .. `2026-12-31`)

| Scenario | Exit Structure | Trades | Win% | Gross R | Stat Drag | DP Drag | **Net R** | WLSR | PF | Net P&L (₹) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Jeff Original (50D, -1.0R stop) | 1-exit (10-DMA trail) | 802 | 21.2% | -0.019R | -0.100R | -0.089R | **-0.208R** | 2.80 | 0.74 | ₹-31230 |
| Jeff Original (50D, -1.0R stop) | 2-exit (50% @ +2R/T+3 + trail) | 813 | 28.4% | -0.006R | -0.100R | -0.116R | **-0.222R** | 1.75 | 0.67 | ₹-34062 |
| Jeff Original (50D, -1.0R stop) | 3-exit (1/3+1/3+1/3 ladder) | 812 | 27.7% | -0.015R | -0.100R | -0.118R | **-0.232R** | 1.79 | 0.66 | ₹-35626 |
| Jeff Original (50D, 3-stop -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 812 | 27.7% | +0.172R | -0.100R | -0.118R | **-0.046R** | 2.39 | 0.89 | ₹-8909 |
| Jeff Original (no RVOL, -0.67R) | 1-exit (10-DMA trail) | 3070 | 26.7% | +0.238R | -0.098R | -0.088R | **+0.052R** | 3.02 | 1.09 | ₹25168 |
| Jeff Original (no RVOL, -0.67R) | 2-exit (50% @ +2R/T+3 + trail) | 3161 | 31.0% | +0.194R | -0.098R | -0.108R | **-0.012R** | 2.17 | 0.96 | ₹-10268 |
| Jeff Original (no RVOL, -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 3157 | 30.4% | +0.199R | -0.098R | -0.111R | **-0.011R** | 2.24 | 0.96 | ₹-10503 |
| Jeff Original (no CHASE, -0.67R) | 3-exit (1/3+1/3+1/3 ladder) | 1318 | 29.2% | +0.142R | -0.098R | -0.118R | **-0.074R** | 2.09 | 0.85 | ₹-18823 |
| Legacy tracker.json (20D, -1.0R) | 1-exit (10-DMA trail) | 1131 | 22.5% | +0.037R | -0.100R | -0.088R | **-0.151R** | 2.80 | 0.82 | ₹-29936 |
| Legacy tracker.json (20D, -1.0R) | 3-exit (1/3+1/3+1/3 ladder) | 1158 | 28.8% | +0.032R | -0.100R | -0.119R | **-0.187R** | 1.84 | 0.74 | ₹-38913 |

## 3. Market Regime Breakdown (Nifty 50-DMA Slope + DuckDB SQL Breadth `%>50-DMA`)

- Trading-day regime distribution (`1185` post-50D days): **Aggressive** `505`d | **Selective** `188`d | **Defensive** `492`d

| Setup \| Entry Regime | Trades | Win% | Gross R | Stat Drag | DP Drag | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Jeff 3-exit (-0.67R) | Aggressive | 1898 | 36.1% | +0.437R | -0.098R | -0.127R | **+0.212R** | 2.58 | 1.45 | 26 | ₹71945 |
| Jeff 3-exit (-0.67R) | Selective | 483 | 35.6% | +0.310R | -0.098R | -0.126R | **+0.085R** | 2.13 | 1.17 | 24 | ₹7158 |
| Jeff 3-exit (-0.67R) | Defensive | 1236 | 29.9% | +0.272R | -0.094R | -0.123R | **+0.056R** | 2.60 | 1.10 | 25 | ₹11420 |
| Jeff 1-exit (-1.0R) | Aggressive | 1858 | 26.9% | +0.434R | -0.098R | -0.086R | **+0.251R** | 3.60 | 1.33 | 27 | ₹85796 |
| Jeff 1-exit (-1.0R) | Selective | 478 | 27.0% | +0.162R | -0.098R | -0.087R | **-0.023R** | 2.63 | 0.97 | 27 | ₹-2165 |
| Jeff 1-exit (-1.0R) | Defensive | 1212 | 23.8% | +0.148R | -0.093R | -0.087R | **-0.033R** | 3.06 | 0.97 | 38 | ₹-6026 |

## 4. Minimum Capital Thresholds for 3-Exit Ladder (`3 × ₹15.34 = ₹46.02` DP Cost)

| Risk / Trade | DP Cost on ₹55K (% of 1R) | Min Capital (DP ≤ 10% of 1R) | Min Capital (DP ≤ 5% of 1R) | Min Capital (DP ≤ 2% of 1R) |
|---:|---:|---:|---:|---:|
| 0.25% | **33.5% of 1R** | ₹184080 | ₹368160 | ₹920400 |
| 0.35% | **23.9% of 1R** | ₹131486 | ₹262971 | ₹657429 |
| 0.50% | **16.7% of 1R** | ₹92040 | ₹184080 | ₹460200 |
| 0.75% | **11.2% of 1R** | ₹61360 | ₹122720 | ₹306800 |
| 1.00% | **8.4% of 1R** | ₹46020 | ₹92040 | ₹230100 |

## Notes & Privacy
- Raw 5-year bar cache stays strictly local/gitignored (not pushed to `data` branch). Private `Trade Journal`, live P&L, and credentials are never read or written.
- Daily bars approximate `09:45 IST` M30 ORH entries with end-of-day closes and do not capture intraday VCP/linear A-rated Focus discretion.
