# DuckDB 5-Year Walk-Forward — Nifty 500 vs Full All-India, Exit Structure & RVOL Sweep

> Research output only (isolated `research/` env; `julia/Project.toml`, live Sheet formulas, and `data` branch untouched).

- **Dataset:** Local 5-year split/dividend-adjusted daily archive (`954881` rows, **`2021-12-31`..`2026-12-31`**): **`969` All-India non-T2T NSE+BSE survivors** (incl. **`498` Nifty 500**) + `^NSEI`
- **Filters:** Excludes Healthcare/Pharma/Biotech (Rule #3) + T2T/surveillance series (`BE/BZ/Z/T/XT/MT/TS/ST/SM`) where `series` flags exist; dynamic `>= ₹15 Cr` 20D turnover gate at entry.
- **Engine:** `DuckDB.jl` (`4553.6 ms` gzip-CSV SQL, `19.57 MB`) | `Arrow.jl` Zstd read: `3960.9 ms` (`20.89 MB`)
- **Costs:** Exact Zerodha Cash CNC statutory (`0` brokerage, `0.1%` STT buy/sell, exch/SEBI/stamp/GST) + **`₹15.34` CDSL DP per distinct sell day** (`₹55K`, `0.35%` risk → `1R = ₹192.50`).

## 1. Nifty 500 vs Full All-India — 1-Exit vs 2-Exit vs 3-Exit (`-1.0R` & `-0.67R`)

| Universe / Config | Exit Structure | Trades | Sell D/Tr | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Net P&L (₹) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Nifty 500 | Jeff (-1.0R) | 1-exit (10-DMA) | 3545 | 1.00 | 25.8% | +0.299R | -0.096R | -0.087R | **+0.116R** | 3.30 | 1.15 | ₹77120 |
| Nifty 500 | Jeff (-1.0R) | 2-exit (50%+trail) | 3615 | 1.39 | 34.4% | +0.210R | -0.096R | -0.119R | **-0.006R** | 1.89 | 0.99 | ₹-4272 |
| Nifty 500 | Jeff (-1.0R) | 3-exit (1/3 ladder) | 3614 | 1.47 | 33.9% | +0.202R | -0.096R | -0.126R | **-0.020R** | 1.89 | 0.97 | ₹-14436 |
| Nifty 500 | Jeff (-0.67R) | 1-exit (10-DMA) | 3545 | 1.00 | 25.8% | +0.498R | -0.097R | -0.087R | **+0.315R** | 4.42 | 1.55 | ₹204025 |
| Nifty 500 | Jeff (-0.67R) | 2-exit (50%+trail) | 3615 | 1.39 | 34.4% | +0.370R | -0.096R | -0.119R | **+0.154R** | 2.52 | 1.32 | ₹99148 |
| Nifty 500 | Jeff (-0.67R) | 3-exit (1/3 ladder) | 3614 | 1.47 | 33.9% | +0.363R | -0.096R | -0.126R | **+0.141R** | 2.52 | 1.29 | ₹90085 |
| Nifty 500 | Legacy (-1.0R) | 1-exit (10-DMA) | 4812 | 1.00 | 25.5% | +0.205R | -0.096R | -0.087R | **+0.022R** | 3.00 | 1.03 | ₹22897 |
| Nifty 500 | Legacy (-1.0R) | 3-exit (1/3 ladder) | 4971 | 1.44 | 33.3% | +0.155R | -0.096R | -0.124R | **-0.065R** | 1.81 | 0.90 | ₹-57659 |
| All-India | Jeff (-1.0R) | 1-exit (10-DMA) | 5577 | 1.00 | 26.1% | +0.284R | -0.092R | -0.086R | **+0.106R** | 3.21 | 1.14 | ₹110790 |
| All-India | Jeff (-1.0R) | 2-exit (50%+trail) | 5692 | 1.39 | 35.0% | +0.212R | -0.092R | -0.119R | **+0.001R** | 1.86 | 1.00 | ₹762 |
| All-India | Jeff (-1.0R) | 3-exit (1/3 ladder) | 5696 | 1.49 | 34.7% | +0.216R | -0.092R | -0.126R | **-0.003R** | 1.87 | 1.00 | ₹-3271 |
| All-India | Jeff (-0.67R) | 1-exit (10-DMA) | 5577 | 1.00 | 26.1% | +0.483R | -0.093R | -0.086R | **+0.305R** | 4.31 | 1.53 | ₹312092 |
| All-India | Jeff (-0.67R) | 2-exit (50%+trail) | 5692 | 1.39 | 35.0% | +0.370R | -0.092R | -0.119R | **+0.159R** | 2.48 | 1.33 | ₹163669 |
| All-India | Jeff (-0.67R) | 3-exit (1/3 ladder) | 5696 | 1.49 | 34.7% | +0.375R | -0.092R | -0.126R | **+0.157R** | 2.50 | 1.33 | ₹160992 |
| All-India | Legacy (-1.0R) | 1-exit (10-DMA) | 7266 | 1.00 | 25.8% | +0.206R | -0.092R | -0.086R | **+0.028R** | 2.97 | 1.04 | ₹41102 |
| All-India | Legacy (-1.0R) | 3-exit (1/3 ladder) | 7545 | 1.45 | 33.8% | +0.160R | -0.092R | -0.124R | **-0.055R** | 1.79 | 0.91 | ₹-75247 |

## 2. RVOL Threshold Sweep on Full All-India (50D Lookback, `-0.67R` 3-Stop)

| RVOL Cutoff | Exit | Trades | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| All-India | RVOL=off | 1-exit (-0.67R) | 20579 | 29.1% | +0.320R | -0.090R | -0.085R | **+0.144R** | 3.18 | 1.31 | 51 | ₹551788 |
| All-India | RVOL=1.0x | 1-exit (-0.67R) | 8678 | 26.9% | +0.468R | -0.092R | -0.086R | **+0.290R** | 4.13 | 1.53 | 80 | ₹464323 |
| All-India | RVOL=1.25x | 1-exit (-0.67R) | 6841 | 26.3% | +0.490R | -0.093R | -0.086R | **+0.311R** | 4.33 | 1.55 | 37 | ₹391746 |
| All-India | RVOL=1.5x (active) | 1-exit (-0.67R) | 5577 | 26.1% | +0.483R | -0.093R | -0.086R | **+0.305R** | 4.31 | 1.53 | 33 | ₹312092 |
| All-India | RVOL=2.0x | 1-exit (-0.67R) | 3893 | 25.7% | +0.496R | -0.092R | -0.086R | **+0.318R** | 4.45 | 1.55 | 41 | ₹227711 |
| All-India | RVOL=off | 3-exit (-0.67R) | 21253 | 33.6% | +0.260R | -0.090R | -0.113R | **+0.057R** | 2.23 | 1.13 | 25 | ₹220820 |
| All-India | RVOL=1.0x | 3-exit (-0.67R) | 8953 | 34.1% | +0.361R | -0.092R | -0.124R | **+0.145R** | 2.53 | 1.31 | 35 | ₹234456 |
| All-India | RVOL=1.25x | 3-exit (-0.67R) | 7025 | 34.0% | +0.369R | -0.092R | -0.125R | **+0.151R** | 2.55 | 1.31 | 28 | ₹190381 |
| All-India | RVOL=1.5x (active) | 3-exit (-0.67R) | 5696 | 34.7% | +0.375R | -0.092R | -0.126R | **+0.157R** | 2.50 | 1.33 | 24 | ₹160992 |
| All-India | RVOL=2.0x | 3-exit (-0.67R) | 3963 | 34.6% | +0.382R | -0.092R | -0.127R | **+0.163R** | 2.52 | 1.33 | 20 | ₹116571 |

## 3. Market Regime Breakdown — Full All-India (`Aggressive` `465`d · `Selective` `208`d · `Defensive` `512`d)

| Setup \| Regime | Trades | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| All-India 1-exit (-1.0R) | Aggressive | 2683 | 27.5% | +0.427R | -0.094R | -0.085R | **+0.248R** | 3.49 | 1.33 | 43 | ₹124109 |
| All-India 1-exit (-1.0R) | Selective | 945 | 24.3% | +0.102R | -0.094R | -0.086R | **-0.077R** | 2.81 | 0.89 | 36 | ₹-15297 |
| All-India 1-exit (-1.0R) | Defensive | 1949 | 25.1% | +0.175R | -0.090R | -0.087R | **-0.002R** | 2.98 | 1.01 | 36 | ₹1977 |
| All-India 1-exit (-0.67R) | Aggressive | 2683 | 27.5% | +0.620R | -0.094R | -0.085R | **+0.441R** | 4.67 | 1.79 | 43 | ₹218862 |
| All-India 1-exit (-0.67R) | Selective | 945 | 24.3% | +0.312R | -0.094R | -0.086R | **+0.132R** | 3.79 | 1.20 | 36 | ₹20792 |
| All-India 1-exit (-0.67R) | Defensive | 1949 | 25.1% | +0.376R | -0.090R | -0.087R | **+0.200R** | 4.01 | 1.36 | 36 | ₹72438 |
| All-India 3-exit (-0.67R) | Aggressive | 2747 | 36.8% | +0.453R | -0.094R | -0.128R | **+0.231R** | 2.59 | 1.51 | 21 | ₹115913 |
| All-India 3-exit (-0.67R) | Selective | 961 | 34.2% | +0.295R | -0.094R | -0.125R | **+0.076R** | 2.22 | 1.13 | 31 | ₹11359 |
| All-India 3-exit (-0.67R) | Defensive | 1988 | 32.1% | +0.307R | -0.090R | -0.125R | **+0.092R** | 2.51 | 1.19 | 24 | ₹33720 |

## 4. Minimum Capital Thresholds for 3-Exit Ladder (`3 × ₹15.34 = ₹46.02` DP)

| Risk / Trade | DP on ₹55K (% of 1R) | DP ≤ 10% of 1R | DP ≤ 5% of 1R | DP ≤ 2% of 1R |
|---:|---:|---:|---:|---:|
| 0.25% | **33.5% of 1R** | ₹184080 | ₹368160 | ₹920400 |
| 0.35% | **23.9% of 1R** | ₹131486 | ₹262971 | ₹657429 |
| 0.50% | **16.7% of 1R** | ₹92040 | ₹184080 | ₹460200 |
| 0.75% | **11.2% of 1R** | ₹61360 | ₹122720 | ₹306800 |
| 1.00% | **8.4% of 1R** | ₹46020 | ₹92040 | ₹230100 |

## Biases, Proxies & Limitations
- **Survivorship bias:** Uses current `india_universe.csv` / `nifty500.csv` active listings retrospectively; delisted names are missing, biasing absolute returns slightly upward.
- **Daily-bar vs M30 ORH proxy:** End-of-day closes approximate intraday `09:45 IST` M30 ORH entries and cannot capture real bid-ask spread, circuit locks, or A-rated Focus chart discretion.
- **Liquidity & slippage on mid/small-caps:** Expanding beyond Nifty 500 adds higher-ADR names with wider intraday spreads; real Kite fills on `₹15–₹50 Cr` turnover stocks typically carry `0.1–0.3%` extra slippage not modeled here.
- **Privacy:** Raw 5-year bars remain strictly local/gitignored. Zero private `Trade Journal`, live P&L, or secrets touched.
