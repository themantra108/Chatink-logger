# Hemant Operating Manual — India Cash CNC (`v5.3`)

> Empirical companion to `docs/guide/JEFF_SUN_GUIDE.md` and `docs/backtests/duckdb_walkforward_10y.md`.
> **Rule status:** Live `v5.1.0` (`55/55` rules) verdicts remain **frozen** until live `Trade Journal` results confirm promotion gates below (`docs/ROADMAP.md`).
> Every rule is tagged:
> - **[Category A]** — Verified from Jeff Sun's public Ch. 1–16 guide
> - **[Category B]** — Academic / 10-year empirical NSE+BSE evidence (`2017–2026`, `N=1,077`–`3,658`)
> - **[Category C]** — Hemant India Cash CNC market-structure adaptation

---

## 1. Empirically Proven Rules Kept vs Rejected (`2017–2026` All-India DuckDB Audit)

Source: `docs/backtests/duckdb_walkforward_10y.md` (`2,981,043` rows, `1,617` active non-T2T NSE+BSE survivors, causal next-open fills, `0.222481%` RT statutory, `₹15.34` DP/sell day, `20.8%` STCG; survivorship bias disclosed).

| Rule / Filter | Tag | 10Y Verdict | Evidence (`₹1.5L`, `0.35%` risk, `0.10%` slip) |
|---|---|---|---|
| **3-Stop Ladder (`-0.67R` effective stop)** | **[A+B]** | **KEEP (Core)** | `+0.326R` / PF `1.46` / DD `-10.0%` vs `-1.00R` hard stop `+0.051R` / PF `1.06` / DD `-19.0%` (hard stop turns **negative** at `0.25%` slip: `-0.097R`). |
| **`IBD RS >= 80` Focus Ranker** | **[B]** | **PROMOTE CANDIDATE (50-trade gate)** | `+0.326R` / PF `1.46` / DD `-10.0%` (`9/10` positive years, incl. `+0.095R` in 2018 midcap bear!) vs unfiltered `+0.188R` / PF `1.29` / DD `-14.1%`. |
| **`1-Exit` Trail (`10-DMA` or `2.5x Chandelier`)** | **[B+C]** | **USE AT `₹55K–₹10L`** | `1-Exit 10-DMA`: `+0.326R` / `+8.6%` CAGR (Chandelier `2.5x`: `+0.349R` / PF `1.51`, DD `-13.7%`). Beats `3-Exit` (`+0.088R` / `+2.1%` CAGR) at **every** tier up to `₹10L`! |
| **`Breadth <= 20%` Kill-Switch (EW `> 50-DMA`)** | **[A+B]** | **KEEP / ADD AT 50-GATE** | Cuts bad bear entries: Net R `+0.326R → +0.355R`, PF `1.46 → 1.47`, DD `-10.0% → -9.9%`. |
| **DD Throttle at `-10%` (risk-halve)** | **[B+C]** | **PREFER OVER `-5%`** | `+9.6%` CAGR / `-12.0%` DD vs `-5%` throttle (`+8.6%` / `-10.0%` DD); avoids choking recovery legs too early. |
| **Tightest `LoD/ATR` Tie-Breaker** | **[A+B]** | **KEEP** | Alone raises unfiltered baseline from `+0.188R` (`+7.2%` CAGR) to `+0.226R` (`+8.9%` CAGR). |
| **`3-Exit` Partial Trim (`1/3` @ `+2R`, `T+3`, trail)** | **[A]** | **DEFER (tail-cutting in NSE)** | Higher Win% (`28.8%` vs `21.3%`) but cuts `5.6x–6.6x` WLSR winners in half; crossover vs `1-Exit` **not reached `<= ₹10L`** net of DP + STCG. |
| **`JS-MR-01` Quiet Pullback (`RVOL < 0.8x`)** | **[A]** | **DO NOT TRADE** | `3,658` trades: **`-0.060R`**, PF **`0.88`**, DD **`-36.9%`**, CAGR **`-4.0%`**. Keep breakout-only focus. |
| **`VARS_D50 > 0` Standalone Filter** | **[B]** | **TELEMETRY ONLY** | `628` trades: **`0.000R`**, PF **`1.00`** (too restrictive; lags early momentum rotation). |
| **`^INDIAVIX` Throttle (`15/20`)** | **[C]** | **DO NOT USE** | Slashed CAGR `+8.6% → +5.5%` (PF `1.46 → 1.35`) by throttling V-bottom 2020/2022 leaders. |
| **Vol/Turnover Surge Proxy (`>= 5x RVOL`)** | **[B]** | **WATCH / OPTIONAL** | Modest boost on baseline (`+0.206R` vs `+0.188R`); true `>= 10% Vol/MCap` needs float/mcap history. |

---

## 2. Capital & Progressive Risk Milestone Ladder

Derived directly from the 10Y Capital × Risk sweep (`1-Exit 10-DMA`, `-0.67R`, `-10%` DD throttle, post-`20.8%` STCG) and 10,000-path `-3R` circuit-shock Monte Carlo (`250` trades, `2%` shock prob, `Win=21.3%`, `AvgWin=+3.77R`):

| Tier | Capital | Recommended Risk / Trade | `1R` (₹) | `DP %` of `1R` (`1x` / `3x`) | Exit Mode | 10Y Net R | 10Y Post-STCG CAGR | 10Y Hist DD | MC P95 DD (`-3R` Shock) |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|
| **Tier 1 (Start / Proof)** | **`₹55K`** | **`0.35%`** *(min for `DP <= 10%`)* | `₹192` | **`8.0%`** / `23.9%` | **`1-Exit 10-DMA`** | `+0.297R` | `+7.8%` | `-12.9%` | **`-11.5%`** |
| **Tier 2 (Validated Edge)** | **`₹1.0L`** | **`0.50%`** | `₹500` | `3.1%` / `9.2%` | **`1-Exit 10-DMA`** | `+0.332R` | `+12.9%` | `-14.9%` | **`-16.0%`** |
| **Tier 3 (Scaling)** | **`₹1.5L`** | **`0.50%`** | `₹750` | `2.0%` / `6.1%` | **`1-Exit 10-DMA`** | `+0.339R` | `+13.8%` | `-14.7%` | **`-16.0%`** |
| **Tier 4 (Full Core)** | **`₹3.0L`** | **`0.50%–0.75%`** | `₹1,500–₹2,250` | `1.0%–0.7%` / `3.1%–2.0%` | **`1-Exit 10-DMA`** *(or `2.5x Chandelier`)* | `+0.344R` | `+14.0%–17.9%` | `-14.5%–17.9%` | `-16.0%–23.2%` |
| **Tier 5 (Mature CNC)** | **`₹5.0L–₹10.0L`** | **`0.75%`** *(cap `1.00%`)* | `₹3,750–₹7,500` | `0.4%–0.2%` / `1.2%–0.6%` | **`1-Exit 10-DMA`** *(retest `3-Exit` on live fills)* | `+0.347R–0.349R` | `+18.0%–18.5%` | `-17.9%` | **`-23.2%`** |

### Key Thresholds
- **Minimum viable starting capital (`DP <= 10%` of `1R`):** **`₹55K` at `0.35%` risk** using **`1-Exit`** (`₹15.34 / ₹192.50 = 8.0%`). Do **not** drop to `0.25%` risk at `₹55K` (`DP = 11.2%` of `1R`).
- **`3-Exit` DP threshold:** `₹1.0L` at `0.50%` risk (`9.2%` of `1R`) or `₹1.5L` at `0.35%` risk (`8.8%` of `1R`). **However**, empirically `3-Exit` still trails `1-Exit` on Net R and post-STCG CAGR up to **`₹10L`**, so treat `3-Exit` strictly as a psychological variance-reducer, not an edge enhancer.
- **Keep P95 `-3R` MC Max DD bounded `<= 25%`:** stay at **`<= 0.75%` risk/trade** (`P95 DD = -23.2%`; `1.00%` jumps to `-29.9%`).

---

## 3. Daily Execution Rules (Entry, Stop, Exit)

1. **Position Sizing & Portfolio Caps `[A+C]`:** Long-only NSE Cash CNC; max `4` concurrent slots (`25%` cap each), max `2` per industry, max `3` new entries/day, zero leverage/F&O.
2. **Entry Window (`09:45–10:15 IST`) `[A+C]`:** Wait for `09:15–09:45 IST` M30 ORH confirmation (`Pre-Open` is `09:00–09:15 IST`, eff. `7 Sep 2026`). Require `PVol >= 1.5x` (50D lookback, 50% haircut) and `LoD / ATR(14) <= 0.60`. Never chase a missed pivot (`Days Since Pivot > 0` = pass).
3. **Stops & NSE 6-Tier Ticks `[A+C]`:** Apply exact `round_nse_tick` (`NSE/CMTR/67133` & `NSE/CMTR/76441`: `<250 → 0.01`, `≤1000 → 0.05`, `≤5000 → 0.10`, `≤10000 → 0.50`, `≤20000 → 1.00`, `>20000 → 5.00`) to `Trigger`, `GTT Limit Cap`, and `S1 / S2 / S3(LoD)`. Use the 3-stop ladder (`-0.67R` effective loss).
4. **Exit Window (`15:05–15:25 IST`, pre-CAS 2.0) `[C]`:** Equity Cash **CAS 2.0** runs `15:30–15:40 IST` (matching `15:40–15:45 IST`; SL orders do **not** carry past `15:30 IST`). Review Day-0 no-cushion cuts and closing `< 10-DMA` breaches strictly between `15:05` and `15:25 IST` on Zerodha Kite CNC.
5. **Tax Reserve `[C]`:** Reserve **`20.8%`** of net realized short-term gains for **STCG** (Section 196, Income-tax Act, 2025, excl. surcharge `> ₹50L`).

---

## 4. Process, Workflow & Mistakes-to-Avoid Checklist

- [ ] **DDPI active** on Zerodha Demat so GTT/CNC exits don't block on TPIN at `15:05 IST`.
- [ ] **Zero chase:** `LoD/ATR <= 0.60`, `Ext <= 4.0x ATR` from 50-DMA, `Days Since Pivot == 0`.
- [ ] **Zero binary/surveillance traps:** No earnings `< 5d`, no Healthcare/Pharma/Biotech, no `T2T` (`BE`/`BZ`/`XT`/`T`/`Z`), `ASM`/`GSM`/`ESM`, or `2%–5%` price-band names.
- [ ] **Exact-time trigger discipline:** `09:44 IST` live entry scan, `15:04 IST` live exit scan, `18:15 IST` post-Bhavcopy evening scan (`cron-job.org` or manual `workflow_dispatch` fallback).
- [ ] **Feedback loop:** Review `Trade Journal` every **weekend** and every **10 closed trades**; compare realized slippage, Win%, Avg Win R, Avg Loss R, and WLSR against `docs/backtests/duckdb_walkforward_10y.md`.

---

## 5. Chartink `Atlas 10x` (`435107`) Numbered Funnel Parity `[A+C]`

Remember: Chartink is **NSE-only** and misses some BSE-only/surveillance flags — always cross-verify survivors against `india_universe.csv` (`ISIN`-deduplicated NSE+BSE) and `Evening Scan`.

1. **`01A..01E` (Base Liquidity & Trend):** Cash equities, `Close > ₹20`, `20D Avg Turnover >= ₹5 Cr`, Stage-2 (`Close > 50-DMA > 200-DMA`, rising `200-DMA`), `ADR20 >= 3%`.
2. **`02_Stage2_Watchlist`:** Union of `01A..01E` minus Healthcare/Pharma/Biotech & T2T/surveillance series.
3. **`03_Focus_VARS_Controlled`:** `Ext <= 4.0x ATR` from 50-DMA, **Daily-ATR `VARS > 0`** vs `MONIFTY500` (50-bar rolling sum), `₹5 Cr+` turnover, passive `IBD RS >= 80` check.
4. **`04A_Ready_Breakout_LoD60`:** Fresh Day-0 breakout candidate, `PVol >= 1.5x`, `LoD/ATR <= 0.60` (primary setup).
5. **`04B_Ready_Quiet_Pullback`:** _Watch-only (`JS-MR-01` backtested `-0.060R` over 10Y — do **not** execute live unless future point-in-time test proves positive edge)._

---

## 6. Explicit `GO / NO-GO` Promotion Gates (`50 / 100 / 250` Trades)

| Gate | Requirement to Promote (`GO`) | Action if `NO-GO` |
|---|---|---|
| **50 Live Trades** | Realized net expectancy `>= +0.05R`, avg loss `<= -0.75R`, slippage `<= 0.25%/side`, `100%` rule compliance. Unlock **Tier 2** (`0.50%` risk) & formally test adding `IBD RS >= 80` + `Breadth <= 20%` kill-switch + `1-Exit 10-DMA` into `config/jeff_original_guide.json`. | Hold at `₹55K / 0.35%`, diagnose rule violations vs market chop before changing code. |
| **100 Live Trades** | Rolling PF `>= 1.25`, `>= 1` chop/correction phase survived with DD `<= 15%`, point-in-time universe audit completed. Unlock **Tier 3–4** (`₹1.5L–₹3.0L`, `0.50%–0.75%`). | Revert experimental filters to `v5.1.0` baseline; audit real M30 ORH vs next-open fill drift. |
| **250 Live Trades** | Full bull/bear/chop expectancy `>= +0.20R` net of `0.222481%` RT + DP + `20.8%` STCG. Unlock **Tier 5** (`₹5L–₹10L`, `0.75%` cap), tax-reserve automation, and re-test `1-Exit` vs `3-Exit` on live partial fills. | Pause scaling, re-run 10Y+ point-in-time DuckDB ablation, cut risk back to `0.35%`. |
