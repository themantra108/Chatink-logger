# Hemant Operating Manual — India Cash CNC (`v5.3`, Complete 15-Screener Audit)

> Empirical companion to `docs/guide/JEFF_SUN_GUIDE.md`, `docs/backtests/duckdb_walkforward_10y.md`, and `docs/backtests/hemant_complete_audit.md`.
> **Rule status:** Live `v5.1.0` (`55/55` rules) verdicts remain **frozen** until live `Trade Journal` results confirm promotion gates below (`docs/ROADMAP.md`).
> Every rule is tagged:
> - **[Category A]** — Verified from Jeff Sun's public Ch. 1–16 guide
> - **[Category B]** — Academic / 10-year empirical NSE+BSE evidence (`2017–2026`, `IS: 2017–2021` vs `OOS: 2022–2026`)
> - **[Category C]** — Hemant India Cash CNC market-structure adaptation

---

## 1. Empirically Verified Rules, All 15 Screeners & Threshold Adjustments (`2017–2026`)

Source: `docs/backtests/hemant_complete_audit.md` (`2,981,043` rows, `1,612` active non-T2T NSE+BSE survivors, causal next-open fills, `0.222481%` RT statutory, `₹15.34` DP/sell day, `20.8%` STCG; survivorship bias disclosed).
Methodology fixes over earlier `duckdb_walkforward_10y.md`: (1) `VARS_D50` benchmarked vs `^NSEI` for all 10 years (`MONIFTY500.NS` only starts `2023-09-29`), (2) `IBD RS 1–99` ranked cross-sectionally across the **entire** eligible equity universe on each date.

### 1A. Core Upgrade Verification (`v4.0` Legacy → `v5.1.0` Jeff Frozen → `Hemant v6.0`)

| Variant (`₹1.5L`, `0.35%` risk, `0.10%` slip unless noted) | Trades | Win% | WLSR | PF | Net R (`t-stat`) | IS `17–21` | OOS `22–26` (`t-stat`) | Max DD | Post-STCG CAGR |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `v4.0 Legacy` (`3-Exit -0.67R`, `4x` Nifty, `3.5x` Ext, `RVOL20`) | 1494 | 28.0% | 2.76 | 1.12 | `+0.041R` (`0.95`) | `+0.194R` | `-0.039R` (`-0.76`) | `-16.1%` | `+2.2%` |
| `v5.1.0 Jeff Frozen` (`3-Exit -0.67R`, `6x` Nifty, `4x` Ext, `RVOL50`) | 1937 | 26.9% | 2.67 | 0.97 | `-0.010R` (`-0.25`) | `+0.075R` | `-0.064R` (`-1.30`) | `-20.2%` | `-0.7%` |
| `v5.1.0 Jeff Frozen` (`1-Exit 10-DMA -0.67R`) | 1725 | 19.7% | 5.48 | 1.35 | `+0.226R` (`2.95`) | `+0.451R` | `+0.089R` (`1.04`) | `-16.0%` | `+8.9%` |
| **`Hemant v6.0 Core`** (`P>=20, TO>=15Cr, RS>=80, B<=20%, 10-DMA, -10%DD`) | **1368** | **21.9%** | **5.47** | **1.39** | **`+0.332R` (`3.68`)** | **`+0.600R`** | **`+0.175R` (`1.98`)** | **`-14.0%`** | **`+12.2%`** |
| `Hemant v6.0 Core` (`tiered liq slip`: `<10Cr:0.35% / 10–25Cr:0.20% / 25Cr+:0.10%`) | 1362 | 22.0% | 5.35 | 1.37 | `+0.316R` (`3.50`) | `+0.591R` | `+0.158R` (`1.80`) | `-14.8%` | `+11.4%` |
| `Hemant v6.0 Core` (`0.25%` high-slip stress) | 1389 | 20.7% | 5.08 | 1.24 | `+0.223R` (`2.52`) | `+0.508R` | `+0.060R` (`0.70`) | `-17.9%` | `+7.2%` |
| **`v6.0 + Floor >= ₹30 Cr`** (`tiered slip`, zero small-cap drag) | **1117** | **21.3%** | **5.64** | **1.41** | **`+0.328R` (`3.26`)** | **`+0.579R`** | **`+0.200R` (`2.07`)** | **`-11.9%`** | **`+10.0%`** |
| **`v6.0 Core + Flag R95 union`** (`Stage-2 BO` + `R95 Harami`) | **1647** | **24.3%** | **4.74** | **1.42** | **`+0.300R` (`4.01`)** | **`+0.488R`** | **`+0.180R` (`2.25`)** | **`-14.8%`** | **`+14.6%`** |

_Leave-one-out check on `Hemant v6.0 Core`: dropping `IBD RS>=80` (`+0.332R → +0.297R`, DD `-14.0% → -18.5%`), dropping `Breadth<=20%` kill (`+0.332R → +0.304R`), switching to `3-Exit` (`+0.332R → +0.096R`, CAGR `+12.2% → +3.8%`), or switching to `-1.00R` hard stop (`+0.332R → +0.060R`, OOS `-0.109R`, DD `-25.0%`) all hurt materially. Stacking `Ext<=3.0x` or `RVOL50>=3.0x` on top of `RS>=80` lowered CAGR (`+12.2% → +5.3% / +6.9%`) by starving trade count — **keep `Core` lean!**_

### 1B. All 15 Jeff Sun Screeners + R-Flags (`1-Exit 10-DMA -0.67R`, `₹1.5L`)

| Tier | Screener / Flag | Tag | 10Y Trades | PF | Net R | IS `17–21` | OOS `22–26` | Max DD | Action |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| **Tier 1 (Core)** | **`Flag R95`** (`6M>=60%`, `52L+50%`, Harami, `Vol60>5L`, `ADR>3%`) | **[A+B]** | 1056 | **1.43** | **`+0.280R`** | `+0.504R` | `+0.150R` | **`-8.7%`** | **Promote candidate (union w/ Core)** |
| **Tier 1 (Core)** | **`01 Stage2` (`20D BO`, `RVOL50>=1.5x` / `RVOL20>=1.5x`)** | **[A+B]** | 1726 / 1727 | 1.30 / 1.29 | **`+0.234R` / `+0.242R`** | `+0.465R` | `+0.094R` / `+0.130R` | `-17.2%` | **Primary entry engine** |
| **Tier 1 (Core)** | **`06 IPO_Base`** (`<252` bars, within `25%` high, `BO`) | **[A+B]** | 855 | 1.24 | **`+0.207R`** | `+0.544R` | `+0.072R` | `-14.4%` | **Keep (eligible w/ Core)** |
| **Tier 1 (Alpha)** | **`04 PocketPivot`** (`10D`, `>20/50DMA`) | **[A+B]** | 2414 | 1.23 | `+0.134R` | `+0.141R` | `+0.129R` | `-21.0%` | **Keep (stable secondary)** |
| **Tier 1 (Alpha)** | **`08 MegaCap`** (`>=₹500 Cr`, `>50DMA`, `BO`) | **[A+B]** | 998 | 1.17 | `+0.120R` | `+0.266R` | `+0.048R` | `-15.4%` | **Keep (RVOL-exempt)** |
| **Tier 1 (Alpha)** | **`09 GapUp_Cont`** (`>=5%` gap, `RVOL>=1.5x`, green) | **[A+B]** | 707 | 1.13 | `+0.119R` | `+0.160R` | `+0.100R` | **`-10.9%`** | **Keep (low DD EP setup)** |
| **Tier 1 (Alpha)** | **`10 Reversal`** (Shakeout/Bullish) · **`13 Focus_IntradayRev`** | **[A+B]** | 2547 / 2436 | 1.19 / 1.14 | `+0.130R` / `+0.105R` | `+0.044R` / `+0.104R` | `+0.220R` / `+0.106R` | `-34.9%` / `-26.5%` | **Focus-only (tight stop req.)** |
| **Tier 2 (Watch)** | `02 MA_Contraction` · `11 Resilience_VARS` · `05 HighADR_5+` · `03b VCP+BO` | **[A+B]** | 194–2552 | 1.09–1.26 | `+0.037R..+0.194R` | mixed | `-0.072R..+0.686R` | `-11.7%..-29.7%` | **Watchlist context only** |
| **Tier 3 (Drop)** | `Flag R84` (`-0.140R`) · `15 PEG_Delayed` (`-0.091R`) · `Flag R90` (`-0.064R`) · `03 VCP_raw` (`-0.046R`) · `14 HighADR_ID` (`-0.043R`) · `12 MeanRev / JS-MR-01` (`-0.017R`) | **[B]** | 2202–3313 | `0.76–0.92` | **`-0.140R..-0.017R`** | negative | negative *(exc. MR `+0.036R`)* | `-29.1%..-51.5%` | **DO NOT trade standalone** |
| **Tier 1 (Sleeve)** | **`07 LiquidETF`** (`10/11` NSE ETFs, `20D BO`, `ETF` fee `0.0235%`) | **[A+B+C]** | 134 | **1.85** | **`+0.529R`** | `-0.163R` | **`+0.687R`** | **`-4.0%`** | **Low-DD diversification sleeve (`+1.7%` CAGR)** |

### 1C. Avg ₹ Daily Turnover (Point-in-Time Market-Cap Proxy) & Parameter Adjustments

> **Market-cap note:** Yahoo daily history lacks historical shares outstanding; applying today's market cap to `2017–2026` creates severe lookahead bias. Daily `20D Avg ₹ Cr` turnover bands below are strictly **point-in-time** (`tiered slip`: `<₹10Cr: 0.35%`, `₹10–25Cr: 0.20%`, `₹25Cr+: 0.10%`).

| Exclusive Turnover Band (Mkt-Cap Proxy) | Trades | Win% | PF | Net R | IS `17–21` | OOS `22–26` | Max DD | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `₹2–5 Cr` (Micro-cap proxy) | 1047 | 16.1% | **0.98** | `+0.039R` | `+0.078R` | **`-0.003R`** | `-26.7%` | **EXCLUDE (slippage kills edge)** |
| `₹5–15 Cr` (Small-cap proxy) | 1322 | 18.6% | 1.05 | `+0.074R` | `+0.060R` | `+0.088R` | `-23.9%` | **Weak — exclude under `₹15 Cr` floor** |
| `₹15–50 Cr` (Small-Mid proxy) | 1370 | 20.7% | **1.26** | `+0.224R` | `+0.461R` | `+0.073R` | `-18.4%` | **Eligible (Core floor `>= ₹15 Cr`)** |
| `₹50–250 Cr` (Mid-cap proxy) | 1217 | 20.0% | 1.18 | `+0.152R` | `+0.214R` | `+0.118R` | `-16.0%` | **Eligible (clean fills)** |
| **`₹250 Cr+` (Large/Mega proxy)** | **360** | **26.1%** | **1.78** | **`+0.514R`** | **`+0.665R`** | **`+0.458R`** | **`-6.7%`** | **Top risk-adjusted tier!** |

| Parameter / Adjustment | Tag | 10Y Verdict | Evidence (`₹1.5L`, `1-Exit 10-DMA -0.67R`) |
|---|---|---|---|
| **Liquidity Floor (`Avg TO ₹ Cr`)** | **[B+C]** | **Keep `>= ₹15 Cr` (optional `₹30 Cr`)** | `₹15 Cr` tiered `+0.200R / -17.6% DD`; **`₹30 Cr`** lifts Core to `OOS +0.200R (t=2.07)` & **`-11.9% DD`**. |
| **Stock Price Floor** | **[B+C]** | **Keep `>= ₹20` (do NOT raise to `₹50`)** | `>= ₹20`: `+0.244R / +10.0%` CAGR vs `>= ₹50`: `+0.206R / +7.8%` CAGR (`Core` minus `₹50` jumped `+0.316R → +0.345R`). |
| **Nifty Extension Pause** | **[A+B]** | **Keep `6.0x ATR`** | `6.0x`: `+0.234R / +9.5%` CAGR vs legacy `4.0x`: `+0.209R / +7.2%` vs `OFF`: `+0.199R / +6.9%`. |
| **Health/Pharma/Biotech Exclusion** | **[A+B]** | **Keep EXCLUDED (Rule #3)** | Excluded: `+0.234R / PF 1.30 / +9.5%` vs Included: `+0.210R / PF 1.26 / +8.1%`. |
| **Signal-Bar `(C-L)/ATR <= 0.60`** | **[A+B]** | **Keep (Rule #1 anti-chase)** | Monotonic lift: `OFF +0.234R` → `<=1.00 +0.291R` → `<=0.60 +0.335R (PF 1.49)` → `<=0.40 +0.502R (PF 1.80)`. |
| **Universe `IBD RS >= 80`** | **[B]** | **Promote in `v6.0` (50-trade gate)** | `OFF +0.234R (OOS +0.094R)` → `>=80 +0.316R (OOS +0.189R, DD -14.4%)`. |
| **`VARS_D50 > 0` (full 10Y vs `^NSEI`)** | **[B]** | **TELEMETRY ONLY** | Monotonically hurts even on full 10Y: `OFF +0.234R` → `>0 +0.165R` → `>2 +0.127R` → `>5 +0.076R`. |
| **`BASE_TIGHTNESS_VCP` (`i-1` 5D/20D)** | **[B]** | **DO NOT use as hard BO gate** | Lagged `i-1`: `<=0.70 +0.066R (OOS -0.164R)` · `<=0.85 +0.197R` vs `OFF +0.234R (+9.5% CAGR)`. |
| **`7x/8x/10x ATR` & `8W` Time Cap** | **[B]** | **Trail-only (`10-DMA`) sufficient** | `40D/45D/90D/none` are identical (`+0.234R`); `8x ATR` gives tiny `+0.014R` lift; `7x` hurts (`+0.211R`). |
| **`3-Stop (-0.67R)` & `1-Exit 10-DMA`** | **[A+B+C]** | **KEEP (Core)** | Hard `-1.00R` turns OOS **negative** (`-0.109R`, DD `-25.0%`); `3-Exit` cuts winners (`+0.096R` vs `+0.332R`). |
| **Portfolio Slots / DD Throttle** | **[B+C]** | **`3–4` slots, `-10%` DD throttle** | `3` slots trims DD (`-17.2% → -12.3%`, `+0.280R`); `-10%` DD beats `-5%` on CAGR (`+12.2%` vs `+11.8%`). |
| **`^INDIAVIX` Throttle (`15/20`)** | **[C]** | **DO NOT USE** | Slashed CAGR `+8.6% → +5.5%` in earlier 10Y regime sweep by choking 2020/2022 V-bottom leaders. |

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

1. **`01A..01E` (Base Liquidity & Trend):** Cash equities, `Close > ₹20`, `20D Avg Turnover >= ₹5 Cr` (wide discovery funnel; **execution floor is `>= ₹15 Cr`** or optional `₹30 Cr` in `Evening Scan`), Stage-2 (`Close > 50-DMA > 200-DMA`, rising `200-DMA`), `ADR20 >= 3%`.
2. **`02_Stage2_Watchlist`:** Union of `01A..01E` minus Healthcare/Pharma/Biotech & T2T/surveillance series.
3. **`03_Focus_VARS_Controlled`:** `Ext <= 4.0x ATR` from 50-DMA, **universe-wide `IBD RS >= 80`** primary ranker, Daily-ATR `VARS_D50` vs `MONIFTY500` **telemetry-only** *(hard `VARS > 0` gate hurt Net R across all 10Y vs `^NSEI`)*.
4. **`04A_Ready_Breakout_LoD60`:** Fresh Day-0 breakout candidate, `PVol >= 1.5x`, `LoD/ATR <= 0.60` (primary setup; watch `Flag R95` Harami pullback union candidate).
5. **`04B_Ready_Quiet_Pullback`:** _Watch-only (`JS-MR-01` backtested `-0.017R..-0.060R` over 10Y — do **not** execute live unless future point-in-time test proves positive edge)._

---

## 6. Explicit `GO / NO-GO` Promotion Gates (`50 / 100 / 250` Trades)

| Gate | Requirement to Promote (`GO`) | Action if `NO-GO` |
|---|---|---|
| **50 Live Trades** | Realized net expectancy `>= +0.05R`, avg loss `<= -0.75R`, slippage `<= 0.25%/side`, `100%` rule compliance. Unlock **Tier 2** (`0.50%` risk) & formally promote **`Hemant v6.0 Core`** (`IBD RS >= 80`, `Breadth <= 20%` EW kill, `1-Exit 10-DMA`, `-10%` DD throttle) + decide on `₹30 Cr` floor / `Flag R95` union in `config/jeff_original_guide.json`. | Hold at `₹55K / 0.35%`, diagnose rule violations vs market chop before changing code. |
| **100 Live Trades** | Rolling PF `>= 1.25`, `>= 1` chop/correction phase survived with DD `<= 15%`, point-in-time universe audit completed. Unlock **Tier 3–4** (`₹1.5L–₹3.0L`, `0.50%–0.75%`). | Revert experimental filters to `v5.1.0` baseline; audit real M30 ORH vs next-open fill drift. |
| **250 Live Trades** | Full bull/bear/chop expectancy `>= +0.20R` net of `0.222481%` RT + DP + `20.8%` STCG. Unlock **Tier 5** (`₹5L–₹10L`, `0.75%` cap), tax-reserve automation, and re-test `1-Exit` vs `3-Exit` on live partial fills. | Pause scaling, re-run 10Y+ point-in-time DuckDB ablation, cut risk back to `0.35%`. |
