# Jeff Sun Guide — Tools, Screeners, Books, Google Docs/Sheets & Market Dates

> Companion reference to [JEFF_SUN_GUIDE.md](JEFF_SUN_GUIDE.md) and [GUIDE_IMAGES_AND_COMMENTARY.md](GUIDE_IMAGES_AND_COMMENTARY.md), audited against the public Substack post [The Complete Trader's Guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) (`article:modified_time`: `2026-09-24T14:45:30.328Z`).
>
> *Paywalled Chapter 17 and private account values/IDs are intentionally excluded.*

---

## 1. TradingView Scripts & Indicators (Chapter 2)

| # | Script / Feature | Link | Jeff Sun Usage | `JeffSunNSE.jl` Equivalent |
|---|---|---|---|---|
| 1 | **Swing Data** (ADR% / RVol / PVol / Float % / Avg $ Vol — 75k+ users) | [TradingView](https://www.tradingview.com/v/uloAa2EI/) | Intraday ADR%, 50D RVOL, PVol (50% haircut), Float%, Avg $ Vol | [indicators.jl](../../julia/src/indicators.jl): `adr20_pct`, `rvol50`, `projected_volume`, `avg_to_cr` *(float N/A on Yahoo JSON)* |
| 2 | **ATR% multiple from 50-MA** (47k+ users) | [TradingView](https://www.tradingview.com/script/oimVgV7e-ATR-multiple-from-50-MA/) | Entry hard cap (`<= 4x`), scale-out ladder (`4x/6x/8x/10x`), index caution (`6–7x`) | `compute_metrics`, `atr_scale_out_ladder`, `classify_index_extension` |
| 3 | **ATR% multiple history** (`@traderwillhu`) | [TradingView](https://www.tradingview.com/script/pAUEytKL-ATR-multiple-history/) | Historical extension distribution for micro/index regime calibration | `classify_index_extension` (upside `>6x` & downside `<=-6x` extremes) |
| 4 | **VARS Histogram** (Volatility-Adjusted RS — 5k+ users) | [TradingView](https://www.tradingview.com/script/nbgyYwu1-Volatility-Adjusted-Relative-Strength-VARS-Histogram-Option/) · [Reddit 2023](https://www.reddit.com/r/RealDayTrading/comments/1ej6niy/volatility_adjusted_rs_indicator/) | ATR%-normalized RS vs benchmark (`SPY` -> `NIFTY`) | `vars_score` in [indicators.jl](../../julia/src/indicators.jl) |
| 5 | **Simple Volume with Pocket Pivots** (`@finallynitin`) | [TradingView](https://www.tradingview.com/script/JkB0iCFp-Simple-Volume-with-Pocket-Pivots/) | Up-day volume > max down-day volume over trailing 10 sessions | `is_pocket_pivot` & `screen_pocket_pivots` |
| 6 | **EPS & Sales** (`Fred6724`) | [TradingView](https://www.tradingview.com/script/WiaFmLGR/) | Fundamental growth confirmation (CANSLIM) | `ScreenerInSource` cache in [providers.jl](../../julia/src/providers.jl) |
| 7 | **Industry Group Strength** (`Amphibiantrading`) | [TradingView](https://www.tradingview.com/script/5NsvcOVp-Industry-Group-Strength/) | Top-down 1M industry RS ranking & `>5x` sector ATR extension caution | `compute_theme_rankings` & `compute_sector_extension_alerts` |
| 8 | **TradingView Alerts & Seasonality Table** | [TV Alerts Docs](https://www.tradingview.com/support/solutions/43000520149-introduction-to-tradingview-alerts/) | Pre-market price alerts & seasonal tailwind awareness | Manual alerts in Zerodha Kite / TradingView |
| 9 | **Rule 16 Price Linearity** (Ch. 6) | Guide Ch. 6 (8 Jun & 3 Jul 2026) | Avoid choppy high-beta names that erode equity via stops | `price_linearity_score` (`log R²` + Kaufman Efficiency Ratio) |
| 10 | **6-MA Chart Stack** | Guide Ch. 2 (2023–2026 templates) | `10 / 20 / 50 / 100 / 150 / 200 DMA` | `ma_bundle`, `ma_contraction_spread` |
| 11 | **RVOL Centric Volume** (`@ETFbreakouts`, Jul 2026) | [X Post](https://x.com/jfsrev/status/2070527401118007473) | RVOL-first volume bar overlay (Ch. 2 Worthy Mentions) | `rvol50` / `projected_volume` |
| 12 | **VCP Tightness Indicator** (`@ETFbreakouts`, Jul 2026) | [X Post](https://x.com/jfsrev/status/2070512507241000975) | Objective VCP contraction highlight (Ch. 2 Worthy Mentions) | `screen_vcp_tightness`, `screen_high_adr_inside_day` |

> **Log vs Linear Chart note (Ch. 2 & Ch. 16 FAQ):** Always inspect swing charts on a **logarithmic** price scale so equal percentage moves occupy equal vertical height.

---

## 2. Complete Screener Mapping (14 Post-Market + 2 Live -> `JeffSunNSE.jl`, 15 Automated)

| # | Jeff Sun Screener (Ch. 3 & Ch. 16) | Cadence | `JeffSunNSE.jl` Function / Status |
|---|---|---|---|
| 1 | CANSLIM-inspired Stage 2 | Daily EOD | `screen_stage2_trend` *(EPS/Sales cached via Screener.in)* |
| 2 | High ADR% Hottest Stock | Daily EOD | `screen_high_adr_momentum` (`ADR20 >= 5%` preferred) |
| 3 | Extended Bases / Cup & Handle / Tightness | Daily EOD | `screen_ma_contraction` & `screen_vcp_tightness` |
| 4 | Strongest Movers (`1W / 1M / 3M / 6M`) | Daily/Weekly | `screen_strongest_movers` (`movers` CLI) |
| 5 | IPO Screener | Weekly | `screen_ipo_base` (`< 252` sessions; `<=180d` auto-tagged in `universe_sync.jl`) |
| 6 | Liquid ETFs (non-equity asset classes) | Daily EOD | `screen_liquid_etfs` (RVOL-exempt: `*BEES`, `*ETF`, `MON100`, etc.) |
| 7 | Screen within Screen (Watchlist Tightness) | Daily EOD | `screen_vcp_tightness` (`R84 / R90 / R95`) |
| 8 | Mean-Reversion Pullback (Watchlist) | Daily EOD | `screen_mean_reversion_pullback` (`JS-MR-01`) |
| 9 | Fixed Liquid Mega-Cap Watchlist | Daily EOD | `screen_megacap_liquid` (`>= ₹500 Cr` avg turnover, RVOL-exempt) |
| 10 | Pocket Pivots (volume reset) | Daily EOD | `screen_pocket_pivots` |
| 11 | Gap-Up Continuation | Daily EOD | `screen_gap_up_continuation` |
| 12 | Down-Day Resilience & VARS | Daily EOD | `screen_resilience_rs` |
| 13 | Focus Intraday Reversal (Ch. 16 Sep 2026) | Daily/Live | `screen_focus_intraday_reversal` (`JS-IREV-01`) |
| 14 | High ADR% + Inside Day (Ch. 3 BONUS) | Daily EOD | `screen_high_adr_inside_day` (`JS-ID-01`) |
| 15 | PEG / PEAD Delayed Reaction (Jun/Sep 2026) | Daily EOD | `screen_peg_delayed_reaction` (`JS-PEG-01`) |
| 16 | Live Focus List RVOL (M30 ORH) | Live `09:45 IST` | `live` + `lod` CLI (`rvol50`, `projected_volume`) |
| 17 | Live Pre-Market Gapper RVOL | Pre-open | `nifty_gap_caution` + `screen_gap_up_continuation` |
| — | Parabolic Short Screener ([Finviz](https://finviz.com/screener?v=211&p=d&f=cap_smallover%2Ctad_0_sma%3A5%3Asma%3Ad%7Cabvpct%3A50%3A%3A1%7Cclose%3A%3Aclose%3Ad&ft=4&ta=0&preset=s151569070)) | N/A | **Not applicable** — NSE cash CNC long-only (`JS-SHORT-01`) |
| — | High Short Float & Inverse/Leveraged ETFs | N/A | **Not applicable** — no NSE cash equivalents (`JS-LEV-01`, `JS-FO-01`) |
| — | High Velocity Quality (Weekly fundamental, Jun 2026) | Weekly | Manual on Screener.in (`ROCE`, `P/E`, `Sales/EPS YoY%` cached for Focus/EP/Stalk) |

Run the full **15-screener suite** in Julia:
```bash
julia --project=julia julia/bin/nse_tracker.jl screens --limit 500
```

> **Watchlist Hygiene (Ch. 4 & Sep 2026 FAQ):** Jeff also recommends a **rotating 3-set watchlist** + **Back Watchlist** (to calibrate screens) and pruning stale Stalk/Focus names ([24 Sep 2026 FAQ](https://x.com/jfsrev/status/2103121438144344076)), plus managing **Focus gap-ups** ([17 Sep 2026 FAQ](https://x.com/jfsrev/status/2100580386296533093)) and **entering after failed conventional technical breakouts** ([16 Sep 2026 FAQ](https://x.com/jfsrev/status/2100227379591618587)).

---

## 3. Execution, Trade Management & Risk-Math Tools (Ch. 6–9)

| Method / Tool | Guide Reference | `JeffSunNSE.jl` Command / API |
|---|---|---|
| **LoD % ATR & 3-Stop Ladder** | Ch. 6 Rule 1 (`50%` strict / `60%` hard cap) | `lod <SYM> <ENTRY> <LOD> <ATR>` (`lod_calculator`) |
| **Re-Entry Sizing (`<= -1.0R` combined)** | Ch. 6 / `R186` (`@pedma7`) | `reentry <ENTRY> <STOP> --prior-loss-r 0.67` (`reentry_sizing_plan`) |
| **Anti-Chase (`P+kd` missed pivot + `4+` up-days)** | Ch. 6 Rule 10 & Rule 11 | `compute_anti_chase_flags` (`JS-CHASE-01`, `days_since_pivot`) |
| **Sector ATR Extension Caution (`> 5x ATR`)** | Ch. 16 FAQ (`1996611787199046097`) | `compute_sector_extension_alerts` (`JS-SECTEXT-01`) |
| **Day-0 No-Cushion 50% EOD Cut** | Ch. 16 FAQ Jun 2026 / `R190` | `position_management_cue(...; has_overnight_cushion = ...)` |
| **ATR% Scale-Out Ladder (`4x/6x/8x/10x`)** | Ch. 2 & Ch. 7 | `scale-out <SMA50> <ATR14>` (`atr_scale_out_ladder`) |
| **2-Step `<10-DMA` Breach -> `M30 ORL` Exit** | Ch. 7 Exit Flowchart | `position_management_cue` (`EXIT STEP 1` / `EXIT STEP 2`) |
| **Capital Requirement Table by ADR%** | Ch. 9 Graphic 6.1 / `R450` | `sizing-table` (`build_sizing_table`) |
| **2-Week Gain Drawdown Guard** | Ch. 7 / `R440` | `check_two_week_drawdown_guard` |
| **Expectancy, Losing Streak & 1,000-sim MC** | Ch. 8 & Ch. 9 Graphics 1–3 | `risk-math --wr 0.35 --win-r 4.0 --loss-r 0.67` |
| **Up-Day vs Down-Day Post-Market Routine** | Ch. 3 / `R400` | `routine` (`build_post_market_routine`) |
| **NSE & Global Annual Market Structure Dates** | Ch. 16 + SEBI Sep 2025 circular | `events --days 45` (`annual_market_events`, `upcoming_market_events`) |

---

## 4. Google Docs & Sheets Architecture Indication (Private Hub — Public-Safe Summary)

Your private Google Drive hub (`Jeff Sun Archive/`) and private workbook stay outside git. Audit verified **zero external fetch formulas** (`GOOGLEFINANCE = 0`, `IMPORT* = 0`) and **zero `#REF!` errors** across all 10 v5 tabs:

| Asset | Role | Current Audit Status (2026-12-31) |
|---|---|---|
| **Private Google Sheet** (`NSE Swing Trading Tracker`) | Lean 10-tab v5 viewing cockpit + private `Trade Journal` | **6 visible:** `TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal`, `Rules & Guide`. **4 hidden:** `Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI`. **`57/57 PASSING`**, zero formula errors. |
| **Google Doc:** `00_README_Jeff_Sun_NSE_System` | Master private hub blueprint | *Minor stale text noted (update manually or via Docs editor):* header says `v5.0.1` but body still references `JeffSunNSE.jl v4.1.2`, `51/51` rules (now **`54/54`**), `13-screener suite` (now **15-screener**), `Jeff Sun Guide` tab (now consolidated into `Rules & Guide`), and `v4.0.0 / v4.1.0` owner line. |
| **Google Doc:** `Weekend_Review_Checklist_JeffSun` | Sunday 19:00 IST 6-question review + Index Mapping + 20% STCG reserve | Aligned with Ch. 8 & Ch. 9 (`250-trade` / `6+ mo` sample target). Minor wording refresh recommended: update `NSE 500 Breadth` label to `All-India NSE+BSE Breadth`. |
| **Drive Folder:** `02_Guide_Reference_Charts/` | 30 reference chart images (`R6–R236`) | Indexed in [GUIDE_IMAGES_AND_COMMENTARY.md](GUIDE_IMAGES_AND_COMMENTARY.md) (28 rows / 30 files). |
| **Drive Folder:** `99_Archive/` | Retired Colab, Apps Script `v1–v3.7.3`, test sheet | Keep archived; review excess service-account `writer` permission if still present on retired test sheet. |

---

## 5. Books, Free Tools, Curated Accounts & Research Links (Chapters 9, 11–13)

### Recommended Books (Ch. 11 — updated 24 Sep 2026)
- *Japanese Candlestick Charting Techniques* — Steve Nison (CFTe / CMT foundation)
- *The Phantom of the Pits* — Arthur Simpson
- *Super Trader* — Van K. Tharp, Ph.D. (R-multiples, fixed % risk, expectancy)

### Free Research Tools & External Studies (Ch. 2, 3, 9, 12)
- [ATR vs ADR Calculation (TradingView)](https://www.tradingview.com/support/solutions/43000734653-how-are-adr-and-atr-calculated/)
- [Backtesting Jeff Sun's 50-SMA ATR Extension Heuristic (`theStrat Lab`)](https://thestratlab.substack.com/p/backtesting-jeff-suns-50-sma-atr)
- [Does ATR Extension Predict a Reversal? 25y Nasdaq 100 (`Trading Time Machine`)](https://backtest.substack.com/p/does-atr-extension-predict-a-reversal)
- [Risk & Position Management With Jeff Sun (`Trading Resource Hub`)](https://tradingresourcehub.substack.com/p/risk-and-position-management-jeff-sun)
- [Martin Luk 283% USIC 2024 Key Lessons (`Trading Resource Hub`)](https://tradingresourcehub.substack.com/p/martin-luk-283-usic-2024-key-lessons)
- [2023 Process Summary (`qullamaggie.net`)](https://qullamaggie.net/jeff-suns-method-and-flow/)
- [Biotech Gap Risk Explainer (`Investopedia`)](https://www.investopedia.com/articles/trading/06/biotechsector.asp)
- Free websites cited in Ch. 12: **FinanceCharts.com**, **Google Finance**, **TradingView Public Scripts**, and **13F filing trackers** (India equivalents: **Screener.in**, **Trendlyne** for institutional holdings, **NSE India** circulars).

### Curated Traders & Substacks (Ch. 9 & Ch. 13)
- Substacks: `theStrat Lab`, `Trading Time Machine`, `Trading Resource Hub`, `shrederickson's Newsletter`
- Accounts highlighted for trading maturity / tools / stats: `@AdamHGrimes`, `@denis__hamel`, `@pedma7`, `@RomanBreakouts`, `@BrianLeeTrades`, `@LoneStockTrader`, `@MichaelNaussCMT`, `@BigWaveChartist`, `@SobkoYaroslav`, `@finallynitin`, `@erikcarell`, `@traderwillhu`, `@0xJustALilBit`, `@So_Suerte`, `@lowerhighpivots`, plus `BrianLeeTrades`, `Clement Ang`, and `Stockbee` (YouTube education library since 2015).

---

## 6. Key Annual Market Dates (Ch. 16 + NSE Adaptation)

| Event | Schedule | Scope |
|---|---|---|
| **NSE Monthly F&O Expiry** | **Last Tuesday** of every month (SEBI/NSE circular effective Sep 2025; prev trading day if holiday) | NSE |
| **Nifty Semi-Annual Reconstitution** | Last trading day of **March & September** | NSE |
| **Quarter-End / Year-End Rebalancing** | End of **Mar, Jun, Sep, Dec** | Global / India |
| **US Monthly OPEX / Triple Witching** | **3rd Friday** of every month (quarterly in Mar/Jun/Sep/Dec) | Global |
| **FTSE Quarterly Rebalance** | **3rd Friday** of **Mar, Jun, Sep, Dec** | Global / FII |
| **MSCI Semi-Annual Rebalance** | End of **May & November** | Global / FII |
| **Russell 2000 Annual Reconstitution** | **4th Friday of June** | Global |

Check upcoming dates directly from Julia:
```bash
julia --project=julia julia/bin/nse_tracker.jl events --days 45
```

### Verified SEBI Cash Market Timings & Chartink Parity Notes
- **Pre-Open Session:** **`09:00–09:15 IST`** (revised eff. `7 Sep 2026`).
- **Continuous Cash Session:** `09:15–15:30 IST`; **exit decision window `15:05–15:25 IST`** (SL orders do not carry past `15:30 IST`).
- **Equity Cash CAS 2.0 (Closing Auction Session):** **`15:30–15:40 IST`** (matching `15:40–15:45 IST`; F&O closes `15:45 IST`).
- **Chartink `Atlas 10x` (`435107`) Parity:** Uses a 50-bar daily-ATR rolling-sum VARS against `MONIFTY500` (`Sum((Close - Close[1]) / ATR(14), 50)`, `VARS > 0`) with a `₹5 Cr` turnover floor. Caveat: Chartink `Atlas 10x` is **NSE-only** and has surveillance/T2T blind spots compared to our ISIN-deduplicated All-India NSE+BSE `india_universe.csv` master.

