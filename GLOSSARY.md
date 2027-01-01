# Glossary — Jeff Sun NSE System

Single canonical vocabulary linking Jeff Sun's public guide (Ch. 1–16) to the NSE Cash CNC codebase (`JeffSunNSE.jl`). Use these terms consistently in issues, PRs, code, and tests.

| Term | Definition | Avoid / Alias |
|---|---|---|
| **M30 ORH** | High of the opening 30-minute NSE bar (`09:15–09:45 IST`). Entry trigger; orders are withheld until `09:45 IST` (`JS-ENTRY-01`, `JS-ENTRY-02`). | Opening high, 9:30 trigger |
| **LoD % ATR** | `(Entry − Session Low) / ATR(14)`. Hard entry cap is `60%` (`50%` strict target). Tighter LoD improves R-multiple (`JS-LOD-02`). | Stop width |
| **3-Stop Ladder** | Equal-third intraday stops `S1`, `S2`, `S3 = LoD` splitting entry-to-LoD risk into thirds. Targets average loss near `-0.67R` (`JS-STOP-01`). | Mental stop |
| **PVol (50% haircut)** | Projected full-day volume extrapolated from intraday volume with a `50%` haircut, compared against 50-session average volume (`JS-RVOL-02`). | Raw volume |
| **RVOL (50D)** | Current or projected volume divided by 50-session mean volume. Cutoff `1.5×` for equities; ETFs & MegaCaps (`>= ₹500 Cr`) exempt (`JS-RVOL-01`, `JS-RVOL-03`). | 20D RVOL (legacy only) |
| **ATR% Extension** | `(Close − SMA50) / ATR(14)`. Stock hard cap `4.0×` (`Selective`); scale-out ladder `4× / 6× / 8× / 10×`; Nifty pause `> 6.0×` (`JS-EXT-PROP`, `JS-INDEX-PROP`). | Extended % |
| **Sector Extension Caution** | Non-excluded industry cluster (`>= 5` stocks) whose median 50-DMA extension exceeds `5.0× ATR` (`JS-SECTEXT-01`). | Overheated sector |
| **Stage 2** | `Close > SMA50 > SMA200` with rising `SMA200` (`SMA200 > SMA200[20d ago]`) (`JS-STAGE-01`). | Uptrend |
| **VARS** | Volatility-Adjusted Relative Strength: ADR%/ATR%-normalized RS versus Nifty 50 (`vars_score`). | Beta RS |
| **RS_STS%** | 25-reading percentile rank of the stock/Nifty RS line. Combined with 1W/1M thrust (`JS-RS-01`). | IBD RS |
| **Focus / Stalk / EP / Back Watchlist** | **Focus (`≤ 5`):** A-rated VCP+Linear, earnings-checked, ready for `09:45 IST` ORH. **Stalk:** promising setups awaiting tightness. **EP:** episodic pivots / PEG delayed reactions. **Back Watchlist:** pruned/resting names retained for calibration (`24 Sep 2026 FAQ`). | Hotlist, dump list |
| **Rotating 3-Set Watchlist** | Three rotating watchlist slots (`Set A / Set B / Set C`) cycled across sessions to cap cognitive load and prune stale setups (`24 Sep 2026 FAQ`). | Mega-watchlist |
| **High Velocity Quality** | Weekly fundamental momentum screen combining Screener.in `ROCE`, `P/E`, quarterly `Sales YoY%`, `EPS YoY%`, and `Free Float` proxy (Ch. 3 Jun 2026). | Value screen |
| **Anti-Chase (`JS-CHASE-01`)** | Flagging missed pivots (`Days Since Pivot > 0` → `CHASE(P+kd)`), `4+` up-days, `20-DMA` rejections, and upcoming earnings `<= 5` trading days. | FOMO filter |
| **DP-Aware 1-Exit** | Non-blocking exit-structure cue activated when capital `< ₹1,31,486` (`0.35%` risk): favors `1-exit` (`10-DMA` trail) over 3 staggered sells because `3 × ₹15.34 = ₹46.02` CDSL DP fee exceeds `10%` of `1R`. | Skipping 3-stop |
| **Control & Restraint (`JS-RULE17-01`)** | Explicit pre-entry checklist gate encouraging reasons *not* to enter (Rule #17). | Vibes check |
| **All-India Universe** | ISIN-deduplicated NSE (`EQUITY_L.csv`, `.NS`) + BSE-only (`.BO`) active equity master stored canonically on `data:india_universe.csv`, excluding Healthcare/Pharma/Biotech and T2T series. | Nifty 500 only (legacy) |
| **15:05 IST Exit Window** | Closing-window check (`15:00–15:25 IST`) for `20-DMA` breach, `10-DMA` breach, `Day-0` below-entry `50%` cut, and `T+3` `1/3` trim + BE stop. | EOD exit |
| **v5 10-Tab Sheet** | Active private viewing cockpit (`6` visible: `TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal`, `Rules & Guide`; `4` hidden: `Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI`). Zero `GOOGLEFINANCE` / `IMPORT*`. | Legacy v4 16-tab |
