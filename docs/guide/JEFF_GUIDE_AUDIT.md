# Jeff Sun Guide — Automated Audit Report

> Generated deterministically by `julia --project=julia julia/tools/generate_audit.jl`
> Canonical guide: <https://jfsrev.substack.com/p/my-trading-tools-process-routine> (public Ch. 1–16; paid Ch. 17 excluded).
> Config source of truth: `config/jeff_original_guide.json` (`v5.0.1-jeff-original`).

## Executive Summary

| Metric | Value |
|---|---|
| Total Catalogued Rules | **59** |
| Implemented & Test-Verified | **55 / 55 (100.0%)** |
| Implemented & Verified (Core) | 38 |
| Adapted for NSE Cash CNC | 20 |
| Partially Implemented / Proposed | 1 |
| Missing | 0 |
| Declarative `@screener` Specs | 4 |
| Declarative `@guide_rule` Entries | 9 |

## System Architecture Audit

| Component | Status | Module / Artifact |
|---|---|---|
| All-India NSE+BSE ISIN-Deduplicated Universe | **Implemented & Verified** | `julia/src/universe_sync.jl` (`config/india_universe.csv`) |
| 15-Screener Suite & Anti-Chase Flags | **Implemented & Verified** | `julia/src/screen_runner.jl`, `julia/src/confluence.jl` |
| 4-Bucket Watchlists (`Focus <=5`, `Stalking`, `EP`, `Top 5 Themes`) | **Implemented & Verified** | `Watchlist_Feed` hidden tab + `TODAY!A47:G52` (non-overlapping!) |
| 09:45 IST M30 ORH Execution Queue (`TODAY!A32:O46`) | **Implemented & Verified** | `julia/src/queue.jl`, `julia/src/sheets_sync.jl` (15-col padded) |
| 15:05 IST Closing-Window Exit Evaluator | **Adapted for NSE Cash CNC** | `julia/src/confluence.jl` (`evaluate_1505_exit_window`) |
| Free-Tool Layer (`Screener.in`, `Chartink`, `Bhavcopy` Verify) | **Implemented & Verified** | `julia/src/providers.jl` (fail-soft + cached) |
| Pharma / Healthcare / Biotech Exclusion Guard | **Adapted for NSE Cash CNC** | `is_health_pharma_excluded` (industry + ticker-token guard) |
| Rolling Incremental OHLCV Cache | **Implemented & Verified** | `julia/src/ohlcv_cache.jl` (split auto-reset) |
| Idiomatic Julia 1.13 Types, Dispatch & Macros | **Implemented & Verified** | `julia/src/domain_types.jl` (`@screener`, `@guide_rule`) |
| Reactive Research Workspace (Pluto + SciML) | **Implemented & Verified** | `research/Project.toml`, `research/weekend_review.jl` |
| Weekly Substack/X Change Watcher & Draft PR | **Implemented & Verified** | `julia/src/guide_watch.jl`, `.github/workflows/guide-watch.yml` |

## Declarative `@guide_rule` Registry

| ID | Rule | Category | Status | Code | NSE Adaptation Note |
|---|---|---|---|---|---|
| `JS-LOD-02` | Hard 60% ATR LoD Cap (Strict 50%) | Entry & Risk | **implemented** | `julia/src/queue.jl` | Dispatched via lod_cap_atr(::AbstractMarketRegime, cfg) |
| `JS-ENTRY-01` | 09:45 IST M30 ORH Trigger | Execution | **implemented** | `julia/src/live.jl` | Adapted from US 09:30-10:00 ET to NSE 09:15-09:45 IST |
| `JS-EXIT-DAY0` | 15:05 IST Day-0 Below-Entry 50% Cut | Exit Management | **adapted** | `julia/src/confluence.jl` | Adapted from US close window to NSE 15:05-15:30 IST CNC |
| `JS-EXIT-DAY3` | 15:05 IST Day-3 (T+3) Trim 1/3 + BE | Exit Management | **implemented** | `julia/src/confluence.jl` | Checks trading_days_held == 3 into close |
| `JS-HEALTH-EXCL` | Exclude Healthcare/Pharma/Biotech | Universe Filter | **adapted** | `julia/src/providers.jl` | Screener.in industry backfill + ticker-token guard |
| `JS-UNIV-INDIA` | All-India NSE+BSE ISIN-Deduplicated Universe | Universe Filter | **adapted** | `julia/src/universe_sync.jl` | EQUITY_L + NSE/BSE UDiFF Bhavcopies, 2-stage funnel |
| `JS-FUND-SCR` | Fundamental Backfill (Sales/EPS YoY, MCap, Float) | Fundamentals | **implemented** | `julia/src/providers.jl` | Fail-soft public Screener.in parser + CSV cache |
| `JS-CROSS-VERIFY` | Bhavcopy vs Yahoo Close Cross-Verification | Data Integrity | **implemented** | `julia/src/providers.jl` | Logs mean/max price drift in Compute_Status |
| `JS-CHASE-01` | Never Chase a Missed Pivot (Days Since Pivot > 0) | Anti-Chase | **implemented** | `julia/src/confluence.jl` | Flags CHASE(P+Nd) and blocks Focus promotion when Days Since Pivot > 0 |

## Declarative `@screener` Registry

| ID | Spec | Description |
|---|---|---|
| `SCR-01` | `SCR_STAGE2_CORE` | Stage 2 Trend Leaders inside active regime extension cap |
| `SCR-05` | `SCR_HIGH_ADR` | High-ADR Momentum (ADR20 >= 5.0%, Stage 2) |
| `SCR-08` | `SCR_MEGACAP_CORE` | Mega-Cap Liquid (AvgTO >= Rs 500 Cr, RVOL-exempt) |
| `SCR-06` | `SCR_IPO_CORE` | Recent IPO Base (<252 bars, liquid) |

## Implemented & Verified (38)

| ID | Rule | Status | Test Ref | Code |
|---|---|---|---|---|
| `JS-LOD-01` | LoD is the low of the session so far. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-ENTRY-01` | Enter on the 9:45 M30 opening-range high. | `implemented` | YES | `julia/src/live.jl` |
| `JS-LOD-02` | Do not enter if LoD already exceeds 60% of ATR. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-SIZE-01` | Size from 1R divided by entry-to-stop, capped at 25% of capital. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-ENTRY-03` | At most 3 new entries per session. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-RVOL-01` | Require projected volume of at least 1.5x when the dispatch says RVOL is required. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-RVOL-03` | Liquid ETFs are exempt from the RVOL gate. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-RVOL-02` | During the session, projected volume uses a 50% haircut. | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-STAGE-01` | Stage 2 requires price above a rising 200-DMA and the 50-DMA above the 200-DMA. | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-SCREEN-01` | Evening candidates need ADR at or above the regime minimum. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-SCREEN-02` | Evening candidates need liquidity at or above the regime minimum. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-SCREEN-03` | Evening candidates need 50-DMA extension inside the regime cap. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-MACRO-01` | An IN macro event today or next session blocks a GO. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-CHART-01` | A non-ETF Focus name needs Chart Gate A-Rated (VCP+Linear). | `implemented` | YES | `julia/src/queue.jl` |
| `JS-EXIT-01` | T1 is entry plus 2R. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-EXIT-05` | On T+1 and T+2, trim one third at +2R. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-EXIT-02` | T+3 cue is cut one third if flat and move the stop to breakeven. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-EXIT-03` | After T+3, trail the 10-DMA and flag a prior close below it. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-EXIT-04` | T3 scale-out is the 50-DMA plus 8 ATR. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-STALL-01` | Stall cue when held at least 3 days and gain is below +0.5R. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-DEATH-01` | Stand aside when the 10-DMA is below the 20-DMA and the channel flag is YES. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-BREADTH-01` | Evening diary records the share of the universe above the 20-DMA and 52-week highs and lows. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-AUTO-01` | A name more than 5.5 ATR above the 50-DMA is AUTO-PASS. | `implemented` | YES | `julia/src/live.jl` |
| `JS-SCREENFLAG-01` | Screen flags R84, R90, R95 and R85 are computed from daily bars. | `implemented` | YES | `julia/src/screen_definitions.jl` |
| `JS-EXT-PROP` | Post hard rule is 4x ATR from the 50-DMA. Active in config/jeff_original_guide.json (legacy tracker.json keeps 3.5x). | `implemented` | YES | `config/jeff_original_guide.json` |
| `JS-INDEX-PROP` | Post index caution is 6-7x ATR. Active in config/jeff_original_guide.json at 6.0x (legacy tracker.json keeps 4.0x). | `implemented` | YES | `config/jeff_original_guide.json` |
| `JS-RVOL-PROP` | Post RVOL lookback is typically 50 sessions. Active in config/jeff_original_guide.json at 50 (legacy tracker.json keeps 20). | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-BIO-PROP` | Post excludes biotechs from the post-market scan. Active in config/jeff_original_guide.json (Healthcare, Pharma, Biotech). | `implemented` | YES | `julia/src/evening.jl` |
| `JS-CHASE-01` | Never chase a missed pivot, even if only a day late. | `implemented` | YES | `julia/src/confluence.jl` |
| `JS-RULE17-01` | Control and restraint. Seek reasons to avoid a trade. | `implemented` | YES | `julia/src/exit_and_risk_rules.jl` |
| `JS-BINARY-01` | Exclude binary-event biotech and pharma gap risk from scans. Active in config/jeff_original_guide.json. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-LIN-01` | Quantify recent price linearity (log-price R^2 and Kaufman efficiency ratio) to enforce Rule 16 before Focus promotion. | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-REENTRY-01` | Size re-entries after a stop-out while capping combined attempt loss within -1.0R. | `implemented` | YES | `julia/src/cli_helpers.jl` |
| `JS-IREV-01` | Focus Intraday Reversal screen for names undercutting prior low and closing in upper 30% of the daily range above 50-DMA. | `implemented` | YES | `julia/src/screen_runner.jl` |
| `JS-DAY0-01` | Optional 50% Day-0 EOD cut when closing without overnight cushion. | `implemented` | YES | `julia/src/cli_helpers.jl` |
| `JS-ID-01` | High ADR% + Inside Day Focus promotion scan (Stage 2, ADR20 >= 4%, strict inside bar within active ATR extension cap). | `implemented` | YES | `julia/src/screen_runner.jl` |
| `JS-PEG-01` | PEG / PEAD Delayed Reaction scan (heavy-volume gap-up >= 5% on RVOL >= 2.0x within 2–20 sessions, holding gap low with tight 3-day coil <= 2.5x ATR). | `implemented` | YES | `julia/src/screen_runner.jl` |
| `JS-SECTEXT-01` | Monitor sector/theme median 50-DMA ATR extension (> 5.0x ATR caution) across >= 5-stock non-excluded clusters. | `implemented` | YES | `julia/src/confluence.jl` |

## Adapted for NSE Cash CNC (20)

| ID | Rule | Status | Test Ref | Code |
|---|---|---|---|---|
| `JS-ENTRY-02` | Wait until 09:45 IST before a new entry. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-STOP-01` | S3 is the LoD. S1 and S2 split the entry-to-LoD distance into thirds. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-SCREEN-04` | Candidates are ranked by 1-month relative strength versus Nifty. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-RS-01` | RS_STS% is the 25-reading rank of the stock/Nifty RS line, and thrust combines 1-week and 1-month RS ranks. | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-GAP-01` | A Focus name marked gap resistance Y is NO GO. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-EARN-01` | A Focus earnings check of None in 10d expires after 5 trading days. | `implemented` | YES | `julia/src/queue.jl` |
| `JS-REGIME-01` | Pause new risk when Nifty extension exceeds the configured threshold (6 ATR in Jeff original guide default; 4 ATR in legacy tracker.json). | `implemented` | YES | `julia/src/queue.jl` |
| `JS-GAP-02` | A Nifty gap above 1.5% is a caution and does not by itself block GO. | `implemented` | YES | `julia/src/live.jl` |
| `JS-HOLIDAY-01` | No session work on weekends or listed NSE holidays. | `implemented` | YES | `julia/src/calendar.jl` |
| `JS-STREAK-01` | Count consecutive Nifty up days. The sheet cautions at 4 or more. The count itself does not block a GO. | `implemented` | YES | `julia/src/indicators.jl` |
| `JS-EQ-01` | Evening diary records the equal-weight versus Nifty BeES ratio. | `implemented` | YES | `julia/src/evening.jl` |
| `JS-LONG-01` | The tracker is long-only CNC. | `implemented` | YES | `julia/src/backtest.jl` |
| `JS-SESSION-01` | NSE cash session is 09:15-15:30 IST. | `implemented` | YES | `julia/src/calendar.jl` |
| `JS-INDUSTRY-01` | Warn when two or more names share an industry across the Focus list and open positions. Warning only. | `implemented` | YES | `julia/src/journal.jl` |
| `JS-SHORT-01` | Parabolic short screen. | `not-applicable-India` | — | `none` |
| `JS-LEV-01` | US leveraged and inverse ETF trading. | `not-applicable-India` | — | `none` |
| `JS-FO-01` | F&O parabolic shorts and high-OI short covering. | `not-applicable-India` | — | `none` |
| `JS-MR-01` | Mean-reversion pullback watchlist screen for Stage 2 names pulling back within 1x ATR of rising 10/20-DMA. | `implemented` | YES | `julia/src/screen_runner.jl` |
| `JS-DATES-01` | Track recurring NSE & global market structure dates (last-Tuesday monthly F&O expiry, Mar/Sep Nifty recon, MSCI May/Nov, FTSE/quarter-end, Russell June). | `implemented` | YES | `julia/src/calendar.jl` |
| `JS-EXTDN-01` | Classify extreme downside index extension (-4x/-6x ATR below 50-DMA) as oversold/capitulation watch without blocking RS watchlist building. | `implemented` | YES | `julia/src/setup_filters.jl` |

## Partially Implemented (1)

| ID | Rule | Status | Test Ref | Code |
|---|---|---|---|---|
| `JS-RULE15-01` | Rule 15 is subscriber-only and is not stated on the public page. | `proposed` | — | `none` |

## Missing (0)

_None._

