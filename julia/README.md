# JeffSunNSE.jl — Jeff Sun NSE Swing System (Julia 1.13+)

Modern, strongly typed, multi-threaded **Julia 1.13+** implementation of the long-only Indian cash (CNC) swing trading system following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) adapted to Indian markets (`09:15–15:30 IST`, **All-India NSE+BSE**, Zerodha Kite CNC).

By default, **JeffSunNSE.jl** loads [`config/jeff_original_guide.json`](../config/jeff_original_guide.json) (`v5.0.1-jeff-original`; pass `--legacy` or `LEGACY_CONFIG_PATH` for the older `v4.0.0` [`config/tracker.json`](../config/tracker.json) baseline):
- **Stock 50-DMA extension cap**: `4.0x ATR` hard rule (`Equity|Selective`, `ETF|Selective`, `MegaCap|Selective`)
- **Index (Nifty) extension pause**: `>6.0x ATR` (original guide `6–7x` caution zone)
- **RVOL lookback**: `50` sessions (`min_rvol = 1.5x`, `50%` PVol haircut during session, ETFs & MegaCaps exempt)
- **Evening scan exclusion**: `Healthcare`, `Pharma`, `Biotech` (industry + ticker-token guard + Screener.in backfill)
- **Risk, stops, and sizing**: `Selective` `0.35%` / `Aggressive` `0.50%` / `Defensive` `0.25%` risk, LoD hard cap `60% ATR` (strict target `50% ATR`), 3-stop ladder (`S1`, `S2`, `S3 = LoD`), `25%` single-position cap, max 3 new entries/session
- **Stage 2 & screens**: `15-screener suite` (incl. `HighADR_InsideDay` `JS-ID-01` & `PEG_Delayed` `JS-PEG-01`), `RS_STS%`, `JS-SECTEXT-01` (`>5x ATR` sector caution), `JS-CHASE-01` (`Days Since Pivot > 0`), `R84/R90/R95/R85`, Strongest Movers
- **Exits & journal cues**: `T+1/T+2` trim 1/3 at `+2R`, `T+3` cut 1/3 if flat / stop to BE, `T+4+` trail `10-DMA`, `T3 = 50-DMA + 8 ATR`, stall cue `>=3d` & `<+0.5R`, 2-week gain drawdown guard
- **Zerodha CNC delivery charges**: ₹0 brokerage, STT, exchange/SEBI/stamp/GST, DP ₹15.34/sell day
- **Public-repo privacy guard**: CSV exporters refuse forbidden private headers (`journal`, `pnl`, `capital`, `risk`, `position`, secrets)

## Layout

```text
julia/
├── Project.toml           # Minimal deps: HTTP, JSON, PrecompileTools, YAML + stdlibs
├── Manifest.toml          # Locked dependency graph
├── src/
│   ├── JeffSunNSE.jl      # Module entry point, `public` API & exports
│   ├── config.jl          # Typed config & nifty500.csv loaders
│   ├── calendar.jl        # IST (UTC+05:30) session, holidays & NSE/global events
│   ├── charges.jl         # Zerodha CNC charges & net P&L
│   ├── indicators.jl      # Parameterized OHLCVSeries, zero-alloc SMA/EMA/ATR14/ADR20, linearity
│   ├── screen_definitions.jl         # R84, R90, R95, R85 reversal & tightness flags
│   ├── queue.jl           # 9:45 M30 ORH queue & all entry/risk gates
│   ├── journal.jl         # Exit cues, closed-trade stats, industry guard
│   ├── domain_types.jl    # Singleton regime/asset/provider types & hygienic macros
│   ├── evening.jl         # Breadth, industry RS table, Stage 2 candidates
│   ├── setup_filters.jl    # Strongest Movers, ADR sizing table, 2W drawdown guard, routine
│   ├── live.jl            # M30 ORH extraction, scanner tiers, gap caution, 15:05 exits
│   ├── backtest.jl        # Multi-threaded sweep + proposal comparison helper
│   ├── yahoo.jl           # Yahoo Finance v8 HTTP/JSON.jl chart client
│   ├── ohlcv_cache.jl     # Rolling incremental OHLCV cache with split detection
│   ├── universe_sync.jl   # Self-updating ISIN-deduplicated NSE+BSE master & Bhavcopy funnel
│   ├── providers.jl       # Fail-soft Screener.in, Chartink, Bhavcopy verify & Pharma guard
│   ├── confluence.jl      # Confluence ranking, 4-bucket watchlists, JS-CHASE-01 & JS-SECTEXT-01
│   ├── exports.jl         # Privacy-guarded public CSV exporters
│   ├── sheets_sync.jl     # RS256 JWT Google Sheets API sync w/ retry & hard write-protection
│   ├── screen_runner.jl       # 15-screener suite
│   ├── cli_helpers.jl           # LoD calculator, 4x/6x/8x/10x scale-out, streak/expectancy/Monte Carlo
│   └── guide_watch.jl     # Weekly public Substack guide, RSS, X & image watcher
├── bin/nse_tracker.jl     # Unified CLI runner
├── test/runtests.jl       # Unit + 54/54 rule + Aqua.jl + JET.jl regression suite
└── tools/                 # guide_coverage.jl & generate_audit.jl
```

## Quickstart

```bash
# Instantiate dependencies
julia --project=julia -e 'using Pkg; Pkg.instantiate()'

# Run all tests (multi-threaded, incl. Aqua.jl + JET.jl)
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'

# Verify Jeff Sun guide rule coverage (54/54)
julia --project=julia julia/tools/guide_coverage.jl

# Run 15-screener suite (offline demo or live)
julia --project=julia julia/bin/nse_tracker.jl screens --demo
julia --project=julia julia/bin/nse_tracker.jl screens --limit 500 --out-dir julia/out

# Interactive trading tools
julia --project=julia julia/bin/nse_tracker.jl lod ENGINERSIN 201.0 198.5 7.5
julia --project=julia julia/bin/nse_tracker.jl scale-out 192.0 7.5
julia --project=julia julia/bin/nse_tracker.jl risk-math --wr 0.35 --win-r 4.0 --loss-r 0.67

# Run offline end-to-end demo (Evening scan + 9:45 Queue + Journal cue + Threaded backtest + proposals)
julia --project=julia -t auto julia/bin/nse_tracker.jl demo

# Print ₹55K capital-by-ADR% position-sizing reference table
julia --project=julia julia/bin/nse_tracker.jl sizing-table

# Print Up-Day vs Down-Day post-market routine & Stalk -> Focus gates
julia --project=julia julia/bin/nse_tracker.jl routine

# Weekly Strongest Movers screeners (1W>20%, 1M>30%, 3M>50%, 6M>100%)
julia --project=julia julia/bin/nse_tracker.jl movers --limit 500 --exclude Healthcare,Pharma

# Inspect active config & universe
julia --project=julia julia/bin/nse_tracker.jl info
```

## Live & Research Commands

```bash
# Evening Nifty 500 scan (writes CSV outputs to julia/out/)
julia --project=julia julia/bin/nse_tracker.jl evening --limit 500 --out-dir julia/out

# Live window scan (delayed Yahoo quotes — confirm on Zerodha Kite before orders)
julia --project=julia julia/bin/nse_tracker.jl live --force

# Multi-threaded Nifty 500 backtest sweep
julia --project=julia -t auto julia/bin/nse_tracker.jl backtest --limit 500 --out-dir julia/out/backtests
```

> **Privacy note:** Never commit service-account credentials, Gmail app passwords, Trade Journal rows, open positions, or P&L to this public repository.
