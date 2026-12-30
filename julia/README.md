# JeffSunNSE.jl — Jeff Sun NSE Swing System (Julia 1.13+)

Modern, strongly typed, multi-threaded **Julia** implementation of the long-only NSE cash (CNC) swing trading system following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) adapted to Indian markets (`09:15–15:30 IST`, Nifty 500, Zerodha Kite CNC).

By default, **JeffSunNSE.jl** loads [`config/jeff_original_guide.json`](../config/jeff_original_guide.json) (pass `--legacy` or `LEGACY_CONFIG_PATH` for the older `v4.0.0` [`config/tracker.json`](../config/tracker.json) baseline without breaking Python CI):
- **Stock 50-DMA extension cap**: `4.0x ATR` hard rule (`Equity|Selective`, `ETF|Selective`, `MegaCap|Selective`)
- **Index (Nifty) extension pause**: `>6.0x ATR` (original guide `6–7x` caution zone)
- **RVOL lookback**: `50` sessions (`min_rvol = 1.5x`, `50%` PVol haircut during session, ETFs & MegaCaps exempt)
- **Evening scan exclusion**: `Healthcare`, `Pharma`, `Biotech` (all 44 Healthcare names in Nifty 500)
- **Risk, stops, and sizing**: `Selective` `0.35%` / `Aggressive` `0.50%` / `Defensive` `0.25%` risk, LoD hard cap `60% ATR` (strict target `50% ATR`), 3-stop ladder (`S1`, `S2`, `S3 = LoD`), `25%` single-position cap, max 3 new entries/session
- **Stage 2 & screens**: `Close > SMA50 > SMA200` with rising `SMA200`, 1M RS vs Nifty, `RS_STS%` & thrust, `R84/R90/R95/R85`, Strongest Movers (`1W>20%`, `1M>30%`, `3M>50%`, `6M>100%`)
- **Exits & journal cues**: `T+1/T+2` trim 1/3 at `+2R`, `T+3` cut 1/3 if flat / stop to BE, `T+4+` trail `10-DMA`, `T3 = 50-DMA + 8 ATR`, stall cue `>=3d` & `<+0.5R`, 2-week gain drawdown guard
- **Zerodha CNC delivery charges**: ₹0 brokerage, STT, exchange/SEBI/stamp/GST, DP ₹15.34/sell day
- **Public-repo privacy guard**: CSV exporters refuse forbidden private headers (`journal`, `pnl`, `capital`, `risk`, `position`, secrets)

## Layout

```text
julia/
├── Project.toml           # Minimal deps: HTTP, JSON, YAML + stdlibs (Dates, Printf, Random, SHA, Statistics)
├── Manifest.toml          # Locked dependency graph
├── src/
│   ├── JeffSunNSE.jl      # Module entry point & exports
│   ├── config.jl          # Typed tracker.json & nifty500.csv loaders
│   ├── calendar.jl        # IST (UTC+05:30) session & holiday calendar
│   ├── charges.jl         # Zerodha CNC charges & net P&L
│   ├── indicators.jl      # OHLCVSeries, SMA/EMA/ATR14/ADR20, Stage 2, RS, PVol, VARS, ROC, Pocket Pivot, 6-MA coil
│   ├── screens.jl         # R84, R90, R95, R85 reversal & tightness flags
│   ├── queue.jl           # 9:45 M30 ORH queue & all entry/risk gates
│   ├── journal.jl         # Exit cues, closed-trade stats, industry guard
│   ├── evening.jl         # Breadth, industry RS table, Stage 2 candidates (+ excl/ext toggles)
│   ├── guide_extras.jl    # Strongest Movers, ADR sizing table, 2W drawdown guard, routine
│   ├── live.jl            # M30 ORH extraction, scanner tiers, gap caution
│   ├── backtest.jl        # Multi-threaded sweep + proposal comparison helper
│   ├── yahoo.jl           # Yahoo Finance v8 HTTP/JSON.jl chart client
│   ├── exports.jl         # Privacy-guarded public CSV exporters
│   ├── screeners.jl       # 11-screener suite (Stage2, 6-MA coil, VCP, PP, HighADR, IPO, ETF, MegaCap, GapUp, Reversal, VARS)
│   ├── tools.jl           # LoD calculator, 4x/6x/8x/10x scale-out, >4R/ORL exit cues, streak/expectancy/Monte Carlo
│   └── guide_watch.jl     # Weekly public Substack guide, RSS & referenced X-post watcher
├── bin/nse_tracker.jl     # CLI runner (info, demo, check-rules, watch-guide, screens, lod, scale-out, risk-math, sizing-table, movers, routine, evening, live, backtest)
├── test/runtests.jl       # Full unit + 43/43 guide rule test suite
└── tools/guide_coverage.jl
```

## Quickstart

```bash
# Instantiate dependencies
julia --project=julia -e 'using Pkg; Pkg.instantiate()'

# Run all tests (multi-threaded)
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'

# Verify Jeff Sun guide rule coverage
julia --project=julia julia/tools/guide_coverage.jl

# Run 11-screener suite (offline demo or live Nifty 500)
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
