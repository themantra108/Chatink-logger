# JeffSunNSE.jl — Jeff Sun NSE Swing System (Julia 1.13+)

Modern, strongly typed, multi-threaded **Julia** implementation of the long-only NSE cash (CNC) swing trading system based on [Jeff Sun's guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) and this repository's canonical rule catalogue ([`docs/jeff_guide_rules.yaml`](../docs/jeff_guide_rules.yaml)).

All trading thresholds are loaded directly from [`config/tracker.json`](../config/tracker.json) without modification:
- Regime risk (`Aggressive`: 0.50%, `Selective`: 0.35%, `Defensive`: 0.25%)
- LoD cap: 60% ATR, 3-stop ladder (`S1`, `S2`, `S3 = LoD`), 25% single-position cap
- Max 3 new entries per session, wait until `09:45 IST` (M30 ORH), RVOL >= 1.5x with 50% PVol haircut (ETFs exempt)
- Stage 2 filter (`Close > SMA50 > SMA200`, rising `SMA200`), ADR/liquidity/extension gates, 1M RS ranking, `RS_STS%` & thrust, `R84/R90/R95/R85` screen flags
- Exit cues (`T+1/T+2` trim 1/3 at `+2R`, `T+3` cut 1/3 if flat / stop to BE, `T+4+` trail `10-DMA`, `T3 = 50-DMA + 8 ATR`, stall cue >= 3d & `< +0.5R`)
- Zerodha CNC delivery charges (₹0 brokerage, STT, exchange/SEBI/stamp/GST, DP ₹15.34/sell day)
- Public-repo CSV export guard refusing forbidden private headers (`journal`, `pnl`, `capital`, `risk`, `position`, secrets)

## Layout

```text
julia/
├── Project.toml           # Minimal deps: HTTP, JSON3, YAML + stdlibs
├── Manifest.toml          # Locked dependency graph
├── src/
│   ├── JeffSunNSE.jl      # Module entry point & exports
│   ├── config.jl          # Typed tracker.json & nifty500.csv loaders
│   ├── calendar.jl        # IST (UTC+05:30) session & holiday calendar
│   ├── charges.jl         # Zerodha CNC charges & net P&L
│   ├── indicators.jl      # OHLCVSeries, SMA/EMA/ATR14/ADR20, Stage 2, RS, PVol
│   ├── screens.jl         # R84, R90, R95, R85 reversal & tightness flags
│   ├── queue.jl           # 9:45 M30 ORH queue & all entry/risk gates
│   ├── journal.jl         # Exit cues, closed-trade stats, industry guard
│   ├── evening.jl         # Breadth, industry RS table, Stage 2 candidates (+ excl/ext toggles)
│   ├── guide_extras.jl    # Strongest Movers, ADR sizing table, 2W drawdown guard, routine
│   ├── live.jl            # M30 ORH extraction, scanner tiers, gap caution
│   ├── backtest.jl        # Multi-threaded sweep + proposal comparison helper
│   ├── yahoo.jl           # Yahoo Finance v8 HTTP/JSON3 chart client
│   └── exports.jl         # Privacy-guarded public CSV exporters
├── bin/nse_tracker.jl     # CLI runner (info, demo, check-rules, sizing-table, movers, routine, evening, live, backtest)
├── test/runtests.jl       # Full unit + 38/38 guide rule test suite
└── tools/guide_coverage.jl
```

## Quickstart

```bash
# Instantiate dependencies
julia --project=julia -e 'using Pkg; Pkg.instantiate()'

# Run all tests (multi-threaded)
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'

# Verify 38/38 Jeff Sun guide rule coverage
julia --project=julia julia/tools/guide_coverage.jl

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
