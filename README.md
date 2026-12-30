# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)
![Guide coverage](https://img.shields.io/badge/guide%20coverage-38%2F38-brightgreen)
![Stack](https://img.shields.io/badge/stack-Julia%201.13-purple)

Repository: https://github.com/themantra108/jeff-sun-nse-system

**Julia-only** (`v4.1.0`) long-only NSE cash (CNC) swing trading system following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) and the `Jeff Sun Guide` tab, adapted for Indian markets (`09:15–15:30 IST`, Nifty 500, Zerodha Kite CNC).

## Public-repo privacy note

This repository is **public**. Never commit:
- Google service-account JSON keys or Gmail app passwords
- Trade Journal rows, open positions, P&L, capital, or risk values
- Private AI-assistant conversation dumps or Google Sheet snapshots

CSV exporters in [`julia/src/exports.jl`](julia/src/exports.jl) enforce this automatically by rejecting forbidden header tokens (`journal`, `pnl`, `position`, `capital`, `risk`, `password`, `secret`, `token`, `credential`, `service_account`).

## Language & Stack

The repository is **100% Julia 1.13+** ([`julia/`](julia/)) with minimal dependencies (`HTTP`, `JSON`, `YAML` + stdlibs `Dates`, `Printf`, `Statistics`, `Test`) and multi-threaded backtest sweeps (`Threads.@threads`).

Legacy Python and Apps Script code have been removed (Apps Script v3.7.5 remains archived in Google Drive `99_Archive`; see [docs/ARCHIVE.md](docs/ARCHIVE.md)).

## Active Configuration (Jeff Sun Original Guide)

By default, **JeffSunNSE.jl** loads [`config/jeff_original_guide.json`](config/jeff_original_guide.json) (use `--legacy` to compare against [`config/tracker.json`](config/tracker.json)):

| Parameter | Jeff Original Default | Notes |
|---|---|---|
| Stock 50-DMA extension cap (`Selective`) | **4.0× ATR** | Original guide hard rule |
| Nifty 50 extension pause | **>6.0× ATR** | Original guide 6–7× caution zone |
| RVOL lookback | **50 sessions** | 1.5× cutoff, 50% PVol haircut; ETFs/MegaCaps exempt |
| LoD hard cap / strict target | **60% / 50% ATR** | 3-stop ladder (`S1`, `S2`, `S3 = LoD`) |
| Excluded evening scan industries | **Healthcare, Pharma, Biotech** | Excludes binary-gap drug/biotech names |
| Max new entries / session | **3** | Cash CNC long-only, wait until `09:45 IST` M30 ORH |
| Risk / trade (`Selective`) | **0.35%** | 25% single-position cap, ₹55K starting reference |
| Exits | **T+1/2 `+2R` (1/3), T+3 flat/BE, `10-DMA` trail** | `T3 = 50-DMA + 8 ATR`; stall cue ≥3d & `<+0.5R` |

## Quickstart

```bash
# Instantiate Julia dependencies
julia --project=julia -e 'using Pkg; Pkg.instantiate()'

# Run all tests (multi-threaded)
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'

# Verify 38/38 Jeff Sun guide rule coverage
julia --project=julia julia/tools/guide_coverage.jl

# Offline end-to-end demo (Evening scan, 9:45 Queue, Journal cue, 4-thread Backtest + proposals)
julia --project=julia -t auto julia/bin/nse_tracker.jl demo

# Reference tools
julia --project=julia julia/bin/nse_tracker.jl info
julia --project=julia julia/bin/nse_tracker.jl sizing-table
julia --project=julia julia/bin/nse_tracker.jl routine
julia --project=julia julia/bin/nse_tracker.jl movers --limit 500
```

Live quotes from Yahoo Finance remain **delayed**. Confirm prices on Zerodha Kite before placing any CNC order.

## Layout

```text
julia/                  JeffSunNSE.jl package, CLI, tests, and rule coverage checker
config/                 jeff_original_guide.json (default), tracker.json (--legacy), nifty500.csv
docs/                   jeff_guide_rules.yaml, jeff_sun_guide.csv, AUDIT, ARCHIVE, CHANGELOG, SETUP
scripts/                CSV archive helper scripts
.github/                Julia CI, evening/live/backtest workflows, dependabot, templates
```

See [julia/README.md](julia/README.md) for full module and CLI documentation.
