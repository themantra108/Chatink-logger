# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)
![Guide coverage](https://img.shields.io/badge/guide%20coverage-51%2F51-brightgreen)
![Stack](https://img.shields.io/badge/stack-Julia%201.13-purple)

Repository: https://github.com/themantra108/jeff-sun-nse-system

**100% Julia 1.13+** (`JeffSunNSE.jl v4.1.2`) long-only Indian cash (CNC) swing trading backend following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine), adapted for Indian markets (`09:15–15:30 IST`, **All-India NSE + BSE** self-updating universe, Zerodha Kite CNC).

- **Automated Rule & System Audit:** [docs/JEFF_GUIDE_AUDIT.md](docs/JEFF_GUIDE_AUDIT.md)
- **Canonical Guide & Beliefs:** [docs/JEFF_SUN_GUIDE.md](docs/JEFF_SUN_GUIDE.md)
- **Tools, Screeners, Books & Docs Audit:** [docs/GUIDE_TOOLS_AND_COMMENTARY.md](docs/GUIDE_TOOLS_AND_COMMENTARY.md)
- **Images, Reference Charts & X-Post Commentary:** [docs/GUIDE_IMAGES_AND_COMMENTARY.md](docs/GUIDE_IMAGES_AND_COMMENTARY.md)
- **Architecture:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | **Setup:** [docs/SETUP.md](docs/SETUP.md)
- **Rule Catalogue (`51/51` verified):** [docs/jeff_guide_rules.yaml](docs/jeff_guide_rules.yaml)

## Architecture

| Layer | Role |
|---|---|
| **All-India Universe (`julia/src/universe_sync.jl`)** | Self-updating ISIN-deduplicated NSE (`EQUITY_L.csv`, `.NS`) + BSE-only (`.BO`) master (`config/india_universe.csv`, ~4,000+ active equities) with automatic `<=180d` IPO tagging, delisting retirement, and 2-stage official UDiFF Bhavcopy pre-filter |
| **Free-Tool Verification (`julia/src/providers.jl`)** | Fail-soft **Screener.in** public parser/cache (sector/industry backfill to fix `"Unclassified"`, Market Cap, P/E, ROCE/ROE, quarterly Sales & EPS YoY%, Promoter%/free float), **Chartink** CSRF-aware cross-check, **Bhavcopy vs Yahoo** close verification logged in `Compute_Status`, and strict Healthcare/Pharma/Biotech industry + ticker-token guard |
| **Idiomatic Julia 1.13 (`julia/src/domain_types.jl`)** | Singleton regime & asset types (`AggressiveRegime`/`SelectiveRegime`/`DefensiveRegime`, `CashEquity`/`LiquidETF`/`MegaCapEquity`), typed data providers (`NSEMasterSource`, `BSEMasterSource`, `ChartinkSource`, `ScreenerInSource`, `YahooSource`), declarative `@screener` & `@guide_rule` macros, and `PrecompileTools.jl` `@compile_workload` |
| **Speed & Incremental Cache (`julia/src/ohlcv_cache.jl`)** | Rolling incremental OHLCV cache (1-month delta fetches for warm symbols, >15% split auto-reset), bounded async I/O (`HTTP.jl`) + CPU-parallel `Base.Threads.@threads` metric kernels |
| **Watchlists & Dual Live Windows** | 13-screener suite, confluence ranking, anti-chase flags (`4+ up-days`, `20-DMA rejection`, `earnings <=5d`), non-overlapping `Watchlist_Buckets` tab + `TODAY!A48:G52` Top 5 Themes strip, clean 15-column `09:45 IST` Execution Queue (`TODAY!A32:O46`), and `15:05 IST` closing-window exit evaluator |
| **GitHub Actions (₹0/month)** | SHA-pinned `ci.yml`, `evening.yml` (16:45 IST + `data`-branch CSVs), `live.yml` (09:15–15:30 IST), `guide-watch.yml` (Sunday 19:00 IST regression-gated draft PR), `backtest.yml`, Dependabot |
| **Isolated Research (`research/`)** | Separate `research/Project.toml` with reactive **Pluto.jl** (`weekend_review.jl`) and **SciML** (`Distributions.jl` / `Optimization.jl`) for fat-tailed Monte Carlo drawdown stress-testing and parameter sweeps — zero overhead on daily Actions |
| **Private Google Sheet (Thin View)** | Pure-Julia RS256 Google Sheets API v4 sync (`Config_Export` from `jeff_original_guide.json`); `Trade Journal`, `AI Messages`, and `Focus & Watchlist` are strictly protected from overwrites |

## Public-Repo Privacy Note

This repository is **public**. Never commit credentials, service-account keys, private Sheet/Drive IDs, `Trade Journal` rows, open positions, P&L, capital, or `AI Messages`. Runtime guards in [`julia/src/exports.jl`](julia/src/exports.jl), [`julia/src/sheets_sync.jl`](julia/src/sheets_sync.jl), and the CI `hygiene` job enforce this automatically.

Configure repo secrets **`GCP_SERVICE_ACCOUNT`** and **`TRACKER_SHEET_ID`** to enable live Google Sheets sync in GitHub Actions.

## Active Defaults (`config/jeff_original_guide.json`)

Use `--legacy` to compare against [`config/tracker.json`](config/tracker.json).

| Parameter | Jeff Original Default | Notes |
|---|---|---|
| Stock 50-DMA extension cap (`Selective`) | **4.0× ATR** | Original guide hard rule |
| Nifty 50 extension pause | **>6.0× ATR** | Original guide 6–7× caution zone (`-4x/-6x` downside read) |
| RVOL lookback | **50 sessions** | `1.5×` cutoff, `50%` PVol haircut; ETFs/MegaCaps exempt |
| LoD hard cap / strict target | **60% / 50% ATR** | 3-stop ladder (`S1`, `S2`, `S3 = LoD`) |
| Excluded scan industries | **Healthcare, Pharma, Biotech** | Industry + unclassified ticker-token guard + Screener.in backfill |
| Max new entries / session | **3** | Cash CNC long-only, wait until `09:45 IST` M30 ORH |
| Risk / trade (`Selective`) | **0.35%** | `25%` single-position cap |
| Exits & scale-out | **`4× / 6× / 8× / 10×+` ATR, `>4R` BE, Day-0 `15:05` 50% cut, `T+3`, `10/20-DMA`** | Day 4+ `<4× ATR` consolidation add cue |

## Quickstart

```bash
# Core system tests, rule coverage & automated audit
julia --project=julia -e 'using Pkg; Pkg.instantiate()'
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'
julia --project=julia julia/tools/guide_coverage.jl
julia --project=julia julia/tools/generate_audit.jl

# Screeners, universe sync, confluence & Sheet dry-run
julia --project=julia julia/bin/nse_tracker.jl info
julia --project=julia julia/bin/nse_tracker.jl universe-sync
julia --project=julia julia/bin/nse_tracker.jl evening --all-india --dry-run-sheets
julia --project=julia julia/bin/nse_tracker.jl screens --demo
julia --project=julia julia/bin/nse_tracker.jl confluence --demo
julia --project=julia julia/bin/nse_tracker.jl sheets-dry-run
julia --project=julia julia/bin/nse_tracker.jl lod ENGINERSIN 201.0 198.5 7.5
julia --project=julia julia/bin/nse_tracker.jl watch-guide

# Isolated Pluto.jl + SciML weekend research lab
julia --project=research -e 'using Pkg; Pkg.instantiate()'
julia --project=research -e 'using Pluto; Pluto.run(notebook="research/weekend_review.jl")'
```

## Layout

```text
julia/          JeffSunNSE.jl package, CLI, tests, guide_coverage.jl, generate_audit.jl
research/       Isolated Pluto.jl + SciML (Distributions.jl / Optimization.jl) environment
config/         jeff_original_guide.json (default), tracker.json (--legacy), india_universe.csv
docs/           JEFF_GUIDE_AUDIT.md, JEFF_SUN_GUIDE.md, jeff_guide_rules.yaml, ARCHITECTURE, SETUP
.github/        SHA-pinned workflows (ci, evening, live, guide-watch, backtest) & dependabot
```

See [julia/README.md](julia/README.md) for module details and [docs/ARCHIVE.md](docs/ARCHIVE.md) for retired pre-Julia archives.
