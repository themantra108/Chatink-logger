# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)
![Guide coverage](https://img.shields.io/badge/guide%20coverage-50%2F50-brightgreen)
![Stack](https://img.shields.io/badge/stack-Julia%201.13-purple)

Repository: https://github.com/themantra108/jeff-sun-nse-system

**100% Julia 1.13+** (`JeffSunNSE.jl v4.1.0`) long-only NSE cash (CNC) swing trading system following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine), adapted for Indian markets (`09:15–15:30 IST`, Nifty 500, Zerodha Kite CNC).

- **Canonical Guide & Beliefs:** [docs/JEFF_SUN_GUIDE.md](docs/JEFF_SUN_GUIDE.md)
- **Tools, Screeners, Books & Google Docs/Sheets Audit:** [docs/GUIDE_TOOLS_AND_COMMENTARY.md](docs/GUIDE_TOOLS_AND_COMMENTARY.md)
- **Images, Reference Charts & X-Post Commentary Catalog:** [docs/GUIDE_IMAGES_AND_COMMENTARY.md](docs/GUIDE_IMAGES_AND_COMMENTARY.md)
- **Simplified Architecture:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Setup:** [docs/SETUP.md](docs/SETUP.md)
- **Rule Catalogue (`50/50` implemented):** [docs/jeff_guide_rules.yaml](docs/jeff_guide_rules.yaml)

## Simplified Architecture

| Layer | Role |
|---|---|
| **Julia 1.13 (`julia/`)** | Concurrent evening scan, 13-screener suite, confluence & 4-bucket watchlists (`Focus <=5`, `Stalking`, `EP`, `Top 5 Themes`), anti-chase flags, dual `09:45`/`15:05` live windows, RS256 Google Sheets sync, multi-threaded backtests, guide/X/image watcher |
| **GitHub Actions + Issues + PRs** | Automated `data`-branch CSVs, Sheet API sync (`Config_Export` from `jeff_original_guide.json`), nightly CI + hygiene gate, **weekly Sunday 19:00 IST regression-gated draft-PR watcher**, SHA-pinned Actions, Dependabot |
| **Private Google Sheet (Thin View)** | Auto-synced viewing tabs (0 `GOOGLEFINANCE` / 0 `IMPORT*`); `Trade Journal` & `AI Messages` hard-protected from writes |
| **Zerodha Kite** | Live price confirmation & manual CNC order execution (Yahoo quotes are delayed) |

## Public-Repo Privacy Note

This repository is **public**. Never commit credentials, service-account keys, Gmail passwords, `Trade Journal` rows, open positions, P&L, capital, risk values, or sheet snapshots. Both [`julia/src/exports.jl`](julia/src/exports.jl), [`julia/src/sheets_sync.jl`](julia/src/sheets_sync.jl), and the CI `hygiene` job enforce this automatically.

To enable live Google Sheets sync in GitHub Actions, set repo secret **`TRACKER_SHEET_ID`** alongside the existing **`GCP_SERVICE_ACCOUNT`** secret.

## Active Defaults (`config/jeff_original_guide.json`)

Use `--legacy` to compare against [`config/tracker.json`](config/tracker.json).

| Parameter | Jeff Original Default | Notes |
|---|---|---|
| Stock 50-DMA extension cap (`Selective`) | **4.0× ATR** | Original guide hard rule |
| Nifty 50 extension pause | **>6.0× ATR** | Original guide 6–7× caution zone (`-4x/-6x` downside read) |
| RVOL lookback | **50 sessions** | `1.5×` cutoff, `50%` PVol haircut; ETFs/MegaCaps exempt |
| LoD hard cap / strict target | **60% / 50% ATR** | 3-stop ladder (`S1`, `S2`, `S3 = LoD`) |
| Excluded scan industries | **Healthcare, Pharma, Biotech** | Eliminates binary-gap drug/biotech risk |
| Max new entries / session | **3** | Cash CNC long-only, wait until `09:45 IST` M30 ORH |
| Risk / trade (`Selective`) | **0.35%** | `25%` single-position cap, ₹55K starting reference |
| Exits & scale-out | **`4× / 6× / 8× / 10×+` ATR, `>4R` BE, Day-0 `15:05` 50% cut, `T+3`, `10/20-DMA`** | Day 4+ `<4× ATR` consolidation add cue |

## Quickstart

```bash
julia --project=julia -e 'using Pkg; Pkg.instantiate()'
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'
julia --project=julia julia/tools/guide_coverage.jl

# Screeners, confluence & Sheet sync
julia --project=julia julia/bin/nse_tracker.jl screens --demo
julia --project=julia julia/bin/nse_tracker.jl confluence --demo
julia --project=julia julia/bin/nse_tracker.jl sheets-dry-run
julia --project=julia julia/bin/nse_tracker.jl lod ENGINERSIN 201.0 198.5 7.5
julia --project=julia julia/bin/nse_tracker.jl reentry 201.0 198.5 --prior-loss-r 0.67
julia --project=julia julia/bin/nse_tracker.jl events --days 45
julia --project=julia julia/bin/nse_tracker.jl scale-out 192.0 7.5
julia --project=julia julia/bin/nse_tracker.jl risk-math
julia --project=julia julia/bin/nse_tracker.jl sizing-table
julia --project=julia julia/bin/nse_tracker.jl routine

# Weekly guide, X-post & image watch check (Sunday 19:00 IST -> regression-gated draft PR)
julia --project=julia julia/bin/nse_tracker.jl watch-guide
```

## Layout

```text
julia/                  JeffSunNSE.jl package, CLI, tests, rule coverage checker
config/                 jeff_original_guide.json (default), tracker.json (--legacy), nifty500.csv
docs/                   JEFF_SUN_GUIDE.md, guide_watch_state.json, jeff_guide_rules.yaml, ARCHITECTURE, SETUP
.github/                SHA-pinned Julia CI + hygiene, guide-watch, evening, live, backtest, release, dependabot
```

See [julia/README.md](julia/README.md) for full module documentation and [docs/ARCHIVE.md](docs/ARCHIVE.md) for retired pre-Julia archives.
