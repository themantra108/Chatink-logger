# Setup — Julia 1.13 + GitHub Actions

Repository: https://github.com/themantra108/jeff-sun-nse-system

The stack is **100% Julia 1.13+** with zero external secrets required for local tests, screening, backtesting, or weekly guide watching.

## 1. Local Setup

```bash
# Install Julia (via juliaup)
curl -fsSL https://install.julialang.org | sh

# Instantiate & verify
julia --project=julia -e 'using Pkg; Pkg.instantiate(); Pkg.precompile()'
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'
julia --project=julia julia/tools/guide_coverage.jl
```

## 2. Daily & Weekly CLI Workflow

| Command | Purpose |
|---|---|
| `julia --project=julia julia/bin/nse_tracker.jl info` | Show active `v4.1.0-jeff-original` thresholds (`--legacy` for `tracker.json`) |
| `julia --project=julia julia/bin/nse_tracker.jl screens --limit 500 --out-dir julia/out` | Run 11-screener suite & export CSV |
| `julia --project=julia julia/bin/nse_tracker.jl evening --limit 500 --out-dir julia/out` | Run evening breadth, industry RS, Stage 2 scan |
| `julia --project=julia julia/bin/nse_tracker.jl movers --limit 500` | Weekly Strongest Movers (`1W/1M/3M/6M`) |
| `julia --project=julia julia/bin/nse_tracker.jl live --force` | Delayed Yahoo live scanner (confirm on Kite before orders) |
| `julia --project=julia julia/bin/nse_tracker.jl lod <SYM> <ENTRY> <LOD> <ATR>` | LoD %, 3-stop ladder, sizing, Kite CNC order string |
| `julia --project=julia julia/bin/nse_tracker.jl scale-out <SMA50> <ATR>` | `4× / 6× / 8× / 10×` ATR profit-scaling ladder |
| `julia --project=julia julia/bin/nse_tracker.jl risk-math` | Expectancy, losing-streak table, 1,000-sim Monte Carlo |
| `julia --project=julia julia/bin/nse_tracker.jl sizing-table` | ₹55K capital-by-ADR% reference table |
| `julia --project=julia julia/bin/nse_tracker.jl routine` | Up-Day / Down-Day post-market checklist & Focus gates |
| `julia --project=julia julia/bin/nse_tracker.jl watch-guide` | Check Jeff's public Substack guide, RSS & referenced X links |
| `julia --project=julia -t auto julia/bin/nse_tracker.jl backtest --limit 500` | Multi-threaded Nifty 500 backtest sweep |

## 3. GitHub Actions

Set repo secret **`TRACKER_SHEET_ID`** alongside **`GCP_SERVICE_ACCOUNT`** to enable automated Google Sheets sync (when unset, workflows skip Sheet writes cleanly while still publishing artifacts and the `data` branch).

| Workflow | Schedule (IST) | Output |
|---|---|---|
| `ci.yml` | push, PR, daily `00:00` | Tests (`237/237`), `50/50` rule coverage, CLI + Sheet dry-run checks, `hygiene`, `archive-reference` |
| `guide-watch.yml` | **Sunday `19:00`** + manual | Substack/RSS/X/media diff → regression-gated **draft PR** labeled `guide-watch` |
| `evening.yml` | Mon–Fri `16:45` + manual | Concurrent Nifty 500 scan, 13 screeners, confluence & 4-bucket watchlists, Sheet sync + `data`-branch CSVs |
| `live.yml` | Mon–Fri every 5m (`09:15–15:30`) + manual | Dual live windows (`09:45` ORH entry & `15:05` exit cues) + Sheet sync |
| `backtest.yml` | manual | Multi-threaded sweep CSV/MD report artifact |

## 4. Private Google Sheet (Thin Cockpit)

Keep the Google Sheet strictly private for:
- Manual `Focus & Watchlist` fields (VCP/linear chart gate, earnings verification date, gap resistance `Y/N`)
- Private `Trade Journal` (never exported to git)

Always confirm live prices on **Zerodha Kite** before placing any CNC order.
