# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)
![Guide coverage](https://img.shields.io/badge/guide%20coverage-54%2F54-brightgreen)
![Stack](https://img.shields.io/badge/stack-Julia%201.13-purple)
![Layout](https://img.shields.io/badge/Sheet%20Schema-v5.0.1%20(10--tab)-blue)

Repository: https://github.com/themantra108/jeff-sun-nse-system

**100% Julia 1.13+** (`JeffSunNSE.jl v5.0.1`) long-only Indian cash (CNC) swing trading backend following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine?open=false), adapted for Indian markets (`09:15–15:30 IST`, **All-India NSE + BSE** self-updating universe, Zerodha Kite CNC).

- **Automated Rule & System Audit (`54/54`):** [docs/guide/JEFF_GUIDE_AUDIT.md](docs/guide/JEFF_GUIDE_AUDIT.md)
- **Canonical Guide & Beliefs:** [docs/guide/JEFF_SUN_GUIDE.md](docs/guide/JEFF_SUN_GUIDE.md)
- **Tools, Screeners, Books & Docs Audit:** [docs/guide/GUIDE_TOOLS_AND_COMMENTARY.md](docs/guide/GUIDE_TOOLS_AND_COMMENTARY.md)
- **Images, Reference Charts & X-Post Commentary:** [docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md](docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md)
- **Architecture:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | **Setup:** [docs/SETUP.md](docs/SETUP.md) | **Roadmap:** [docs/ROADMAP.md](docs/ROADMAP.md) | **Changelog:** [docs/CHANGELOG.md](docs/CHANGELOG.md)
- **5-Year All-India Backtest:** [docs/backtests/duckdb_walkforward_latest.md](docs/backtests/duckdb_walkforward_latest.md) (969 non-T2T NSE+BSE survivors, exit-structure & RVOL sweep, DP-charge thresholds)
- **Rule Catalogue (`54/54` verified):** [docs/guide/jeff_guide_rules.yaml](docs/guide/jeff_guide_rules.yaml)

## Architecture Overview

| Layer | Role |
|---|---|
| **All-India Universe (`julia/src/universe_sync.jl`)** | Self-updating ISIN-deduplicated NSE (`EQUITY_L.csv`, `.NS`) + BSE-only (`.BO`) master (canonical `india_universe.csv` on `data` branch, ~4,000+ active equities) with automatic `<=180d` IPO tagging, delisting retirement, and 2-stage official UDiFF Bhavcopy pre-filter |
| **Free-Tool Verification (`julia/src/providers.jl`)** | Fail-soft **Screener.in** public parser/cache (prioritizing Focus/EP/Stalk/scanner symbols for industry backfill, Market Cap, P/E, ROCE/ROE, quarterly Sales & EPS YoY%, Promoter%/free float), **Chartink** CSRF-aware cross-check, **Bhavcopy vs Yahoo** close verification logged in `Compute_Status`, and strict Healthcare/Pharma/Biotech industry + ticker-token guard |
| **Idiomatic Julia 1.13 (`julia/src/domain_types.jl`)** | Singleton regime & asset types, typed providers, hygienic `@screener` / `@guide_rule` macros, concrete `CORE_SCREENERS` tuple, parameterized `OHLCVSeries{T,V,D}`, typed `JeffSunError` hierarchy, Julia 1.11+ `public` API, `PrecompileTools.jl` `@compile_workload`, `Aqua.jl` + `JET.jl` QA gates |
| **Watchlists, Live Windows & Self-Healing** | 15-screener suite (`[ID]`, `[PEG]`), confluence ranking, anti-chase flags (`4+ up-days`, `20-DMA rejection`, `earnings <=5d`, `JS-CHASE-01` `Days Since Pivot > 0`), `>=5`-stock non-Pharma Top 5 Themes strip (`TODAY!A47:G52`, w/ `JS-SECTEXT-01` `>5x` ATR caution), atomic Section C (`Scan Candidates!A71:N96` with `Cat`/Industry), `Watchlist_Feed` hidden tab, unified 15-col `09:45 IST` Queue (`TODAY!A32:O46`), `15:05 IST` exit evaluator, bounded Sheets HTTP retry (`429`/`5xx`/network), and optional delta-only `ntfy.sh` push alerts |
| **GitHub Actions (₹0/month)** | SHA-pinned + portable `JULIA_CPU_TARGET` with split `julia-1.13-ci` (`ci.yml`, `guide-watch.yml`) & `julia-1.13-runtime` (`evening.yml`, `live.yml`, `backtest.yml`) depot caches: `ci.yml` (single-process coverage/audit/CLI smoke), `evening.yml` (**18:15 IST** post-Bhavcopy + `data`-branch CSVs), `live.yml` (**09:20–10:15 IST** & **15:00–15:25 IST** decision windows + `ntfy.sh`), `guide-watch.yml` (Sunday 19:00 IST regression-gated draft PR), `backtest.yml` |
| **10-Tab Lean Sheet (`config/sheet_schema.json`)** | **6 visible:** `TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal`, `Rules & Guide` · **4 hidden:** `Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI` (`Trade Journal` and manual `Focus & Watchlist` rows preserved) |
| **Isolated Research (`research/`)** | Separate `research/Project.toml` (`DuckDB.jl`, `Arrow.jl`, `DataFrames.jl`, `JSON.jl`, **Pluto.jl**, **SciML**) for 5y All-India walk-forward backtests (`backtest_duckdb.jl`), weekend review (`weekend_review.jl`), and Stage-3 local-only prototypes (`dashboard_app.jl`, `ai_triage_prototype.jl`) — zero overhead on daily Actions |

> **30-Day Execution Freeze (January 2027):** Core automation (`v5.0.1`, `54/54` rules, `57/57` Sheet CI) is frozen for live trade logging. See [docs/ROADMAP.md](docs/ROADMAP.md) for the 4-stage trade-gated plan (`0→50`, `50→100`, `100→250`, `250+` trades).

## Public-Repo Privacy Note

This repository is **public**. Never commit credentials, service-account keys, private Sheet/Drive IDs, `Trade Journal` rows, open positions, P&L, capital, or `AI Messages`. Runtime guards in [`julia/src/exports.jl`](julia/src/exports.jl), [`julia/src/sheets_sync.jl`](julia/src/sheets_sync.jl), and the CI `hygiene` job enforce this automatically.

Configure repo secrets **`GCP_SERVICE_ACCOUNT`** and **`TRACKER_SHEET_ID`** to enable live Google Sheets sync in GitHub Actions. Optional: **`NTFY_TOPIC`** enables free delta-only `ntfy.sh` mobile alerts in `live.yml` (skips silently when unset; see [docs/SETUP.md](docs/SETUP.md)).

## Active Defaults (`config/jeff_original_guide.json`)

Use `--legacy` to compare against [`config/tracker.json`](config/tracker.json).

| Parameter | Jeff Original Default | Notes |
|---|---|---|
| Stock 50-DMA extension cap (`Selective`) | **4.0× ATR** | Original guide hard rule |
| Nifty 50 extension pause | **>6.0× ATR** | Original guide 6–7× caution zone (`-4x/-6x` downside read) |
| RVOL lookback | **50 sessions** | `1.5×` cutoff, `50%` PVol haircut; ETFs/MegaCaps exempt (5y sweep validated) |
| LoD hard cap / strict target | **60% / 50% ATR** | 3-stop ladder (`S1`, `S2`, `S3 = LoD`; `-0.67R` avg loss target) |
| Excluded scan industries | **Healthcare, Pharma, Biotech** | Industry + unclassified ticker-token guard + Screener.in backfill |
| Anti-chase gates | **`4+` up-days, `20-DMA` reject, `earnings <=5d`, `P+kd` missed pivot** | Automated `JS-CHASE-01` penalty in `confluence.jl` |
| Max new entries / session | **3** | Cash CNC long-only, wait until `09:45 IST` M30 ORH |
| Risk / trade (`Selective`) | **0.35%** | `25%` single-position cap |

## Quickstart

```bash
# Core system tests (unit + Aqua + JET), 54/54 rule coverage & automated audit
julia --project=julia -e 'using Pkg; Pkg.instantiate()'
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'
julia --project=julia julia/tools/guide_coverage.jl
julia --project=julia julia/tools/generate_audit.jl

# Screeners, universe sync & CLI tools
julia --project=julia julia/bin/nse_tracker.jl info
julia --project=julia julia/bin/nse_tracker.jl universe-sync
julia --project=julia julia/bin/nse_tracker.jl evening --all-india --dry-run-sheets --schema v5
julia --project=julia julia/bin/nse_tracker.jl screens --demo
julia --project=julia julia/bin/nse_tracker.jl confluence --demo
julia --project=julia julia/bin/nse_tracker.jl lod ENGINERSIN 201.0 198.5 7.5
julia --project=julia julia/bin/nse_tracker.jl watch-guide

# Isolated research lab (DuckDB walk-forward backtest + Pluto.jl weekend review)
julia --project=research -e 'using Pkg; Pkg.instantiate()'
julia --project=research -t auto research/backtest_duckdb.jl path/to/eod_bars.csv.gz path/to/india_universe.csv
julia --project=research -e 'using Pluto; Pluto.run(notebook="research/weekend_review.jl")'
```

## Repository Structure

```text
config/
  jeff_original_guide.json   Canonical trading thresholds (single source of truth)
  sheet_schema.json          v5 (10-tab default) & v4 (legacy) Sheet coordinates
  tracker.json               Legacy v4.0.0 baseline (--legacy comparison)
  nifty500.csv               Legacy Nifty 500 fallback list
docs/
  ARCHITECTURE.md            v5.0.1 system & 10-tab Sheet architecture
  ROADMAP.md                 4-stage trade-gated plan & Jan 2027 execution freeze
  RULES.md                   Pointer to canonical YAML rule catalogue
  SETUP.md                   Secrets, ntfy.sh alerts, GitHub Actions & local setup
  CALENDAR.md                NSE trading hours, holidays & macro event schedule
  CHANGELOG.md               Version history through v5.0.1 (PR #109)
  guide/                     JEFF_GUIDE_AUDIT.md, JEFF_SUN_GUIDE.md, AUDIT_jeff_sun_post.md,
                             GUIDE_IMAGES_AND_COMMENTARY.md, GUIDE_TOOLS_AND_COMMENTARY.md,
                             PROPOSED_RULE_CHANGES.md, jeff_guide_rules.yaml,
                             jeff_sun_guide.csv, guide_watch_state.json
  backtests/                 duckdb_walkforward_latest.{md,csv} & generated outputs
  archive/                   ARCHIVE.md & retired migrate_sheet_v5.jl reference
julia/
  src/                       JeffSunNSE.jl v5.0.1 modules
  bin/nse_tracker.jl         Unified CLI entrypoint (incl. live_alerts.tsv emitter)
  tools/                     generate_audit.jl, guide_coverage.jl
  test/runtests.jl           Unit + Aqua.jl + JET.jl regression suite
  bench/                     Chairmarks.jl zero-allocation indicator benchmarks
research/
  backtest_duckdb.jl         5y All-India DuckDB walk-forward, RVOL sweep & DP ablations
  weekend_review.jl          Reactive Pluto.jl + SciML weekend review notebook
  dashboard_app.jl           Optional Stage-3 GenieFramework + StipplePlotly prototype
  ai_triage_prototype.jl     Optional Stage-3 PromptingTools + local Ollama prototype
data/README.md               Public `data` branch guide (~3.5 MB, gzip -9 `eod_bars.csv.gz`)
.github/workflows/           ci, evening, live, guide-watch, backtest
```

See [julia/README.md](julia/README.md) for module details, [research/README.md](research/README.md) for research tools, and [docs/archive/ARCHIVE.md](docs/archive/ARCHIVE.md) for retired pre-Julia archives.
