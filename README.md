# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)
![Guide coverage](https://img.shields.io/badge/guide%20coverage-55%2F55-brightgreen)
![Stack](https://img.shields.io/badge/stack-Julia%201.13-purple)
![Layout](https://img.shields.io/badge/Sheet%20Schema-v5.0.1%20(10--tab)-blue)

Repository: https://github.com/themantra108/jeff-sun-nse-system

**100% Julia 1.13+** (`JeffSunNSE.jl v5.0.1`) long-only Indian cash (CNC) swing trading backend following [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine?open=false), adapted for Indian markets (`09:15–15:30 IST`, **All-India NSE + BSE** self-updating universe, Zerodha Kite CNC).

- **Automated Rule & System Audit (`55/55`):** [docs/guide/JEFF_GUIDE_AUDIT.md](docs/guide/JEFF_GUIDE_AUDIT.md)
- **Domain Glossary & ADRs:** [GLOSSARY.md](GLOSSARY.md) | [docs/adr/](docs/adr/) (`ADR-0001`–`0005`)
- **Canonical Guide & Beliefs:** [docs/guide/JEFF_SUN_GUIDE.md](docs/guide/JEFF_SUN_GUIDE.md)
- **Tools, Screeners, Books & Docs Audit:** [docs/guide/GUIDE_TOOLS_AND_COMMENTARY.md](docs/guide/GUIDE_TOOLS_AND_COMMENTARY.md)
- **Images, Reference Charts & X-Post Commentary:** [docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md](docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md)
- **Architecture:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | **Setup:** [docs/SETUP.md](docs/SETUP.md) | **Roadmap:** [docs/ROADMAP.md](docs/ROADMAP.md) | **Changelog:** [docs/CHANGELOG.md](docs/CHANGELOG.md)
- **5-Year All-India Backtest:** [docs/backtests/duckdb_walkforward_latest.md](docs/backtests/duckdb_walkforward_latest.md) (969 non-T2T NSE+BSE survivors, exit-structure & RVOL sweep, DP-charge thresholds)
- **Rule Catalogue (`55/55` verified):** [docs/guide/jeff_guide_rules.yaml](docs/guide/jeff_guide_rules.yaml)

## Architecture Overview

| Layer | Role |
|---|---|
| **All-India Universe (`julia/src/universe_sync.jl`)** | Self-updating ISIN-deduplicated NSE (`EQUITY_L.csv`, `.NS`) + BSE-only (`.BO`) master (canonical `india_universe.csv` on `data` branch, ~4,000+ active equities) with automatic `<=180d` IPO tagging, delisting retirement, and 2-stage official UDiFF Bhavcopy pre-filter |
| **Free-Tool Verification (`julia/src/providers.jl`)** | Fail-soft **Screener.in** public parser/cache (prioritizing Focus/EP/Stalk/scanner symbols for industry backfill, Market Cap, P/E, ROCE/ROE, quarterly Sales & EPS YoY%, Promoter%/free float), **Chartink** CSRF-aware cross-check, **Bhavcopy vs Yahoo** close verification logged in `Compute_Status`, and strict Healthcare/Pharma/Biotech industry + ticker-token guard |
| **Idiomatic Julia 1.13 (`domain_types.jl`, `exit_and_risk_rules.jl`)** | Singleton regime & asset types, hygienic `@screener` / `@guide_rule` macros, concrete `CORE_SCREENERS` tuple, `High Velocity Quality` weekly fundamental screen, rotating 3-set + Back Watchlist + stale pruning, Focus gap-up & failed-breakout reclaim tags, `JS-RULE17-01` Control & Restraint gate, and non-blocking `DP-Aware 1-Exit (< ₹1.31L)` cue |
| **Deep Sheets Modules (`sheets_api.jl`, `sheets_sync.jl`)** | Clean split between transport/RS256 JWT/retry/read-only `Trade Journal` open-position fetch (`sheets_api.jl`) and `v5`-default 10-tab layout builders + `format_live_alerts_tsv` (`sheets_sync.jl`) for `09:45_ENTRY` `GO` and `15:05_EXIT` `ntfy.sh` push alerts |
| **GitHub Actions (₹0/month)** | SHA-pinned + portable `JULIA_CPU_TARGET` with split `julia-1.13-ci` (`ci.yml`, `guide-watch.yml`) & `julia-1.13-runtime` (`evening.yml`, `live.yml`, `research-lab.yml`) depot caches + rolling `ohlcv_cache.csv` cache: `ci.yml`, `evening.yml` (**18:15 IST**), `live.yml` (**09:20–10:15** & **15:00–15:25 IST** + `ntfy.sh`), `guide-watch.yml` (Sunday 19:00 IST), `research-lab.yml` |
| **10-Tab Lean Sheet (`config/sheet_schema.json`)** | **6 visible:** `TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal`, `Rules & Guide` · **4 hidden:** `Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI` (`Trade Journal` hard write-protected; read-only in-memory open rows only for `15:05_EXIT`) |
| **Isolated Research & Visual Cockpit (`research/`)** | Separate `research/Project.toml` (`DuckDB.jl`, `Arrow.jl`, `DataFrames.jl`, `JSON.jl`, **Pluto.jl**, **SciML**) for 5y All-India walk-forward backtests (`backtest_duckdb.jl`), dark-mode TradingView-style HTML cockpit (`build_cockpit.jl` — Ch. 2 log 6-MA / RVOL / Pocket Pivots / VARS / ATR%, Ch. 5 Breadth & Themes, Ch. 8–9 6 Graphics), `weekend_review.jl`, and `earnings_headline_triage.jl` |

> **Active Roadmap:** See [docs/ROADMAP.md](docs/ROADMAP.md) for the 4-stage trade-gated plan (`0→50`, `50→100`, `100→250`, `250+` trades).

## Public-Repo Privacy Note

This repository is **public**. Never commit credentials, service-account keys, private Sheet/Drive IDs, `Trade Journal` rows, open positions, P&L, capital, `AI Messages`, or copyrighted third-party chart images. Runtime guards in [`julia/src/exports.jl`](julia/src/exports.jl), [`julia/src/sheets_api.jl`](julia/src/sheets_api.jl), and the CI `hygiene` job enforce this automatically.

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
| Anti-chase & Rule #17 gates | **`4+` up-days, `20-DMA` reject, `earnings <=5d`, `P+kd`, `JS-RULE17-01`** | Automated in `confluence.jl` & `exit_and_risk_rules.jl` |
| Max new entries / session | **3** | Cash CNC long-only, wait until `09:45 IST` M30 ORH |
| Risk / trade (`Selective`) | **0.35%** | `25%` single-position cap; DP-Aware `1-Exit` cue when capital `< ₹1,31,486` |

## Quickstart

```bash
# Core system tests (unit + Aqua + JET), 55/55 rule coverage & automated audit
julia --project=julia -e 'using Pkg; Pkg.instantiate()'
julia --project=julia -t auto -e 'using Pkg; Pkg.test()'
julia --project=julia julia/tools/guide_coverage.jl
julia --project=julia julia/tools/generate_audit.jl

# Screeners, universe sync & CLI tools
julia --project=julia julia/bin/nse_tracker.jl info
julia --project=julia julia/bin/nse_tracker.jl universe-sync
julia --project=julia julia/bin/nse_tracker.jl evening --all-india --sync-universe --dry-run-sheets
julia --project=julia julia/bin/nse_tracker.jl screens --demo
julia --project=julia julia/bin/nse_tracker.jl confluence --demo
julia --project=julia julia/bin/nse_tracker.jl lod ENGINERSIN 201.0 198.5 7.5
julia --project=julia julia/bin/nse_tracker.jl watch-guide

# Isolated research lab (visual cockpit + DuckDB backtest + Pluto.jl weekend review)
julia --project=research -e 'using Pkg; Pkg.instantiate()'
julia --project=research research/build_cockpit.jl --bars path/to/eod_bars.csv.gz --themes path/to/themes_rs.csv --diary path/to/market_diary.csv --scans path/to/scan_candidates.csv --out research/out/jeff_sun_cockpit.html
julia --project=research -t auto research/backtest_duckdb.jl path/to/eod_bars.csv.gz path/to/india_universe.csv
julia --project=research -e 'using Pluto; Pluto.run(notebook="research/weekend_review.jl")'
```

## Repository Structure

```text
GLOSSARY.md                  Canonical NSE <-> Jeff Sun domain vocabulary
config/
  jeff_original_guide.json   Canonical trading thresholds (single source of truth)
  sheet_schema.json          v5 (10-tab sole default) & v4 (legacy ref) coordinates
  tracker.json               Legacy v4.0.0 baseline (--legacy comparison)
  nifty500.csv               Legacy Nifty 500 fallback list
docs/
  adr/                       ADR-0001..0005 architecture decision records
  ARCHITECTURE.md            v5.0.1 system & 10-tab Sheet architecture
  ROADMAP.md                 4-stage trade-gated plan (active)
  RULES.md                   Pointer to canonical YAML rule catalogue
  SETUP.md                   Secrets, ntfy.sh alerts, exact-time crons & local setup
  CALENDAR.md                NSE trading hours, holidays & macro event schedule
  CHANGELOG.md               Version history through v5.0.1
  guide/                     JEFF_GUIDE_AUDIT.md, JEFF_SUN_GUIDE.md, AUDIT_jeff_sun_post.md,
                             GUIDE_IMAGES_AND_COMMENTARY.md, GUIDE_TOOLS_AND_COMMENTARY.md,
                             PROPOSED_RULE_CHANGES.md, jeff_guide_rules.yaml,
                             jeff_sun_guide.csv, guide_watch_state.json
  backtests/                 duckdb_walkforward_latest.{md,csv} & generated outputs
  archive/                   ARCHIVE.md & retired migrate_sheet_v5.jl reference
julia/
  src/                       JeffSunNSE.jl v5.0.1 (incl. sheets_api.jl, exit_and_risk_rules.jl)
  bin/nse_tracker.jl         Unified CLI entrypoint
  tools/                     generate_audit.jl, guide_coverage.jl
  test/runtests.jl           Unit + Aqua.jl + JET.jl regression suite
  bench/                     Chairmarks.jl zero-allocation indicator benchmarks
research/
  build_cockpit.jl           Pure-Julia dark-mode visual cockpit HTML (Ch. 2/5/8-9)
  backtest_duckdb.jl         5y All-India DuckDB walk-forward, RVOL sweep & DP ablations
  weekend_review.jl          Reactive Pluto.jl + SciML weekend review notebook
  earnings_headline_triage.jl     Optional Stage-3 PromptingTools + local Ollama prototype
data/README.md               Public `data` branch guide (~3.5 MB, gzip -9 `eod_bars.csv.gz`)
.github/workflows/           ci, evening, live, guide-watch, backtest
```

See [julia/README.md](julia/README.md) for module details, [research/README.md](research/README.md) for research tools, and [docs/archive/ARCHIVE.md](docs/archive/ARCHIVE.md) for retired pre-Julia archives.
