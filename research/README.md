# Research Environment (`DuckDB.jl`, `Arrow.jl`, `Pluto.jl`, SciML & Optional Prototypes)

This directory is **intentionally isolated** from `julia/Project.toml` so daily GitHub Actions (`ci.yml`, `evening.yml`, `live.yml`) stay fast with zero extra compile overhead.

## Setup (Core Research Env)

```bash
julia --project=research -e 'using Pkg; Pkg.instantiate()'
```

## Tools Inside

1. **`backtest_duckdb.jl`** — Real Jeff-aligned walk-forward backtest via `DuckDB.jl` directly on `data`-branch `eod_bars.csv.gz` (+ `Arrow.jl` Zstd load benchmark). Compares `config/jeff_original_guide.json` vs legacy `config/tracker.json` net of Zerodha Cash CNC costs, outputting to `docs/backtests/duckdb_walkforward_latest.{csv,md}`:
   ```bash
   julia --project=research -t auto research/backtest_duckdb.jl path/to/eod_bars.csv.gz path/to/india_universe.csv
   ```

2. **`weekend_review.jl`** — Reactive **Pluto.jl** notebook (breadth/regime mapping, confluence explorer, `Distributions.jl` Monte Carlo drawdown stress-testing, `Optimization.jl` sweep):
   ```bash
   julia --project=research -e 'using Pluto; Pluto.run(notebook="research/weekend_review.jl")'
   ```

3. **`build_cockpit.jl`** — Pure-Julia standalone dark-mode TradingView-style HTML cockpit mirroring Jeff Sun's Ch. 2 (**log-scale** candlestick + 6-MA stack, Pocket Pivots, 50D RVOL, VARS, 50-MA ATR% `4×/6×/8×/10×`), Ch. 5 Breadth & Themes RS, and Ch. 8–9 6 Graphics (DP-aware `1-exit` thresholds). Zero server, zero copyrighted third-party images:
   ```bash
   julia --project=research research/build_cockpit.jl --bars path/to/eod_bars.csv.gz --themes path/to/themes_rs.csv --diary path/to/market_diary.csv --scans path/to/scan_candidates.csv --out research/out/jeff_sun_cockpit.html
   ```

4. **`earnings_headline_triage.jl`** *(optional local Ollama prototype, ₹0 API cost)* — **`PromptingTools.jl`** NSE earnings/binary-event headline triage (Rule #3/#6) and Sunday `guide-watch.yml` diff against `docs/guide/jeff_guide_rules.yaml`. Never pass private `Trade Journal`, P&L, or secrets:
   ```bash
   julia --project=research/ai -e 'using Pkg; Pkg.add(["PromptingTools", "YAML"])'
   julia --project=research/ai research/earnings_headline_triage.jl headline "Q3 results board meeting tomorrow"
   ```
