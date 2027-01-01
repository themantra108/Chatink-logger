# ADR-0001: Pure Julia 1.13+ Stack & Zero-Cost GitHub Actions

- **Status:** Accepted
- **Date:** 2026-12-30

## Context
Running a multi-exchange Indian equity scanner (NSE + BSE), live entry/exit windows, weekly guide watching, and backtests at ₹0/month requires fast concurrency, low memory, zero paid SaaS APIs, and deterministic CI.

## Decision
Use pure **Julia 1.13+** (`JeffSunNSE.jl`) with minimal core dependencies (`HTTP`, `JSON`, `PrecompileTools`, `YAML` + stdlibs) inside `julia/Project.toml`. Isolate heavy research packages (`DuckDB`, `Arrow`, `DataFrames`, `Pluto`, SciML) inside `research/Project.toml`. Orchestrate runs on SHA-pinned GitHub Actions with portable `JULIA_CPU_TARGET` and split `julia-1.13-ci` / `julia-1.13-runtime` depot caches. Zero Python, zero `JSON3`, zero `gspread`.

## Consequences
- Single language across screening, Sheets API sync, CI, and research.
- Fast runtime (`~1m` Live, `~2m` CI warm) and strict public-repo hygiene checks.
- External exact-time cron (`cron-job.org` / Cloudflare Worker) supplements GitHub's delayed free `schedule:` triggers.
