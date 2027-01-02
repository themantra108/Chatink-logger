# ADR-0004: Dual-Role Backtesting (`DuckDB.jl` Research vs Minimal Core Engine)

- **Status:** Accepted
- **Date:** 2027-01-01

## Context
The repo contains both `julia/src/backtest.jl` (fast dependency-free unit/CI rule comparison, used by `compare-rules` and `research-lab.yml`) and `research/backtest_duckdb.jl` (5-year All-India 969-stock walk-forward, DP-charge, regime, and RVOL ablations).

## Decision
Designate **`research/backtest_duckdb.jl`** as the canonical engine for strategy research, cost ablations, and parameter validation. Retain **`julia/src/backtest.jl`** solely as the minimal dependency-free regression helper for `Pkg.test()`, `compare-rules`, and `research-lab.yml` (do not add research features to `julia/src/backtest.jl`).

## Consequences
- Zero new heavy dependencies in `julia/Project.toml`.
- No churn in existing CI/unit tests while avoiding divergent research implementations.
