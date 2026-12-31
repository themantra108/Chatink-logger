# Research Environment (Pluto.jl + SciML)

This directory is **intentionally isolated** from `julia/Project.toml` so daily GitHub Actions (`ci.yml`, `evening.yml`, `live.yml`) stay fast with zero extra compile overhead.

## Setup (Local)

```bash
julia --project=research -e 'using Pkg; Pkg.instantiate()'
```

## Launch the Reactive Weekend Review Notebook

```bash
julia --project=research -e 'using Pluto; Pluto.run(notebook="research/weekend_review.jl")'
```

## What's Inside

- **`weekend_review.jl`** — Reactive Pluto.jl notebook covering:
  1. Market breadth & regime mapping (`% > 20/50/200-DMA`, 52W NH/NL)
  2. Screener confluence explorer (`Focus <=5`, `Stalking`, `EP`, `Top 5 Themes`)
  3. **Monte Carlo drawdown stress-testing** using `Distributions.jl` (Bernoulli wins + fat-tailed R-multiple winners)
  4. **Parameter sensitivity sweep** helper (compatible with `Optimization.jl` / SciML workflows)
