# Rule changes applied in JeffSunNSE.jl (`v4.1.0-jeff-original`)

Repository: https://github.com/themantra108/jeff-sun-nse-system

Following the owner's direction to align with [Jeff Sun's original guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) (Chapters 1–16, updated 2026-09-24), all four audit items below are **active by default** in [`config/jeff_original_guide.json`](../config/jeff_original_guide.json).

The legacy `v4.0.0` baseline remains preserved in [`config/tracker.json`](../config/tracker.json) (selectable with `--legacy` / `LEGACY_CONFIG_PATH`).

| Proposal | Jeff Original Default (`jeff_original_guide.json`) | Legacy Baseline (`tracker.json`) |
|---|---|---|
| Stock 50-DMA extension cap (`Selective`) | **4.0× ATR** | 3.5× ATR |
| Index (Nifty) extension pause | **>6.0× ATR** | >4.0× ATR |
| RVOL lookback | **50 sessions** | 20 sessions |
| Biotech / healthcare scan exclusion | **Excluded (`Healthcare`, `Pharma`, `Biotech`)** | Not excluded |

Additional live-guide gaps closed in `julia/src/cli_helpers.jl` and `julia/src/screen_runner.jl`:
- Multi-tier ATR% profit scaling (`4× / 6× / 8× / 10×`)
- `>4R` early breakeven trigger, 2-step `10-DMA → ORL` exit cue, and Day 4+ `<4× ATR` add cue
- Full 6-MA stack (`10 / 20 / 50 / 100 / 150 / 200 DMA`) and contraction screener
- 11-screener suite, LoD calculator, losing-streak calculator, R-expectancy summary, and Monte Carlo equity curve estimator
