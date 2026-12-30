# NseTracker

Julia port of the NSE Jeff Sun swing-scan engine. Trading thresholds stay in
`config/tracker.json` and `docs/jeff_guide_rules.yaml`. The Python engine remains
the automatic fallback.

## Load config

```julia
using NseTracker
cfg = load_config()
cfg.rules.active_regime
```
