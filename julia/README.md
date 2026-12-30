# NseTracker.jl

Idiomatic Julia port of the NSE evening scan and live window. Config is loaded
into a typed `TrackerConfig`. Python stays available as the fallback engine.

```bash
julia --project=julia -e 'using Pkg; Pkg.instantiate(); Pkg.test()'
```
