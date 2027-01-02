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
| `julia --project=julia julia/bin/nse_tracker.jl info` | Show active `v5.0.1-jeff-original` thresholds (`--legacy` for `tracker.json`) |
| `julia --project=julia julia/bin/nse_tracker.jl screens --limit 500 --out-dir julia/out` | Run **15-screener suite** & export CSV |
| `julia --project=julia julia/bin/nse_tracker.jl evening --all-india --out-dir julia/out` | Run All-India NSE+BSE breadth, industry RS, Stage 2 & confluence scan |
| `julia --project=julia julia/bin/nse_tracker.jl movers --limit 500` | Weekly Strongest Movers (`1W/1M/3M/6M`) |
| `julia --project=julia julia/bin/nse_tracker.jl live --force` | Delayed Yahoo live scanner (confirm on Kite before orders) |
| `julia --project=julia julia/bin/nse_tracker.jl lod <SYM> <ENTRY> <LOD> <ATR>` | LoD %, 3-stop ladder, sizing, Kite CNC order string |
| `julia --project=julia julia/bin/nse_tracker.jl reentry <ENTRY> <LOD> --prior-loss-r 0.67` | Re-entry sizing capped within `-1.0R` combined loss |
| `julia --project=julia julia/bin/nse_tracker.jl events --days 45` | Upcoming NSE & global market structure dates |
| `julia --project=julia julia/bin/nse_tracker.jl scale-out <SMA50> <ATR>` | `4× / 6× / 8× / 10×` ATR profit-scaling ladder |
| `julia --project=julia julia/bin/nse_tracker.jl risk-math` | Expectancy, losing-streak table, 1,000-sim Monte Carlo |
| `julia --project=julia julia/bin/nse_tracker.jl sizing-table` | ₹55K capital-by-ADR% reference table |
| `julia --project=julia julia/bin/nse_tracker.jl routine` | Up-Day / Down-Day post-market checklist & Focus gates |
| `julia --project=julia julia/bin/nse_tracker.jl watch-guide` | Check Jeff's public Substack guide, RSS & referenced X links |
| `julia --project=julia -t auto julia/bin/nse_tracker.jl backtest --limit 500` | Multi-threaded Nifty 500 backtest sweep |

## 3. GitHub Actions

Set repo secrets **`TRACKER_SHEET_ID`** and **`GCP_SERVICE_ACCOUNT`** to enable automated Google Sheets sync (when unset, workflows skip Sheet writes cleanly while still publishing artifacts and the `data` branch).

| Workflow | Schedule (IST) | Output |
|---|---|---|
| `ci.yml` | push, PR, daily `00:00` | Tests (`395+/395+` incl. `Aqua.jl` + `JET.jl`), `54/54` rules, single-process CLI smoke, `hygiene`, `archive-reference` |
| `guide-watch.yml` | **Sunday `19:00`** + manual | Substack/RSS/X/media diff → regression-gated **draft PR** labeled `guide-watch` |
| `evening.yml` | Mon–Fri **`18:15`** + manual | Post-Bhavcopy All-India NSE+BSE scan, 15 screeners, Screener.in backfill, v5 Sheet sync + `data`-branch CSVs |
| `live.yml` | Mon–Fri **`09:20–10:15` & `15:00–15:25`** + manual | Dual live windows (`09:45` ORH entry & `15:05` exit cues), v5 Sheet sync & delta-only `ntfy.sh` push alerts |
| `research-lab.yml` | manual | Multi-threaded sweep CSV/MD report artifact |

### Optional Mobile Push Alerts (`ntfy.sh` — ₹0/month)
1. Install the free **ntfy** Android app (Play Store / F-Droid).
2. Subscribe to a private, random topic name (keep it secret).
3. Add **`NTFY_TOPIC`** as a GitHub Actions secret — `live.yml` sends delta-only `GO` / exit alerts once per IST day (skips silently when unset).

### Exact-Time Triggers (Bypassing GitHub Cron Delay — ₹0/month)
GitHub's free `schedule:` cron can lag several hours on shared runners (observed ~7.5h on `2026-12-31`), whereas API `workflow_dispatch` starts immediately (~1 min Live, ~3 min Evening). Keep GitHub crons as fallback and fire these Mon–Fri from free **cron-job.org** (no code) or a **Cloudflare Worker Cron Trigger**:

1. Create a **fine-grained GitHub PAT** scoped strictly to `themantra108/jeff-sun-nse-system` with **`Actions: Read and write`** only. Store it only in your external cron service — never commit it.
2. Send `POST` requests with headers:
   - `Authorization: Bearer <YOUR_PAT>`
   - `Accept: application/vnd.github+json`
   - `X-GitHub-Api-Version: 2022-11-28`
   - `User-Agent: jeff-sun-cron` *(required by GitHub API)*
   - `Content-Type: application/json`

| Schedule (IST / UTC, Mon–Fri) | Endpoint | JSON Body |
|---|---|---|
| **`09:44 IST`** / `14 4 * * 1-5` | `https://api.github.com/repos/themantra108/jeff-sun-nse-system/actions/workflows/live.yml/dispatches` | `{"ref":"main","inputs":{"force":false,"schema":"v5"}}` |
| **`15:04 IST`** / `34 9 * * 1-5` | `https://api.github.com/repos/themantra108/jeff-sun-nse-system/actions/workflows/live.yml/dispatches` | `{"ref":"main","inputs":{"force":false,"schema":"v5"}}` |
| **`18:15 IST`** / `45 12 * * 1-5` | `https://api.github.com/repos/themantra108/jeff-sun-nse-system/actions/workflows/evening.yml/dispatches` | `{"ref":"main","inputs":{"mode":"all-india","publish_data_branch":true,"schema":"v5"}}` |

*(Optional Cloudflare Worker: bind `env.GH_PAT` as a Worker Secret, add those 3 UTC crons in `wrangler.toml`, and `fetch()` the matching endpoint inside `async scheduled(event, env)` — expected HTTP status is `204 No Content`.)*

## 4. Private Google Sheet (10-Tab Lean Cockpit)

See [docs/ROADMAP.md](ROADMAP.md) for the 4-stage trade-gated plan. Keep the Google Sheet strictly private for:
- Manual `Focus & Watchlist` fields (VCP/linear chart gate, earnings verification date, gap resistance `Y/N`)
- Protected `Trade Journal` (never written by automation, never exported to git)

Always confirm live prices on **Zerodha Kite** before placing any CNC order.
