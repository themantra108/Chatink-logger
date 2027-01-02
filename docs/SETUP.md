# Setup — Julia 1.13 + GitHub Actions (`v5.3.0`)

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
| `julia --project=julia julia/bin/nse_tracker.jl info` | Show active `v5.3.0` Jeff original thresholds (`--legacy` for `tracker.json`) |
| `julia --project=julia julia/bin/nse_tracker.jl screens --limit 500 --out-dir julia/out` | Run **15-screener suite** & export CSV |
| `julia --project=julia julia/bin/nse_tracker.jl evening --all-india --out-dir julia/out` | Run All-India NSE+BSE breadth, industry RS, Stage 2, passive telemetry & `eod_bars.csv` |
| `julia --project=julia julia/bin/nse_tracker.jl movers --limit 500` | Weekly Strongest Movers (`1W/1M/3M/6M`) |
| `julia --project=julia julia/bin/nse_tracker.jl live --force` | Delayed Yahoo live scanner (confirm on Kite before orders) |
| `julia --project=julia julia/bin/nse_tracker.jl weekly-review` | Read-only Sunday `Trade Journal` feedback loop (`ntfy.sh` + optional private Drive checklist) |
| `julia --project=julia julia/bin/nse_tracker.jl drive-upload --file PATH --folder-env DRIVE_HUB_FOLDER_ID` | Pure-Julia Google Drive v3 upload/overwrite (skips cleanly when secrets unset) |
| `julia --project=julia julia/bin/nse_tracker.jl lod <SYM> <ENTRY> <LOD> <ATR>` | LoD %, NSE 6-tier rounded 3-stop ladder, sizing, Kite CNC order string |
| `julia --project=julia julia/bin/nse_tracker.jl reentry <ENTRY> <LOD> --prior-loss-r 0.67` | Re-entry sizing capped within `-1.0R` combined loss |
| `julia --project=julia julia/bin/nse_tracker.jl events --days 45` | Upcoming NSE & global market structure dates |
| `julia --project=julia julia/bin/nse_tracker.jl scale-out <SMA50> <ATR>` | `4× / 6× / 8× / 10×` ATR profit-scaling ladder |
| `julia --project=julia julia/bin/nse_tracker.jl risk-math` | Expectancy, losing-streak table, 1,000-sim Monte Carlo |
| `julia --project=julia julia/bin/nse_tracker.jl sizing-table` | ₹55K capital-by-ADR% reference table |
| `julia --project=julia julia/bin/nse_tracker.jl routine` | Up-Day / Down-Day post-market checklist & Focus gates |
| `julia --project=julia julia/bin/nse_tracker.jl watch-guide` | Check Jeff's public Substack guide, RSS & referenced X links |
| `julia --project=julia -t auto julia/bin/nse_tracker.jl backtest --limit 500` | Multi-threaded Nifty 500 backtest sweep |

## 3. GitHub Actions & Secrets

Required for live Google Sheets sync: **`TRACKER_SHEET_ID`** and **`GCP_SERVICE_ACCOUNT`** (when unset, workflows skip Sheet writes cleanly while still publishing artifacts and the `data` branch).

Optional secrets (all skip silently when unset):
- **`NTFY_TOPIC`** — free private `ntfy.sh` mobile push topic (delta-only `GO` / exit alerts in `live.yml` + Sunday `weekly-review` summary).
- **`DRIVE_HUB_FOLDER_ID`** — Google Drive folder ID for `HEMANT_GUIDELINES_v5.3.md` auto-sync (`drive-docs-sync.yml`). Share the folder as **Editor** with your GCP service account's `client_email` (`...@...iam.gserviceaccount.com`).
- **`DRIVE_REVIEWS_FOLDER_ID`** — Google Drive folder ID for `jeff_sun_visual_cockpit.html` (`research-lab.yml`) and private `Weekend_Review_Checklist_YYYY-MM-DD.md` (`guide-watch.yml`). Share the folder as **Editor** with your GCP service account's `client_email`.

| Workflow | Schedule (IST) | Output |
|---|---|---|
| `ci.yml` | push, PR, daily `00:00` | Tests (`460+` incl. `Aqua.jl` + `JET.jl`), `55/55` rules, single-process CLI smoke, `hygiene`, `archive-reference` |
| `guide-watch.yml` | **Sunday `19:00`** + manual | Substack/RSS/X diff + `RULE_DISCOVERY_DIFF.md` → draft PR; optional Sunday `weekly-review` (`ntfy.sh` + Drive) |
| `evening.yml` | Mon–Fri **`18:15`** + manual | Post-Bhavcopy All-India NSE+BSE scan, v5 Sheet sync (incl. `AD5:AG`), `data`-branch CSVs + daily `eod_bars.csv.gz` |
| `live.yml` | Mon–Fri **`09:20–10:15` & `15:00–15:25`** + manual | Dual live windows (`09:45` ORH entry & `15:05` pre-CAS 2.0 exit cues), v5 Sheet sync & delta-only `ntfy.sh` alerts |
| `research-lab.yml` | **Sunday `18:30`** + manual (`run_10y`) | Weekly DuckDB walk-forward draft PR + optional Drive HTML cockpit sync (`run_10y` caches `eod_bars_10y.csv.gz`) |
| `drive-docs-sync.yml` | `main` push touching `docs/HEMANT_GUIDELINES.md` | Optional sync of `HEMANT_GUIDELINES_v5.3.md` to `DRIVE_HUB_FOLDER_ID` |

### Optional Mobile Push Alerts (`ntfy.sh` — ₹0/month)
1. Install the free **ntfy** Android app (Play Store / F-Droid).
2. Subscribe to a private, random topic name (keep it secret).
3. Add **`NTFY_TOPIC`** as a GitHub Actions secret — `live.yml` sends delta-only `GO` / exit alerts once per IST day and `guide-watch.yml` sends the Sunday aggregate `weekly-review` summary.

### Exact-Time Triggers (Bypassing GitHub Cron Delay — ₹0/month)
GitHub's free `schedule:` cron can lag several hours on shared runners, whereas API `workflow_dispatch` starts immediately (~1 min Live, ~3 min Evening). Keep GitHub crons as fallback and fire these 3 webhooks Mon–Fri from free **cron-job.org** (no code) or a **Cloudflare Worker Cron Trigger**:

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

*(Expected HTTP status: `204 No Content`. Optional Cloudflare Worker: bind `env.GH_PAT` as a Worker Secret, add those 3 UTC crons in `wrangler.toml`, and `fetch()` the matching endpoint inside `async scheduled(event, env)`.)*

## 4. Private Google Sheet (10-Tab Lean Cockpit)

See [docs/ROADMAP.md](ROADMAP.md) (`v5.4 → v6.0 → v6.5`) and [docs/HEMANT_GUIDELINES.md](HEMANT_GUIDELINES.md). Keep the Google Sheet strictly private for:
- Manual `Focus & Watchlist` fields (VCP/linear chart gate, earnings verification date, gap resistance `Y/N`)
- Protected `Trade Journal` (never written by automation, never exported to git; read-only in-memory rows for `15:05_EXIT` & Sunday `weekly-review`)

Always confirm live prices on **Zerodha Kite** before placing any CNC order.
