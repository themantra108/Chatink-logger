# Architecture (`JeffSunNSE.jl v4.1.0`)

**Core principle:** *Zero-token deterministic compute in pure Julia 1.13 + GitHub Actions (₹0/month). Single source of truth in `config/jeff_original_guide.json`. Private Google Sheet synced automatically via RS256 JWT + HTTP.jl + JSON.jl (never touches `Trade Journal` or `AI Messages`). Manual CNC execution on Zerodha Kite.*

```text
GitHub Actions (SHA-pinned, Julia depot cached, near-zero token usage)
  ├── ci.yml          → Julia 1.13 tests, 50/50 rule coverage, CLI + Sheet dry-run checks, hygiene gate
  ├── guide-watch.yml → Sunday 19:00 IST: public Substack/RSS/X/media diff → Pkg.test() + demo → draft PR
  ├── evening.yml     → 16:45 IST Mon–Fri: concurrent Yahoo batch (N=500) + 13-screener suite
  │                     + confluence ranking + 4-bucket watchlists + anti-chase flags
  │                     → Google Sheets API sync (`Config_Export`, `Scan Candidates`, `Market Diary`,
  │                       `EOD_Cache`, `CSV Data`, `Compute_Status`, `Dashboard & Sizing`, `TODAY`,
  │                       `Jeff Sun Guide` Col H) + sanitized CSVs pushed to `data` branch
  ├── live.yml        → Every 5m (09:15–15:30 IST): dual windows — 09:45 entry (M30 ORH / LoD% / RVOL)
  │                     & 15:05 exit (Day-0 50% cut, Day-3 trim + BE, 10/20-DMA close breach)
  │                     → Google Sheets API sync (`Live Auto-Scanner`, `Compute_Status`, `TODAY`)
  ├── backtest.yml    → On-demand multi-threaded Nifty 500 sweep → CSV/MD artifacts
  └── release.yml     → Tag-triggered git-cliff release

Private Google Sheet (thin viewing cockpit — 0 GOOGLEFINANCE / 0 IMPORT*)
  ├── Auto-synced tabs  (updated by pure-Julia RS256 JWT client; requires GCP_SERVICE_ACCOUNT + TRACKER_SHEET_ID)
  ├── Focus & Watchlist (manual VCP/linear chart gate, earnings date, gap resistance flag)
  └── Trade Journal / AI Messages (HARD-PROTECTED — never written by automation, never committed)

Public `data` branch (web cockpit feed — strictly header-checked safe CSVs)
  └── scan_candidates, market_diary, compute_status, screener_suite,
      confluence_candidates, watchlist_buckets, themes_rs, eod_cache

Zerodha Kite (manual execution, Cash CNC Long-Only)
```

## Design Choices
1. **100% Julia 1.13 ecosystem:** One fast, strongly typed, concurrent codebase (`HTTP`, `JSON`, `YAML` + stdlibs `Base64`, `Dates`, `Printf`, `Random`, `SHA`, `Statistics`, `Test`) — zero Python, zero `gspread`, zero deprecated packages.
2. **RS256 JWT without heavy crypto deps:** `julia/src/sheets_sync.jl` signs Google OAuth2 JWTs using stdlib `Base64` + system `openssl dgst -sha256 -sign` with a `0600` temp file unconditionally deleted in `finally`.
3. **Single source of truth:** `config/jeff_original_guide.json` drives CLI, workflows, and is mirrored verbatim into `Config_Export` on every evening run.
4. **Hard write-protection & privacy:** `_assert_sheet_write_safe` refuses any API write to `Trade Journal` or `AI Messages`; `exports.jl` rejects forbidden header tokens (`journal`, `pnl`, `position`, `capital`, `risk`, `password`, `secret`, `token`, `credential`, `service_account`).
5. **Required GitHub Secrets (for live Sheet sync):**
   - `GCP_SERVICE_ACCOUNT` *(already configured)* — service-account JSON key with Editor access to the private tracker Sheet.
   - `TRACKER_SHEET_ID` *(add in repo Settings → Secrets → Actions)* — private Google Sheet ID (kept out of the public repo). When unset, workflows skip Sheet writes cleanly while still publishing artifacts and the `data` branch.
6. **Self-evolving, regression-gated updates:** `guide-watch.yml` runs `Pkg.test()` + `guide_coverage.jl` + `nse_tracker.jl demo` before auto-opening a draft PR labeled `guide-watch`. If any regression gate fails, it opens an alert Issue instead.

Retired pre-Julia artifacts (Apps Script, Colab notebooks, Chartink scraper) remain archived in Google Drive `99_Archive`. See [ARCHIVE.md](ARCHIVE.md).
