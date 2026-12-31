# Architecture (`JeffSunNSE.jl v5.0.1`)

**Core principle:** *Zero-token deterministic compute in pure Julia 1.13 + GitHub Actions (₹0/month). Single source of truth in `config/jeff_original_guide.json` and `config/sheet_schema.json`. Private 10-tab Google Sheet synced automatically via RS256 JWT + HTTP.jl + JSON.jl (never overwrites `Trade Journal` or manual `Focus & Watchlist` entries). Manual CNC execution on Zerodha Kite.*

```text
GitHub Actions (SHA-pinned, Julia 1.13 depot cached, near-zero token usage)
  ├── ci.yml                → Unit + Aqua.jl + JET.jl tests, 51/51 rule coverage, audit report,
  │                           migrate_sheet_v5.jl --dry-run, CLI smoke checks, hygiene & archive-reference gates
  ├── evening.yml           → 18:15 IST Mon–Fri (post-NSE UDiFF Bhavcopy publication):
  │                           All-India NSE+BSE universe sync → Stage-1 Bhavcopy funnel → incremental Yahoo fetch
  │                           → Screener.in industry/fundamentals backfill (prioritizing Focus/EP/Stalk/scanner)
  │                           → 13-screener suite + confluence + >=5-stock non-Pharma Top 5 Themes
  │                           → Google Sheets v5 sync (`Scan Candidates`, `Market Diary` USER_ENTERED dates,
  │                             `Settings`, `Compute_Status`, `Watchlist_Feed`, `TODAY!A47:G52`, `Rules & Guide`)
  │                           + blank-only `Focus & Watchlist` industry backfill
  │                           + sanitized public CSVs & fundamentals cache pushed to `data` branch
  ├── live.yml              → Decision windows only: 09:20–10:15 IST (`09:45 M30 ORH` entry)
  │                           & 15:00–15:25 IST (`15:05` closing-window exit check)
  │                           → Google Sheets v5 sync (`Watchlist_Feed`, atomic `Scan Candidates!A71:N96`
  │                             with Col B Cat/Industry, `TODAY!A32:O46` 15-col Queue, `TODAY!D25`/`Settings!B66` Nifty Gap)
  ├── guide-watch.yml       → Sunday 19:00 IST: public Substack/RSS/X/media diff → Pkg.test() + demo → draft PR
  ├── migrate-sheet-v5.yml  → On-demand workflow_dispatch (`dry-run` / `apply`) for 10-tab v5 consolidation
  └── backtest.yml          → On-demand multi-threaded sweep → CSV/MD artifacts

Private Master Google Sheet (v5.0.1 — 10-tab lean layout, zero #REF!)
  Visible (6):
    1. TODAY               — Single unified 15-row 9:45 Queue (A32:O46), Top 5 Themes (A47:G52),
                             Nifty Up-Day Streak (B24), Nifty Gap (D25), 15:05 exit cues
    2. Focus & Watchlist   — Manual chart gate, earnings date, gap resistance (blank Industry Col M auto-filled)
    3. Scan Candidates     — Confluence-ranked EOD table, Top themes (P6:Y65), atomic Section C (A71:N96)
    4. Market Diary        — Breadth log (A:K; Col A USER_ENTERED serial, Col I n/N coverage, Col K streak)
    5. Trade Journal       — HARD-PROTECTED (never written by automation, never committed)
    6. Rules & Guide       — Consolidated trading rules, macro events & canonical guide reference (L:R)
  Hidden (4):
    7. Settings            — Regime sizing, Nifty gap mirror (B66), Config_Export mirror (A76:F)
    8. Watchlist_Feed      — 4-bucket watchlists (A:H, clean tickers) + live scanner feed (J:W)
    9. Compute_Status      — Evening/live health, provider telemetry & Bhavcopy cross-check logs
   10. System_CI           — Live automated Sheet contract checks (57/57 passing, zero #REF!)

Public `data` branch (web cockpit feed — strictly header-checked safe CSVs)
  └── scan_candidates, market_diary, compute_status, screener_suite, confluence_candidates,
      watchlist_buckets, themes_rs, eod_cache, india_universe, ipo_stalk, fundamentals_cache

Zerodha Kite (manual execution, Cash CNC Long-Only)
```

## Design Choices
1. **100% Julia 1.13 ecosystem:** One fast, strongly typed, concurrent codebase (`HTTP`, `JSON`, `PrecompileTools`, `YAML` + stdlibs `Base64`, `Dates`, `Printf`, `Random`, `SHA`, `Statistics`, `Test`) — zero Python, zero `gspread`, zero deprecated packages.
2. **All-India NSE + BSE funnel:** `universe_sync.jl` deduplicates official NSE `EQUITY_L.csv` (`.NS`) and BSE active equities (`.BO`) by ISIN, tags IPOs `<= 180d`, retires delistings, and uses single-file UDiFF Bhavcopy turnover/price to drop illiquid micro-caps before incremental Yahoo fetching.
3. **Fail-soft enrichment & exclusion:** `providers.jl` queries Screener.in public company pages (prioritizing Focus/EP/Stalk/scanner symbols) to populate missing sector/industry, Market Cap, P/E, ROCE/ROE, Sales/EPS YoY%, and Promoter%/free float, enforcing strict Healthcare/Pharma/Biotech exclusion on both Watchlist buckets and Top 5 Themes (`>= 5` stocks).
4. **Zero-`#REF!` v5 consolidation:** `julia/tools/migrate_sheet_v5.jl` renames `Dashboard & Sizing` → `Settings`, `System CI & Releases` → `System_CI`, `Rules & Screens` → `Rules & Guide`, `Watchlist_Buckets` → `Watchlist_Feed`, migrates formulas from `Live Auto-Scanner`, `Config_Export`, and `Jeff Sun Guide` before deleting retired tabs (`945 AM Execution`, `EOD_Cache`, `CSV Data`, `Live Auto-Scanner`, `Config_Export`, `Jeff Sun Guide`), and applies uniform header/frozen-row formatting via `spreadsheets:batchUpdate`.
5. **Hard write-protection & privacy:** `_assert_sheet_write_safe` refuses any API write to `Trade Journal` or `AI Messages`; `exports.jl` rejects forbidden header tokens; `Focus & Watchlist` backfill strictly touches only blank `Industry (NSE)` cells in Column M.
6. **Required GitHub Secrets:** `GCP_SERVICE_ACCOUNT` and `TRACKER_SHEET_ID` (never committed to git).

## Repository Docs Layout
- Core docs in `docs/`: `ARCHITECTURE.md`, `RULES.md`, `SETUP.md`, `CALENDAR.md`, `CHANGELOG.md`
- Guide & audit docs in `docs/guide/`: `JEFF_GUIDE_AUDIT.md`, `JEFF_SUN_GUIDE.md`, `AUDIT_jeff_sun_post.md`, `GUIDE_IMAGES_AND_COMMENTARY.md`, `GUIDE_TOOLS_AND_COMMENTARY.md`, `PROPOSED_RULE_CHANGES.md`, `jeff_guide_rules.yaml`, `jeff_sun_guide.csv`, `guide_watch_state.json`
- Backtests in `docs/backtests/`; retired pre-Julia Drive pointer in [archive/ARCHIVE.md](archive/ARCHIVE.md).
