# Architecture (`JeffSunNSE.jl v5.3.0`)

**Core principle:** *Zero-token deterministic compute in pure Julia 1.13 + GitHub Actions (₹0/month). Single source of truth in `config/jeff_original_guide.json` and `config/sheet_schema.json`. Private 10-tab Google Sheet synced automatically via RS256 JWT + HTTP.jl + JSON.jl (never overwrites `Trade Journal` or manual `Focus & Watchlist` entries). Manual CNC execution on Zerodha Kite.*

```text
GitHub Actions (SHA-pinned, portable JULIA_CPU_TARGET, split `julia-1.13-ci` / `julia-1.13-runtime` caches)
  ├── ci.yml                → Unit + Aqua.jl + JET.jl tests, single-process 55/55 rule coverage +
  │                           audit + 10 CLI smoke checks, hygiene & archive-reference gates
  ├── evening.yml           → 18:15 IST Mon–Fri (post-NSE UDiFF Bhavcopy publication):
  │                           Restore canonical `india_universe.csv` & `fundamentals_cache.csv` from `data`
  │                           → All-India NSE+BSE universe sync → Stage-1 Bhavcopy funnel → incremental Yahoo fetch
  │                           → Screener.in industry/fundamentals backfill (prioritizing Focus/EP/Stalk/scanner)
  │                           + fail-soft Chartink `Atlas 10x`-style Stage-2/₹5Cr cross-check (`--chartink`)
  │                           → 15-screener suite + confluence + >=5-stock non-Pharma Top 5 Themes (+ `>5x` ATR caution)
  │                           → Google Sheets v5 sync (`Scan Candidates` incl. passive `AD5:AG`, `Market Diary` USER_ENTERED dates,
  │                             `Settings`, `Compute_Status`, `Watchlist_Feed`, `TODAY!A47:G52`, `Rules & Guide`)
  │                           + blank-only `Focus & Watchlist` industry backfill
  │                           + sanitized public CSVs & gzip -9 `eod_bars.csv.gz` pushed to `data` branch
  ├── live.yml              → Decision windows only: 09:20–10:15 IST (`09:45 M30 ORH` entry, NSE 6-tier ticks)
  │                           & 15:00–15:25 IST (`15:05` pre-CAS 2.0 closing-window exit check)
  │                           → Reads REAL manual `Focus & Watchlist` trade inputs (+ `Trade Journal` OPEN rows at 15:05)
  │                           → Dedup-checks & appends every fired signal (`GO`/`EXIT` + `Shadow_v6` tag) to `Signal_Log`
  │                           → Google Sheets v5 sync (`Watchlist_Feed`, atomic `Scan Candidates!A71:N96`
  │                             with Col B Cat/Industry, `TODAY!A32:O46` 15-col Queue, `TODAY!D25`/`Settings!B66` Nifty Gap)
  │                           + delta-only `ntfy.sh` push alerts (silent when `NTFY_TOPIC` unset)
  ├── guide-watch.yml       → Sunday 19:00 IST: public Substack/RSS/X/media diff + RULE_DISCOVERY_DIFF.md
  │                           → Pkg.test() + demo → draft PR + optional `weekly-review` (`Trade Journal` + `Signal_Log` slippage)
  └── research-lab.yml      → Sunday 18:30 IST (fast 15mo) + `workflow_dispatch` `run_10y` (2016–2026)
                              → draft PR for `duckdb_walkforward_latest.{md,csv}` + optional Drive HTML cockpit sync

Private Master Google Sheet (v5.3.0 — 10-tab lean layout + auto-created `Signal_Log`, zero #REF!)
  Visible (6):
    1. TODAY               — Single unified 15-row 9:45 Queue (A32:O46), Top 5 Themes (A47:G52, w/ >5x ATR warn),
                             Nifty Up-Day Streak (B24), Nifty Gap (D25), 15:05 exit cues
    2. Focus & Watchlist   — Manual trade inputs READ by `live.yml` (Chart Gate, Earnings date, Gap Y/N; blank Industry Col M auto-filled)
    3. Scan Candidates     — Confluence-ranked EOD table (w/ [ID], [PEG], [SECT>5x] tags), Top themes (P6:Y65),
                             Flags (Z6:AC), passive telemetry (AD5:AG: IBD_RS_99, LoD_ATR, VARS_D21, VARS_D50),
                             atomic Section C (A71:N96)
    4. Market Diary        — Breadth log (A:K; Col A USER_ENTERED serial, Col I n/N coverage, Col K streak)
    5. Trade Journal       — HARD-PROTECTED (never written by automation, never committed; read-only for 15:05 & weekly-review)
    6. Rules & Guide       — Consolidated trading rules, macro events & canonical guide reference (L:R)
  Hidden / Archive (5):
    7. Settings            — Regime sizing, Nifty gap mirror (B66), Config_Export mirror (A76:F)
    8. Watchlist_Feed      — 4-bucket watchlists (A:H, clean tickers + [SECT>5x]) + live scanner feed (J:W)
    9. Compute_Status      — Evening/live health, provider telemetry & Bhavcopy/Chartink/Screener cross-check logs
   10. System_CI           — Live automated Sheet contract checks (57/57 passing, zero #REF!)
   11. Signal_Log          — Auto-created append-only fired-signal archive (`A1:Q`; dedup + `Trigger_ORH` slippage feedback + `Shadow_v6` + `WEEKLY_REVIEW`)

Public `data` branch (web cockpit feed — strictly header-checked safe artifacts, ~3.5 MB)
  └── scan_candidates, market_diary, compute_status, screener_suite, confluence_candidates,
      watchlist_buckets, themes_rs, eod_cache, india_universe (canonical), ipo_stalk,
      fundamentals_cache, eod_bars.csv.gz (gzip -9 refreshed daily)

Zerodha Kite (manual execution, Cash CNC Long-Only, pre-CAS 2.0 15:05–15:25 IST)
```

## Design Choices
1. **100% Julia 1.13 ecosystem:** One fast, strongly typed, concurrent codebase (`HTTP`, `JSON`, `PrecompileTools`, `YAML` + stdlibs `Base64`, `Dates`, `Printf`, `Random`, `SHA`, `Statistics`, `Test`) — zero Python, zero `gspread`, zero deprecated packages. Bounded retry (`_http_with_retry`, max 2 retries on `429`/`5xx`/network) hardens Sheets & Drive API calls.
2. **All-India NSE + BSE funnel:** `universe_sync.jl` deduplicates official NSE `EQUITY_L.csv` (`.NS`) and BSE active equities (`.BO`) by ISIN, tags IPOs `<= 180d`, retires delistings, and uses single-file UDiFF Bhavcopy turnover/price to drop illiquid micro-caps before incremental Yahoo fetching. Canonical `india_universe.csv` lives solely on the `data` branch.
3. **Fail-soft enrichment & exclusion:** `providers.jl` queries Screener.in public company pages (prioritizing Focus/EP/Stalk/scanner symbols) to populate missing sector/industry, Market Cap, P/E, ROCE/ROE, Sales/EPS YoY%, and Promoter%/free float, enforcing strict Healthcare/Pharma/Biotech exclusion on both Watchlist buckets and Top 5 Themes (`>= 5` stocks).
4. **Zero-`#REF!` v5 consolidation:** Completed on-live Sheet via the now-archived [docs/archive/migrate_sheet_v5.jl](archive/migrate_sheet_v5.jl).
5. **Hard write-protection & privacy:** `_assert_sheet_write_safe` refuses any API write to `Trade Journal` or `AI Messages`; `exports.jl` rejects forbidden header tokens; `Focus & Watchlist` backfill strictly touches only blank `Industry (NSE)` cells in Column M; `weekly-review` never commits or uploads private journal rows to git/artifacts.
6. **GitHub Secrets:** Required `GCP_SERVICE_ACCOUNT` and `TRACKER_SHEET_ID`; optional `NTFY_TOPIC` (delta-only `ntfy.sh` push alerts), `DRIVE_HUB_FOLDER_ID`, and `DRIVE_REVIEWS_FOLDER_ID` (Drive v3 auto-sync; skips silently when unset).

## Repository Docs Layout
- Core docs in `docs/`: `ARCHITECTURE.md`, [`HEMANT_GUIDELINES.md`](HEMANT_GUIDELINES.md), [`ROADMAP.md`](ROADMAP.md), `RULES.md`, `SETUP.md`, `CALENDAR.md`, `CHANGELOG.md`
- Guide & audit docs in `docs/guide/`: `JEFF_GUIDE_AUDIT.md`, [`RULE_DISCOVERY_DIFF.md`](guide/RULE_DISCOVERY_DIFF.md), `JEFF_SUN_GUIDE.md`, `AUDIT_jeff_sun_post.md`, `GUIDE_IMAGES_AND_COMMENTARY.md`, `GUIDE_TOOLS_AND_COMMENTARY.md`, `PROPOSED_RULE_CHANGES.md`, `jeff_guide_rules.yaml`, `jeff_sun_guide.csv`, `guide_watch_state.json`
- Backtests in `docs/backtests/`: [`duckdb_walkforward_10y.{md,csv}`](backtests/duckdb_walkforward_10y.md) & [`duckdb_walkforward_latest.{md,csv}`](backtests/duckdb_walkforward_latest.md); retired migration script & pre-Julia Drive pointer in `docs/archive/`.
