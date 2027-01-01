# ADR-0003: v5 10-Tab Lean Google Sheet pushed via API

- **Status:** Accepted
- **Date:** 2026-12-31

## Context
Legacy `GOOGLEFINANCE` / `IMPORTDATA` formulas were slow, rate-limited, and lacked NSE Bhavcopy/M30 ORH/ATR%/RVOL metrics. The v4 16-tab workbook accumulated duplicate queues and stale trailing columns.

## Decision
Consolidate to the **v5 10-tab lean Sheet** (`config/sheet_schema.json`, sole default across `JeffSunNSE.jl`): 6 visible (`TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal`, `Rules & Guide`) and 4 hidden (`Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI`). Push plain values over Google Sheets API v4 (RS256 JWT + bounded retry) from deep split modules `sheets_api.jl` (transport/auth/safety) and `sheets_sync.jl` (v5 layout builders).

## Consequences
- Zero external fetch formulas, zero `#REF!`, `57/57 System_CI PASSING`, instant mobile load.
- Clear seam between HTTP transport and spreadsheet layout.
