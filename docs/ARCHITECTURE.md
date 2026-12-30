# Architecture (`JeffSunNSE.jl v4.1.0`)

**Core principle:** *Simplify the stack. Put all compute and governance in version-controlled Julia + GitHub. Keep the Google Sheet as a thin private cockpit. Execute manually on Zerodha Kite.*

```text
GitHub Actions (SHA-pinned, least-privilege)
  ├── ci.yml          → Julia 1.13 tests, 43/43 rule coverage, CLI smoke checks, hygiene gate
  ├── guide-watch.yml → Sunday 19:00 IST: public Substack RSS + guide HTML + X links → GitHub Issue on changes
  ├── evening.yml     → 16:45 IST Mon–Fri: Nifty 500 scan + 11-screener suite → CSV artifacts
  ├── live.yml        → Every 5m (09:15–15:30 IST): M30 ORH + delayed quotes
  ├── backtest.yml    → On-demand multi-threaded Nifty 500 sweep → CSV/MD artifacts
  └── release.yml     → Tag-triggered git-cliff release

Private Google Sheet (thin view only — no external fetch formulas, no heavy math)
  ├── Focus & Watchlist (manual VCP/linear chart gate, earnings check, gap resistance flag)
  └── Trade Journal     (private fills, positions, P&L — NEVER committed to git)

Zerodha Kite (manual execution, Cash CNC Long-Only)
```

## Design Choices
1. **Julia-only engine:** One fast, strongly typed, multi-threaded codebase (`HTTP`, `JSON`, `YAML` + stdlibs `Dates`, `Printf`, `Random`, `SHA`, `Statistics`, `Test`).
2. **Governance over silent drift:** `guide-watch.yml` opens an Issue labeled `guide-watch` when Jeff Sun publishes new posts or X links — live thresholds never mutate automatically.
3. **Supply-chain hygiene:** Every GitHub Action is commit-SHA pinned, Dependabot tracks `github-actions` and `julia`, and the CI `hygiene` job rejects `.py` files, deprecated package refs, invalid JSON, and secret patterns.
4. **Public-repo privacy:** `julia/src/exports.jl` rejects forbidden header tokens (`journal`, `pnl`, `position`, `capital`, `risk`, `password`, `secret`, `token`, `credential`, `service_account`).

Retired pre-Julia artifacts (Apps Script, Colab notebooks, Chartink scraper) remain archived in Google Drive `99_Archive`. See [ARCHIVE.md](ARCHIVE.md).
