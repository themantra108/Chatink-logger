# Market-data CSVs

This orphan branch holds the public market-data artifacts written by GitHub Actions.
`main` is protected, so automated jobs publish here instead.

Raw URL pattern:

https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/<file>

Notes:
- `eod_bars.csv.gz` holds compressed historical bars (gzip -9, ~3 MB vs ~13 MB uncompressed).
- `india_universe.csv` is the single canonical All-India NSE+BSE equity master (restored by `evening.yml` / `live.yml`).
- Files contain market data and scan outputs only. Journal, positions, P&L, capital, and risk values are never written here.
