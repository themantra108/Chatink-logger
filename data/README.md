# CSV outputs

The public CSV files are published on the unprotected `data` branch, not on `main`.

Raw URLs:

- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/scan_candidates.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/market_diary.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/compute_status.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/live_quotes.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_cache.csv

Jobs write the files locally under `data/` during a run, then publish them to that branch. These files contain market data and scan outputs only.
