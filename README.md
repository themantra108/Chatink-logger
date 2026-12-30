# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)

Repository: https://github.com/themantra108/jeff-sun-nse-system

Auto-merge is enabled for this repository.

Public home of the v4.0.0 long-only NSE cash (CNC) swing tracker based on [Jeff Sun's trading process](https://jfsrev.substack.com/p/my-trading-tools-process-routine). The viewing dashboard stays the Google Sheet. Python on GitHub Actions runs the evening Nifty 500 scan, the live window, Gmail alerts, the Sunday review, and on-demand backtests.

Trading thresholds are unchanged from v3.8.0.

## Public-repo note

This repository is **public**. Do not commit:

- the Google service-account JSON key
- the Gmail app password
- Trade Journal rows, open positions, or P&L
- private AI-assistant conversation dumps

Those stay in GitHub Actions secrets or on the private Google Sheet. Sheet snapshots were not copied here.

Public CSV files under `data/` contain market data and scan outputs only.

## Language

The stack is **Python-only** for now.

Julia would help a large in-memory parameter sweep. This backtest is not that job: the on-demand Nifty 500 run spends its time fetching Yahoo daily bars, then walks a small grid of already-tested Python rules. Porting that loop to Julia would duplicate the trading logic without beating the fetch cost, so the existing Python engine stays.

## Layout

```
python/nse_tracker/     live, evening, alerts, weekly review, backtest
config/tracker.json     thresholds and tracker sheet id
docs/                   changelog, audit, architecture, guide, backtest reports
archive/apps-script-v3.7.5/   archived Apps Script, reference only
SETUP.md                service account, tracker sheet share, Gmail, secrets
```

GitHub Pages is no longer used. The old Pages site only served the retired scraper dashboard.

## Sheet

Tracker dashboard: `config/tracker.json` → `sheets.tracker_id` = `1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0`

Share that sheet with the service-account email as Editor. See [SETUP.md](SETUP.md).

Candidates come only from the Yahoo / yfinance Nifty 500 scan, as in v3.8.0.

GitHub Actions publish UTF-8 CSV files on the unprotected `data` branch. The files sit at the branch root. The Google Sheet can read them with `IMPORTDATA`. Direct Sheets API writes stay in place. Each output is switched in `config/tracker.json` under `outputs` with `csv` and `sheet_api`. `main` keeps only `data/README.md`, which points at the branch.

| File | Raw URL | Sheet formula |
|---|---|---|
| Scan candidates | https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/scan_candidates.csv | `=IMPORTDATA("https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/scan_candidates.csv")` |
| Market diary | https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/market_diary.csv | `=IMPORTDATA("https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/market_diary.csv")` |
| Compute status | https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/compute_status.csv | `=IMPORTDATA("https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/compute_status.csv")` |
| Live quotes | https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/live_quotes.csv | `=IMPORTDATA("https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/live_quotes.csv")` |
| EOD cache | https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_cache.csv | `=IMPORTDATA("https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_cache.csv")` |

Google caches `IMPORTDATA` for roughly an hour, so these CSVs suit the evening scan and diary history. They are not a 5-minute live feed. Live quotes still go to the sheet through the Sheets API.

On a trading day, expect about 1 evening CSV commit, 0–2 watchdog commits, and up to about 76 live commits if quotes change on every 5-minute poll from 09:15 through 15:30 IST. A live poll whose quote values are unchanged does not commit. Those commits land on the `data` branch. Backtest CSVs are published to the same branch when a sweep is run.

## Schedule (IST)

| Job | When | Notes |
|---|---|---|
| Live quotes | every 5 minutes, 09:15–15:30, Mon–Fri | skips weekends, NSE holidays, and times outside the session; overlapping polls skip if a write landed in the last 4 minutes |
| Morning alert | 09:50, cutoff 10:15 | Gmail brief of 9:45 verdicts |
| Close check | 15:10, cutoff 15:25 | silent when the journal is flat |
| Watchdog | 10:20 and 15:30, and after a deploy or evening scan | sheet health on `Compute_Status`, and marks missed writes |
| Evening scan | 16:45, and on a push to `main` that changes `python/`, `config/`, or `evening.yml` | Nifty 500 scan, Market Diary, Scan Candidates. Before 15:45 IST on a trading day it uses the previous session's EOD bars |
| Sunday review | 19:00 | Gmail weekend review |
| Backtest | on demand | Nifty 500 sweep; reports land in `docs/backtests/` |

Evening scan and Sunday review are the only tracker jobs outside 09:15–15:30.

Live Yahoo quotes remain delayed. Confirm on Kite before any order.

## Install

Follow [SETUP.md](SETUP.md). Audit: [docs/AUDIT_jeff_sun_post.md](docs/AUDIT_jeff_sun_post.md). Proposed rule changes that were **not** applied: [docs/PROPOSED_RULE_CHANGES.md](docs/PROPOSED_RULE_CHANGES.md).
