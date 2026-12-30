# NSE swing tracker + Chartink logger

Public home for two jobs that now share this repository:

1. **Chartink scraper (Julia)** — unchanged 5-minute scrape of the Atlas dashboards into `chartink_data/`, with GitHub Pages at https://themantra108.github.io/Chatink-logger/
2. **NSE Jeff Sun tracker (Python, v3.9.0)** — evening Nifty 500 scan, live delayed quotes, Sheets writes, Gmail alerts, Sunday review, and backtests, brought over from the private `nse-jeff-sun-tracker` v3.8.0 engine.

The repo will be renamed later. Trading thresholds are unchanged from v3.8.0.

## Public-repo note

This repository is **public**. Do not commit:

- the Google service-account JSON key
- the Gmail app password
- Trade Journal rows, open positions, or P&L
- private AI-assistant conversation dumps

Those stay in GitHub Actions secrets or on the private Google Sheet. The v3.8.0 `sheet-snapshot/` folder, including Trade Journal and AI Messages files, was **not** copied here.

Chartink CSVs in `chartink_data/` are market-screen output already published by the scraper. They are not a trade journal.

## Language choice

| Part | Language | Why |
|---|---|---|
| Chartink scraper | Julia | Already working with ChromeDevToolsLite, DataFrames, and CSV. Rewriting it would risk the 5-minute data path and GitHub Pages. |
| Tracker engine, Sheets, Gmail, tests, backtest | Python | v3.8.0 is already Python (`yfinance`, `pandas`, `gspread`, `pytest`). Chartink CSVs are read in Python as an extra input. |

## Layout

```
scraper.jl, Project.toml, Manifest.toml   Julia Chartink scraper (paths unchanged)
chartink_data/Atlas_324, Atlas_Breadth    scraped Chartink CSVs (paths unchanged)
.github/workflows/scraper.yml, setup.yml  existing scraper workflows
python/nse_tracker/                       tracker jobs, including chartink.py
config/tracker.json                       thresholds, sheet ids, Chartink paths
docs/                                     changelog, audit, architecture, guide
archive/apps-script-v3.7.5/               archived Apps Script, reference only
colab/                                    earlier notebooks, reference only
SETUP.md                                  service account, both sheets, Gmail, secrets
```

## Sheets

- Tracker dashboard (viewing sheet): `config/tracker.json` → `sheets.tracker_id` = `1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0`
- Optional Chartink Dashboard: `sheets.chartink_dashboard_id` = `193191w6sO-7cSzaU6VYGMIcqJDSZirGdmkAA1I7fZj4`

Share **both** sheets with the service-account email as Editor. See [SETUP.md](SETUP.md).

## How Chartink data is used

The Julia scraper still writes `chartink_data/` every 5 minutes. Python jobs then read those CSVs:

- **Breadth / market conditions.** Atlas_Breadth and Atlas_324 market-condition tables (`% > 20/50/200-SMA`, 52-week NH/NL). Widget filenames drift, so the reader picks the freshest breadth-shaped table, not a hard-coded filename. Values go to tracker tab `Chartink_Breadth` and, if shared, the Chartink Dashboard sheet. This is Jeff’s situational-awareness read (`% of stocks above 20-MA`, NH/NL). It does **not** replace Yahoo Nifty 500 Market Diary numbers or any entry gate.
- **Candidate cross-check.** Latest Atlas_324 screen hits (named screens plus recent numbered widgets with at most 80 equity symbols) are compared with the Yahoo Stage 2 evening candidates. Result labels: `BOTH`, `YAHOO_ONLY`, `CHARTINK_ONLY`. Chartink-only names are listed and **not** promoted. Stage 2, ADR, liquidity, and extension filters stay as they were.

## Tracker schedule (IST)

Public GitHub Actions minutes are unlimited, so the live window polls more often than the private-repo v3.8.0 budget allowed.

| Job | When | Notes |
|---|---|---|
| Chartink scraper | every 5 minutes, 24/7 | existing workflow, unchanged |
| Live quotes | every 5 minutes, 09:15–15:30 IST, Mon–Fri | job skips weekends, NSE holidays, and times outside the session; overlapping polls skip if a write landed in the last 4 minutes |
| Morning alert | 09:50, cutoff 10:15 | Gmail brief of 9:45 verdicts |
| Close check | 15:10, cutoff 15:25 | silent when the journal is flat |
| Watchdog | 10:20 and 15:30 | marks missed writes; 17:15 run removed so tracker jobs stay inside the session except evening/Sunday |
| Evening scan | 16:45 | Nifty 500 scan + Chartink cross-check |
| Sunday review | 19:00 | Gmail weekend review |

No tracker live poll runs overnight. Evening scan and Sunday review are the only tracker jobs outside 09:15–15:30.

Live Yahoo quotes remain delayed. Confirm on Kite before any order.

## Install

Follow [SETUP.md](SETUP.md). Audit: [docs/AUDIT_jeff_sun_post.md](docs/AUDIT_jeff_sun_post.md). Proposed rule changes that were **not** applied: [docs/PROPOSED_RULE_CHANGES.md](docs/PROPOSED_RULE_CHANGES.md).
