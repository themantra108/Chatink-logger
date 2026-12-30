# Jeff Sun NSE System

![CI](https://github.com/themantra108/jeff-sun-nse-system/actions/workflows/ci.yml/badge.svg)

Repository: https://github.com/themantra108/jeff-sun-nse-system

Auto-merge is enabled for this repository.

Public home of the v3.9.0 long-only NSE cash (CNC) swing tracker based on [Jeff Sun's trading process](https://jfsrev.substack.com/p/my-trading-tools-process-routine). The viewing dashboard stays the Google Sheet. Python on GitHub Actions runs the evening Nifty 500 scan, the live window, Gmail alerts, the Sunday review, and on-demand backtests.

Trading thresholds are unchanged from v3.8.0.

## Public-repo note

This repository is **public**. Do not commit:

- the Google service-account JSON key
- the Gmail app password
- Trade Journal rows, open positions, or P&L
- private AI-assistant conversation dumps

Those stay in GitHub Actions secrets or on the private Google Sheet. Sheet snapshots were not copied here.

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

## Schedule (IST)

| Job | When | Notes |
|---|---|---|
| Live quotes | every 5 minutes, 09:15–15:30, Mon–Fri | skips weekends, NSE holidays, and times outside the session; overlapping polls skip if a write landed in the last 4 minutes |
| Morning alert | 09:50, cutoff 10:15 | Gmail brief of 9:45 verdicts |
| Close check | 15:10, cutoff 15:25 | silent when the journal is flat |
| Watchdog | 10:20 and 15:30 | marks missed writes |
| Evening scan | 16:45 | Nifty 500 scan, Market Diary, Scan Candidates |
| Sunday review | 19:00 | Gmail weekend review |
| Backtest | on demand | Nifty 500 sweep; reports land in `docs/backtests/` |

Evening scan and Sunday review are the only tracker jobs outside 09:15–15:30.

Live Yahoo quotes remain delayed. Confirm on Kite before any order.

## Install

Follow [SETUP.md](SETUP.md). Audit: [docs/AUDIT_jeff_sun_post.md](docs/AUDIT_jeff_sun_post.md). Proposed rule changes that were **not** applied: [docs/PROPOSED_RULE_CHANGES.md](docs/PROPOSED_RULE_CHANGES.md).
