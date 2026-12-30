# Architecture v4.0.0

This public repository holds the Python NSE Jeff Sun tracker.

Repository: https://github.com/themantra108/jeff-sun-nse-system

**Sheet = fast view. GitHub = slow or heavy compute, and GitHub writes the results into the sheet.** The sheet does viewing and light formulas. It does not fetch external data.

```
GitHub Actions cron
        │  live poll 09:15–15:30 IST on trading days
        │  evening 16:45, Sunday 19:00
        ▼
Yahoo / NSE public data
        │
        ├─ Tracker sheet, written by the service account
        ├─ CSV archive on the unprotected data branch
        └─ Gmail SMTP alerts
```

| Layer | Owns |
|---|---|
| Google Sheet | Viewing, manual inputs, light formulas, journal, Focus list |
| GitHub Actions / Python | Evening scan, live delayed quotes, alerts, weekly email, backtests, and the sheet writes |
| `data` branch | Public CSV archive. The sheet does not import these files |
| Gmail | Alert emails only |

Apps Script is not used. The v3.7.5 project is backed up in Drive `99_Archive`. See [ARCHIVE.md](ARCHIVE.md).

Live quotes are labelled delayed. Evening candidates come from the Yahoo Nifty 500 scan.

The hidden `CSV Data` tab receives plain values from the engine: compute status at A2, scan candidates at A21, and market diary at Y2. `Compute_Status` stays hidden.

## Schedule

This repository is **public**, so GitHub Actions minutes are unlimited.

Repository: https://github.com/themantra108/jeff-sun-nse-system

## What was chosen

Live quotes poll **every 5 minutes** from 09:15 to 15:30 IST, Monday–Friday. The job skips NSE holidays and any start that lands outside the session. A poll that finds a successful live write in the last 4 minutes exits without fetching Yahoo again, so a delayed cron does not stack duplicate work.

That is denser than v3.8.0 (seven live slots) so a missed 09:46 or 15:10 start is covered by the next 5-minute tick. Entry rules still wait for 09:45.

## Tracker jobs outside the cash session

Only these tracker jobs run outside 09:15–15:30 IST:

- Evening scan at 16:45 IST on trading days
- Sunday review at 19:00 IST

Watchdog runs at 10:20 and 15:30 IST. The old 17:15 watchdog was removed.

Morning alert (09:50) and close check (15:10) stay inside the session.

Backtests run only when started by hand from Actions.
