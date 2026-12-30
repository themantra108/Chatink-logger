# Architecture v3.9.0

This public repository holds the Python NSE Jeff Sun tracker. Heavy analytics and backtests run on GitHub Actions.

Repository: https://github.com/themantra108/jeff-sun-nse-system

```
GitHub Actions cron
        │  live poll 09:15–15:30 IST on trading days
        │  evening 16:45, Sunday 19:00
        ▼
Yahoo / NSE public data
        │
        ├─ Tracker sheet (config sheets.tracker_id)
        ├─ Public CSV files in data/ for IMPORTDATA
        └─ Gmail SMTP alerts
```

| Layer | Owns |
|---|---|
| Google Sheet | Viewing, manual inputs, verdict formulas, journal, Focus list |
| GitHub Actions / Python | Evening scan, live delayed quotes, alerts, weekly email, backtests |
| Gmail | Alert emails only |

Apps Script is not used. The v3.7.5 project remains in `archive/apps-script-v3.7.5/`.

Live quotes are labelled delayed. Evening candidates come from the Yahoo Nifty 500 scan.
