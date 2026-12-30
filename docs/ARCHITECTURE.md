# Architecture v3.9.0

This public repository now holds both the Julia Chartink scraper and the Python NSE tracker.

```
Chartink dashboards
        │  Julia scraper.jl every 5 minutes
        ▼
chartink_data/  ──► GitHub Pages (existing)
        │
        │  Python chartink.py (read-only)
        ▼
GitHub Actions cron
        │  live poll 09:15–15:30 IST on trading days
        │  evening 16:45, Sunday 19:00
        ▼
Yahoo / NSE public data
        │
        ├─ Tracker sheet (config sheets.tracker_id)
        ├─ Optional Chartink Dashboard (config sheets.chartink_dashboard_id)
        └─ Gmail SMTP alerts
```

| Layer | Owns |
|---|---|
| Julia scraper | Chartink login-less dashboard scrape, CSV history, Pages data |
| Google Sheet | Viewing, manual inputs, verdict formulas, journal, Focus list |
| GitHub Actions / Python | Evening scan, live delayed quotes, Chartink breadth/cross-check, alerts, weekly email, backtests |
| Gmail | Alert emails only |

Apps Script is not used. The v3.7.5 project remains in `archive/apps-script-v3.7.5/`.

Live quotes are labelled delayed. Chartink CSVs are whatever the scraper last committed.
