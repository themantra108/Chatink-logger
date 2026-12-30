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
