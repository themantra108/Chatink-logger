# v4.0.0 setup — Python on GitHub Actions

Repository: https://github.com/themantra108/jeff-sun-nse-system

Apps Script is not used. The old project is archived at `archive/apps-script-v3.7.5/` for reference. If old Apps Script triggers are still installed on the tracker sheet, remove them: Extensions → Apps Script → Triggers → delete every trigger.

The tracker sheet stays the viewing dashboard. **Sheet = fast view. GitHub = slow or heavy compute, and GitHub writes the results into the sheet.** The sheet does not fetch external data. Python jobs read and write it with a Google service account and send Gmail through SMTP. The same jobs also publish public CSV files to the unprotected `data` branch as an archive. Secrets stay in GitHub Actions secrets. This repository is public: never paste a key, app password, Trade Journal, positions, P&L, capital, or risk values into git, issues, Actions logs, or the CSV archive.

## Sheet id (config, not a secret)

Edit `config/tracker.json` if the sheet is replaced:

| Key | Default id | Role |
|---|---|---|
| `sheets.tracker_id` | Stored in `config/tracker.json`. Not repeated in this public doc. | NSE Swing Trading Tracker dashboard |

`GOOGLE_SHEET_ID` overrides that value when set. Workflows read the config file, so a fork can change the id without editing YAML. The id can also be supplied as the `GOOGLE_SHEET_ID` Actions secret.

Open the tracker sheet from the Google Sheets home. The id is the value in `config/tracker.json`.

## 1. Reuse the existing Google credential secret

The repository already has the Actions secret `GCP_SERVICE_ACCOUNT`. Do not create a new service-account key for this setup. The jobs read `GCP_SERVICE_ACCOUNT` first and use `GOOGLE_SERVICE_ACCOUNT_JSON` only if that fallback secret is set.

The service-account email for the existing secret is `hemant@chartink-scraper.iam.gserviceaccount.com`.

## 2. Share the tracker sheet with that email

1. Open the tracker sheet named in `config/tracker.json`.
2. **Share** → paste `hemant@chartink-scraper.iam.gserviceaccount.com` → role **Editor** → uncheck notify → Share.

Only this tracker sheet needs to be shared.

## 3. Create a Gmail app password

1. Use the Gmail account that should send the alerts.
2. Turn on 2-Step Verification for that Google account.
3. Open [App passwords](https://myaccount.google.com/apppasswords).
4. Create an app password named `nse-tracker`. Copy the 16-character password.

## 4. Add GitHub Actions secrets

https://github.com/themantra108/jeff-sun-nse-system → **Settings → Secrets and variables → Actions → New repository secret**:

| Secret | Value |
|---|---|
| `GCP_SERVICE_ACCOUNT` | Already present. Reuse it. Do not replace it unless the service account changes. |
| `GOOGLE_SERVICE_ACCOUNT_JSON` | Optional fallback. Leave unset when `GCP_SERVICE_ACCOUNT` is already stored. |
| `GMAIL_ADDRESS` | The Gmail address that sends mail |
| `GMAIL_APP_PASSWORD` | The 16-character app password |
| `ALERT_EMAIL` | Where alerts should arrive. Can be the same Gmail address |

Do not commit the JSON key or the app password.

## 5. Automatic starts

The owner does not need to press **Run workflow**. A push to `main` that changes `python/`, `config/`, or `evening.yml` starts the Evening scan and the sheet-health watchdog. The scheduled 16:45 IST evening scan stays in place. A push before 15:45 IST on a trading day uses the previous session's EOD bars. Missing Gmail secrets are noted and do not fail the evening job.

Manual buttons remain available: https://github.com/themantra108/jeff-sun-nse-system → **Actions**.

| Workflow | Use |
|---|---|
| Live window | Refresh delayed quotes. Tick force if the market is closed |
| Evening scan | Nifty 500 scan. Do not force before 15:45 IST |
| Gmail alerts | morning, close, or weekly |
| Backtest sweep | Nifty 500 sweep; the CSV report is published on the `data` branch |
| Missed-run watchdog | Mark stale jobs on `Compute_Status` |

## CSV archive and the CSV Data tab

The `data` branch is the public archive. The sheet does not call `IMPORTDATA`. After a run that writes these files, the engine copies the same values onto the hidden `CSV Data` tab: compute status at A2, scan candidates at A21, and market diary at Y2.

Archive URLs:

- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/scan_candidates.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/market_diary.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/compute_status.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/live_quotes.csv
- https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/eod_cache.csv

Backtest CSV reports are published on the same `data` branch. They are not committed to `docs/backtests/` on `main`.

`config/tracker.json` → `outputs` turns each file and each Sheets API write on or off with `csv` and `sheet_api`.

## 6. First-run checks

1. Actions → **Live window** → Run workflow. Tick force if the market is closed.
2. The job must finish green.
3. Tracker sheet → **Compute_Status**: `live` is `OK` or `PARTIAL`, with a fresh IST timestamp and the delayed-data label.
4. **Live Auto-Scanner** LTP / ATR / 50-DMA should be values from that run.
5. **9:45 AM Execution** columns C, H and I should show PVol, day high and day low.
6. After 15:45 IST on a trading day, run **Evening scan**. Scan Candidates, Market Diary, and EOD_Cache should update from the Yahoo Nifty 500 scan.
7. Run **Gmail alerts** with morning or weekly and confirm the email arrives.
8. On a weekend or listed NSE holiday, a live poll should exit `SKIPPED` and not write quotes.

## 7. GitHub Pages

GitHub Pages is no longer used. After this change is on `main`, turn Pages off: repo **Settings → Pages → Build and deployment → Source → None**. The leftover `gh-pages` branch can then be deleted.

## Schedule

See the README. Live polling is every 5 minutes during 09:15–15:30 IST on trading days. Evening scan is 16:45 IST. Sunday review is 19:00 IST.
