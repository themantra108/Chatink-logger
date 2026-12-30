# v3.9.0 setup — public repo, Python tracker + Julia Chartink scraper

Apps Script is not used. The old project is archived at `archive/apps-script-v3.7.5/` for reference. If old Apps Script triggers are still installed on the tracker sheet, remove them: Extensions → Apps Script → Triggers → delete every trigger.

The Chartink scraper needs no Google secrets. It keeps writing `chartink_data/` on the existing 5-minute workflow.

The tracker sheet stays the viewing dashboard. Python jobs read and write Google Sheets with a service account and send Gmail through SMTP. Secrets stay in GitHub Actions secrets. This repository is public: never paste a key, app password, Trade Journal, or P&L into git, issues, or Actions logs.

## Sheet ids (config, not secrets)

Edit `config/tracker.json` if a sheet is replaced:

| Key | Default id | Role |
|---|---|---|
| `sheets.tracker_id` | `1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0` | NSE Swing Trading Tracker dashboard |
| `sheets.chartink_dashboard_id` | `193191w6sO-7cSzaU6VYGMIcqJDSZirGdmkAA1I7fZj4` | Chartink Dashboard (breadth summary) |

`GOOGLE_SHEET_ID` / `CHARTINK_SHEET_ID` environment variables override those values when set. Workflows read the config file, so a fork can change the ids without editing YAML.

Tracker sheet: https://docs.google.com/spreadsheets/d/1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0/edit  
Chartink Dashboard: https://docs.google.com/spreadsheets/d/193191w6sO-7cSzaU6VYGMIcqJDSZirGdmkAA1I7fZj4/edit

## 1. Create a Google service account and key

1. Open [Google Cloud Console](https://console.cloud.google.com/).
2. Create a project, for example `nse-jeff-sun-tracker`. A free project is enough.
3. **APIs & Services → Library** → enable **Google Sheets API**.
4. **APIs & Services → Credentials → Create credentials → Service account**.
5. Name it `nse-tracker-sheets`. Skip optional role grants. Sheet sharing in step 2 is what grants access.
6. Open the service account → **Keys → Add key → Create new key → JSON**. Download the file. Treat it like a password.
7. Copy the service-account email (`nse-tracker-sheets@PROJECT_ID.iam.gserviceaccount.com`).

## 2. Share both sheets with that email

1. Open the [tracker sheet](https://docs.google.com/spreadsheets/d/1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0/edit) → **Share** → paste the service-account email → **Editor** → uncheck notify → Share.
2. Open the [Chartink Dashboard](https://docs.google.com/spreadsheets/d/193191w6sO-7cSzaU6VYGMIcqJDSZirGdmkAA1I7fZj4/edit) → **Share** → same email → **Editor** → Share.

If the Chartink Dashboard is not shared, live and evening jobs still update the tracker sheet; the dashboard write is skipped and logged.

## 3. Create a Gmail app password

1. Use the Gmail account that should send the alerts.
2. Turn on 2-Step Verification for that Google account.
3. Open [App passwords](https://myaccount.google.com/apppasswords).
4. Create an app password named `nse-tracker`. Copy the 16-character password.

## 4. Add GitHub Actions secrets

Repo → **Settings → Secrets and variables → Actions → New repository secret**:

| Secret | Value |
|---|---|
| `GOOGLE_SERVICE_ACCOUNT_JSON` | Full contents of the downloaded JSON key file |
| `GMAIL_ADDRESS` | The Gmail address that sends mail |
| `GMAIL_APP_PASSWORD` | The 16-character app password |
| `ALERT_EMAIL` | Where alerts should arrive. Can be the same Gmail address |

Do not commit the JSON key or the app password. Do not put them in README, issues, or workflow files.

## 5. Manual buttons

GitHub → **Actions**. Each workflow has **Run workflow**:

| Workflow | Use |
|---|---|
| Chartink Scraper | Existing 5-minute scrape; can also be run by hand |
| Live window | Refresh delayed quotes and Chartink breadth. Tick force if the market is closed |
| Evening scan | Nifty 500 scan. Do not force before 15:45 IST |
| Gmail alerts | morning, close, or weekly |
| Backtest sweep | Nifty 500 sweep; reports land in `docs/backtests/` |
| Missed-run watchdog | Mark stale jobs on `Compute_Status` |

## 6. First-run checks

1. Confirm **Chartink Scraper** is still green and `chartink_data/` is updating.
2. Actions → **Live window** → Run workflow. Tick force if the market is closed.
3. The job must finish green.
4. Tracker sheet → **Compute_Status**: `live` is `OK` or `PARTIAL`, with a fresh IST timestamp and the delayed-data label. `chartink` should also show a source file.
5. **Chartink_Breadth** on the tracker sheet should show `% stocks > 20-SMA` and the source CSV name.
6. If the Chartink Dashboard was shared, **Breadth Summary** should have the same reading.
7. **Live Auto-Scanner** LTP / ATR / 50-DMA should be values from that run.
8. **9:45 AM Execution** columns C, H and I should show PVol, day high and day low.
9. After 15:45 IST on a trading day, run **Evening scan**. Scan Candidates, Market Diary, EOD_Cache, and the Chartink cross-check columns should update. Chartink-only names must not appear as new Stage 2 candidates.
10. Run **Gmail alerts** with morning or weekly and confirm the email arrives.
11. On a weekend or listed NSE holiday, a live poll should exit `SKIPPED` and not write quotes.

## Schedule

See the README. Live polling is every 5 minutes during 09:15–15:30 IST on trading days. Evening scan is 16:45 IST. Sunday review is 19:00 IST.
