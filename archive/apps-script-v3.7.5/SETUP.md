# NSE Swing Tracker v3.8.0 — Apps Script + GitHub Actions setup

The Google Sheet stays the dashboard. GitHub Actions runs the math and Yahoo fetches. This Apps Script project is the glue: exact IST triggers, the web-app write-back, Gmail alerts, the Sunday email, and the **Jeff Sun Ops** menu.

No Google Cloud service-account key is used.

## 1. Paste the script files

Open the tracker sheet → **Extensions → Apps Script**. Create or replace these files:

| Apps Script file | Repo file |
|---|---|
| `Code` | `apps-script/Code.gs` |
| `Bridge` | `apps-script/Bridge.gs` |
| `Universe` | `apps-script/Universe.gs` |
| `Alerts` | `apps-script/Alerts.gs` |
| `Weekly` | `apps-script/Weekly.gs` |
| `Menu` | `apps-script/Menu.gs` |

Project Settings → tick **Show "appsscript.json" manifest file**, then paste `apps-script/appsscript.json`.

## 2. Create the shared secret and GitHub token

### A. Shared secret (same value in two places)

1. Generate a long random string. Example on a laptop: `openssl rand -hex 32`.
2. Apps Script → **Project Settings → Script Properties** → add:
   - `SHEET_SHARED_SECRET` = that string
3. GitHub repo → **Settings → Secrets and variables → Actions** → add:
   - `SHEET_SHARED_SECRET` = the same string
   - `SHEET_WEBAPP_URL` = the web-app URL from step 3 (add this after deploy)

### B. Fine-grained GitHub PAT (Script Property only)

1. GitHub → **Settings → Developer settings → Fine-grained tokens**.
2. Resource owner: the account that owns `nse-jeff-sun-tracker`.
3. Repository access: **Only select repositories** → `nse-jeff-sun-tracker`.
4. Permissions:
   - **Contents**: Read and write
   - **Actions**: Read and write
   - **Metadata**: Read-only
5. Copy the token once. In Script Properties add:
   - `GITHUB_PAT` = the token
   - `GITHUB_REPO` = `themantra108/nse-jeff-sun-tracker`

Do not put the PAT in the sheet, in git, or in chat.

Optional Script Properties:

- `ALERT_EMAIL` — Gmail recipient. Defaults to the script owner.

## 3. Deploy the web app

1. Apps Script → **Deploy → New deployment**.
2. Type: **Web app**.
3. Execute as: **Me**.
4. Who has access: **Anyone**.
5. Deploy and approve permissions (this spreadsheet, external requests to GitHub and the web app, triggers, Gmail).
6. Copy the web-app URL (`https://script.google.com/macros/s/.../exec`).
7. Save that URL as the GitHub Actions secret `SHEET_WEBAPP_URL`.

The web app accepts anonymous POSTs and rejects any body whose `secret` does not match `SHEET_SHARED_SECRET`.

Check the deployment with a browser GET of the URL. You should see:

```json
{"ok":true,"version":"v3.8.0","service":"nse-jeff-sun-tracker"}
```

## 4. Run setup and install triggers

1. In the Apps Script editor, choose function **`setup`** and click **Run**.
2. Confirm the log: `Setup v3.8.0 done`.
3. Reload the sheet so **Jeff Sun Ops** appears.

`setup()` installs:

| When (IST) | Handler | What happens |
|---|---|---|
| Daily ~08:50 | `scheduleExactSessionTriggers` | Creates one-shot triggers at the exact clock times below |
| 09:32, 09:46, 09:55, 10:10 | `dispatchLiveMorning` | Fires GitHub `nse_live` |
| 09:50 | `alertM30ORH_0947` | Gmail brief from sheet verdicts + `Live_Feed` M30 ORH |
| 10:20, 15:30, 17:15 | `watchdogMissedRuns` | Marks `MISSED` on `Compute_Status` if a dispatch has no write-back |
| 15:02, 15:12, 15:22 | `dispatchLiveClose` | Fires GitHub `nse_live` |
| 15:10 | `alertCloseCheck_1510` | Gmail close-check of open journal positions |
| 16:45 | `dispatchEvening` | Fires GitHub `nse_evening` |
| Sunday ~19:00 | `weeklyReviewJob` | Weekend review email |

Live jobs skip weekends, NSE holidays (`HOLIDAYS` / Rules & Screens A80:A89), and times outside 09:15–15:30 IST.

## 5. Verify the first run

1. GitHub → **Actions** → **Live window** → **Run workflow**. Tick force only outside market hours.
2. The job must finish green and POST to the web app.
3. In the sheet, open hidden tabs **Live_Feed** and **Compute_Status** (right-click a tab → Show hidden, or unhide from the tab menu).
4. `Compute_Status` live row should show `OK` or `PARTIAL`, a fresh IST timestamp, and the delayed-data label.
5. `Live Auto-Scanner` LTP / ATR / 50-DMA cells should be values from that run.
6. `9:45 AM Execution` columns C, H and I should show PVol, day high and day low.
7. Run **Evening scan** from Actions after 15:45 IST. `Scan Candidates`, `Market Diary`, `EOD_Cache` and `Config_Export` A30:F31 should update.
8. If a dispatch stays `DISPATCHED` for more than 25 minutes, the watchdog writes `MISSED`. That is the visible fallback.

## 6. What stays on the sheet

Verdict formulas, sizing, journal, Focus list, holidays and macro dates stay in the sheet. Trading thresholds are unchanged and also stored in `config/tracker.json` for the Python jobs.

Yahoo quotes are delayed. The live payload labels them. Confirm M30 ORH and LoD on Zerodha Kite before any CNC order.

## 7. Monthly Actions budget

See `docs/ACTIONS_MINUTES.md`. The planned live + evening schedule is about 750 billed minutes in a 22-session month, inside the 2,000-minute private-repo free tier.
