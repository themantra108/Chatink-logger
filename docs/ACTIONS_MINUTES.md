# GitHub Actions schedule (v3.9.0)

This repository is **public**, so GitHub Actions minutes are unlimited. The private-repo 2,000 minute cap from v3.8.0 no longer limits the live window.

## What was chosen

Live quotes poll **every 5 minutes** from 09:15 to 15:30 IST, Monday–Friday. The job skips NSE holidays and any start that lands outside the session. A poll that finds a successful live write in the last 4 minutes exits without fetching Yahoo again, so a delayed cron does not stack duplicate work.

That is denser than v3.8.0 (seven live slots) so a missed 09:46 or 15:10 start is covered by the next 5-minute tick. Entry rules still wait for 09:45.

The Chartink scraper stays on its own `*/5 * * * *` workflow, including outside market hours, because that logger was already 24/7.

## Tracker jobs outside the cash session

Only these tracker jobs run outside 09:15–15:30 IST:

- Evening scan at 16:45 IST on trading days
- Sunday review at 19:00 IST

Watchdog runs at 10:20 and 15:30 IST. The old 17:15 watchdog was removed.

Morning alert (09:50) and close check (15:10) stay inside the session.
