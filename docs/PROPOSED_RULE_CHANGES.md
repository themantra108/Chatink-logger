# Proposed rule changes (not applied)

Repository: https://github.com/themantra108/jeff-sun-nse-system

These items came from the Jeff Sun post audit. **None of them are implemented.** Live thresholds stay at the v3.8.0 values: risk % by regime, LoD 60% ATR, PVol 1.5x, Nifty 4x ATR pause, 3 entries per session, 25% single-position cap, 1.5% gap caution, stall cue at 3 days and +0.5R.

| Proposal | Why it came up | Why it was not applied |
|---|---|---|
| Align Selective stock extension cap from 3.5x to the post’s 4x hard rule | Audit proposal already listed in v3.8.0 | Owner has not approved a threshold change |
| Align index pause from 4x to the post’s 6–7x caution | Audit proposal already listed in v3.8.0 | Same |
| Use 50-day RVOL lookback instead of 20-day | Post says RVOL is typically 50 sessions | Same |
| Drop healthcare/biotech names from the evening scan | Post excludes biotechs from the post-market scan | Same |

If a proposal is approved later, change `config/tracker.json` and the audit in the same release.
