# Proposed rule changes (not applied)

These items came from the Jeff Sun post audit and from the new Chartink inputs. **None of them are implemented.** Live thresholds stay at the v3.8.0 values: risk % by regime, LoD 60% ATR, PVol 1.5x, Nifty 4x ATR pause, 3 entries per session, 25% single-position cap, 1.5% gap caution, stall cue at 3 days and +0.5R.

| Proposal | Why it came up | Why it was not applied |
|---|---|---|
| Use Chartink `% > 20-SMA` as the breadth gate instead of, or in addition to, Yahoo Nifty 500 `% > 20-DMA` | Jeff reads `% of stocks above 20-MA`. Chartink’s Atlas_Breadth table is that style of reading on a wider NSE cash universe | Changing the breadth cue would change a market-condition rule. The two universes disagree |
| Auto-promote Chartink-only screen hits into Scan Candidates | Atlas_324 already lists RS / breakout / pivot names | Evening candidates stay Stage 2 + ADR + liquidity + extension. Chartink-only names are labelled `CHARTINK_ONLY` for manual review |
| Require a Chartink RS screen hit before Focus | Post: “Relative Strength First, Setup Second” | That would add a new entry gate |
| Align Selective stock extension cap from 3.5x to the post’s 4x hard rule | Audit proposal already listed in v3.8.0 | Owner has not approved a threshold change |
| Align index pause from 4x to the post’s 6–7x caution | Audit proposal already listed in v3.8.0 | Same |
| Use 50-day RVOL lookback instead of 20-day | Post says RVOL is typically 50 sessions | Same |
| Drop healthcare/biotech names from the evening scan | Post excludes biotechs from the post-market scan | Same |
| Treat Chartink breadth `<= 20%` as a no-new-risk day | Tracker already has a Yahoo breadth `<= 20%` cue | Wiring Chartink into that cue would change the gate’s data source |

If a proposal is approved later, change `config/tracker.json` and the audit in the same release.
