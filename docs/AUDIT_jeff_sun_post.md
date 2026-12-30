# Audit: Jeff Sun “My Trading Tools, Process & Routine”

Source post: [The Complete Trader's Guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) (Jeff Sun, updated through 2026).  
Local copy used for this audit: the owner’s attached export of that post.  
Existing distillation: `docs/jeff_sun_guide.csv`. Linked X posts are guide rows R384–R465.

Scope: screens, entry, stop, sizing, selling, routine timing, and market-condition logic in this repo, including the v3.9.0 Python jobs, Chartink CSV inputs, workflows, and archived Apps Script. Re-checked against the attached Jeff Sun post after Chartink data was added.

Rule: trading parameters were not changed. Items that would change a rule or threshold are proposals only.

Status key: **matches**, **differs**, **missing**.

## Findings that are proposals (not changed)

| Item | Post | Our value | Where |
|---|---|---|---|
| Stock extension hard rule | “I do not enter trade if ATR% from 50-MA extension exceeds 4x multiples” | Evening Selective equity dispatch uses **3.5x** (`config/tracker.json` `Equity\|Selective.max_ext_50ma_atr`). Aggressive uses 4.0x. Defensive uses 3.0x. | `python/nse_tracker/evening.py`, Dashboard dispatch table, Live Auto-Scanner tier formula |
| Index extension | Post uses **6–7x ATR% from 50-MA** as the index extension / caution read | Live new-risk pause is **4.0x** (`nifty_extension_pause_atr`). The 6x label is a separate caution on Dashboard D22. | `config/tracker.json`, 9:45 verdict formula, Dashboard |
| RVOL lookback | “Relative volume compared to the average (**typically 50-Day** sessions)” | Tracker RVOL / PVol uses **20-day** average volume. Minimum gate is **1.5x**, which the guide already notes is the tracker’s own cutoff; the post does not state 1.5x. | `python/nse_tracker/indicators.py`, 9:45 AM Execution column C |
| LoD cap variants | Hard rule is **60% ATR** | Default is 60%. Dashboard B14 can switch Selective/Defensive to **40%**. The post page does not state a 40% regime cap. | Dashboard B13/B14, 9:45 column D |
| Risk percent | Post requires fixed % risk and says 1% is often too large for high-ADR names; it does not state 0.35% | Selective risk is **0.35%**, Aggressive 0.50%, Defensive 0.25%. | Dashboard B4, `config/tracker.json` |
| Biotech exclusion | “Biotechs are excluded from my post-market scan” | Evening Nifty 500 scan does not drop healthcare/biotech names. | `python/nse_tracker/evening.py` |
| Earnings window | “Do not enter prior to … pre/post market earnings”; guide adaptation uses about 10 days | Focus earnings gate blocks a dated earnings day inside 10 days, and `None in 10d` expires after 5 trading days. | 9:45 verdict formula, Focus & Watchlist |

## Audit table

| # | Post item | What the post says | Implemented at | Status |
|---|---|---|---|---|
| 1 | LoD definition | “Low of intraday price action at the time” | 9:45 AM Execution column I (day low); live job writes Yahoo day low | matches |
| 2 | ORH / M30 Re-ORH | “M30 Re-ORH: Post-open 30 minutes reclaim of the intraday opening range high” | NSE mapping 09:15–09:45; `python/nse_tracker/live.py` `_m30_orh`; 9:45 column G is the Kite ORH the trader types | matches |
| 3 | Delay entry 30 minutes | “I often delay my entry tactics by 30 mins post open, unless extreme high RVOL surface” | 9:45 verdict `WAIT — BEFORE 09:45`. The “unless extreme RVOL” exception is not automated. | differs — post allows an extreme-RVOL exception; sheet always waits until 09:45 |
| 4 | LoD vs ATR stop distance | “I do not enter trade if LoD already exceeds 60% ATR” | 9:45 column D vs Dashboard B13; abort text `ABORT (>60%)` | matches the 60% hard rule |
| 5 | Stop location | 3-stop method; LoD is the hard stop. Guide: S3 = LoD | 9:45 columns I/L/M; S3 is LoD; S1/S2 are 1/3 and 2/3 of the way from entry to LoD | matches the sheet’s 3-stop ladder |
| 6 | 3-stop average loss | “cap losses at -0.67R instead of -1R” | Rules & Screens Table 3 / Table 11; journal realized R | matches as the documented design; live fills are manual |
| 7 | Position sizing | Fixed % risk to equity; size from entry-to-stop distance | 9:45 Qty = min(1R / (entry−LoD), 25% cap / entry) | matches the method; the 0.35% and 25% numbers are tracker settings (see proposals) |
| 8 | Max new positions | “I do not execute more than 3 new positions per session” | Dashboard B6 = 3; 9:45 `3/3 — NO NEW ENTRIES` | matches |
| 9 | RVOL confirmation | “I do not enter trade if there’s no substantial RVOL” outside mega-cap liquid names and liquid ETFs | 9:45 `WAIT RVOL` when dispatch `Require RVOL` is true and PVol < 1.5; ETFs and MegaCaps exempt | differs — exemption matches; lookback and 1.5x cutoff are tracker values (proposal) |
| 10 | PVol 50% haircut | “If you find it hard to define what qualifies as high RVOL, use Projected Volume in the script with a 50% haircut.” | 9:45 PVol formula and `projected_volume()` apply `* 0.5` during the session | matches |
| 11 | 50-MA extension for stocks | Hard rule 4x | Evening candidate filter and scanner tier use the regime dispatch cap, 3.5x in Selective | differs — see proposal |
| 12 | Declining 200-MA | “I will not enter a trade against its declining 200-MA” | Stage 2 requires SMA200 > SMA200 20 sessions ago; scanner Stage 2 feeds the verdict | matches as a Stage 2 / rising-200 filter |
| 13 | Gap resistance | “I will not enter a trade into an immediate gap resistance zone” | Focus & Watchlist column O = Y → `NO GO — GAP RESISTANCE` | matches; the Y/N flag is manual |
| 14 | Earnings / macro | No entry prior to immediate major economic data or earnings | Macro block on Rules & Screens MACRO_EVENTS; earnings gate on Focus list | matches in structure; earnings window is the tracker’s 10-day rule |
| 15 | Never chase | “I never chase, even if I’m just a day late” | No automatic chase detector. Day-high proxy is labelled and GO still requires the other gates. | missing as an automated rule; trader discipline |
| 16 | Consecutive up days | “The more the market rises over consecutive days, the more cautious I become” | Market Diary column K streak; TODAY caution at **4+** up days (Guide R200) | differs — post states caution, not a numeric 4-day cutoff. Cutoff left unchanged |
| 17 | Gap-up caution | “extremely cautious with layering further risk exposure when market is poised to open with a gap up” | Dashboard gap reading; threshold Rules & Screens H113 = 1.5%. Caution only, does not block GO | differs — post gives no 1.5% size. Threshold left unchanged |
| 18 | Durable portfolio / adds | Beyond T+3, prioritize adds to existing positions | 9:45 add-on helper; journal cue `T+4+ Durable: Trail 10-DMA / Add on Strength` | matches as a helper, not an automatic add |
| 19 | Long only | “I will always ‘long’ ideas” | Tracker is CNC long-only | matches |
| 20 | Price linearity / VCP | Focus upgrade needs VCP; never enter loose prior price action | Focus Chart Gate must be `A-Rated (VCP+Linear)` | matches as a manual gate |
| 21 | Rule 15 | Subscriber-only, not stated on the public page | Not implemented | missing — post does not publish the rule |
| 22 | Selling into strength | “If you don’t sell into strength, you’ll end up selling into weakness.” Guide: trim 1/3 at +2R; T+3 trim; trail remainder | Trade Journal column P cues: T+1/T+2 trim 1/3 at +2R; T+3 cut 1/3 if flat and move to BE; T+4+ trail 10-DMA | matches as cues; orders stay manual on Kite |
| 23 | 10-DMA trail | Guide distillation of the post’s later sell rule: trail on the 10-DMA | Journal 10-DMA trail column R and `EXIT — <10-DMA BREACH!` using prior close during the session | matches the tracker’s stated exit; still uses GOOGLEFINANCE on the journal tab |
| 24 | 8–10x ATR scale-out | Guide R of the post’s profit-taking note: start taking profits beyond 8–10x ATR from the 50-SMA | Journal T3 column uses 8x ATR | matches the 8x end of that range |
| 25 | Win rate below 40% | “If your win rate is below 40%, your main focus should be on controlling losses.” | Dashboard win-rate audit at 40% after 10 closed trades | matches the 40% figure; the 10-trade minimum is a tracker default |
| 26 | Screens: strongest movers, CANSLIM, cup & handle, PEG, high ADR, IPO, liquid ETF, mega-cap, live RVOL, pre-market gapper | Chapter 3 lists these screens | Rules & Screens Table 4 records Chartink/Screener/TradingView queries. Evening job still implements a Stage 2 + ADR + liquidity + extension scan. v3.9.0 also reads Atlas_324 Chartink screens already scraped in this repo and cross-checks them with the Yahoo list | differs — Chartink hits are a second candidate source for review only; they do not replace the Stage 2 scan or Jeff’s 14-screen workflow |
| 27 | Screen flags R84/R90/R95/R85 | Watchlist tightness, daily tightness, high ADR + inside day, reversal candles (from linked posts distilled in the guide) | `python/nse_tracker/screens.py` and evening Scan Candidates Z:AC | matches the guide’s port; R90/R95 still omit float and market cap because Yahoo chart data does not include them |
| 28 | Parabolic short screen | Chapter 3 includes a parabolic short screener | Rules & Screens marks F&O parabolic shorts retired; tracker is long-only | differs — intentional NSE CNC adaptation, not changed |
| 29 | Pre-market routine | Price alerts; four tools 30 minutes before the open; situational awareness | README daily workflow 08:45–09:15 IST; Rules Table 8 | matches the NSE clock mapping |
| 30 | Breadth | % of stocks above 20-MA; 52-week NH/NL | Evening Market Diary columns D/E/F from the Yahoo Nifty 500 scan. v3.9.0 also writes Chartink `% > 20-SMA` and 52-week NH/NL to `Chartink_Breadth` and the optional Chartink Dashboard | matches as a second breadth read. Chartink uses a wider cash universe (~3,100 names) than Nifty 500, so the two percentages can disagree. Diary values and gates stay on the Yahoo series |
| 31 | Equal weight vs cap weight | RSP vs SPY top-down | Market Diary equal-weight / Nifty ratio; Dashboard equal-weight proxy | matches as an NSE proxy (EQUAL50ADD / NIFTYBEES) |
| 32 | Sector and industry RS | Top-down sector and industry groups; RS_STS% | Evening industry table and RS_STS% / thrust on Scan Candidates | matches the evening implementation |
| 33 | Index extension read | Historical ATR% multiple from 50-MA on the index; 6–7x caution | Dashboard extension and D22 6x caution label; separate 4x new-risk pause | differs — see proposal. Also see cell-reference note below |
| 34 | Death cross / channel | Guide Table 11: stand aside on 10/20 death cross inside a descending channel | Dashboard death-cross gate; channel flag is manual B15 | matches the tracker rule; channel is manual |
| 35 | Routine timing NSE | Post is US-session. NSE cash session is 09:15–15:30 IST | v3.9.0 live poll every 5 minutes during 09:15–15:30 IST on trading days; evening 16:45; Sunday 19:00; holidays from config / Rules A80:A89 | matches the NSE session. More frequent live polls do not change entry timing (still 09:45 ORH) |
| 36 | v3.8.0 live data path | Post expects current LoD, ORH, and volume at decision time | GitHub live job writes delayed Yahoo values through the Sheets API and labels them delayed | differs — data is delayed Yahoo, not Kite. Label is required and present |
| 37 | Journal GOOGLEFINANCE | Not a Jeff rule; architecture goal is to stop heavy sheet quotes | Trade Journal exit cue still calls `GOOGLEFINANCE` for prior close / price | differs — remaining sheet quote calls after v3.8.0 |
| 38 | Nifty extension cell | Tracker note says the 4x pause reads Dashboard B23 | Snapshot formulas compute extension in **B22**; **B23** formula is the midcap breadth proxy; D22’s 6x caution reads **B23**. TODAY E4 formula also reads B23, while the displayed snapshot shows 1.2x on the extension row | differs — cell references in the snapshot disagree. Not changed, because rewriting B23 could overwrite breadth |

## Chartink inputs vs the post (v3.9.0 re-check)

Jeff’s Chapter 5 situational-awareness list includes `% of stocks above 20-MA`, 52-week NH/NL, and a top-down screen workflow. The Chartink Atlas_Breadth tables already scraped here carry `% > 10/20/50/200-SMA` and 52-week high/low percentages, which is the same family of breadth read. Atlas_324 named screens (RS, breakout, episodic pivot, MA alignment, MMT daily) are closer to Chapter 3 watchlist building than to an entry rule.

What changed in the audit after adding those CSVs:

- Breadth now has two published readings. Neither one is wired into LoD, PVol, 4x ATR, 3-entry, 25% cap, 1.5% gap, or stall thresholds.
- Chartink-only names are visible for the evening review. Promoting them automatically would change the candidate rule, so that is listed only in `docs/PROPOSED_RULE_CHANGES.md`.
- Widget filenames in `chartink_data/` are not stable (`Mkt_condition.csv` can be stale while `No_matching_stock.csv` holds the latest breadth table). The reader keys off columns, not a single filename.

No trading rule or threshold was changed because of Chartink.

## Code fixes made in this pass

- Live gap write-back still targets Dashboard **B58**.
- Chartink breadth and screen cross-check writes go to new tabs / the optional Chartink Dashboard, not into Trade Journal or formula cells.
- No threshold changed.

## Not verified

- The live Google Sheet was not opened in this public-repo move. Cell addresses above still come from the private v3.8.0 snapshot notes.
- Yahoo live delay was not remeasured in this run.
- The service-account share for both sheets, Gmail app password, and first GitHub Actions run still have to be done by the owner.
- Chartink Dashboard writes were not exercised against the live empty sheet.
- GitHub Pages HTML was not regenerated; the scraper and `chartink_data/` paths it already used are unchanged.
