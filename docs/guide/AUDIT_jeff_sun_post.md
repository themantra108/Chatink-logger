# Audit: Jeff Sun “My Trading Tools, Process & Routine”

Source post: [The Complete Trader's Guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine) (Jeff Sun, updated through 2026).  
Local copy used for this audit: the owner’s attached export of that post.  
Existing distillation: `docs/jeff_sun_guide.csv`. Linked X posts are guide rows R384–R465.

Scope: screens, entry, stop, sizing, selling, routine timing, and market-condition logic in this repo ([https://github.com/themantra108/jeff-sun-nse-system](https://github.com/themantra108/jeff-sun-nse-system)), including the v3.9.0 Python jobs, workflows, and archived Apps Script. Re-checked against the attached Jeff Sun post after the repo was cleaned to the Yahoo scan only.

Rule: trading parameters were not changed. Items that would change a rule or threshold are proposals only.

Status key: **matches**, **differs**, **missing**.

## Findings that are proposals (not changed)

| Item | Post | Our value | Where |
|---|---|---|---|
| Stock extension hard rule | “I do not enter trade if ATR% from 50-MA extension exceeds 4x multiples” | Active default (`config/jeff_original_guide.json`) uses **4.0x** (`Equity\|Selective.max_ext_50ma_atr`). Legacy `--legacy` baseline (`config/tracker.json`) used 3.5x. | `julia/src/evening.jl`, `Settings`, `Watchlist_Feed` |
| Index extension | Post uses **6–7x ATR% from 50-MA** as the index extension / caution read | Active default (`config/jeff_original_guide.json`) pauses new risk at **6.0x** (`nifty_extension_pause_atr`). Legacy `--legacy` used 4.0x. | `config/jeff_original_guide.json`, `julia/src/setup_filters.jl`, `TODAY` |
| RVOL lookback | “Relative volume compared to the average (**typically 50-Day** sessions)” | Active default uses **50-day** average volume (`rvol_lookback = 50`). Minimum gate is **1.5x** (`50%` PVol haircut); ETFs and MegaCaps exempt. | `julia/src/indicators.jl`, `julia/src/queue.jl` |
| LoD cap variants | Hard rule is **60% ATR** | Default is 60%. `Settings!B14` can switch Selective/Defensive to **50%** strict target. | `Settings!B13:B14`, `TODAY!A32:O46` |
| Risk percent | Post requires fixed % risk and says 1% is often too large for high-ADR names; it does not state 0.35% | Selective risk is **0.35%**, Aggressive 0.50%, Defensive 0.25%. | `Settings!B4`, `config/jeff_original_guide.json` |
| Biotech exclusion | “Biotechs are excluded from my post-market scan” | **Implemented:** All-India scan, Watchlist_Feed, and Top 5 Themes exclude Healthcare/Pharma/Biotech (industry + ticker-token guard + Screener.in backfill). | `julia/src/providers.jl`, `julia/src/screen_runner.jl`, `julia/src/confluence.jl` |
| Earnings window | “Do not enter prior to … pre/post market earnings”; guide adaptation uses about 10 days | Focus earnings gate blocks a dated earnings day inside 10 days, and `None in 10d` expires after 5 trading days. | `julia/src/queue.jl`, `Focus & Watchlist` |

## Audit table

| # | Post item | What the post says | Implemented at | Status |
|---|---|---|---|---|
| 1 | LoD definition | “Low of intraday price action at the time” | `TODAY!A32:O46` queue; `julia/src/live.jl` writes Yahoo day low | matches |
| 2 | ORH / M30 Re-ORH | “M30 Re-ORH: Post-open 30 minutes reclaim of the intraday opening range high” | NSE mapping 09:15–09:45; `julia/src/live.jl` `m30_orh`; `TODAY!A32:O46` | matches |
| 3 | Delay entry 30 minutes | “I often delay my entry tactics by 30 mins post open, unless extreme high RVOL surface” | 9:45 verdict `WAIT — BEFORE 09:45`. The “unless extreme RVOL” exception is not automated. | differs — post allows an extreme-RVOL exception; sheet always waits until 09:45 |
| 4 | LoD vs ATR stop distance | “I do not enter trade if LoD already exceeds 60% ATR” | `TODAY!A32:O46` vs `Settings!B13`; abort text `ABORT (>60%)` | matches the 60% hard rule |
| 5 | Stop location | 3-stop method; LoD is the hard stop. Guide: S3 = LoD | `TODAY!A32:O46`; S3 is LoD; S1/S2 are 1/3 and 2/3 of the way from entry to LoD | matches the sheet’s 3-stop ladder |
| 6 | 3-stop average loss | “cap losses at -0.67R instead of -1R” | `Rules & Guide`; journal realized R | matches as the documented design; live fills are manual |
| 7 | Position sizing | Fixed % risk to equity; size from entry-to-stop distance | 9:45 Qty = min(1R / (entry−LoD), 25% cap / entry) | matches the method; the 0.35% and 25% numbers are tracker settings (see proposals) |
| 8 | Max new positions | “I do not execute more than 3 new positions per session” | `Settings!B6 = 3`; `3/3 — NO NEW ENTRIES` | matches |
| 9 | RVOL confirmation | “I do not enter trade if there’s no substantial RVOL” outside mega-cap liquid names and liquid ETFs | `WAIT RVOL` when dispatch `Require RVOL` is true and PVol < 1.5; ETFs and MegaCaps exempt | differs — exemption matches; 50D lookback matches; 1.5x cutoff is a tracker default |
| 10 | PVol 50% haircut | “If you find it hard to define what qualifies as high RVOL, use Projected Volume in the script with a 50% haircut.” | `projected_volume()` in `julia/src/indicators.jl` applies `* 0.5` during the session | matches |
| 11 | 50-MA extension for stocks | Hard rule 4x | Active default uses **4.0x** (`config/jeff_original_guide.json`); legacy `--legacy` used 3.5x | matches active default |
| 12 | Declining 200-MA | “I will not enter a trade against its declining 200-MA” | Stage 2 requires SMA200 > SMA200 20 sessions ago; scanner Stage 2 feeds the verdict | matches as a Stage 2 / rising-200 filter |
| 13 | Gap resistance | “I will not enter a trade into an immediate gap resistance zone” | Focus & Watchlist column O = Y → `NO GO — GAP RESISTANCE` | matches; the Y/N flag is manual |
| 14 | Earnings / macro | No entry prior to immediate major economic data or earnings | Macro block on `Rules & Guide` MACRO_EVENTS; earnings gate on Focus list | matches in structure; earnings window is the tracker’s 10-day rule |
| 15 | Never chase (`JS-CHASE-01`) | “I never chase, even if I’m just a day late” | **Implemented:** `days_since_pivot()` in `julia/src/confluence.jl` flags `CHASE(P+kd)` when `Days Since Pivot > 0`, applies `-30` confluence penalty, and blocks `FOCUS` promotion | matches |
| 16 | Consecutive up days | “The more the market rises over consecutive days, the more cautious I become” | Market Diary column K streak; TODAY caution at **4+** up days (Guide R200) | differs — post states caution, not a numeric 4-day cutoff. Cutoff left unchanged |
| 17 | Gap-up caution | “extremely cautious with layering further risk exposure when market is poised to open with a gap up” | `Settings!B66` mirrored to `TODAY!D25`; threshold 1.5%. Caution only, does not block GO | differs — post gives no 1.5% size. Threshold left unchanged |
| 18 | Durable portfolio / adds | Beyond T+3, prioritize adds to existing positions | 9:45 add-on helper; journal cue `T+4+ Durable: Trail 10-DMA / Add on Strength` | matches as a helper, not an automatic add |
| 19 | Long only | “I will always ‘long’ ideas” | Tracker is CNC long-only | matches |
| 20 | Price linearity / VCP | Focus upgrade needs VCP; never enter loose prior price action | `price_linearity_score` (`JS-LIN-01`) + manual Focus Chart Gate `A-Rated (VCP+Linear)` | matches |
| 21 | Rule 15 | Subscriber-only, not stated on the public page | Not implemented (paywalled, never bypassed) | missing — post does not publish the rule |
| 22 | Selling into strength | “If you don’t sell into strength, you’ll end up selling into weakness.” Guide: trim 1/3 at +2R; T+3 trim; trail remainder | Trade Journal column P cues + `15:05 IST` closing-window exit evaluator in `julia/src/live.jl` | matches as cues; orders stay manual on Kite |
| 23 | 10-DMA trail | Guide distillation of the post’s later sell rule: trail on the 10-DMA | Journal 10-DMA trail column R and `EXIT — <10-DMA BREACH!` using prior close during the session | matches the tracker’s stated exit (zero `GOOGLEFINANCE` calls) |
| 24 | 8–10x ATR scale-out | Guide R of the post’s profit-taking note: start taking profits beyond 8–10x ATR from the 50-SMA | Journal T3 column uses 8x ATR + `scale-out` CLI | matches the 8x end of that range |
| 25 | Win rate below 40% | “If your win rate is below 40%, your main focus should be on controlling losses.” | `Settings` win-rate audit at 40% after 10 closed trades | matches the 40% figure; the 10-trade minimum is a tracker default |
| 26 | Screens: strongest movers, CANSLIM, cup & handle, PEG, high ADR, IPO, liquid ETF, mega-cap, live RVOL, pre-market gapper | Chapter 3 lists these screens | **15-screener suite** in `julia/src/screen_runner.jl` (incl. `HighADR_InsideDay` & `PEG_Delayed`) + `confluence.jl` | matches (fundamental fields enriched fail-soft via Screener.in) |
| 27 | Screen flags R84/R90/R95/R85 | Watchlist tightness, daily tightness, high ADR + inside day, reversal candles (from linked posts distilled in the guide) | `julia/src/screen_definitions.jl` and evening `Scan Candidates!Z6:AC` | matches |
| 28 | Parabolic short screen | Chapter 3 includes a parabolic short screener | `Rules & Guide` marks F&O parabolic shorts retired; tracker is long-only | differs — intentional NSE CNC adaptation, not changed |
| 29 | Pre-market routine | Price alerts; four tools 30 minutes before the open; situational awareness | README daily workflow 08:45–09:15 IST; `Rules & Guide` | matches the NSE clock mapping |
| 30 | Breadth | % of stocks above 20-MA; 52-week NH/NL | Evening `Market Diary` columns D/E/F (All-India NSE+BSE `n/N` in Col I) | matches |
| 31 | Equal weight vs cap weight | RSP vs SPY top-down | `Market Diary` equal-weight / Nifty ratio; `Settings` equal-weight proxy | matches as an NSE proxy (EQUAL50ADD / NIFTYBEES) |
| 32 | Sector and industry RS | Top-down sector and industry groups; RS_STS% | `Scan Candidates!P6:Y65` + `TODAY!A47:G52` Top 5 Themes (`>=5` non-Pharma + `>5x` ATR caution `JS-SECTEXT-01`) | matches |
| 33 | Index extension read | Historical ATR% multiple from 50-MA on the index; 6–7x caution | `classify_index_extension` (`-6x/-4x` to `+6x/+7x`) + `TODAY!E4` | matches |
| 34 | Death cross / channel | Guide Table 11: stand aside on 10/20 death cross inside a descending channel | `Settings` death-cross gate; channel flag is manual `Settings!B15` | matches the tracker rule; channel is manual |
| 35 | Routine timing NSE | Post is US-session. NSE cash session is 09:15–15:30 IST | `live.yml` dual decision windows (`09:20–10:15` & `15:00–15:25 IST`); `evening.yml` `18:15 IST` post-Bhavcopy; Sunday `19:00 IST` guide watch | matches the NSE session |
| 36 | Live data path | Post expects current LoD, ORH, and volume at decision time | GitHub live job writes delayed Yahoo values through the Sheets API and labels them delayed | differs — data is delayed Yahoo, not Kite. Label is required and present |
| 37 | Journal GOOGLEFINANCE | Not a Jeff rule; architecture goal is to stop heavy sheet quotes | **0 `GOOGLEFINANCE` / 0 `IMPORT*` calls** across the entire 10-tab v5 workbook | matches (retired) |
| 38 | Nifty extension cell | Consolidated v5 coordinates | `TODAY!E4` reads Nifty ext; `TODAY!D25` mirrors `Settings!B66` Nifty gap; verified 57/57 `System_CI` passing | matches |

## v5.0.1 Live Audit Addendum (Post-PR #104 — 54/54 Rules, 10-Tab Lean Sheet)

- **100% pure Julia 1.13+ (`JeffSunNSE.jl v5.0.1`):** Zero Python files, zero `JSON3`, zero `GOOGLEFINANCE`/`IMPORT*` calls, single-process CI smoke + coverage + audit, portable `JULIA_CPU_TARGET` with split `julia-1.13-ci` / `julia-1.13-runtime` depot caches.
- **10-tab consolidated live Sheet (`57/57 System_CI PASSING`, zero `#REF!`):** Visible (6): `TODAY`, `Focus & Watchlist`, `Scan Candidates`, `Market Diary`, `Trade Journal` (protected), `Rules & Guide`. Hidden (4): `Settings`, `Watchlist_Feed`, `Compute_Status`, `System_CI`.
- **54/54 implemented public-guide rules verified** (see auto-generated [JEFF_GUIDE_AUDIT.md](JEFF_GUIDE_AUDIT.md)), including:
  - `JS-CHASE-01` — `days_since_pivot()` automated anti-chase flag & penalty
  - `JS-ID-01` — `screen_high_adr_inside_day` (`[ID]` tag surfaced in `Scan Candidates`)
  - `JS-PEG-01` — `screen_peg_delayed_reaction` (`[PEG]` tag surfaced in `Scan Candidates`)
  - `JS-SECTEXT-01` — `compute_sector_extension_alerts` (`>5.0x ATR` sector caution surfaced on `TODAY!A48:G52`, `Scan Candidates`, and `Watchlist_Feed`)
- **Weekly watcher (`guide_watch.jl`):** Monitors `377` `@jfsrev` X links, `22` curated third-party X study links, `46` Substack media filenames (`36` embedded chart figures cataloged in [GUIDE_IMAGES_AND_COMMENTARY.md](GUIDE_IMAGES_AND_COMMENTARY.md)), and `20` RSS posts (Sunday `19:00 IST`).
- **Remaining non-implemented items:** Subscriber-only Rule #15 & Chapter 17 (paywalled, never bypassed), `Control & Restraint` (`JS-RULE17-01`), and India-N/A US-only items (`JS-SHORT-01`, `JS-LEV-01`, `JS-FO-01`).

