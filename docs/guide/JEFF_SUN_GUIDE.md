# Jeff Sun Trading Guide — Canonical NSE Edition (`JeffSunNSE.jl`)

> Public distillation of [The Complete Trader's Guide](https://jfsrev.substack.com/p/my-trading-tools-process-routine?open=false) (Jeff Sun, CFTe — Chapters 1–16 public, `article:modified_time`: `2026-09-24T14:45:30.328Z`) adapted for **Indian equity markets**: `09:15–15:30 IST`, **All-India NSE + BSE** universe, **cash CNC long-only**, manual execution on **Zerodha Kite**.
>
> *Full verbatim public archive (Ch. 1–16): [JEFF_SUN_GUIDE_RAW.md](JEFF_SUN_GUIDE_RAW.md). Paywalled Chapter 17 is intentionally excluded.*

---

## 1. Core Beliefs & Philosophy

1. **Control and restraint win long-term.** *"Execution is about Control, Execution is about Restraint."* Seek reasons to **avoid** weak or extended trades.
2. **Expectancy comes from asymmetric R, not high win rate.** A `30–40%` win rate with `-0.67R` average loss (3-stop ladder) and `+4R` average winner compounds strongly while capping drawdowns (`0.30–0.35%` fixed risk per trade).
3. **Never chase a missed pivot** — even one day late. Optimal LoD-relative entries protect your R-multiple.
4. **Sell into strength — without cutting winners too early.** Scale out mechanically (`4× / 6× / 8× / 10× ATR` from 50-DMA) and let leaders trail the `10-DMA`.
5. **Protect mental capital.** *"Never lose two weeks' gains in a single day."* Daily consistency beats heroic bets.
6. **Price linearity & contraction first.** A stock that rises in choppy wide swings erodes equity through repeated stops; demand VCP / tight MA contraction (`10/20/50/100/150/200 DMA`).
7. **Always simplify the stack.** Heavy compute belongs in **version-controlled code & CI** (Julia + GitHub Actions); the viewing sheet stays thin and fast; orders stay deliberate and manual on Kite.

---

## 2. Hard Rules (1–17) — NSE Mapping

| # | Jeff Sun Rule | NSE Implementation (`JeffSunNSE.jl`) |
|---|---|---|
| 1 | Do not enter if LoD > **60% ATR** | `lod_cap_atr = 0.60` (`strict = 0.50`) in [queue.jl](../../julia/src/queue.jl) & `lod_calculator` |
| 2 | Do not enter if **> 4× ATR** from 50-MA | `max_ext_50ma_atr = 4.0` in [jeff_original_guide.json](../../config/jeff_original_guide.json) |
| 3 | Exclude biotechs from post-market scan | `exclude_industries: ["Healthcare", "Pharma", "Biotech"]` + ticker-token guard (`is_health_pharma_excluded`) |
| 4 | Require substantial RVOL (ETFs & MegaCaps exempt) | **50D** lookback, `1.5×` min, **50%** PVol haircut; ETFs & `>= ₹500 Cr` MegaCaps exempt |
| 5 | Delay entry 30 min post-open (M30 Re-ORH) | Wait until **09:45 IST** (`09:15–09:45` opening bar; 10y study: `0.69R` expectancy) |
| 6 | No entry before major macro data or earnings | IN/US macro block + `None in 10d` check expiring after **5 trading days** |
| 7 | Never enter against a declining 200-MA | Stage 2 filter: `Close > SMA50 > SMA200` and `SMA200 > SMA200[20d ago]` |
| 8 | Never enter into immediate gap resistance | Focus `gap_resistance = Y` → `NO GO` |
| 9 | Max **3** new positions per session | `max_new_entries_per_session = 3` (`3/3 — NO NEW ENTRIES`) |
| 10 | Never chase a missed pivot | Automated `JS-CHASE-01` (`days_since_pivot > 0` → `CHASE(P+kd)` penalty in [confluence.jl](../../julia/src/confluence.jl)) |
| 11 | More cautious as consecutive index up days grow | Nifty up-day streak counter (`4+` caution, `TODAY!B24`, non-blocking) |
| 12 | Beyond T+3, prioritize adds to proven winners | Day 4+ `<4× ATR` consolidation → `+50%` remaining size cue |
| 13 | Caution when index gaps up | Nifty gap `> 1.5%` caution flag (`TODAY!D25` / `Settings!B66`, non-blocking) |
| 14 | Always long ideas (inverse ETFs N/A in NSE CNC) | Long-only cash CNC (`JS-LONG-01`); F&O shorts marked N/A |
| 15 | Subscriber-only (withheld by author) | Not public — tracked as `proposed` in [jeff_guide_rules.yaml](jeff_guide_rules.yaml) |
| 16 | Recent price linearity / VCP mandatory | Focus `chart_gate == "A-Rated (VCP+Linear)"` + `price_linearity_score` (`JS-LIN-01`) |
| 17 | Execution is Control & Restraint | Manual review & 2-week drawdown guard discipline |

---

## 3. Sizing, 3-Stop Ladder & Exit Timeline

- **Sizing:** `qty = min(floor(1R / (entry − LoD)), floor(0.25 × capital / entry))`
- **3-Stop Ladder (Day 0):** `S1 = entry − risk/3` (1/3), `S2 = entry − 2×risk/3` (1/3), `S3 = LoD` (1/3). Caps average losing trade near **−0.67R**.
- **Day 0–2:** Hold stop ladder unless **`>= +4R`** (trim + move stop to BE immediately) or **`>= +2R`** (trim `1/3`).
- **Day 3 (`T+3`):** If flat (`< +0.5R`), cut `1/3`; consolidate remaining stop to **breakeven**.
- **Day 4+:** Hold while closing `>= 10-DMA`. **2-step breach exit:**
  1. Close `< 10-DMA` on Day `X` → move stop to BE pre-market on `X+1`.
  2. Trail `M30 ORL` on `X+n` until filled.
- **ATR% Scale-Out Ladder (from 50-DMA):**
  - `4× ATR` → trim `20–30%`
  - `6× ATR` → trim `20–30%`
  - `8× ATR` → trim `20%`
  - `10×+ ATR` → trail core winner on `10-DMA`

---

## 4. Simplified Modern Workflow (Julia + GitHub + 10-Tab Thin Sheet)

| Layer | Responsibility | Tooling |
|---|---|---|
| **Compute & Research** | **15-screener suite**, All-India NSE+BSE breadth, live M30 ORH math, sector ATR extension alerts, multi-threaded backtests, risk-math/Monte Carlo, rule coverage (**`54/54`**) | **Julia 1.13** (`julia/`) |
| **Automation & Governance** | Nightly CI (`Aqua.jl` + `JET.jl`), automated hygiene check, scheduled `18:15 IST` evening & dual-window live runs (`09:20–10:15` & `15:00–15:25 IST`), **weekly Sunday 19:00 IST guide & X-post watcher** (draft PR on changes), SHA-pinned Actions, Dependabot | **GitHub Actions + Issues + PRs** |
| **Private Cockpit (Thin View)** | Lean 10-tab v5 Sheet (6 visible + 4 hidden; **`57/57` `System_CI` passing**, zero formula errors) — `Trade Journal` strictly protected | **Private Google Sheet** (never committed to git) |
| **Execution** | Live price confirmation & manual CNC orders (delay caveat on Yahoo Finance) | **Zerodha Kite** |

### Weekly Sunday Routine (19:00 IST)
1. GitHub Actions runs `guide-watch.yml` (`watch-guide`) to check Jeff's public Substack RSS & guide HTML for new `modified_time`, new posts, or new `x.com/jfsrev/status/<id>` links.
2. If anything new appears and regression tests pass, a draft PR labeled **`guide-watch`** is opened for your review — nothing mutates live rules automatically.
3. Run `julia --project=julia julia/bin/nse_tracker.jl movers --limit 500`, `screens --limit 500`, and `routine` to build the week's `Focus & Watchlist` and `Stalk` sets.
4. Review your private `Trade Journal` against `risk-math` and `sizing-table`.

### Daily Routine (IST)
- **08:45–09:15** — Pre-market check: macro events, earnings, Kite alerts, index gap caution.
- **09:20–10:15 (`09:45` M30 ORH)** — Live window runs; confirm live price on Kite before placing CNC order (max 3/day).
- **15:00–15:25 (`15:05` Exit Check)** — Closing-window check for Day-0 below-entry 50% cut, `T+3`, and `10/20-DMA` breaches.
- **18:15** — Evening scan (`evening.yml`, post-NSE UDiFF Bhavcopy publication): All-India NSE+BSE funnel, Screener.in enrichment, breadth & `EQUAL50ADD/NIFTYBEES` ratio, `Market Diary` `USER_ENTERED` serial date & `Nifty Up-Day Streak`.

---

## 5. Full Reference Catalogs & Tools

- [JEFF_SUN_GUIDE_RAW.md](JEFF_SUN_GUIDE_RAW.md) — Verbatim scraped Markdown archive of public Chapters 1–16 (`article:modified_time: 2026-09-24T14:45:30.328Z`).
- [JEFF_GUIDE_AUDIT.md](JEFF_GUIDE_AUDIT.md) — Deterministic automated audit (`54/54` implemented rules verified).
- [GUIDE_TOOLS_AND_COMMENTARY.md](GUIDE_TOOLS_AND_COMMENTARY.md) — TradingView scripts, 14+2 screeners mapped to `JeffSunNSE.jl` (**15 automated**), execution/risk-math tools, Google Docs & Sheets v5.0.1 status, books, curated accounts, and annual market dates (`events` CLI).
- [GUIDE_IMAGES_AND_COMMENTARY.md](GUIDE_IMAGES_AND_COMMENTARY.md) — 36/36 embedded Substack chart images, 30 Drive reference chart files (`28` guide rows), 22 curated third-party X studies, 377 `@jfsrev` X links, and 48 `[Primary X Post]` commentary entries.
- [AUDIT_jeff_sun_post.md](AUDIT_jeff_sun_post.md) — Full audit table and historical addendum.

