# Roadmap — Trade-Gated Evolution Plan (`v5.4 → v6.0 → v6.5`)

> Aligned directly with [`docs/HEMANT_GUIDELINES.md`](HEMANT_GUIDELINES.md) (Sections 2 & 6), [`docs/backtests/duckdb_walkforward_10y.md`](backtests/duckdb_walkforward_10y.md) (`2,981,043` rows, `2017–2026`), and [`docs/guide/RULE_DISCOVERY_DIFF.md`](guide/RULE_DISCOVERY_DIFF.md).
> **Current release:** `JeffSunNSE.jl v5.3.0` (`55/55` guide rules, `460+` Julia tests incl. Aqua + JET, `57/57` Sheet CI, `ntfy.sh` delta alerts). Live `v5.1.0` buy/sell verdicts stay frozen during Phase 0.

| Phase | Target | Gate (Live Trades · Capital · Risk) | GO Criteria | Unlocked Work |
|---|---|---|---|---|
| **Phase 0** | `v5.4` | `0 → 50` trades · **`₹55K`** @ **`0.35%`** risk (`1R = ₹192`, `DP = 8.0%`) | Execute manually with 100% rule compliance & complete `Trade Journal` logging. | Live `v5.1.0` rules stay frozen. Trade **`1-Exit 10-DMA`**, **`-0.67R` 3-stop ladder**, NSE 6-tier ticks, and **`15:05–15:25 IST` pre-CAS 2.0** exits on Zerodha Kite CNC. Log every trade, slippage vs trigger, R-multiple, and screenshot in private Drive/Journal. |
| **Phase 1** | `v6.0-alpha` | `50 → 100` trades · **`₹1.0L`** @ **`0.50%`** risk (`1R = ₹500`, `DP = 3.1%`) | Net R **`>= +0.05R`**, Avg Loss **`<= -0.75R`**, slippage **`<= 0.25%/side`**, `100%` compliance. | Promote **`IBD RS >= 80`**, **`Breadth <= 20%` EW kill-switch**, and **`1-Exit 10-DMA`** *(or `2.5x Chandelier`)* into `config/jeff_original_guide.json`. Retire **`JS-MR-01`** from live execution (`-0.060R`, PF `0.88` over 10Y). Keep `config/tracker.json` as `--legacy` A/B control. Calibrate real `09:45 IST` M30 ORH slippage from `Trade Journal`. |
| **Phase 2** | `v6.0` | `100 → 250` trades · **`₹1.5L–₹3.0L`** @ **`0.50%–0.75%`** risk (`DP = 2.0%–0.7%`) | Rolling PF **`>= 1.25`**, survive **`>= 1` chop/correction** with Max DD **`<= 15%`**. | Build survivorship-free **point-in-time NSE+BSE Bhavcopy + delisted/merged DuckDB archive** in `research/`; add true **`09:45 IST` M30 ORH + circuit-lock** simulator; empirically test the 4 remaining public guide nuances in [`RULE_DISCOVERY_DIFF.md`](guide/RULE_DISCOVERY_DIFF.md) (`BASE_TIGHTNESS_VCP`, `ATR_EXT_10X_EXTREME`, `TRIM_7ATR_VS_8W`, and true `VOL_MCAP_10PCT_SURGE` with historical float/mcap data). |
| **Phase 3** | `v6.5` | `250+` trades · **`₹5L–₹10L`** @ **`0.75%`** risk cap (`P95 MC DD = -23.2%`) | Full-cycle Net R **`>= +0.20R`** net of **`0.222481%` RT + DP + `20.8%` STCG**. | Activate local `research/` review cockpit (`GenieFramework.jl` / `StipplePlotly.jl`) and local Ollama headline triage (`PromptingTools.jl` in `research/earnings_headline_triage.jl`); add **`20.8%` STCG** (Section 196, Income-tax Act, 2025, excl. surcharge `>₹50L`) tax-reserve tracking in `julia/src/journal.jl`; re-test `1-Exit` vs `3-Exit` on live partial fills. |

## Non-Negotiables Across All Phases
- **Long-only Cash CNC**, zero leverage, zero F&O shorts; max `4` concurrent slots (`25%` cap), max `2`/industry, max `3` new entries/day.
- **Public-repo privacy:** zero private `Trade Journal`, live P&L, Sheet/Drive IDs, or secrets committed.
- **₹0/month infra:** GitHub Actions + pure Julia 1.13+ (`julia/Project.toml` stays lean; all analytics/UI/AI stay isolated in `research/`).
- **Canonical guide:** anchor rule changes strictly to Jeff Sun's public Ch. 1–16 guide (never bypass paywalled Ch. 17 or Rule #15).
