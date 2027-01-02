# Roadmap — 4-Stage Trade-Gated Plan

> **Active Development (no freeze):** Core automation (`v5.1.0`, `55/55` guide rules, `423+` Julia tests, `57/57` Sheet CI, `ntfy.sh` delta alerts) is live and open for targeted improvements across the 4-stage plan below.

| Stage | Gate (Live Trades · Capital) | Primary Focus | Unlocked Work |
|---|---|---|---|
| **Stage 1** | `0 → 50` trades · `₹55K` | **Execution discipline & data logging** | Execute manually on Zerodha Kite CNC (`09:45 IST` M30 ORH, `15:05 IST` exit cues, `1R = ₹192.50` at `0.35%`); log every trade, R-multiple, and chart screenshot in private Drive/Journal. Favor `1-exit` / strict `-0.67R` 3-stop until DP drag drops. |
| **Stage 2** | `50 → 100` trades · `₹75K–₹1.3L` | **Real friction & universe fidelity** | Audit actual Kite fill slippage vs delayed Yahoo M30 ORH; evaluate point-in-time historical universe (remove survivorship bias); revisit `RVOL` cutoff from 5-year All-India sweep; unlock full **3-exit** ladder once capital crosses **`₹1.31L`** (`3 × ₹15.34 = ₹46.02 ≤ 10%` of `1R` at `0.35%` risk). |
| **Stage 3** | `100 → 250` trades · `₹1.3L–₹3L+` | **Local visual & AI review tooling** | Activate isolated `research/dashboard_app.jl` (`GenieFramework.jl` / `StipplePlotly.jl`) and `research/earnings_headline_triage.jl` (`PromptingTools.jl` + local Ollama for earnings/binary headline triage & `guide-watch.yml` rule diffs). Keep Google Sheets as the mobile cockpit. |
| **Stage 4** | `250+` trades · `₹3L+` | **Full-cycle audit & tax hygiene** | Full bull/chop/bear expectancy audit (Jeff Sun Ch. 9 benchmark); consider semi-automated GTT/broker-assisted order workflows (if compliant) and automated **20.8% STCG** (Section 196, Income-tax Act, 2025, excl. surcharge `>₹50L`) tax-reserve tracking inside the private Journal. |

## Non-Negotiables Across All Stages
- **Long-only Cash CNC**, zero leverage, zero F&O shorts.
- **Public-repo privacy:** zero private `Trade Journal`, live P&L, Sheet/Drive IDs, or secrets committed.
- **₹0/month infra:** GitHub Actions + pure Julia 1.13+ (`julia/Project.toml` stays lean; all analytics/UI/AI stay isolated in `research/`).
- **Canonical guide:** anchor rule changes to Jeff Sun's public Ch. 1–16 guide (never bypass paywalled Ch. 17 or Rule #15).
