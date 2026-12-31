# Roadmap — 4-Stage Trade-Gated Plan

> **30-Day Feature Freeze (January 2027):** Core automation (`v5.0.1`, `54/54` guide rules, `57/57` Sheet CI, `CI ~100–120s`, `ntfy.sh` delta alerts) is complete. No new dashboards, bots, or rule tweaks until live trade count and capital gates below are met.

| Stage | Gate (Live Trades · Capital) | Primary Focus | Unlocked Work |
|---|---|---|---|
| **Stage 1** | `0 → 50` trades · `₹55K` | **Execution discipline & data logging** | 30-day feature freeze on `main` / live Sheet; execute manually on Zerodha Kite CNC (`09:45 IST` M30 ORH, `15:05 IST` exit cues, `1R = ₹192.50` at `0.35%`); log every trade, R-multiple, and chart screenshot in private Drive/Journal. Favor `1-exit` / strict `-0.67R` 3-stop until DP drag drops. |
| **Stage 2** | `50 → 100` trades · `₹75K–₹1.3L` | **Real friction & universe fidelity** | Audit actual Kite fill slippage vs delayed Yahoo M30 ORH; evaluate point-in-time historical universe (remove survivorship bias); revisit `RVOL` cutoff from 5-year All-India sweep; unlock full **3-exit** ladder once capital crosses **`₹1.31L`** (`3 × ₹15.34 = ₹46.02 ≤ 10%` of `1R` at `0.35%` risk). |
| **Stage 3** | `100 → 250` trades · `₹1.3L–₹3L+` | **Local visual & AI review tooling** | Activate isolated `research/dashboard_app.jl` (`GenieFramework.jl` / `StipplePlotly.jl`) and `research/ai_triage_prototype.jl` (`PromptingTools.jl` + local Ollama for earnings/binary headline triage & `guide-watch.yml` rule diffs). Keep Google Sheets as the mobile cockpit. |
| **Stage 4** | `250+` trades · `₹3L+` | **Full-cycle audit & tax hygiene** | Full bull/chop/bear expectancy audit (Jeff Sun Ch. 9 benchmark); consider semi-automated GTT/broker-assisted order workflows (if compliant) and automated **20% STCG** tax-reserve tracking inside the private Journal. |

## Non-Negotiables Across All Stages
- **Long-only Cash CNC**, zero leverage, zero F&O shorts.
- **Public-repo privacy:** zero private `Trade Journal`, live P&L, Sheet/Drive IDs, or secrets committed.
- **₹0/month infra:** GitHub Actions + pure Julia 1.13+ (`julia/Project.toml` stays lean; all analytics/UI/AI stay isolated in `research/`).
- **Canonical guide:** anchor rule changes to Jeff Sun's public Ch. 1–16 guide (never bypass paywalled Ch. 17 or Rule #15).
