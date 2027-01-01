# ADR-0005: Canonical Jeff Sun Rules + Non-Blocking DP-Aware 1-Exit Cue

- **Status:** Accepted
- **Date:** 2027-01-01

## Context
5-year All-India DuckDB walk-forward results (969 non-T2T NSE+BSE survivors) showed that on `₹55,000` capital at `0.35%` risk (`1R = ₹192.50`), CDSL DP charges (`₹15.34`/distinct sell day) consume **`23.9% of 1R`** on a 3-exit ladder. `1-exit (10-DMA)` with Jeff's `-0.67R` 3-stop delivered `+0.305R / PF 1.53` vs `+0.157R / PF 1.33` for `3-exit`.

## Decision
Preserve Jeff Sun's canonical Ch. 1–16 rules unchanged in `config/jeff_original_guide.json` (`6.0×` Nifty, `4.0×` stock, `50D RVOL 1.5×`, `60% LoD`, `-0.67R` 3-stop). Surface a **non-blocking `DP-Aware 1-Exit (< ₹1.31L)`** cue via `dp_exit_mode_cue(capital_inr, risk_pct, dp_charge)` whenever 3 staggered DP charges exceed `10%` of `1R` (`capital < ₹1,31,486` at `0.35%` risk).

## Consequences
- 100% fidelity to Jeff Sun's guide while preventing fee drag at small Indian CNC account sizes.
- Automatically transitions to recommending the full 3-exit ladder once account capital crosses `₹1,31,486`.
