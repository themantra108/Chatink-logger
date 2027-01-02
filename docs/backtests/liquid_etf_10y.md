# 10-Year NSE `LiquidETF` (Screener #7) Backtest (`2017–2026`, `v5.3`)

- **ETFs loaded (`10/11`):** `AUTOBEES.NS, BANKBEES.NS, GOLDBEES.NS, INFRABEES.NS, ITBEES.NS, MON100.NS, NIFTYBEES.NS, PHARMABEES.NS, PSUBNKBEES.NS, SILVERBEES.NS`
- **Config rule (`ETF|Selective`):** RVOL-exempt, `ADR20 >= 1.5%`, `Avg TO >= ₹5 Cr`, `Ext <= 4.0x ATR` from 50-DMA, causal next-open fills (`0.10%` slip/side), `-0.67R` 3-stop ladder, `₹1.5L / 0.35%`, `₹15.34` DP, `20.8%` STCG.
- **Fee comparison:** NSE equity ETFs charge `0.001%` STT on **sell only** (`~0.0235%` RT stat, commodity ETFs `0%` STT) vs `0.222481%` RT equity conservative bound.

| Scenario | Trades | Win% | WLSR | PF | Net R | IS `17–21` | OOS `22–26` | Max DD | Post-STCG CAGR |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Core+Sector (non-Pharma) · 20D BO · 10-DMA · ETF fee | 134 | 18.7% | 8.09 | 1.85 | **+0.529R** | -0.163R | +0.687R | -4.0% | +1.7% |
| Core+Sector (non-Pharma) · 20D BO · 10-DMA · Eq fee | 134 | 17.2% | 7.25 | 1.50 | **+0.373R** | -0.303R | +0.528R | -4.7% | +1.2% |
| Core+Sector (non-Pharma) · Stage2 BO · 10-DMA · ETF fee | 74 | 14.9% | 9.94 | 1.87 | **+0.476R** | -0.441R | +0.636R | -2.6% | +1.0% |
| Core+Sector (non-Pharma) · >50DMA+1M · 50-DMA · ETF fee | 522 | 13.4% | 8.48 | 1.30 | **+0.211R** | -0.236R | +0.433R | -29.3% | +2.2% |
| Core+Sector (non-Pharma) · ADR>=1.0% · 20D BO · ETF fee | 190 | 18.4% | 6.61 | 1.60 | **+0.317R** | -0.255R | +0.442R | -4.9% | +1.6% |
| All incl. PHARMABEES · 20D BO · 10-DMA · ETF fee | 143 | 19.6% | 7.64 | 1.86 | **+0.520R** | -0.163R | +0.665R | -4.0% | +1.8% |

## Per-ETF Coverage & Avg Daily Turnover (`20D` latest)

| ETF | Bars | From | To | Latest `ADR20%` | Latest `Avg TO (₹ Cr)` |
|---|---:|---|---|---:|---:|
| `AUTOBEES.NS` | 1216 | 2022-01-24 | 2027-01-01 | 1.96% | ₹6.1 Cr |
| `BANKBEES.NS` | 2715 | 2016-01-01 | 2027-01-01 | 1.52% | ₹39.5 Cr |
| `GOLDBEES.NS` | 2715 | 2016-01-01 | 2027-01-01 | 0.95% | ₹311.9 Cr |
| `INFRABEES.NS` | 2715 | 2016-01-01 | 2027-01-01 | 1.46% | ₹0.8 Cr |
| `ITBEES.NS` | 1611 | 2020-06-30 | 2027-01-01 | 2.74% | ₹42.0 Cr |
| `MON100.NS` | 2716 | 2016-01-01 | 2027-01-01 | 2.46% | ₹17.5 Cr |
| `NIFTYBEES.NS` | 2715 | 2016-01-01 | 2027-01-01 | 1.16% | ₹206.2 Cr |
| `PHARMABEES.NS` | 1337 | 2021-07-07 | 2027-01-01 | 4.17% | ₹16.6 Cr |
| `PSUBNKBEES.NS` | 2715 | 2016-01-01 | 2027-01-01 | 2.66% | ₹24.5 Cr |
| `SILVERBEES.NS` | 1210 | 2022-02-04 | 2027-01-01 | 1.57% | ₹411.7 Cr |
