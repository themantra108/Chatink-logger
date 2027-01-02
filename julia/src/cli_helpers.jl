"""
Jeff Sun Trading Tools & Risk Calculators (Chapters 2, 6, 7, 8, 9 of the live Substack guide):
- `lod_calculator`: LoD % of ATR, 3-stop ladder (S1/S2/S3), 1R + 25% cap sizing, Zerodha Kite CNC order string
- `atr_scale_out_ladder`: Multi-tier 4x / 6x / 8x / 10x ATR% profit-scaling ladder from 50-DMA
- `position_management_cue`: Enhanced exit/add cues (>4R early BE, 2-step 10-DMA -> ORL exit, Day 4+ <4x ATR add)
- `losing_streak_table`: Expected max losing streak table over N trades (Ch. 8 calculator)
- `expectancy_summary`: R-multiple expectancy, breakeven win rate, 1-winner-covers-N-losers
- `equity_curve_mc`: Seeded Monte Carlo equity curve & max-drawdown estimator (Ch. 9 curves)
"""

# ---------------------------------------------------------------------------
# 1. Live LoD Distance & 3-Stop Ladder Calculator (Ch. 2, Ch. 6)
# ---------------------------------------------------------------------------

struct LoDPlan
    symbol::String
    entry::Float64
    lod::Float64
    atr14::Float64
    risk_per_share::Float64
    lod_pct_atr::Float64
    status::String # "GO (STRICT <=50%)", "GO (<=60%)", "ABORT (>60%)", or "INVALID"
    max_entry_50::Float64
    max_entry_60::Float64
    qty::Int
    notional_inr::Float64
    s1::Float64
    s2::Float64
    s3_lod::Float64
    t1_2r::Float64
    t_4r::Float64
    gtt_cap::Float64
    kite_order::String
end

"""
    lod_calculator(symbol, entry, lod, atr14, cfg; capital_inr, risk_pct) -> LoDPlan

Compute Jeff Sun's live LoD distance check (`(entry - LoD) / ATR`), 3-stop ladder,
1R + 25% cap share sizing, and ready-to-paste Zerodha Kite CNC order text.
"""
function lod_calculator(
    symbol::AbstractString,
    entry::Real,
    lod::Real,
    atr14::Real,
    cfg::TrackerConfig;
    capital_inr::Real = cfg.rules.capital_inr,
    risk_pct::Real = cfg.rules.risk_pct[cfg.rules.active_regime],
)::LoDPlan
    sym = uppercase(strip(symbol))
    ep = Float64(entry)
    ld = Float64(lod)
    atr = Float64(atr14)
    cap = Float64(capital_inr)
    rp = Float64(risk_pct)

    max50 = ld + cfg.rules.lod_cap_atr_strict * atr
    max60 = ld + cfg.rules.lod_cap_atr * atr
    if ep <= ld || atr <= 0.0 || ep <= 0.0 || ld <= 0.0
        return LoDPlan(sym, ep, ld, atr, 0.0, NaN, "INVALID", max50, max60, 0, 0.0, 0.0, 0.0, ld, 0.0, 0.0, 0.0, "—")
    end

    risk = ep - ld
    lod_pct = risk / atr
    status = if lod_pct <= cfg.rules.lod_cap_atr_strict
        @sprintf("GO (STRICT <=%.0f%%)", cfg.rules.lod_cap_atr_strict * 100)
    elseif lod_pct <= cfg.rules.lod_cap_atr
        @sprintf("GO (<=%.0f%%)", cfg.rules.lod_cap_atr * 100)
    else
        @sprintf("ABORT (>%.0f%%)", cfg.rules.lod_cap_atr * 100)
    end

    one_r = cap * rp
    max_pos = cap * cfg.rules.max_single_pos_pct
    qty = max(0, min(floor(Int, one_r / risk), floor(Int, max_pos / ep)))
    s1 = ep - risk / 3.0
    s2 = ep - 2.0 * risk / 3.0
    t1 = ep + 2.0 * risk
    t4 = ep + 4.0 * risk
    gtt = min(round(ep * 1.005; digits = 1), round(max60; digits = 1))
    third = floor(Int, qty / 3)

    kite = if startswith(status, "GO") && qty >= 1
        @sprintf("BUY %d TRIG:₹%.1f CAP:₹%.1f | S1:₹%.1f S2:₹%.1f S3:₹%.1f | 1/3(%d) T1:₹%.1f", qty, ep, gtt, s1, s2, ld, third, t1)
    else
        "—"
    end
    return LoDPlan(sym, ep, ld, atr, risk, lod_pct, status, max50, max60, qty, qty * ep, s1, s2, ld, t1, t4, gtt, kite)
end

# ---------------------------------------------------------------------------
# 2. Multi-Tier ATR% Profit Scaling Ladder (Ch. 7 infographic)
# ---------------------------------------------------------------------------

struct ScaleOutTier
    multiple_atr::Float64
    price::Float64
    sell_pct_label::String
    action::String
end

"""
    atr_scale_out_ladder(sma50, atr14) -> Vector{ScaleOutTier}

Jeff Sun's live Substack profit-taking ladder from 50-DMA:
- `4x ATR`: trim 20–30%
- `6x ATR`: trim another 20–30%
- `8x ATR`: trim another 20%
- `10x ATR`: trail remaining winner (10-DMA)
"""
function atr_scale_out_ladder(sma50::Real, atr14::Real)::Vector{ScaleOutTier}
    m50 = Float64(sma50)
    atr = Float64(atr14)
    return [
        ScaleOutTier(4.0, round(m50 + 4.0 * atr; digits = 2), "20–30%", "First scale-out into strength"),
        ScaleOutTier(6.0, round(m50 + 6.0 * atr; digits = 2), "20–30%", "Second scale-out (index caution zone)"),
        ScaleOutTier(8.0, round(m50 + 8.0 * atr; digits = 2), "20%", "Third scale-out (legacy T3)"),
        ScaleOutTier(10.0, round(m50 + 10.0 * atr; digits = 2), "Trail", "Let core winner run on 10-DMA close trail"),
    ]
end

# ---------------------------------------------------------------------------
# 3. Enhanced Exit & Add Cue (closes Audit Gap #2 from live Substack post)
# ---------------------------------------------------------------------------

struct EnhancedPositionCue
    symbol::String
    days_held::Int
    current_r::Union{Float64, Nothing}
    ext_50ma_atr::Union{Float64, Nothing}
    action::String
    stop_instruction::String
    add_cue::String
    scale_out_ladder::Vector{ScaleOutTier}
end

"""
    position_management_cue(entry, lq, today, holidays, cfg; prior_day_breached_10dma = false, consolidating = false)

Implements the full live Substack post exit/add flowchart:
- Day 0–2: if `> +4R`, consolidate stops to BE immediately; if `> +2R`, trim 1/3
- Day 3 (`T+3`): trim 1/3 if flat, move remaining stop to BE
- Day 4+: 2-step `10-DMA` breach exit (Day X close < 10-DMA -> Day X+1 stop to BE -> Day X+n trail ORL)
- Day 4+ add cue: if sideways consolidating below `4x ATR` from 50-DMA, add 50% of remaining size
"""
function position_management_cue(
    entry::JournalEntry,
    lq::Union{LiveQuote, Nothing},
    today::Date,
    holidays::AbstractVector{Date},
    cfg::TrackerConfig;
    prior_day_breached_10dma::Bool = false,
    consolidating::Bool = false,
    has_overnight_cushion::Union{Bool, Nothing} = nothing,
)::EnhancedPositionCue
    days = trading_days_held(entry.entry_date, today, holidays)
    risk = entry.entry_price - entry.stop_price
    ltp = lq === nothing ? nothing : lq.ltp
    prev = lq === nothing ? nothing : lq.prev_close
    sma10 = lq === nothing ? nothing : lq.sma10
    sma50 = lq === nothing ? nothing : lq.sma50
    atr = lq === nothing ? nothing : lq.atr14

    r_now = (risk > 0.0 && ltp !== nothing) ? (ltp - entry.entry_price) / risk : nothing
    ext_50 = (sma50 !== nothing && atr !== nothing && atr > 0.0 && ltp !== nothing) ? (ltp - sma50) / atr : nothing
    ladder = (sma50 !== nothing && atr !== nothing && atr > 0.0) ? atr_scale_out_ladder(sma50, atr) : ScaleOutTier[]

    breached_now = prev !== nothing && sma10 !== nothing && prev < sma10
    action, stop_note = if prior_day_breached_10dma
        ("EXIT STEP 2 — TRAIL ORL", "Prior session broke 10-DMA & stop at BE — trail M30 ORL until exited")
    elseif breached_now
        ("EXIT STEP 1 — <10-DMA BREACH", "Close fell below 10-DMA — move stop to breakeven (₹$(round(entry.entry_price; digits=2))) pre-market tomorrow")
    elseif days <= 2 && r_now !== nothing && r_now >= 4.0
        ("TRIM + CONSOLIDATE TO BE (>4R)", "Strong early move (>=+4R) — shave 1/3 and move stop to breakeven")
    elseif days <= 0
        if has_overnight_cushion === false || (has_overnight_cushion === nothing && r_now !== nothing && r_now < 0.25)
            ("DAY-0: OPTIONAL 50% EOD CUT (NO CUSHION)", "Weak/flat Day-0 close without cushion (R190/Ch.16 FAQ) — consider cutting 50% into close to shrink overnight gap risk")
        else
            ("DAY-0: HOLD 3-STOP LADDER", "Do not move to BE yet; honor S1/S2/S3 (cut 50% if LoD breaks)")
        end
    elseif days <= 2
        if r_now !== nothing && r_now >= 2.0
            ("T+1/T+2: TRIM 1/3 AT +2R", "Shave 1/3 into strength; adjust remaining stops")
        else
            ("T+1/T+2: HOLD", "Wait for T+3 confirmation unless stop ladder hits")
        end
    elseif days == 3
        if r_now !== nothing && r_now < cfg.rules.stall_max_r
            ("T+3: CUT 1/3 (FLAT) + MOVE TO BE", "No follow-through by T+3 — trim 1/3 and move stop to breakeven")
        else
            ("T+3: MOVE STOP TO BE", "Consolidate remaining stops to breakeven (₹$(round(entry.entry_price; digits=2)))")
        end
    else
        ("T+4+ DURABLE: TRAIL 10-DMA", "Hold while closing >= 10-DMA; scale out along 4x/6x/8x/10x ATR ladder")
    end

    add_cue = if days >= 4 && consolidating && ext_50 !== nothing && ext_50 < 4.0 && !breached_now
        "ADD 50% OF REMAINING SIZE (sideways base < 4x ATR from 50-DMA)"
    else
        "—"
    end

    return EnhancedPositionCue(entry.symbol, days, r_now, ext_50, action, stop_note, add_cue, ladder)
end

# ---------------------------------------------------------------------------
# 4. Losing Streak Calculator (Ch. 8 — 500-trade sample benchmark)
# ---------------------------------------------------------------------------

struct LosingStreakRow
    win_rate::Float64
    expected_max_streak::Int
    trades_sample::Int
end

"""
    losing_streak_table(; trades = 500, win_rates = [0.20, 0.25, 0.30, 0.35, 0.40, 0.45, 0.50, 0.60])

Analytical expected maximum losing streak `floor(ln(1/N) / ln(1 - wr))` matching Jeff Sun Ch. 8.
"""
function losing_streak_table(;
    trades::Int = 500,
    win_rates::AbstractVector{<:Real} = [0.20, 0.25, 0.30, 0.35, 0.40, 0.45, 0.50, 0.60],
)::Vector{LosingStreakRow}
    rows = LosingStreakRow[]
    for wr_raw in win_rates
        wr = Float64(wr_raw)
        streak = (0.0 < wr < 1.0 && trades > 1) ? floor(Int, log(1.0 / trades) / log(1.0 - wr)) : 0
        push!(rows, LosingStreakRow(wr, max(0, streak), trades))
    end
    return rows
end

# ---------------------------------------------------------------------------
# 5. Expectancy & Risk-Math Summary (Ch. 8 / Ch. 9)
# ---------------------------------------------------------------------------

struct ExpectancySummary
    win_rate::Float64
    avg_win_r::Float64
    avg_loss_r::Float64
    expectancy_r::Float64
    breakeven_win_rate::Float64
    losses_covered_per_win::Float64
    profit_factor::Float64
    compounded_return_pct::Float64
    risk_pct::Float64
    trades::Int
end

"""
    expectancy_summary(; win_rate = 0.35, avg_win_r = 4.0, avg_loss_r = 0.67, risk_pct = 0.0035, trades = 100)

Defaults to Jeff Sun's Ch. 9 3-stop benchmark (`35%` WR, `+4.0R` avg win, `-0.67R` avg loss).
"""
function expectancy_summary(;
    win_rate::Real = 0.35,
    avg_win_r::Real = 4.0,
    avg_loss_r::Real = 0.67,
    risk_pct::Real = 0.0035,
    trades::Int = 100,
)::ExpectancySummary
    wr = Float64(win_rate)
    gw = Float64(avg_win_r)
    gl = abs(Float64(avg_loss_r))
    rp = Float64(risk_pct)
    exp_r = wr * gw - (1.0 - wr) * gl
    be_wr = (gw + gl) > 0.0 ? gl / (gw + gl) : 0.0
    covered = gl > 0.0 ? gw / gl : Inf
    pf = ((1.0 - wr) * gl) > 0.0 ? (wr * gw) / ((1.0 - wr) * gl) : Inf
    # Geometric compounded return using expected win/loss steps
    n_wins = round(Int, trades * wr)
    n_loss = trades - n_wins
    eq = ((1.0 + gw * rp)^n_wins) * ((1.0 - gl * rp)^n_loss)
    return ExpectancySummary(
        wr, gw, gl, round(exp_r; digits = 3),
        round(be_wr; digits = 4),
        round(covered; digits = 2),
        round(pf; digits = 2),
        round((eq - 1.0) * 100.0; digits = 2),
        rp, trades,
    )
end

# ---------------------------------------------------------------------------
# 6. Seeded Monte Carlo Equity Curve & Drawdown Estimator (Ch. 9)
# ---------------------------------------------------------------------------

struct MonteCarloResult
    sims::Int
    trades::Int
    win_rate::Float64
    avg_win_r::Float64
    avg_loss_r::Float64
    risk_pct::Float64
    median_return_pct::Float64
    p5_return_pct::Float64
    p95_return_pct::Float64
    median_max_dd_pct::Float64
    worst_max_dd_pct::Float64
    median_max_losing_streak::Float64
end

"""
    equity_curve_mc(; sims = 1000, trades = 500, win_rate = 0.30, avg_win_r = 4.4, avg_loss_r = 1.0, risk_pct = 0.003, seed = 42)

Deterministic Monte Carlo simulation modeled on Jeff Sun's Ch. 9 500-trade curve
(`0.3%` risk, `4.4RR`, `30%` WR).
"""
function equity_curve_mc(;
    sims::Int = 1000,
    trades::Int = 500,
    win_rate::Real = 0.30,
    avg_win_r::Real = 4.4,
    avg_loss_r::Real = 1.0,
    risk_pct::Real = 0.003,
    seed::Int = 42,
)::MonteCarloResult
    rng = MersenneTwister(seed)
    wr = Float64(win_rate)
    gw = Float64(avg_win_r) * Float64(risk_pct)
    gl = abs(Float64(avg_loss_r)) * Float64(risk_pct)

    returns = Vector{Float64}(undef, sims)
    max_dds = Vector{Float64}(undef, sims)
    streaks = Vector{Float64}(undef, sims)

    @inbounds for s in 1:sims
        eq = 1.0
        peak = 1.0
        max_dd = 0.0
        cur_streak = 0
        best_streak = 0
        for _ in 1:trades
            if rand(rng) < wr
                eq *= (1.0 + gw)
                cur_streak = 0
            else
                eq *= max(0.0, 1.0 - gl)
                cur_streak += 1
                cur_streak > best_streak && (best_streak = cur_streak)
            end
            if eq > peak
                peak = eq
            elseif peak > 0.0
                dd = (peak - eq) / peak
                dd > max_dd && (max_dd = dd)
            end
        end
        returns[s] = (eq - 1.0) * 100.0
        max_dds[s] = max_dd * 100.0
        streaks[s] = Float64(best_streak)
    end

    sort!(returns)
    sort!(max_dds)
    return MonteCarloResult(
        sims, trades, wr, Float64(avg_win_r), abs(Float64(avg_loss_r)), Float64(risk_pct),
        round(median(returns); digits = 2),
        round(quantile(returns, 0.05); digits = 2),
        round(quantile(returns, 0.95); digits = 2),
        round(median(max_dds); digits = 2),
        round(maximum(max_dds); digits = 2),
        round(median(streaks); digits = 1),
    )
end

# ---------------------------------------------------------------------------
# 7. Re-Entry Sizing Calculator (Ch. 6 / R186 — cap combined loss <= -1.0R)
# ---------------------------------------------------------------------------

struct ReentryPlan
    prior_loss_r::Float64
    remaining_risk_r::Float64
    remaining_risk_inr::Float64
    entry_price::Float64
    stop_price::Float64
    risk_per_share::Float64
    qty::Int
    notional_inr::Float64
    status::String  # "ALLOW", "NO_BUDGET", or "INVALID"
    note::String
end

"""
    reentry_sizing_plan(entry, stop, cfg; prior_loss_r = 0.67, max_total_loss_r = 1.0, capital = ..., risk_pct = ...)

Size a re-entry on the same ticker after a prior stop-out (e.g., 2/3 or full 3-stop
exit) while keeping the combined session/attempt loss capped at `-max_total_loss_r`
(Jeff Sun Ch. 6 / R186, `@pedma7` methodology).
"""
function reentry_sizing_plan(
    entry::Real,
    stop::Real,
    cfg::TrackerConfig;
    prior_loss_r::Real = 0.67,
    max_total_loss_r::Real = 1.0,
    capital::Real = cfg.rules.capital_inr,
    risk_pct::Real = cfg.rules.risk_pct[cfg.rules.active_regime],
)::ReentryPlan
    e = Float64(entry)
    s = Float64(stop)
    rps = e - s
    if e <= 0.0 || s <= 0.0 || rps <= 0.0
        return ReentryPlan(Float64(prior_loss_r), 0.0, 0.0, e, s, rps, 0, 0.0, "INVALID", "Entry must exceed stop price and both must be positive.")
    end
    rem_r = Float64(max_total_loss_r) - abs(Float64(prior_loss_r))
    if rem_r <= 0.0
        return ReentryPlan(abs(Float64(prior_loss_r)), 0.0, 0.0, e, s, rps, 0, 0.0, "NO_BUDGET", "Prior loss already exhausted -$(max_total_loss_r)R budget — stand aside.")
    end
    one_r_inr = Float64(capital) * Float64(risk_pct)
    rem_inr = one_r_inr * rem_r
    cap_inr = Float64(capital) * cfg.rules.max_single_pos_pct
    qty_risk = floor(Int, rem_inr / rps)
    qty_cap = floor(Int, cap_inr / e)
    qty = max(0, min(qty_risk, qty_cap))
    notional = qty * e
    status = qty > 0 ? "ALLOW" : "NO_BUDGET"
    note = qty > 0 ?
        "Re-entry allowed with $(round(rem_r; digits=2))R remaining budget (combined loss capped at -$(round(Float64(max_total_loss_r); digits=2))R)." :
        "Remaining risk ₹$(round(rem_inr; digits=2)) too small for 1 share (risk/sh ₹$(round(rps; digits=2)))."
    return ReentryPlan(abs(Float64(prior_loss_r)), round(rem_r; digits = 4), round(rem_inr; digits = 2), e, s, round(rps; digits = 2), qty, round(notional; digits = 2), status, note)
end

"""
    normalize_ntfy_topic(raw::AbstractString) -> String

Sanitize an `NTFY_TOPIC` secret: strip whitespace/newlines, optional
`https://ntfy.sh/` or `http://ntfy.sh/` prefix, and leading/trailing slashes.
Matches `.github/workflows/live.yml` so weekly-review and live pushes never drift.
"""
function normalize_ntfy_topic(raw::AbstractString)::String
    t = filter(!isspace, String(raw))
    t = replace(t, r"^https?://ntfy\.sh/"i => "")
    return strip(t, '/')
end


