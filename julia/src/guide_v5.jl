"""
Missing Jeff Sun guide modules (Ch. 3–6, Ch. 16 & Sep 2026 FAQ) — pure Julia 1.13+.
Covers:
- `screen_high_velocity_quality`: Weekly fundamental momentum screen (Screener.in cache)
- `assign_rotating_watchlists`: 3-set rotating watchlist + Back Watchlist + stale pruning (24 Sep 2026 FAQ)
- `evaluate_focus_gap_up`: Focus gap-up risk classification (17 Sep 2026 FAQ)
- `detect_failed_breakout_reclaim`: Failed conventional breakout reclaim setup (16 Sep 2026 FAQ)
- `check_control_and_restraint`: Rule #17 pre-trade Control & Restraint checklist (`JS-RULE17-01`)
- `dp_exit_mode_cue`: Non-blocking `DP-Aware 1-Exit (< ₹1.31L)` cue (ADR-0005)
"""

struct HighVelocityCandidate
    symbol::String
    industry::String
    market_cap_cr::Union{Float64, Nothing}
    stock_pe::Union{Float64, Nothing}
    roce_pct::Union{Float64, Nothing}
    sales_yoy_pct::Union{Float64, Nothing}
    eps_yoy_pct::Union{Float64, Nothing}
    free_float_pct::Union{Float64, Nothing}
    adr20_pct::Float64
    ext_50ma_atr::Float64
    score::Float64
end

"""
    screen_high_velocity_quality(metrics, fundamentals, cfg; ...) -> Vector{HighVelocityCandidate}

Weekly Jeff Sun Ch. 3 (Jun 2026) High Velocity Quality fundamental screen consuming
`fundamentals_cache.csv` (`FundamentalsRecord`) plus Stage-2 technicals.
Excludes Healthcare/Pharma/Biotech via `is_health_pharma_excluded`.
"""
function screen_high_velocity_quality(
    metrics::AbstractVector{StockMetrics},
    fundamentals::AbstractDict{String, FundamentalsRecord},
    cfg::TrackerConfig;
    min_roce_pct::Float64 = 15.0,
    min_sales_yoy_pct::Float64 = 20.0,
    min_eps_yoy_pct::Float64 = 25.0,
    max_pe::Float64 = 80.0,
    min_adr20_pct::Float64 = 3.0,
)::Vector{HighVelocityCandidate}
    out = HighVelocityCandidate[]
    for m in metrics
        clean = uppercase(replace(strip(m.symbol), r"\.(NS|BO)$" => ""))
        f = get(fundamentals, clean, nothing)
        f === nothing && continue
        ind = !isempty(strip(f.industry)) ? strip(f.industry) : strip(m.industry)
        is_health_pharma_excluded(clean, ind, cfg.evening.exclude_industries) && continue
        m.stage2 || continue
        (m.adr20_pct === nothing || m.adr20_pct < min_adr20_pct) && continue
        (m.ext_50ma_atr === nothing || !isfinite(m.ext_50ma_atr)) && continue
        (f.roce_pct === nothing || f.roce_pct < min_roce_pct) && continue
        (f.sales_yoy_pct === nothing || f.sales_yoy_pct < min_sales_yoy_pct) && continue
        (f.eps_yoy_pct === nothing || f.eps_yoy_pct < min_eps_yoy_pct) && continue
        (f.stock_pe !== nothing && (f.stock_pe <= 0.0 || f.stock_pe > max_pe)) && continue
        score = round(
            0.35 * clamp(f.eps_yoy_pct, 0.0, 200.0) +
            0.25 * clamp(f.sales_yoy_pct, 0.0, 150.0) +
            0.25 * clamp(f.roce_pct, 0.0, 60.0) +
            0.15 * clamp(m.adr20_pct * 5.0, 0.0, 50.0);
            digits = 1,
        )
        push!(out, HighVelocityCandidate(
            clean, String(ind), f.market_cap_cr, f.stock_pe,
            f.roce_pct, f.sales_yoy_pct, f.eps_yoy_pct, f.free_float_pct,
            m.adr20_pct, m.ext_50ma_atr, score,
        ))
    end
    return sort!(out; by = c -> (-c.score, c.symbol))
end

struct WatchlistRotation
    set_a::Vector{String}
    set_b::Vector{String}
    set_c::Vector{String}
    back_watchlist::Vector{String}
    pruned_stale::Vector{String}
end

"""
    assign_rotating_watchlists(candidates, last_seen, today; max_per_set = 10, max_stale_days = 10) -> WatchlistRotation

Implements Jeff Sun's Ch. 4 / 24 Sep 2026 FAQ rotating 3-set watchlist (`Set A / B / C`)
plus a `Back Watchlist` for calibration and automatic pruning of stale names older than `max_stale_days`.
"""
function assign_rotating_watchlists(
    ranked_symbols::AbstractVector{<:AbstractString},
    last_seen::AbstractDict{String, Date},
    today::Date;
    max_per_set::Int = 10,
    max_stale_days::Int = 10,
)::WatchlistRotation
    seen = Set{String}()
    clean_ranked = String[]
    for raw in ranked_symbols
        s = uppercase(replace(strip(String(raw)), r"\.(NS|BO)$" => ""))
        (isempty(s) || s in seen) && continue
        push!(seen, s)
        push!(clean_ranked, s)
    end
    set_a = String[]
    set_b = String[]
    set_c = String[]
    back = String[]
    cap_active = 3 * max_per_set
    for (idx, sym) in enumerate(clean_ranked)
        if idx <= cap_active
            slot = mod1(idx, 3)
            slot == 1 ? push!(set_a, sym) : (slot == 2 ? push!(set_b, sym) : push!(set_c, sym))
        else
            push!(back, sym)
        end
    end
    pruned = String[]
    for (raw, dt) in last_seen
        s = uppercase(replace(strip(raw), r"\.(NS|BO)$" => ""))
        if !(s in seen) && Dates.value(today - dt) > max_stale_days
            push!(pruned, s)
        end
    end
    sort!(pruned)
    return WatchlistRotation(set_a, set_b, set_c, back, pruned)
end

struct FocusGapAssessment
    symbol::String
    gap_pct::Float64
    lod_pct_atr::Union{Float64, Nothing}
    verdict::String
    note::String
end

"""
    evaluate_focus_gap_up(symbol, open_px, prev_close, atr14; ...) -> FocusGapAssessment

Jeff Sun 17 Sep 2026 FAQ guidance for Focus names gapping up at the open:
avoid chasing big unpulled gaps; wait for M30 ORH with contained LoD <= 60% ATR.
"""
function evaluate_focus_gap_up(
    symbol::AbstractString,
    open_px::Real,
    prev_close::Real,
    atr14::Real;
    lod_px::Union{Real, Nothing} = nothing,
    max_normal_gap_pct::Float64 = 3.0,
    extreme_gap_pct::Float64 = 6.0,
)::FocusGapAssessment
    sym = uppercase(replace(strip(String(symbol)), r"\.(NS|BO)$" => ""))
    prev_close > 0 || throw(ArgumentError("prev_close must be positive"))
    gap_pct = (Float64(open_px) / Float64(prev_close) - 1.0) * 100.0
    lod_atr = (lod_px !== nothing && atr14 > 0) ? (Float64(open_px) - Float64(lod_px)) / Float64(atr14) : nothing
    if gap_pct >= extreme_gap_pct
        return FocusGapAssessment(sym, round(gap_pct; digits = 2), lod_atr, "AVOID GAP CHASE", "Gap >= $(extreme_gap_pct)% — wait for Day-2/3 pullback or PEG coil")
    elseif gap_pct >= max_normal_gap_pct
        if lod_atr !== nothing && lod_atr > 0.60
            return FocusGapAssessment(sym, round(gap_pct; digits = 2), round(lod_atr; digits = 3), "PASS — WIDE LOD", "Gap >= $(max_normal_gap_pct)% with LoD > 60% ATR")
        end
        return FocusGapAssessment(sym, round(gap_pct; digits = 2), lod_atr === nothing ? nothing : round(lod_atr; digits = 3), "WAIT M30 ORH", "Elevated gap — require M30 ORH hold & PVol >= 1.5x")
    else
        return FocusGapAssessment(sym, round(gap_pct; digits = 2), lod_atr === nothing ? nothing : round(lod_atr; digits = 3), "NORMAL", "Contained open gap; apply standard 09:45 ORH rules")
    end
end

"""
    detect_failed_breakout_reclaim(s::DailyOHLCV; lookback = 20, max_days_since_fail = 5) -> Bool

Jeff Sun 16 Sep 2026 FAQ: detect a stock that attempted a breakout above a prior `lookback`-bar
high within the last `max_days_since_fail` sessions, closed back below it (shakeout),
and now closes back above the prior high on the latest bar.
"""
function detect_failed_breakout_reclaim(
    s::DailyOHLCV;
    lookback::Int = 20,
    max_days_since_fail::Int = 5,
)::Bool
    n = length(s.close)
    n < lookback + max_days_since_fail + 2 && return false
    ref_end = n - max_days_since_fail - 1
    ref_start = max(1, ref_end - lookback + 1)
    pivot = maximum(@view s.high[ref_start:ref_end])
    isfinite(pivot) && pivot > 0.0 || return false
    tried = false
    failed = false
    for i in (ref_end + 1):(n - 1)
        if s.high[i] > pivot
            tried = true
        end
        if tried && s.close[i] < pivot
            failed = true
        end
    end
    return failed && s.close[n] > pivot && s.close[n] >= s.open[n]
end

struct RestraintChecklistResult
    allow_entry::Bool
    caution_count::Int
    reasons_to_avoid::Vector{String}
end

"""
    check_control_and_restraint(; ...) -> RestraintChecklistResult

Implements Jeff Sun Rule #17 (`JS-RULE17-01`: *"Seek reasons to avoid a trade"*).
Returns `allow_entry = false` if any hard veto applies or `caution_count >= max_cautions`.
"""
function check_control_and_restraint(;
    nifty_ext_atr::Union{Real, Nothing} = nothing,
    nifty_pause_atr::Float64 = 6.0,
    nifty_up_streak::Int = 0,
    days_since_pivot::Int = 0,
    lod_pct_atr::Union{Real, Nothing} = nothing,
    linearity_r2::Union{Real, Nothing} = nothing,
    gap_resistance::Bool = false,
    earnings_clear::Bool = true,
    max_cautions::Int = 2,
)::RestraintChecklistResult
    reasons = String[]
    hard_veto = false
    if nifty_ext_atr !== nothing && nifty_ext_atr > nifty_pause_atr
        push!(reasons, "HARD: Nifty ext $(round(nifty_ext_atr; digits=1))x > $(nifty_pause_atr)x ATR")
        hard_veto = true
    end
    if gap_resistance
        push!(reasons, "HARD: Overhead gap resistance")
        hard_veto = true
    end
    if !earnings_clear
        push!(reasons, "HARD: Earnings check stale or within 5 trading days")
        hard_veto = true
    end
    if lod_pct_atr !== nothing && lod_pct_atr > 0.60
        push!(reasons, "HARD: LoD $(round(lod_pct_atr * 100; digits=0))% > 60% ATR cap")
        hard_veto = true
    elseif lod_pct_atr !== nothing && lod_pct_atr > 0.50
        push!(reasons, "CAUTION: LoD $(round(lod_pct_atr * 100; digits=0))% > 50% strict target")
    end
    if days_since_pivot > 0
        push!(reasons, "CAUTION: Missed pivot (P+$(days_since_pivot)d anti-chase)")
    end
    if nifty_up_streak >= 4
        push!(reasons, "CAUTION: Nifty $(nifty_up_streak)-day up streak")
    end
    if linearity_r2 !== nothing && linearity_r2 < 0.55
        push!(reasons, "CAUTION: Choppy linearity (R²=$(round(linearity_r2; digits=2)) < 0.55)")
    end
    return RestraintChecklistResult(!hard_veto && length(reasons) < max_cautions, length(reasons), reasons)
end

struct DPExitModeCue
    recommended_mode::String
    one_r_inr::Float64
    three_exit_dp_inr::Float64
    dp_pct_of_1r::Float64
    min_capital_for_3exit::Float64
    note::String
end

"""
    dp_exit_mode_cue(capital_inr, risk_pct; dp_per_sell_day = 15.34, max_dp_share_of_r = 0.10) -> DPExitModeCue

Non-blocking exit-structure indicator (ADR-0005): compares 3 staggered CDSL DP charges
against `1R`, recommending `1-EXIT (10-DMA)` while DP drag exceeds `max_dp_share_of_r`.
"""
function dp_exit_mode_cue(
    capital_inr::Real,
    risk_pct::Real;
    dp_per_sell_day::Float64 = 15.34,
    max_dp_share_of_r::Float64 = 0.10,
)::DPExitModeCue
    one_r = Float64(capital_inr) * Float64(risk_pct)
    dp3 = 3.0 * dp_per_sell_day
    share = one_r > 0 ? dp3 / one_r : 1.0
    min_cap = Float64(risk_pct) > 0 ? dp3 / (max_dp_share_of_r * Float64(risk_pct)) : Inf
    if share > max_dp_share_of_r
        return DPExitModeCue(
            "1-EXIT (10-DMA, DP-Aware)",
            round(one_r; digits = 2),
            round(dp3; digits = 2),
            round(share * 100.0; digits = 1),
            round(min_cap; digits = 0),
            "3-exit DP is $(round(share * 100.0; digits=1))% of 1R (> $(round(max_dp_share_of_r * 100; digits=0))%). Favor 1-exit trail until capital >= ₹$(round(Int, min_cap)).",
        )
    else
        return DPExitModeCue(
            "3-EXIT (1/3 Ladder)",
            round(one_r; digits = 2),
            round(dp3; digits = 2),
            round(share * 100.0; digits = 1),
            round(min_cap; digits = 0),
            "3-exit DP is $(round(share * 100.0; digits=1))% of 1R — full 1/3 staggered ladder efficient.",
        )
    end
end
