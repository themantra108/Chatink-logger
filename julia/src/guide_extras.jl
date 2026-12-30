"""
Additional Jeff Sun guide modules adapted for NSE cash (CNC) long-only trading.
These do NOT alter live thresholds in `config/tracker.json`:
- Strongest Movers weekly screeners (1W > 20%, 1M > 30%, 3M > 50%, 6M > 100%)
- Capital-by-ADR% position-sizing reference table (30% / 50% / 60% LoD)
- "Never lose two weeks' gains in a single day" daily drawdown guard
- Index extension read covering both upside (4x pause, 6-7x caution) and extreme downside (-4x / -6x)
- Post-market routine split (Up Day vs Down Day) and Stalk -> Focus promotion checklist
"""

# ---------------------------------------------------------------------------
# 1. Strongest Movers weekly screeners (adapted from Jeff Sun Ch. 3 / X)
# ---------------------------------------------------------------------------

struct StrongestMoverRow
    symbol::String
    industry::String
    close::Float64
    adr20_pct::Float64
    avg_to_cr::Float64
    ret_1w_pct::Union{Float64, Nothing}
    ret_1m_pct::Union{Float64, Nothing}
    ret_3m_pct::Union{Float64, Nothing}
    ret_6m_pct::Union{Float64, Nothing}
    rvol50::Union{Float64, Nothing}
    buckets_hit::Vector{String}
end

struct StrongestMoversReport
    movers_1w::Vector{StrongestMoverRow}
    movers_1m::Vector{StrongestMoverRow}
    movers_3m::Vector{StrongestMoverRow}
    movers_6m::Vector{StrongestMoverRow}
    multi_bucket::Vector{StrongestMoverRow}
    min_liq_cr::Float64
    excluded_industries::Vector{String}
end

"""
    screen_strongest_movers(metrics, cfg; min_liq_cr, exclude_industries = []) -> StrongestMoversReport

Weekly momentum screeners adapted from Jeff Sun's guide to NSE liquidity (₹ Cr):
- `1W > 20%` (5 sessions)
- `1M > 30%` (21 sessions)
- `3M > 50%` (63 sessions)
- `6M > 100%` (126 sessions)
"""
function screen_strongest_movers(
    stock_rows::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    min_liq_cr::Float64 = dispatch_rule(cfg, "Equity").min_liq_cr,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::StrongestMoversReport
    m1w = StrongestMoverRow[]
    m1m = StrongestMoverRow[]
    m3m = StrongestMoverRow[]
    m6m = StrongestMoverRow[]
    multi = StrongestMoverRow[]

    for r in stock_rows
        _industry_excluded(r.industry, exclude_industries) && continue
        (r.avg_to_cr !== nothing && r.avg_to_cr >= min_liq_cr) || continue
        (r.adr20_pct !== nothing && r.adr20_pct >= 2.0) || continue

        ret1w = return_pct_over(r.history, 5)
        ret1m = return_pct_over(r.history, 21)
        ret3m = return_pct_over(r.history, 63)
        ret6m = return_pct_over(r.history, 126)
        rv50 = rvol50(r.history)

        buckets = String[]
        ret1w !== nothing && ret1w >= 20.0 && push!(buckets, "1W>20%")
        ret1m !== nothing && ret1m >= 30.0 && push!(buckets, "1M>30%")
        ret3m !== nothing && ret3m >= 50.0 && push!(buckets, "3M>50%")
        ret6m !== nothing && ret6m >= 100.0 && push!(buckets, "6M>100%")
        isempty(buckets) && continue

        row = StrongestMoverRow(
            r.symbol, r.industry, r.close, r.adr20_pct, r.avg_to_cr,
            ret1w, ret1m, ret3m, ret6m, rv50, buckets,
        )
        "1W>20%" in buckets && push!(m1w, row)
        "1M>30%" in buckets && push!(m1m, row)
        "3M>50%" in buckets && push!(m3m, row)
        "6M>100%" in buckets && push!(m6m, row)
        length(buckets) >= 2 && push!(multi, row)
    end

    sort!(m1w; by = x -> -(x.ret_1w_pct === nothing ? -1e18 : x.ret_1w_pct))
    sort!(m1m; by = x -> -(x.ret_1m_pct === nothing ? -1e18 : x.ret_1m_pct))
    sort!(m3m; by = x -> -(x.ret_3m_pct === nothing ? -1e18 : x.ret_3m_pct))
    sort!(m6m; by = x -> -(x.ret_6m_pct === nothing ? -1e18 : x.ret_6m_pct))
    sort!(multi; by = x -> (-length(x.buckets_hit), -(x.ret_1m_pct === nothing ? -1e18 : x.ret_1m_pct)))

    return StrongestMoversReport(m1w, m1m, m3m, m6m, multi, min_liq_cr, String[String(x) for x in exclude_industries])
end

# ---------------------------------------------------------------------------
# 2. Capital-by-ADR% position-sizing reference table (Ch. 9)
# ---------------------------------------------------------------------------

struct SizingTableRow
    adr_pct::Float64
    lod_frac::Float64
    stop_dist_pct::Float64
    risk_inr::Float64
    notional_by_risk_inr::Float64
    capped_notional_inr::Float64
    position_pct_of_capital::Float64
    binding_constraint::String # "25% CAP" or "1R RISK"
end

"""
    build_sizing_table(cfg; risk_pct = active regime, adr_tiers = ..., lod_fracs = [0.30, 0.50, 0.60])

Build Jeff Sun's capital-by-ADR% sizing table adapted for the active account capital,
risk %, and max single-position cap.
"""
function build_sizing_table(
    cfg::TrackerConfig;
    risk_pct::Float64 = cfg.rules.risk_pct[cfg.rules.active_regime],
    adr_tiers::AbstractVector{<:Real} = [2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0],
    lod_fracs::AbstractVector{<:Real} = [0.30, 0.50, 0.60],
)::Vector{SizingTableRow}
    cap = cfg.rules.capital_inr
    max_notional = cap * cfg.rules.max_single_pos_pct
    one_r = cap * risk_pct
    rows = SizingTableRow[]
    for adr in adr_tiers, lf in lod_fracs
        stop_pct = Float64(adr) * Float64(lf) # approximate ATR% ≈ ADR%
        by_risk = stop_pct > 0.0 ? (one_r / (stop_pct / 100.0)) : max_notional
        capped = min(by_risk, max_notional)
        binding = by_risk > max_notional ? "CAP ($(round(Int, cfg.rules.max_single_pos_pct * 100))%)" : "1R RISK"
        push!(
            rows,
            SizingTableRow(
                Float64(adr),
                Float64(lf),
                round(stop_pct; digits = 2),
                round(one_r; digits = 2),
                round(by_risk; digits = 2),
                round(capped; digits = 2),
                round(capped / cap * 100.0; digits = 1),
                binding,
            ),
        )
    end
    return rows
end

# ---------------------------------------------------------------------------
# 3. "Never lose two weeks' gains in a single day" drawdown guard (Ch. 7)
# ---------------------------------------------------------------------------

struct DrawdownGuardStatus
    status::String # "CLEAR", "CAUTION", or "STOP_TRADING_TODAY"
    day_pnl::Float64
    prior_two_weeks_gain::Float64
    pct_of_2w_gain_lost::Union{Float64, Nothing}
    message::String
end

"""
    check_two_week_drawdown_guard(day_pnl, prior_two_weeks_gain; caution_frac = 0.5, max_loss_when_flat_r = 2.0, one_r = 192.5)

Enforce Jeff Sun's risk rule: never lose two weeks' gains in a single day.
"""
function check_two_week_drawdown_guard(
    day_pnl::Real,
    prior_two_weeks_gain::Real;
    caution_frac::Float64 = 0.5,
    max_loss_when_flat_r::Float64 = 2.0,
    one_r::Float64 = 192.5,
)::DrawdownGuardStatus
    dp = Float64(day_pnl)
    twg = Float64(prior_two_weeks_gain)
    if dp >= 0.0
        return DrawdownGuardStatus("CLEAR", dp, twg, 0.0, "Positive/flat day — no drawdown warning.")
    end
    loss = -dp
    if twg > 0.0
        frac = loss / twg
        if loss >= twg
            return DrawdownGuardStatus("STOP_TRADING_TODAY", dp, twg, round(frac * 100.0; digits = 1), "Lost >=100% of prior 2-week gain today — stop adding new risk.")
        elseif frac >= caution_frac
            return DrawdownGuardStatus("CAUTION", dp, twg, round(frac * 100.0; digits = 1), "Lost >=$(round(Int, caution_frac * 100))% of prior 2-week gain — tighten stops, avoid new entries.")
        else
            return DrawdownGuardStatus("CLEAR", dp, twg, round(frac * 100.0; digits = 1), "Drawdown within 2-week gain buffer.")
        end
    else
        limit = max_loss_when_flat_r * one_r
        if loss >= limit
            return DrawdownGuardStatus("STOP_TRADING_TODAY", dp, twg, nothing, "No 2-week gain buffer and daily loss exceeds $(max_loss_when_flat_r)R — stand aside.")
        end
        return DrawdownGuardStatus("CAUTION", dp, twg, nothing, "Prior 2-week gain is <= 0 — keep risk selective.")
    end
end

# ---------------------------------------------------------------------------
# 4. Index extension read (upside pause/caution + extreme downside, Ch. 5)
# ---------------------------------------------------------------------------

struct IndexExtensionRead
    nifty_ext_atr::Union{Float64, Nothing}
    zone::String # "DATA_MISSING", "EXTREME_DOWNSIDE", "OVERSOLD", "NORMAL", "PAUSE_NEW_RISK", "EXTREME_UPSIDE_CAUTION"
    note::String
    blocks_new_risk::Bool
end

"""
    classify_index_extension(nifty_ext_atr, cfg; upside_extreme_atr = 6.0, downside_extreme_atr = -6.0)

Classify Nifty 50 ATR extension from its 50-DMA covering both the live v4.0.0 upside
pause (>4x ATR), Jeff Sun's original 6-7x ATR upside caution, and extreme downside extension.
"""
function classify_index_extension(
    nifty_ext_atr::Union{Real, Nothing},
    cfg::TrackerConfig;
    upside_extreme_atr::Float64 = 6.0,
    downside_extreme_atr::Float64 = -6.0,
)::IndexExtensionRead
    nifty_ext_atr === nothing && return IndexExtensionRead(nothing, "DATA_MISSING", "Check Nifty 50 feed.", true)
    x = Float64(nifty_ext_atr)
    pause = cfg.rules.nifty_extension_pause_atr
    if x > upside_extreme_atr || (pause >= upside_extreme_atr && x > pause)
        return IndexExtensionRead(x, "EXTREME_UPSIDE_CAUTION", "Nifty >$(upside_extreme_atr)x ATR above 50-DMA (Jeff Sun 6-7x caution zone) — protect gains.", true)
    elseif x > pause
        return IndexExtensionRead(x, "PAUSE_NEW_RISK", "Nifty >$(pause)x ATR above 50-DMA — new-risk pause.", true)
    elseif x <= downside_extreme_atr
        return IndexExtensionRead(x, "EXTREME_DOWNSIDE", "Nifty <=$(downside_extreme_atr)x ATR below 50-DMA — capitulation watch; wait for reclaim + LoD stop.", false)
    elseif x <= -pause
        return IndexExtensionRead(x, "OVERSOLD", "Nifty <=-$(pause)x ATR below 50-DMA — defensive; watch RS leaders holding 10/20-DMA.", false)
    else
        return IndexExtensionRead(x, "NORMAL", "Nifty within normal ATR band around 50-DMA.", false)
    end
end

# ---------------------------------------------------------------------------
# 5. Post-market routine split (Up Day vs Down Day) & Stalk -> Focus checklist
# ---------------------------------------------------------------------------

struct PostMarketRoutine
    session_type::String # "UP_DAY", "DOWN_DAY", or "FLAT_DAY"
    nifty_change_pct::Union{Float64, Nothing}
    focus_note::String
    checklist::Vector{String}
    stalk_to_focus_gates::Vector{String}
end

"""
    build_post_market_routine(nifty_series, cfg) -> PostMarketRoutine

Produce Jeff Sun's up-day vs down-day post-market checklist adapted to NSE (post-16:45 IST)
and the Stalk -> Focus promotion gates.
"""
function build_post_market_routine(nifty_series::OHLCVSeries, cfg::TrackerConfig)::PostMarketRoutine
    n = filter_valid(nifty_series)
    chg = (length(n) >= 2 && n.close[end - 1] > 0) ? ((n.close[end] / n.close[end - 1] - 1.0) * 100.0) : nothing
    s_type = if chg === nothing
        "FLAT_DAY"
    elseif chg >= 0.25
        "UP_DAY"
    elseif chg <= -0.25
        "DOWN_DAY"
    else
        "FLAT_DAY"
    end

    focus_note, checklist = if s_type == "DOWN_DAY"
        (
            "Down-day scan: hunt relative strength & resilience — stocks green or holding 10/20-DMA on a red Nifty day.",
            [
                "Review open positions first: check <10-DMA breach cues & hard stops for Zerodha Kite.",
                "Run resilience scan: filter Stage 2 names closing positive or flat while Nifty fell.",
                "Check leading 1M RS industries holding above 50-DMA.",
                "Prune loose/broken setups from Stalk & Focus lists; do NOT force trades.",
                "Confirm tomorrow's IN macro events & earnings inside 10 days.",
            ],
        )
    elseif s_type == "UP_DAY"
        (
            "Up-day scan: hunt tight consolidations (R84/R90/R95) and verify extension before chasing.",
            [
                "Review open positions: check T+1/T+2 +2R trim, T+3 flat trim/BE move, and T3 (50-DMA + 8 ATR).",
                "Check Nifty up-day streak (>=4 days caution) and ATR extension from 50-DMA.",
                "Run evening Stage 2 + tightness scan (R84/R90/R95) and rank by 1M RS vs Nifty.",
                "Promote only tight, linear A-rated bases within the regime extension cap (never chase missed pivots).",
                "Set Kite/TradingView alerts at expected 09:45 M30 ORH triggers; confirm live prices on Kite.",
            ],
        )
    else
        (
            "Flat/inside day: focus on base tightness and next-day readiness.",
            [
                "Review open positions for stall cues (>=3d held and <+0.5R) and 10-DMA trailing stops.",
                "Scan R84/R90 inside-day and Bullish Harami (R95) contractions inside Focus & Stalk lists.",
                "Check industry concentration warning (2+ names in same industry).",
                "Prepare next session max-3 entry priority queue; verify delayed-data caveat.",
            ],
        )
    end

    gates = [
        "Stage 2 confirmed: Close > 50-DMA > 200-DMA and rising 200-DMA (JS-STAGE-01)",
        "Liquidity & ADR pass active regime ($(cfg.rules.active_regime): >=₹$(dispatch_rule(cfg, "Equity").min_liq_cr) Cr, >=$(dispatch_rule(cfg, "Equity").min_adr20_pct)% ADR)",
        "50-DMA extension <= $(dispatch_rule(cfg, "Equity").max_ext_50ma_atr)x ATR (original guide hard rule: 4.0x)",
        "Chart Gate = A-Rated (VCP+Linear) with no loose prior price action (JS-CHART-01)",
        "Gap resistance = N (JS-GAP-01)",
        "Earnings verified 'None in 10d' within last $(cfg.rules.earnings_check_valid_trading_days) trading days (JS-EARN-01)",
    ]
    return PostMarketRoutine(s_type, chg === nothing ? nothing : round(chg; digits = 2), focus_note, checklist, gates)
end
