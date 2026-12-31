"""
Jeff Sun Screener Suite adapted for Indian markets (NSE cash CNC, long-only, ₹ Cr liquidity).
Implements the concrete price/volume/MA/RS screeners from Chapters 2, 3, 4, and 5 of
https://jfsrev.substack.com/p/my-trading-tools-process-routine:

1.  Stage 2 Trend Leaders          (`screen_stage2_trend`)
2.  MA Contraction / Spring Coil   (`screen_ma_contraction`, 10/20/50/100/150/200 DMA)
3.  VCP & Daily Tightness          (`screen_vcp_tightness`, R84/R90/R95 + 5v20 range ratio)
4.  Pocket Pivots (Nitin R)        (`screen_pocket_pivots`)
5.  High-ADR Momentum (5%+ pref.)  (`screen_high_adr_momentum`)
6.  IPO Base (<252 bars)           (`screen_ipo_base`)
7.  Liquid NSE ETFs (RVOL-exempt)  (`screen_liquid_etfs`)
8.  Mega-Cap Liquid (RVOL-exempt)  (`screen_megacap_liquid`, >= ₹500 Cr avg turnover)
9.  Gap-Up Continuation (5%+ gap)  (`screen_gap_up_continuation`)
10. Intraday / Shakeout Reversal   (`screen_reversal_setups`)
11. Down-Day Resilience & VARS     (`screen_resilience_rs`)
12. Mean-Reversion Pullback        (`screen_mean_reversion_pullback`, Ch. 3 watchlist screen)
13. Focus Intraday Reversal        (`screen_focus_intraday_reversal`, Ch. 16 FAQ Sept 2026)
14. High ADR% + Inside Day         (`screen_high_adr_inside_day`, Ch. 3 BONUS scan)
15. PEG Delayed Reaction (PEAD)    (`screen_peg_delayed_reaction`, Ch. 3 / Ch. 16 Sept 2026)

Note: Fundamental filters (EPS/Sales YoY, Float, Institutional Transactions) are omitted from
automated Yahoo chart screens because chart JSON does not supply those fields; verify on
Screener.in / TradingView before promoting to Focus List.
"""

struct ScreenerHit
    screener::String
    symbol::String
    industry::String
    close::Float64
    adr20_pct::Union{Float64, Nothing}
    avg_to_cr::Union{Float64, Nothing}
    ext_50ma_atr::Union{Float64, Nothing}
    rvol50::Union{Float64, Nothing}
    score::Float64
    detail::String
end

struct ScreenerSuiteReport
    as_of::Union{Date, Nothing}
    scanned_n::Int
    excluded_industries::Vector{String}
    stage2_trend::Vector{ScreenerHit}
    ma_contraction::Vector{ScreenerHit}
    vcp_tightness::Vector{ScreenerHit}
    pocket_pivots::Vector{ScreenerHit}
    high_adr_momentum::Vector{ScreenerHit}
    ipo_base::Vector{ScreenerHit}
    liquid_etfs::Vector{ScreenerHit}
    megacap_liquid::Vector{ScreenerHit}
    gap_up_continuation::Vector{ScreenerHit}
    reversal_setups::Vector{ScreenerHit}
    resilience_rs::Vector{ScreenerHit}
    mean_reversion_pullback::Vector{ScreenerHit}
    focus_intraday_reversal::Vector{ScreenerHit}
    high_adr_inside_day::Vector{ScreenerHit}
    peg_delayed_reaction::Vector{ScreenerHit}
end

function _is_etf_symbol(symbol::AbstractString, industry::AbstractString = "")::Bool
    sym = uppercase(strip(symbol))
    return occursin("ETF", uppercase(industry)) ||
           endswith(sym, "BEES") ||
           endswith(sym, "ETF") ||
           sym in ("MON100", "EQUAL50ADD", "LIQUIDBEES", "MAFANG")
end

function _hit(
    name::AbstractString,
    m::StockMetrics,
    score::Real,
    detail::AbstractString;
    rv50::Union{Float64, Nothing} = rvol50(m.history),
)::ScreenerHit
    return ScreenerHit(
        String(name),
        m.symbol,
        m.industry,
        m.close,
        m.adr20_pct,
        m.avg_to_cr,
        m.ext_50ma_atr,
        rv50,
        Float64(score),
        String(detail),
    )
end

function _eligible_equity(
    m::StockMetrics,
    cfg::TrackerConfig;
    min_liq_cr::Float64 = dispatch_rule(cfg, "Equity").min_liq_cr,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Bool
    _is_etf_symbol(m.symbol, m.industry) && return false
    is_health_pharma_excluded(m.symbol, m.industry, exclude_industries) && return false
    return m.avg_to_cr !== nothing && m.avg_to_cr >= min_liq_cr
end

function _range_contraction_ratio(raw_series::OHLCVSeries; short_n::Int = 5, long_n::Int = 20)::Union{Float64, Nothing}
    s = filter_valid(raw_series)
    n = length(s)
    n < long_n && return nothing
    ranges = [s.low[i] > 0 ? (s.high[i] / s.low[i] - 1.0) : NaN for i in (n - long_n + 1):n]
    all(isfinite, ranges) || return nothing
    short_avg = mean(@view ranges[(end - short_n + 1):end])
    long_avg = mean(ranges)
    long_avg <= 0.0 && return nothing
    return short_avg / long_avg
end

"""1. Stage 2 Trend Leaders inside active regime cap (default 4.0x ATR under Jeff original guide)."""
function screen_stage2_trend(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "Equity")
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; min_liq_cr = rule.min_liq_cr, exclude_industries = exclude_industries) || continue
        m.stage2 || continue
        (m.adr20_pct !== nothing && m.adr20_pct >= rule.min_adr20_pct) || continue
        (m.ext_50ma_atr !== nothing && 0.0 <= m.ext_50ma_atr <= rule.max_ext_50ma_atr) || continue
        score = m.ret_1m_pct === nothing ? 0.0 : m.ret_1m_pct
        push!(hits, _hit("Stage2", m, score, @sprintf("Ext=%.2fx ATR | 1M=%.1f%%", m.ext_50ma_atr, score)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""2. MA Contraction / Spring Coil across all 6 Jeff Sun MAs (10/20/50/100/150/200 DMA)."""
function screen_ma_contraction(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    max_spread_pct::Float64 = 12.0,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.sma50 !== nothing && m.close >= m.sma50) || continue
        spread = ma_contraction_spread(m.history)
        (spread !== nothing && spread <= max_spread_pct) || continue
        push!(hits, _hit("MA_Contraction", m, -spread, @sprintf("6-MA spread=%.1f%%", spread)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""3. VCP & Daily Tightness (R84 / R90 / R95 or 5D vs 20D range ratio <= 0.70)."""
function screen_vcp_tightness(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    max_ratio::Float64 = 0.70,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        m.above_50dma || continue
        sc = compute_screens(m.history)
        ratio = _range_contraction_ratio(m.history)
        tight_flag = sc.r84 == "YES" || sc.r90 == "YES" || sc.r95 == "YES"
        tight_range = ratio !== nothing && ratio <= max_ratio
        (tight_flag || tight_range) || continue
        tags = String[]
        sc.r84 == "YES" && push!(tags, "R84")
        sc.r90 == "YES" && push!(tags, "R90")
        sc.r95 == "YES" && push!(tags, "R95")
        ratio !== nothing && push!(tags, @sprintf("5/20=%.2f", ratio))
        score = (tight_flag ? 10.0 : 0.0) + (ratio === nothing ? 0.0 : (1.0 - ratio) * 10.0)
        push!(hits, _hit("VCP_Tight", m, score, join(tags, " ")))
    end
    return sort!(hits; by = h -> -h.score)
end

"""4. Pocket Pivots (Nitin R / Jeff Guide R51): up-day volume > max down-day vol in prior 10 bars."""
function screen_pocket_pivots(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    lookback::Int = 10,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.above_20dma && m.above_50dma) || continue
        is_pocket_pivot(m.history; lookback = lookback) || continue
        rv = rvol50(m.history)
        score = rv === nothing ? 1.0 : rv
        push!(hits, _hit("PocketPivot", m, score, @sprintf("PP(%dD) | RVOL50=%.2fx", lookback, score); rv50 = rv))
    end
    return sort!(hits; by = h -> -h.score)
end

"""5. High-ADR Momentum (Jeff infographic prefers 5%+ ADR% with multi-timeframe strength)."""
function screen_high_adr_momentum(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    min_adr_pct::Float64 = 5.0,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "Equity")
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.adr20_pct !== nothing && m.adr20_pct >= min_adr_pct) || continue
        m.stage2 || continue
        (m.ext_50ma_atr !== nothing && 0.0 <= m.ext_50ma_atr <= rule.max_ext_50ma_atr) || continue
        r1m = return_pct_over(m.history, 21)
        r3m = return_pct_over(m.history, 63)
        score = (r1m === nothing ? 0.0 : r1m) + 0.5 * (r3m === nothing ? 0.0 : r3m)
        push!(hits, _hit("HighADR_5+", m, score, @sprintf("ADR=%.1f%% | 1M=%.1f%% | 3M=%.1f%%", m.adr20_pct, r1m === nothing ? 0.0 : r1m, r3m === nothing ? 0.0 : r3m)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""6. IPO Base (<252 trading bars, holding within 25% of IPO high and above 20-DMA)."""
function screen_ipo_base(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    max_bars::Int = 252,
    max_off_high_pct::Float64 = -25.0,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        n = length(m.history)
        (25 <= n < max_bars) || continue
        (m.above_20dma && m.off_52w_high_pct !== nothing && m.off_52w_high_pct >= max_off_high_pct) || continue
        push!(hits, _hit("IPO_Base", m, m.off_52w_high_pct, @sprintf("%d bars | OffHigh=%.1f%%", n, m.off_52w_high_pct)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""7. Liquid NSE ETFs (exempt from the RVOL gate per Jeff Hard Rule 4)."""
function screen_liquid_etfs(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "ETF")
    hits = ScreenerHit[]
    for m in metrics
        _is_etf_symbol(m.symbol, m.industry) || continue
        (m.avg_to_cr !== nothing && m.avg_to_cr >= rule.min_liq_cr) || continue
        (m.adr20_pct !== nothing && m.adr20_pct >= rule.min_adr20_pct) || continue
        score = m.ret_1m_pct === nothing ? 0.0 : m.ret_1m_pct
        ext_s = m.ext_50ma_atr === nothing ? "—" : @sprintf("%.2fx", m.ext_50ma_atr)
        push!(hits, _hit("LiquidETF", m, score, "RVOL-exempt | Ext=$(ext_s) ATR"))
    end
    return sort!(hits; by = h -> -h.score)
end

"""8. Mega-Cap Liquid Watchlist (>= ₹500 Cr avg daily turnover, RVOL-exempt per Jeff Hard Rule 4)."""
function screen_megacap_liquid(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "MegaCap")
    hits = ScreenerHit[]
    for m in metrics
        _is_etf_symbol(m.symbol, m.industry) && continue
        _industry_excluded(m.industry, exclude_industries) && continue
        (m.avg_to_cr !== nothing && m.avg_to_cr >= rule.min_liq_cr) || continue
        (m.above_50dma) || continue
        score = m.avg_to_cr
        push!(hits, _hit("MegaCap", m, score, @sprintf("TO=₹%.0f Cr | RVOL-exempt", m.avg_to_cr)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""9. Gap-Up Continuation (>= 5% open gap vs prior close with RVOL >= 1.5x)."""
function screen_gap_up_continuation(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    min_gap_pct::Float64 = 5.0,
    min_rvol::Float64 = cfg.rules.min_rvol,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        s = m.history
        length(s) >= 2 || continue
        prev_c = s.close[end - 1]
        prev_c > 0.0 || continue
        gap_pct = (s.open[end] / prev_c - 1.0) * 100.0
        rv = rvol_ratio(s; lookback = cfg.rules.rvol_lookback)
        (gap_pct >= min_gap_pct && rv !== nothing && rv >= min_rvol && s.close[end] >= s.open[end]) || continue
        push!(hits, _hit("GapUp_Cont", m, gap_pct * rv, @sprintf("Gap=+%.1f%% | RVOL%d=%.2fx", gap_pct, cfg.rules.rvol_lookback, rv); rv50 = rvol50(s)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""10. Reversal / Shakeout Reclaim (R85 Bullish reversal candles or undercut + strong close)."""
function screen_reversal_setups(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        s = m.history
        length(s) >= 2 || continue
        sc = compute_screens(s)
        c_range = s.high[end] - s.low[end]
        close_pos = c_range > 0.0 ? (s.close[end] - s.low[end]) / c_range : 0.0
        shakeout = s.low[end] < s.low[end - 1] && s.close[end] > s.close[end - 1] && close_pos >= 0.65
        has_bull = occursin("Hammer", sc.r85) || occursin("Bullish Engulfing", sc.r85) ||
                   occursin("Bullish Harami", sc.r85) || occursin("Kicking Bullish", sc.r85) ||
                   occursin("Long Lower Shadow", sc.r85)
        (shakeout || has_bull) || continue
        detail = shakeout ? "ShakeoutReclaim $(sc.r85)" : sc.r85
        rv = rvol50(s)
        push!(hits, _hit("Reversal", m, close_pos + (rv === nothing ? 0.0 : 0.25 * rv), strip(detail); rv50 = rv))
    end
    return sort!(hits; by = h -> -h.score)
end

"""11. Resilience & VARS Leaders (holding >10-DMA & green/flat, ranked by VARS vs Nifty)."""
function screen_resilience_rs(
    metrics::AbstractVector{StockMetrics},
    nifty::Union{OHLCVSeries, Nothing},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.sma10 !== nothing && m.close >= m.sma10 && m.above_50dma) || continue
        s = m.history
        length(s) >= 2 || continue
        day_ret = s.close[end - 1] > 0.0 ? (s.close[end] / s.close[end - 1] - 1.0) * 100.0 : 0.0
        day_ret >= 0.0 || continue
        v_score = nifty !== nothing ? vars_score(s, nifty) : nothing
        score = v_score === nothing ? day_ret : v_score
        label = v_score === nothing ? @sprintf("Day=+%.1f%%", day_ret) : @sprintf("VARS=%.2f | Day=+%.1f%%", v_score, day_ret)
        push!(hits, _hit("Resilience_VARS", m, score, label))
    end
    return sort!(hits; by = h -> -h.score)
end

"""12. Mean-Reversion Pullback (Ch. 3 watchlist screen: Stage 2 pulling back <=1.0x ATR to rising 10/20-DMA)."""
function screen_mean_reversion_pullback(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
    max_dist_atr::Float64 = 1.0,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.stage2 && m.above_50dma && m.atr14 !== nothing && m.atr14 > 0.0) || continue
        ma_ref = (m.sma20 !== nothing && m.sma10 !== nothing) ? min(m.sma10, m.sma20) : (m.sma20 !== nothing ? m.sma20 : m.sma10)
        ma_ref === nothing && continue
        dist_atr = (m.close - ma_ref) / m.atr14
        (-0.5 <= dist_atr <= max_dist_atr) || continue
        # Pullback tightness bonus: prefer low recent extension from 50-DMA
        score = max(0.0, 2.0 - abs(dist_atr))
        push!(hits, _hit("MeanRev_Pullback", m, score, @sprintf("DistTo10/20MA=%.2fxATR", dist_atr)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""13. Focus Intraday Reversal (Ch. 16 FAQ Sept 2026: undercut prior low & reclaim upper 30% of daily bar)."""
function screen_focus_intraday_reversal(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        m.above_50dma || continue
        s = m.history
        n = length(s)
        n >= 3 || continue
        rng = s.high[n] - s.low[n]
        rng > 0.0 || continue
        undercut = s.low[n] < s.low[n - 1]
        close_pos = (s.close[n] - s.low[n]) / rng
        (undercut && close_pos >= 0.70 && s.close[n] > s.open[n]) || continue
        lin = price_linearity_score(s)
        score = close_pos * 100.0 + (lin.score === nothing ? 0.0 : lin.score * 20.0)
        push!(hits, _hit("Focus_IntradayRev", m, score, @sprintf("ClosePos=%.0f%% | UndercutPriorLow", close_pos * 100.0)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""14. High ADR% + Inside Day (Ch. 3 BONUS scan: Stage 2, ADR20 >= 4%, strict inside bar contracting range)."""
function screen_high_adr_inside_day(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    min_adr_pct::Float64 = 4.0,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "Equity")
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.stage2 && m.above_50dma) || continue
        (m.adr20_pct !== nothing && m.adr20_pct >= min_adr_pct) || continue
        (m.ext_50ma_atr !== nothing && 0.0 <= m.ext_50ma_atr <= rule.max_ext_50ma_atr) || continue
        s = m.history
        n = length(s)
        n >= 2 || continue
        inside = s.high[n] <= s.high[n - 1] && s.low[n] >= s.low[n - 1]
        inside || continue
        prev_rng = s.high[n - 1] - s.low[n - 1]
        cur_rng = s.high[n] - s.low[n]
        tight_pct = prev_rng > 0.0 ? round((cur_rng / prev_rng) * 100.0; digits = 0) : 0.0
        score = m.adr20_pct * 10.0 + (100.0 - tight_pct) * 0.2
        push!(hits, _hit("HighADR_InsideDay", m, score, @sprintf("ID=%.0f%% of prev | ADR=%.1f%%", tight_pct, m.adr20_pct)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""
    screen_peg_delayed_reaction(metrics, cfg; ...) -> Vector{ScreenerHit}

15. PEG / PEAD Delayed Reaction (Ch. 1, Ch. 3 & Ch. 16 FAQ Sep 2026):
Finds a heavy-volume gap-up (`>= min_gap_pct`, `RVOL >= min_rvol`) from `2..lookback` sessions ago
whose price is still holding above the gap-day low inside `max_ext_50ma_atr` with a tight 3-day range.
"""
function screen_peg_delayed_reaction(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    min_gap_pct::Float64 = 5.0,
    min_rvol::Float64 = 2.0,
    lookback::Int = 20,
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::Vector{ScreenerHit}
    rule = dispatch_rule(cfg, "Equity")
    hits = ScreenerHit[]
    for m in metrics
        _eligible_equity(m, cfg; exclude_industries = exclude_industries) || continue
        (m.above_50dma && m.atr14 !== nothing && m.atr14 > 0.0) || continue
        (m.ext_50ma_atr !== nothing && m.ext_50ma_atr <= rule.max_ext_50ma_atr) || continue
        s = m.history
        n = length(s)
        n >= 6 || continue
        start_i = max(2, n - lookback)
        best_gap = 0.0
        best_age = 0
        best_rv = 0.0
        for i in (n - 2):-1:start_i
            pc = s.close[i - 1]
            pc > 0.0 || continue
            gap_pct = (s.open[i] / pc - 1.0) * 100.0
            gap_pct >= min_gap_pct || continue
            vol_win_start = max(1, i - 20)
            avg_v = mean(@view s.volume[vol_win_start:(i - 1)])
            avg_v > 0.0 || continue
            rv = s.volume[i] / avg_v
            rv >= min_rvol || continue
            # Price must hold above the gap-day low (no failed PEG)
            min_after = minimum(@view s.low[(i + 1):n])
            min_after >= s.low[i] || continue
            best_gap = gap_pct
            best_age = n - i
            best_rv = rv
            break
        end
        best_age == 0 && continue
        # Require tightening over last 3 sessions (delayed reaction coil)
        rng3 = (maximum(@view s.high[(n - 2):n]) - minimum(@view s.low[(n - 2):n])) / m.atr14
        rng3 <= 2.5 || continue
        score = best_gap * best_rv - rng3 * 2.0
        push!(hits, _hit("PEG_Delayed", m, score, @sprintf("PEG+%dD Gap=+%.1f%% RV=%.1fx Coil=%.2fxATR", best_age, best_gap, best_rv, rng3)))
    end
    return sort!(hits; by = h -> -h.score)
end

"""
    screen_all(metrics, nifty, cfg; exclude_industries = cfg.evening.exclude_industries) -> ScreenerSuiteReport

Run all 15 Jeff Sun screeners over a single fetched universe pass.
"""
function screen_all(
    metrics::AbstractVector{StockMetrics},
    nifty::Union{OHLCVSeries, Nothing},
    cfg::TrackerConfig;
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
)::ScreenerSuiteReport
    as_of = isempty(metrics) ? nothing : maximum(m.date for m in metrics)
    return ScreenerSuiteReport(
        as_of,
        length(metrics),
        String[String(x) for x in exclude_industries],
        screen_stage2_trend(metrics, cfg; exclude_industries = exclude_industries),
        screen_ma_contraction(metrics, cfg; exclude_industries = exclude_industries),
        screen_vcp_tightness(metrics, cfg; exclude_industries = exclude_industries),
        screen_pocket_pivots(metrics, cfg; exclude_industries = exclude_industries),
        screen_high_adr_momentum(metrics, cfg; exclude_industries = exclude_industries),
        screen_ipo_base(metrics, cfg; exclude_industries = exclude_industries),
        screen_liquid_etfs(metrics, cfg),
        screen_megacap_liquid(metrics, cfg; exclude_industries = exclude_industries),
        screen_gap_up_continuation(metrics, cfg; exclude_industries = exclude_industries),
        screen_reversal_setups(metrics, cfg; exclude_industries = exclude_industries),
        screen_resilience_rs(metrics, nifty, cfg; exclude_industries = exclude_industries),
        screen_mean_reversion_pullback(metrics, cfg; exclude_industries = exclude_industries),
        screen_focus_intraday_reversal(metrics, cfg; exclude_industries = exclude_industries),
        screen_high_adr_inside_day(metrics, cfg; exclude_industries = exclude_industries),
        screen_peg_delayed_reaction(metrics, cfg; exclude_industries = exclude_industries),
    )
end

"""Export a unified, privacy-safe CSV of all screener hits."""
function write_screener_suite_csv(path::AbstractString, report::ScreenerSuiteReport)::String
    headers = ["Screener", "Symbol", "Industry", "Close", "ADR20_pct", "Avg_TO_Cr", "Ext_50MA_ATR", "RVOL50", "Score", "Detail"]
    groups = (
        report.stage2_trend, report.ma_contraction, report.vcp_tightness,
        report.pocket_pivots, report.high_adr_momentum, report.ipo_base,
        report.liquid_etfs, report.megacap_liquid, report.gap_up_continuation,
        report.reversal_setups, report.resilience_rs,
        report.mean_reversion_pullback, report.focus_intraday_reversal,
        report.high_adr_inside_day, report.peg_delayed_reaction,
    )
    rows = Vector{Any}[]
    for g in groups, h in g
        push!(
            rows,
            Any[
                h.screener, h.symbol, h.industry,
                round(h.close; digits = 2),
                h.adr20_pct === nothing ? "" : round(h.adr20_pct; digits = 2),
                h.avg_to_cr === nothing ? "" : round(h.avg_to_cr; digits = 1),
                h.ext_50ma_atr === nothing ? "" : round(h.ext_50ma_atr; digits = 2),
                h.rvol50 === nothing ? "" : round(h.rvol50; digits = 2),
                round(h.score; digits = 3),
                h.detail,
            ],
        )
    end
    return write_safe_csv(path, headers, rows)
end
