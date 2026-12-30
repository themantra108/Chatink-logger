"""
Live-window M30 ORH extraction, scanner tiers, Nifty gap caution, and live payload builder.
Implements:
  JS-ENTRY-01, JS-AUTO-01, JS-GAP-02.
"""

"""
    m30_orh(bars, day) -> M30Result

Extract the 09:15-09:45 IST opening-range bar, requiring confirmation by a later bar (JS-ENTRY-01).
"""
function m30_orh(bars::Union{IntradaySeries, Nothing}, day::Date)::M30Result
    (bars === nothing || isempty(bars)) && return M30Result(error = "no 30m bars")
    target_idx = 0
    later = false
    open_t = Time(9, 15)
    orh_t = Time(9, 45)
    for i in eachindex(bars.timestamps_ist)
        ts = bars.timestamps_ist[i]
        if Date(ts) == day
            t = Time(ts)
            t == open_t && (target_idx = i)
            t >= orh_t && (later = true)
        end
    end
    target_idx == 0 && return M30Result(error = "09:15 bar not present")
    later || return M30Result(error = "09:15 bar not yet confirmed by a later bar")

    h = bars.high[target_idx]
    l = bars.low[target_idx]
    c = bars.close[target_idx]
    v = bars.volume[target_idx]
    if !all(isfinite, (h, l, c, v)) || h < l || l <= 0
        return M30Result(error = "invalid 09:15 OHLCV")
    end
    return M30Result(ok = true, orh = h, orl = l, close = c, volume = v)
end

"""
    scanner_tier(metrics, category, cfg) -> String

Classify a live scanner symbol into `AVOID`, `LOW LIQ`, `LOW ADR`, `AUTO-PASS` (>5.5 ATR, JS-AUTO-01),
`STALK`, or `FOCUS READY`.
"""
function scanner_tier(metrics::StockMetrics, category::AbstractString, cfg::TrackerConfig)::String
    rule = dispatch_rule(cfg, category)
    metrics.stage2 || return "AVOID"
    metrics.avg_to_cr !== nothing && metrics.avg_to_cr < rule.min_liq_cr && return "LOW LIQ"
    metrics.adr20_pct !== nothing && metrics.adr20_pct < rule.min_adr20_pct && return "LOW ADR"
    ext = metrics.ext_50ma_atr
    ext !== nothing && ext > 5.5 && return "AUTO-PASS"
    ext !== nothing && ext > rule.max_ext_50ma_atr && return "STALK"
    return "FOCUS READY"
end

"""
    nifty_gap_caution(prev_close, open_price, cfg) -> NamedTuple

JS-GAP-02: Nifty gap > 1.5% is a caution flag and does not by itself block a GO.
"""
function nifty_gap_caution(prev_close::Real, open_price::Real, cfg::TrackerConfig)
    pc = Float64(prev_close)
    op = Float64(open_price)
    pc <= 0 && return (gap_pct = nothing, caution = false, blocks_go = false)
    gap = op / pc - 1.0
    return (gap_pct = gap, caution = abs(gap) > cfg.rules.nifty_gap_caution, blocks_go = false)
end

struct LivePayload
    job::String
    version::String
    status::String
    reason::String
    run_ist::String
    delay_label::String
    nifty_ext::Union{Float64, Nothing}
    nifty_gap::Union{Float64, Nothing}
    nifty_gap_caution::Bool
    nifty_streak::Union{Int, Nothing}
    scanner::Vector{LiveQuote}
    failed::Vector{Tuple{String, String}}
end

function build_live_payload(
    cfg::TrackerConfig,
    symbols::AbstractVector{String};
    categories::Dict{String, String} = Dict{String, String}(),
    daily_fetcher::Function,
    intraday_fetcher::Function,
    m30_fetcher::Function,
    current_ist::DateTime = now_ist(),
    holidays::Vector{Date} = cfg.holidays,
    force::Bool = false,
)::LivePayload
    run_str = format_ist(current_ist)
    if !force && !in_trading_hours(cfg, holidays, current_ist)
        return LivePayload(
            "live",
            cfg.version,
            "SKIPPED",
            "Outside NSE trading hours or holiday/weekend",
            run_str,
            cfg.live.delay_label,
            nothing,
            nothing,
            false,
            nothing,
            LiveQuote[],
            Tuple{String, String}[],
        )
    end

    elapsed = minutes_since_open(cfg, current_ist)
    day = Date(current_ist)
    failed = Tuple{String, String}[]
    scanner = LiveQuote[]

    nifty_ext = nothing
    nifty_gap = nothing
    gap_flag = false
    nifty_streak = nothing
    try
        nifty_daily = daily_fetcher(cfg.benchmarks.nifty)
        n_clean = filter_valid(nifty_daily)
        if length(n_clean) >= 50
            n_sma50 = sma_last(n_clean.close, 50)
            n_atr = atr14(n_clean)
            if n_sma50 !== nothing && n_atr !== nothing && n_atr > 0
                nifty_ext = (n_clean.close[end] - n_sma50) / n_atr
            end
            nifty_streak = nifty_up_streak(n_clean.close)
        end
        if length(n_clean) >= 2
            gc = nifty_gap_caution(n_clean.close[end - 1], n_clean.open[end], cfg)
            nifty_gap = gc.gap_pct
            gap_flag = gc.caution
        end
    catch err
        push!(failed, (cfg.benchmarks.nifty, first(sprint(showerror, err), 80)))
    end

    for sym in symbols
        try
            daily = daily_fetcher(sym)
            m = compute_metrics(sym, "", daily)
            intra = intraday_fetcher(sym)
            ltp = (!isempty(intra)) ? intra.close[end] : m.close
            day_high = (!isempty(intra)) ? maximum(intra.high) : nothing
            day_low = (!isempty(intra)) ? minimum(intra.low) : nothing
            vol = (!isempty(intra)) ? sum(intra.volume) : nothing
            avg_vol_rvol = sma_last(m.history.volume, cfg.rules.rvol_lookback)
            avg_vol = avg_vol_rvol !== nothing ? avg_vol_rvol : m.avg_vol20
            pvol = (vol !== nothing && avg_vol !== nothing) ? projected_volume(vol, avg_vol, elapsed, cfg) : nothing
            m30_res = try
                m30_orh(m30_fetcher(sym), day)
            catch err
                M30Result(error = first(sprint(showerror, err), 80))
            end
            cat = get(categories, sym, "")
            ext_live = (m.sma50 !== nothing && m.atr14 !== nothing && m.atr14 > 0) ? ((ltp - m.sma50) / m.atr14) : nothing
            ret1m_live = length(m.history) >= 22 ? (ltp / m.history.close[end - 21] - 1.0) * 100.0 : nothing
            off52w_live = m.high_52w > 0 ? (ltp / m.high_52w - 1.0) * 100.0 : nothing
            avg_cr_live = m.avg_vol20 !== nothing ? (m.avg_vol20 * ltp) / 1.0e7 : nothing
            live_m = StockMetrics(
                sym, "", m.date, ltp, m.adr20_pct, m.atr14, ext_live, avg_cr_live,
                m.rvol20, ret1m_live, m.ret_3m_pct, off52w_live,
                m.sma20 !== nothing && ltp > m.sma20,
                m.sma50 !== nothing && ltp > m.sma50,
                m.sma200 !== nothing && ltp > m.sma200,
                m.is_52w_nh, m.is_52w_nl, m.stage2,
                m.sma10, m.sma20, m.sma50, m.sma200, m.sma200_20,
                m.avg_vol20, avg_cr_live === nothing ? nothing : avg_cr_live * 1.0e7,
                m.high_52w, m.low_52w, m.history,
            )
            tier = scanner_tier(live_m, cat, cfg)
            vars = (ret1m_live !== nothing && m.adr20_pct !== nothing && m.adr20_pct > 0) ? (ret1m_live / m.adr20_pct) : nothing
            prev_c = length(m.history) >= 2 ? m.history.close[end - 1] : nothing
            rising_200 = m.sma200 !== nothing && m.sma200_20 !== nothing && m.sma200 > m.sma200_20
            push!(
                scanner,
                LiveQuote(
                    sym, cat, tier, m.stage2, ext_live, m.adr20_pct, ret1m_live, off52w_live,
                    ltp, avg_cr_live, m.sma10, m.sma50, m.sma200, prev_c,
                    live_m.above_50dma, live_m.above_200dma, rising_200, m.atr14, vars,
                    day_high, day_low, vol, m.avg_vol20, pvol, m30_res,
                ),
            )
        catch err
            push!(failed, (sym, first(sprint(showerror, err), 80)))
        end
    end

    status = isempty(failed) ? "OK" : (isempty(scanner) ? "FAILED" : "PARTIAL")
    reason = isempty(failed) ? "Live quotes updated" : "$(length(failed)) symbol fetch error(s)"
    return LivePayload(
        "live",
        cfg.version,
        status,
        reason,
        run_str,
        cfg.live.delay_label,
        nifty_ext,
        nifty_gap,
        gap_flag,
        nifty_streak,
        scanner,
        failed,
    )
end
