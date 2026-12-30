"""Jeff Sun screen flags. Each screen is a dispatched method on a singleton type."""

struct ScreenFlags
    r84::String
    r90::String
    r95::String
    r85::String
end

abstract type Screen end
struct Tight5EMA <: Screen end
struct DailyTight <: Screen end
struct HaramiADR <: Screen end
struct ReversalPatterns <: Screen end

function compute_screens(series::DailySeries)::ScreenFlags
    length(series) < 2 && return ScreenFlags("", "", "", "")
    return ScreenFlags(
        screen_hit(Tight5EMA(), series) ? "YES" : "",
        screen_hit(DailyTight(), series) ? "YES" : "",
        screen_hit(HaramiADR(), series) ? "YES" : "",
        reversal_text(series),
    )
end

function _screen_ctx(series::DailySeries)
    n = length(series)
    last_c = series.close[n]
    last_v = series.volume[n]
    ema5 = ema_last(series.close, 5)
    sma10 = sma_last(series.close, 10)
    sma20 = sma_last(series.close, 20)
    adr20 = adr20_pct(series)
    avg_vol60 = sma_last(series.volume, 60)
    ret1w = if (n >= 6 && series.close[n - 5] > 0)
        (last_c / series.close[n - 5] - 1.0) * 100.0
    else
        nothing
    end
    ret6m = if (n >= 127 && series.close[n - 126] > 0)
        (last_c / series.close[n - 126] - 1.0) * 100.0
    else
        nothing
    end
    ema5_dist = (ema5 !== nothing && last_c > 0) ? (last_c - ema5) / last_c : nothing
    w_len = min(252, n)
    low_52w = series.low[n]
    @inbounds for i in (n - w_len + 1):n
        low_52w = min(low_52w, series.low[i])
    end
    above_52w_low_50 = low_52w > 0 && last_c >= low_52w * 1.5
    return (
        n=n,
        last_c=last_c,
        last_v=last_v,
        ema5_dist=ema5_dist,
        sma10=sma10,
        sma20=sma20,
        adr20=adr20,
        avg_vol60=avg_vol60,
        ret1w=ret1w,
        ret6m=ret6m,
        above_52w_low_50=above_52w_low_50,
    )
end

function screen_hit(::Tight5EMA, series::DailySeries)::Bool
    c = _screen_ctx(series)
    return c.ema5_dist !== nothing &&
           0 <= c.ema5_dist <= 0.05 &&
           c.sma10 !== nothing &&
           c.sma20 !== nothing &&
           c.sma10 > c.sma20 &&
           c.ret1w !== nothing &&
           c.ret1w < 5.0 &&
           c.adr20 !== nothing &&
           c.adr20 > 3.5
end

function screen_hit(::DailyTight, series::DailySeries)::Bool
    c = _screen_ctx(series)
    return c.above_52w_low_50 &&
           c.avg_vol60 !== nothing &&
           c.avg_vol60 > 300000 &&
           c.last_v > 100000 &&
           c.ema5_dist !== nothing &&
           0 <= c.ema5_dist <= 0.03 &&
           c.sma10 !== nothing &&
           c.sma20 !== nothing &&
           c.sma10 > c.sma20 &&
           c.ret1w !== nothing &&
           c.ret1w < 5.0 &&
           c.adr20 !== nothing &&
           c.adr20 > 3.5
end

function screen_hit(::HaramiADR, series::DailySeries)::Bool
    c = _screen_ctx(series)
    harami, _ = candle_patterns(series)
    return c.above_52w_low_50 &&
           c.ret6m !== nothing &&
           c.ret6m >= 60.0 &&
           c.avg_vol60 !== nothing &&
           c.avg_vol60 > 500000 &&
           c.last_v > 100000 &&
           c.adr20 !== nothing &&
           c.adr20 > 3.0 &&
           harami
end

function reversal_text(series::DailySeries)::String
    _, patterns = candle_patterns(series)
    return join(patterns, ", ")
end

function candle_patterns(series::DailySeries)::Tuple{Bool,Vector{String}}
    n = length(series)
    n < 2 && return false, String[]
    p_o, p_h, p_l, p_c = series.open[n - 1],
    series.high[n - 1], series.low[n - 1],
    series.close[n - 1]
    c_o, c_h, c_l, c_c = series.open[n], series.high[n], series.low[n], series.close[n]
    vals = (p_o, p_h, p_l, p_c, c_o, c_h, c_l, c_c)
    all(isfinite, vals) || return false, String[]
    patterns = String[]
    harami = false
    p_range, c_range = p_h - p_l, c_h - c_l
    p_body, c_body = abs(p_c - p_o), abs(c_c - c_o)
    c_upper = c_h - max(c_o, c_c)
    c_lower = min(c_o, c_c) - c_l
    prev_red, curr_green = p_c < p_o, c_c > c_o
    if c_range > 0
        if prev_red && curr_green && c_o <= p_c && c_c >= p_o && c_body > p_body
            push!(patterns, "Bullish Engulfing")
        end
        if prev_red && curr_green && c_o >= p_c && c_c <= p_o && c_h <= p_h && c_l >= p_l
            harami = true
            push!(patterns, "Bullish Harami")
        end
        if c_body <= 0.1 * c_range
            push!(patterns, "Doji")
        end
        if c_body > 0 &&
            c_lower >= 2.0 * c_body &&
            c_upper <= 0.15 * c_range &&
            (min(c_o, c_c) - c_l) / c_range >= 0.6 &&
            c_l <= p_l
            push!(patterns, "Hammer")
        end
        if c_body > 0 &&
            c_upper >= 2.0 * c_body &&
            c_lower <= 0.15 * c_range &&
            (c_h - max(c_o, c_c)) / c_range >= 0.6 &&
            c_l <= p_l
            push!(patterns, "Inverted Hammer")
        end
        if p_range > 0 &&
            prev_red &&
            curr_green &&
            (p_h - p_o) <= 0.05 * p_range &&
            (p_c - p_l) <= 0.05 * p_range &&
            (c_h - c_c) <= 0.05 * c_range &&
            (c_o - c_l) <= 0.05 * c_range &&
            c_o > p_o
            push!(patterns, "Kicking Bullish")
        end
        if c_lower >= 0.66 * c_range && c_lower >= 2.0 * c_body && !("Hammer" in patterns)
            push!(patterns, "Long Lower Shadow")
        end
    end
    return harami, patterns
end
