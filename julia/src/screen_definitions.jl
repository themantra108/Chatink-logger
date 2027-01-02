"""
Jeff Sun screen flags R84 / R90 / R95 / R85 (JS-SCREENFLAG-01).
Actively consumed by `evening.jl`, `screen_runner.jl` (VCP & Reversal screens), and tests.
"""

struct ScreenFlags
    r84::String
    r90::String
    r95::String
    r85::String
end

function compute_screens(raw_series::OHLCVSeries)::ScreenFlags
    s = filter_valid(raw_series)
    n = length(s)
    n < 2 && return ScreenFlags("", "", "", "")

    last_c = s.close[n]
    last_v = s.volume[n]
    ema5 = ema_last(s.close, 5)
    sma10 = sma_last(s.close, 10)
    sma20 = sma_last(s.close, 20)
    adr20 = adr20_pct(s)
    avg_vol60 = sma_last(s.volume, 60)

    ret1w = (n >= 6 && s.close[n - 5] > 0) ? (last_c / s.close[n - 5] - 1.0) * 100.0 : nothing
    ret6m = (n >= 127 && s.close[n - 126] > 0) ? (last_c / s.close[n - 126] - 1.0) * 100.0 : nothing
    ema5_dist = (ema5 !== nothing && last_c > 0) ? (last_c - ema5) / last_c : nothing

    w_start = max(1, n - 251)
    low_52w = minimum(@view s.low[w_start:n])
    above_52w_low_50 = low_52w > 0 && last_c >= low_52w * 1.5

    r84 = ema5_dist !== nothing &&
          0.0 <= ema5_dist <= 0.05 &&
          sma10 !== nothing &&
          sma20 !== nothing &&
          sma10 > sma20 &&
          ret1w !== nothing &&
          ret1w < 5.0 &&
          adr20 !== nothing &&
          adr20 > 3.5

    r90 = above_52w_low_50 &&
          avg_vol60 !== nothing &&
          avg_vol60 > 300_000.0 &&
          last_v > 100_000.0 &&
          ema5_dist !== nothing &&
          0.0 <= ema5_dist <= 0.03 &&
          sma10 !== nothing &&
          sma20 !== nothing &&
          sma10 > sma20 &&
          ret1w !== nothing &&
          ret1w < 5.0 &&
          adr20 !== nothing &&
          adr20 > 3.5

    patterns = String[]
    harami = false
    p_o, p_h, p_l, p_c = s.open[n - 1], s.high[n - 1], s.low[n - 1], s.close[n - 1]
    c_o, c_h, c_l, c_c = s.open[n], s.high[n], s.low[n], s.close[n]
    if all(isfinite, (p_o, p_h, p_l, p_c, c_o, c_h, c_l, c_c))
        p_range = p_h - p_l
        c_range = c_h - c_l
        p_body = abs(p_c - p_o)
        c_body = abs(c_c - c_o)
        c_upper = c_h - max(c_o, c_c)
        c_lower = min(c_o, c_c) - c_l
        prev_red = p_c < p_o
        curr_green = c_c > c_o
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
            if c_body > 0 && c_lower >= 2.0 * c_body && c_upper <= 0.15 * c_range &&
               c_lower / c_range >= 0.6 && c_l <= p_l
                push!(patterns, "Hammer")
            end
            if c_body > 0 && c_upper >= 2.0 * c_body && c_lower <= 0.15 * c_range &&
               c_upper / c_range >= 0.6 && c_l <= p_l
                push!(patterns, "Inverted Hammer")
            end
            if p_range > 0 && prev_red && curr_green &&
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
    end

    r95 = above_52w_low_50 &&
          ret6m !== nothing &&
          ret6m >= 60.0 &&
          avg_vol60 !== nothing &&
          avg_vol60 > 500_000.0 &&
          last_v > 100_000.0 &&
          adr20 !== nothing &&
          adr20 > 3.0 &&
          harami

    return ScreenFlags(
        r84 ? "YES" : "",
        r90 ? "YES" : "",
        r95 ? "YES" : "",
        join(patterns, ", "),
    )
end
