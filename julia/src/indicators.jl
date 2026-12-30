"""Daily metrics. ATR is a 14-bar SMA of true range, matching the Python engine."""

finite(x::Float64) = isfinite(x)
finite(::Nothing) = false

function sma_last(
    xs::AbstractVector{Float64}, window::Int, offset_from_end::Int=0
)::MaybeF64
    n = length(xs)
    stop = n - offset_from_end
    stop < window && return nothing
    start = stop - window + 1
    acc = 0.0
    @inbounds for i in start:stop
        v = xs[i]
        isfinite(v) || return nothing
        acc += v
    end
    return acc / window
end

function ema_last(xs::AbstractVector{Float64}, period::Int)::MaybeF64
    n = length(xs)
    n < period && return nothing
    acc = 0.0
    @inbounds for i in 1:period
        v = xs[i]
        isfinite(v) || return nothing
        acc += v
    end
    ema = acc / period
    k = 2.0 / (period + 1.0)
    @inbounds for i in (period + 1):n
        v = xs[i]
        isfinite(v) || return nothing
        ema = v * k + ema * (1.0 - k)
    end
    return ema
end

function true_range!(tr::Vector{Float64}, high, low, close)
    n = length(close)
    n == 0 && return tr
    @inbounds tr[1] = high[1] - low[1]
    @inbounds for i in 2:n
        prev = close[i - 1]
        a = high[i] - low[i]
        b = abs(high[i] - prev)
        c = abs(low[i] - prev)
        tr[i] = max(a, max(b, c))
    end
    return tr
end

function atr14(series::DailySeries)::MaybeF64
    length(series) < 15 && return nothing
    tr = Vector{Float64}(undef, length(series))
    true_range!(tr, series.high, series.low, series.close)
    return sma_last(tr, 14)
end

function adr20_pct(series::DailySeries)::MaybeF64
    length(series) < 20 && return nothing
    n = length(series)
    acc = 0.0
    @inbounds for i in (n - 19):n
        lo = series.low[i]
        isfinite(lo) && lo != 0 || return nothing
        acc += series.high[i] / lo - 1.0
    end
    return (acc / 20) * 100.0
end

struct Metrics
    symbol::String
    industry::String
    date::Date
    close::Float64
    adr20_pct::MaybeF64
    atr14::MaybeF64
    ext_50ma_atr::MaybeF64
    avg_to_cr::MaybeF64
    rvol20::MaybeF64
    ret_1m_pct::MaybeF64
    ret_3m_pct::MaybeF64
    off_52w_high_pct::MaybeF64
    above_20dma::Bool
    above_50dma::Bool
    above_200dma::Bool
    is_52w_nh::Bool
    is_52w_nl::Bool
    stage2::Bool
    sma50::MaybeF64
    sma200::MaybeF64
    sma10::MaybeF64
    sma20::MaybeF64
    avg_vol20::MaybeF64
    avg_rupee_vol20::MaybeF64
    high_52w::Float64
    low_52w::Float64
    rs_1m_vs_nifty::MaybeF64
    screens::ScreenFlags
    history::DailySeries
end

function compute_metrics(series::DailySeries)::Metrics
    n = length(series)
    n == 0 && throw(DataError("$(series.symbol): empty history"))
    last_c = series.close[n]
    last_h = series.high[n]
    last_l = series.low[n]
    last_v = series.volume[n]
    atr = atr14(series)
    adr = adr20_pct(series)
    sma20 = sma_last(series.close, 20)
    sma50 = sma_last(series.close, 50)
    sma200 = sma_last(series.close, 200)
    sma200_20 = sma_last(series.close, 200, 20)
    avg_vol20 = sma_last(series.volume, 20)
    avg_to_cr = nothing
    if n >= 20
        acc = 0.0
        @inbounds for i in (n - 19):n
            acc += series.close[i] * series.volume[i]
        end
        avg_to_cr = (acc / 20) / 1e7
    end
    rvol20 = (avg_vol20 !== nothing && avg_vol20 > 0) ? last_v / avg_vol20 : nothing
    ext_50 =
        (sma50 !== nothing && atr !== nothing && atr > 0) ? (last_c - sma50) / atr : nothing
    ret_1m = n >= 22 ? (last_c / series.close[n - 21] - 1.0) * 100.0 : nothing
    ret_3m = n >= 64 ? (last_c / series.close[n - 63] - 1.0) * 100.0 : nothing
    w_len = min(252, n)
    high_52w = series.high[n]
    low_52w = series.low[n]
    @inbounds for i in (n - w_len + 1):n
        high_52w = max(high_52w, series.high[i])
        low_52w = min(low_52w, series.low[i])
    end
    off = high_52w > 0 ? (last_c / high_52w - 1.0) * 100.0 : nothing
    stage2 =
        sma50 !== nothing &&
        sma200 !== nothing &&
        sma200_20 !== nothing &&
        last_c > sma50 &&
        sma50 > sma200 &&
        sma200 > sma200_20
    return Metrics(
        series.symbol,
        series.industry,
        series.dates[n],
        last_c,
        adr,
        atr,
        ext_50,
        avg_to_cr,
        rvol20,
        ret_1m,
        ret_3m,
        off,
        sma20 !== nothing && last_c > sma20,
        sma50 !== nothing && last_c > sma50,
        sma200 !== nothing && last_c > sma200,
        n >= 200 && last_h >= high_52w * 0.9999,
        n >= 200 && last_l <= low_52w * 1.0001,
        stage2,
        sma50,
        sma200,
        sma_last(series.close, 10),
        sma20,
        avg_vol20,
        avg_to_cr === nothing ? nothing : avg_to_cr * 1e7,
        high_52w,
        low_52w,
        nothing,
        ScreenFlags("", "", "", ""),
        series,
    )
end

function pct_rank_last(series::Vector{MaybeF64}, window::Int)::MaybeF64
    clean = Float64[]
    sizehint!(clean, length(series))
    for x in series
        x === nothing && continue
        isfinite(x) && push!(clean, x)
    end
    length(clean) < window && return nothing
    last = clean[end]
    start = length(clean) - window + 1
    hits = 0
    @inbounds for i in start:length(clean)
        clean[i] <= last && (hits += 1)
    end
    return hits / window
end

function rs_rankings(stock::DailySeries, nifty::DailySeries)::Tuple{MaybeF64,MaybeF64}
    s_close, n_close = inner_close(stock, nifty)
    length(s_close) < 50 && return nothing, nothing
    rs_line = Vector{MaybeF64}(undef, length(s_close))
    @inbounds for i in eachindex(s_close)
        rs_line[i] = s_close[i] / n_close[i]
    end
    sts = pct_rank_last(rs_line, 25)

    rs_window = function (k::Int)
        out = Vector{MaybeF64}(undef, length(s_close))
        @inbounds for i in eachindex(s_close)
            if i <= k
                out[i] = nothing
            else
                out[i] =
                    (s_close[i] / s_close[i - k] - 1.0) -
                    (n_close[i] / n_close[i - k] - 1.0)
            end
        end
        return out
    end

    rs1w = rs_window(5)
    rs1m = rs_window(21)
    p1w = pct_rank_last(rs1w, 25)
    p1m = pct_rank_last(rs1m, 25)
    p1w3 = pct_rank_last(rs1w[1:(end - 3)], 25)
    if p1w === nothing || p1m === nothing || p1w3 === nothing
        return sts, nothing
    end
    return sts, 0.6 * p1w + 0.4 * p1m + 0.1 * (p1w - p1w3)
end

function inner_close(a::DailySeries, b::DailySeries)
    i = 1
    j = 1
    sa = Float64[]
    sb = Float64[]
    while i <= length(a) && j <= length(b)
        da = a.dates[i]
        db = b.dates[j]
        if da == db
            if isfinite(a.close[i]) && isfinite(b.close[j])
                push!(sa, a.close[i])
                push!(sb, b.close[j])
            end
            i += 1
            j += 1
        elseif da < db
            i += 1
        else
            j += 1
        end
    end
    return sa, sb
end

function nifty_up_streak(close::AbstractVector{Float64})::Union{Int,Nothing}
    length(close) < 2 && return nothing
    n = 0
    @inbounds for i in length(close):-1:2
        if isfinite(close[i]) && isfinite(close[i - 1]) && close[i] > close[i - 1]
            n += 1
        else
            break
        end
    end
    return n
end

function projected_volume(
    volume::Float64, avg_volume::Float64, minutes_elapsed::Float64, cfg::TrackerConfig
)::MaybeF64
    (!isfinite(volume) || !isfinite(avg_volume) || avg_volume <= 0) && return nothing
    raw = volume / avg_volume
    rules = cfg.rules
    if 1 <= minutes_elapsed <= rules.session_minutes
        return raw *
               (
                   rules.session_minutes /
                   max(rules.pvol_min_elapsed_minutes, minutes_elapsed)
               ) *
               rules.pvol_haircut
    end
    return raw
end

function with_screens(m::Metrics, screens::ScreenFlags)::Metrics
    return Metrics(
        m.symbol,
        m.industry,
        m.date,
        m.close,
        m.adr20_pct,
        m.atr14,
        m.ext_50ma_atr,
        m.avg_to_cr,
        m.rvol20,
        m.ret_1m_pct,
        m.ret_3m_pct,
        m.off_52w_high_pct,
        m.above_20dma,
        m.above_50dma,
        m.above_200dma,
        m.is_52w_nh,
        m.is_52w_nl,
        m.stage2,
        m.sma50,
        m.sma200,
        m.sma10,
        m.sma20,
        m.avg_vol20,
        m.avg_rupee_vol20,
        m.high_52w,
        m.low_52w,
        m.rs_1m_vs_nifty,
        screens,
        m.history,
    )
end

function with_rs(m::Metrics, rs::MaybeF64)::Metrics
    return Metrics(
        m.symbol,
        m.industry,
        m.date,
        m.close,
        m.adr20_pct,
        m.atr14,
        m.ext_50ma_atr,
        m.avg_to_cr,
        m.rvol20,
        m.ret_1m_pct,
        m.ret_3m_pct,
        m.off_52w_high_pct,
        m.above_20dma,
        m.above_50dma,
        m.above_200dma,
        m.is_52w_nh,
        m.is_52w_nl,
        m.stage2,
        m.sma50,
        m.sma200,
        m.sma10,
        m.sma20,
        m.avg_vol20,
        m.avg_rupee_vol20,
        m.high_52w,
        m.low_52w,
        rs,
        m.screens,
        m.history,
    )
end
