"""
Columnar OHLCV time series and daily technical indicators for the Jeff Sun NSE system.
ATR is a 14-bar SMA of true range to match the v4.0.0 engine.
"""

struct OHLCVSeries{T<:Real, V<:AbstractVector{T}, D<:AbstractVector{Date}}
    dates::D
    open::V
    high::V
    low::V
    close::V
    volume::V
end

const DailyOHLCV = OHLCVSeries{Float64, Vector{Float64}, Vector{Date}}

struct IntradaySeries
    timestamps_ist::Vector{DateTime}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
end

struct StockMetrics
    symbol::String
    industry::String
    date::Date
    close::Float64
    adr20_pct::Union{Float64, Nothing}
    atr14::Union{Float64, Nothing}
    ext_50ma_atr::Union{Float64, Nothing}
    avg_to_cr::Union{Float64, Nothing}
    rvol20::Union{Float64, Nothing}
    ret_1m_pct::Union{Float64, Nothing}
    ret_3m_pct::Union{Float64, Nothing}
    off_52w_high_pct::Union{Float64, Nothing}
    above_20dma::Bool
    above_50dma::Bool
    above_200dma::Bool
    is_52w_nh::Bool
    is_52w_nl::Bool
    stage2::Bool
    sma10::Union{Float64, Nothing}
    sma20::Union{Float64, Nothing}
    sma50::Union{Float64, Nothing}
    sma200::Union{Float64, Nothing}
    sma200_20::Union{Float64, Nothing}
    avg_vol20::Union{Float64, Nothing}
    avg_rupee_vol20::Union{Float64, Nothing}
    high_52w::Float64
    low_52w::Float64
    history::DailyOHLCV
end

Base.length(s::OHLCVSeries)::Int = length(s.dates)
Base.isempty(s::OHLCVSeries)::Bool = isempty(s.dates)
Base.length(s::IntradaySeries)::Int = length(s.timestamps_ist)
Base.isempty(s::IntradaySeries)::Bool = isempty(s.timestamps_ist)

function slice_series(s::OHLCVSeries, start_idx::Int, end_idx::Int)::DailyOHLCV
    return OHLCVSeries(
        s.dates[start_idx:end_idx],
        Float64.(s.open[start_idx:end_idx]),
        Float64.(s.high[start_idx:end_idx]),
        Float64.(s.low[start_idx:end_idx]),
        Float64.(s.close[start_idx:end_idx]),
        Float64.(s.volume[start_idx:end_idx]),
    )
end

"""
    view_series(s::OHLCVSeries, start_idx, end_idx) -> OHLCVSeries (SubArray views)

Zero-allocation slicing view for hot backtest/screener loops.
"""
function view_series(s::OHLCVSeries, start_idx::Int, end_idx::Int)
    @views return OHLCVSeries(
        s.dates[start_idx:end_idx],
        s.open[start_idx:end_idx],
        s.high[start_idx:end_idx],
        s.low[start_idx:end_idx],
        s.close[start_idx:end_idx],
        s.volume[start_idx:end_idx],
    )
end

function filter_valid(s::OHLCVSeries)::DailyOHLCV
    keep = Int[]
    sizehint!(keep, length(s))
    for i in eachindex(s.dates)
        if isfinite(s.close[i]) && isfinite(s.high[i]) && isfinite(s.low[i])
            push!(keep, i)
        end
    end
    vol = Float64[isfinite(s.volume[i]) ? Float64(s.volume[i]) : 0.0 for i in keep]
    opn = Float64[isfinite(s.open[i]) ? Float64(s.open[i]) : Float64(s.close[i]) for i in keep]
    return OHLCVSeries(s.dates[keep], opn, Float64.(s.high[keep]), Float64.(s.low[keep]), Float64.(s.close[keep]), vol)
end

function sma_last(values::AbstractVector{<:Real}, window::Int; offset_from_end::Int = 0)
    T = float(eltype(values))
    last_idx = length(values) - offset_from_end
    first_idx = last_idx - window + 1
    (first_idx < 1 || window <= 0 || last_idx > length(values)) && return nothing
    acc = zero(T)
    @inbounds for i in first_idx:last_idx
        v = T(values[i])
        isfinite(v) || return nothing
        acc += v
    end
    return acc / T(window)
end

function ema_last(values::AbstractVector{<:Real}, period::Int)
    T = float(eltype(values))
    (length(values) < period || period <= 0) && return nothing
    acc = zero(T)
    @inbounds for i in 1:period
        v = T(values[i])
        isfinite(v) || return nothing
        acc += v
    end
    ema = acc / T(period)
    k = T(2) / T(period + 1)
    one_minus_k = one(T) - k
    @inbounds for i in (period + 1):length(values)
        v = T(values[i])
        isfinite(v) || return nothing
        ema = v * k + ema * one_minus_k
    end
    return ema
end

function true_range(s::OHLCVSeries)::Vector{Float64}
    n = length(s)
    tr = Vector{Float64}(undef, n)
    n == 0 && return tr
    tr[1] = s.high[1] - s.low[1]
    @inbounds for i in 2:n
        hl = s.high[i] - s.low[i]
        hpc = abs(s.high[i] - s.close[i - 1])
        lpc = abs(s.low[i] - s.close[i - 1])
        tr[i] = max(hl, hpc, lpc)
    end
    return tr
end

function atr14(s::OHLCVSeries)::Union{Float64, Nothing}
    length(s) < 15 && return nothing
    return sma_last(true_range(s), 14)
end

function adr20_pct(s::OHLCVSeries)::Union{Float64, Nothing}
    n = length(s)
    n < 20 && return nothing
    acc = 0.0
    @inbounds for i in (n - 19):n
        lo = s.low[i]
        (isfinite(lo) && lo > 0 && isfinite(s.high[i])) || return nothing
        acc += s.high[i] / lo - 1.0
    end
    return (acc / 20.0) * 100.0
end

"""
    compute_metrics(symbol, industry, series) -> StockMetrics

Compute Stage 2, ATR14, ADR20%, liquidity, RVOL20, extension, and 52-week stats.
Implements JS-STAGE-01: price > 50-DMA, 50-DMA > 200-DMA, and rising 200-DMA.
"""
function compute_metrics(symbol::AbstractString, industry::AbstractString, raw_series::OHLCVSeries)::StockMetrics
    s = filter_valid(raw_series)
    isempty(s) && throw(ArgumentError("$(symbol): empty history"))
    n = length(s)
    last_c = s.close[n]
    last_h = s.high[n]
    last_l = s.low[n]
    last_v = s.volume[n]

    atr = atr14(s)
    adr = adr20_pct(s)
    sma10 = sma_last(s.close, 10)
    sma20 = sma_last(s.close, 20)
    sma50 = sma_last(s.close, 50)
    sma200 = sma_last(s.close, 200)
    sma200_20 = sma_last(s.close, 200; offset_from_end = 20)
    avg_vol20 = sma_last(s.volume, 20)

    avg_to_cr = nothing
    if n >= 20
        acc = 0.0
        @inbounds for i in (n - 19):n
            acc += s.close[i] * s.volume[i]
        end
        avg_to_cr = (acc / 20.0) / 1.0e7
    end

    rvol20 = (avg_vol20 !== nothing && avg_vol20 > 0) ? (last_v / avg_vol20) : nothing
    ext_50 = (sma50 !== nothing && atr !== nothing && atr > 0) ? ((last_c - sma50) / atr) : nothing
    ret_1m = n >= 22 ? (last_c / s.close[n - 21] - 1.0) * 100.0 : nothing
    ret_3m = n >= 64 ? (last_c / s.close[n - 63] - 1.0) * 100.0 : nothing

    w_start = max(1, n - 251)
    high_52w = maximum(@view s.high[w_start:n])
    low_52w = minimum(@view s.low[w_start:n])
    off_52w = high_52w > 0 ? (last_c / high_52w - 1.0) * 100.0 : nothing

    above_20 = sma20 !== nothing && last_c > sma20
    above_50 = sma50 !== nothing && last_c > sma50
    above_200 = sma200 !== nothing && last_c > sma200
    is_nh = n >= 200 && last_h >= high_52w * 0.9999
    is_nl = n >= 200 && last_l <= low_52w * 1.0001
    stage2 = sma50 !== nothing &&
             sma200 !== nothing &&
             sma200_20 !== nothing &&
             last_c > sma50 &&
             sma50 > sma200 &&
             sma200 > sma200_20

    return StockMetrics(
        String(symbol),
        String(industry),
        s.dates[n],
        last_c,
        adr,
        atr,
        ext_50,
        avg_to_cr,
        rvol20,
        ret_1m,
        ret_3m,
        off_52w,
        above_20,
        above_50,
        above_200,
        is_nh,
        is_nl,
        stage2,
        sma10,
        sma20,
        sma50,
        sma200,
        sma200_20,
        avg_vol20,
        avg_to_cr === nothing ? nothing : avg_to_cr * 1.0e7,
        high_52w,
        low_52w,
        s,
    )
end

function pct_rank_last(values::AbstractVector{<:Union{Real, Nothing}}, window::Int)::Union{Float64, Nothing}
    clean = Float64[]
    for v in values
        if v !== nothing && isfinite(Float64(v))
            push!(clean, Float64(v))
        end
    end
    length(clean) < window && return nothing
    w_start = length(clean) - window + 1
    last_val = clean[end]
    cnt = 0
    @inbounds for i in w_start:length(clean)
        clean[i] <= last_val && (cnt += 1)
    end
    return cnt / window
end

"""
    rs_rankings(stock, nifty) -> (rs_sts, rs_thrust)

Compute JS-RS-01:
- `rs_sts`: 25-reading percentile rank of the stock/Nifty relative strength line
- `rs_thrust`: `0.6 * p1w + 0.4 * p1m + 0.1 * (p1w - p1w_3d_ago)`
"""
function rs_rankings(stock::OHLCVSeries, nifty::OHLCVSeries)::Tuple{Union{Float64, Nothing}, Union{Float64, Nothing}}
    nifty_map = Dict{Date, Float64}()
    for i in eachindex(nifty.dates)
        isfinite(nifty.close[i]) && nifty.close[i] > 0 && (nifty_map[nifty.dates[i]] = nifty.close[i])
    end
    s_vals = Float64[]
    n_vals = Float64[]
    for i in eachindex(stock.dates)
        sc = stock.close[i]
        isfinite(sc) || continue
        nc = get(nifty_map, stock.dates[i], NaN)
        isfinite(nc) || continue
        push!(s_vals, sc)
        push!(n_vals, nc)
    end
    len = length(s_vals)
    len < 50 && return (nothing, nothing)

    rs_line = [s_vals[i] / n_vals[i] for i in 1:len]
    sts = pct_rank_last(rs_line, 25)

    function rs_window(k::Int)::Vector{Union{Float64, Nothing}}
        out = Vector{Union{Float64, Nothing}}(undef, len)
        @inbounds for i in 1:len
            if i <= k
                out[i] = nothing
            else
                out[i] = (s_vals[i] / s_vals[i - k] - 1.0) - (n_vals[i] / n_vals[i - k] - 1.0)
            end
        end
        return out
    end

    rs1w = rs_window(5)
    rs1m = rs_window(21)
    p1w = pct_rank_last(rs1w, 25)
    p1m = pct_rank_last(rs1m, 25)
    p1w3 = len >= 4 ? pct_rank_last(@view(rs1w[1:(len - 3)]), 25) : nothing
    (p1w === nothing || p1m === nothing || p1w3 === nothing) && return (sts, nothing)
    return (sts, 0.6 * p1w + 0.4 * p1m + 0.1 * (p1w - p1w3))
end

"""
    nifty_up_streak(closes) -> Union{Int, Nothing}

Count consecutive up closes ending at the latest bar (JS-STREAK-01).
"""
function nifty_up_streak(closes::AbstractVector{<:Real})::Union{Int, Nothing}
    length(closes) < 2 && return nothing
    streak = 0
    @inbounds for i in length(closes):-1:2
        curr = Float64(closes[i])
        prev = Float64(closes[i - 1])
        if isfinite(curr) && isfinite(prev) && curr > prev
            streak += 1
        else
            break
        end
    end
    return streak
end

"""
    projected_volume(volume, avg_volume, minutes_elapsed, cfg) -> Union{Float64, Nothing}

Projected relative volume with the Jeff Sun 50% haircut during the NSE cash session (JS-RVOL-02).
"""
function projected_volume(
    volume::Real,
    avg_volume::Real,
    minutes_elapsed::Real,
    cfg::TrackerConfig,
)::Union{Float64, Nothing}
    v = Float64(volume)
    av = Float64(avg_volume)
    (isfinite(v) && isfinite(av) && av > 0) || return nothing
    raw = v / av
    r = cfg.rules
    elapsed = Float64(minutes_elapsed)
    if 1.0 <= elapsed <= r.session_minutes
        return raw * (r.session_minutes / max(r.pvol_min_elapsed_minutes, elapsed)) * r.pvol_haircut
    end
    return raw
end

"""
    rvol_ratio(series; lookback = 20) -> Union{Float64, Nothing}

Compute relative volume over a configurable session lookback (default 20;
Jeff Sun's original guide commonly uses 50 sessions).
"""
function rvol_ratio(raw_series::OHLCVSeries; lookback::Int = 20)::Union{Float64, Nothing}
    s = filter_valid(raw_series)
    n = length(s)
    (n < lookback || lookback <= 0) && return nothing
    avg_v = sma_last(s.volume, lookback)
    (avg_v === nothing || avg_v <= 0.0) && return nothing
    return s.volume[n] / avg_v
end

rvol50(raw_series::OHLCVSeries)::Union{Float64, Nothing} = rvol_ratio(raw_series; lookback = 50)

"""
    return_pct_over(series, sessions_back) -> Union{Float64, Nothing}

Compute percentage price return over `sessions_back` trading bars (e.g., 5=1W, 21=1M, 63=3M, 126=6M).
"""
function return_pct_over(raw_series::OHLCVSeries, sessions_back::Int)::Union{Float64, Nothing}
    s = filter_valid(raw_series)
    n = length(s)
    (sessions_back <= 0 || n <= sessions_back) && return nothing
    base = s.close[n - sessions_back]
    (isfinite(base) && base > 0.0) || return nothing
    return (s.close[n] / base - 1.0) * 100.0
end

"""
    roc_pct(series; period = 21) -> Union{Float64, Nothing}

Rate of Change (ROC) % momentum indicator (Jeff Sun Guide tab R5 / R11).
"""
roc_pct(raw_series::OHLCVSeries; period::Int = 21)::Union{Float64, Nothing} =
    return_pct_over(raw_series, period)

"""
    vars_score(stock, benchmark; return_window = 21, atr_window = 14) -> Union{Float64, Nothing}

Volatility-Adjusted Relative Strength (VARS / VARW) adapted from the Jeff Sun Guide tab (R5 / R49):
normalizes both the stock's return and the benchmark's return by their respective ATR% so a
high-ADR name's move is only treated as RS when it beats the benchmark on a volatility-adjusted basis.
Positive values indicate relative strength (VARS); negative values indicate relative weakness (VARW).
"""
function vars_score(
    raw_stock::OHLCVSeries,
    raw_bench::OHLCVSeries;
    return_window::Int = 21,
    atr_window::Int = 14,
)::Union{Float64, Nothing}
    s = filter_valid(raw_stock)
    b = filter_valid(raw_bench)
    (length(s) <= max(return_window, atr_window) || length(b) <= max(return_window, atr_window)) && return nothing

    s_ret = return_pct_over(s, return_window)
    b_ret = return_pct_over(b, return_window)
    s_atr = sma_last(true_range(s), atr_window)
    b_atr = sma_last(true_range(b), atr_window)
    (s_ret === nothing || b_ret === nothing || s_atr === nothing || b_atr === nothing) && return nothing

    s_atr_pct = s.close[end] > 0.0 ? (s_atr / s.close[end] * 100.0) : 0.0
    b_atr_pct = b.close[end] > 0.0 ? (b_atr / b.close[end] * 100.0) : 0.0
    (s_atr_pct <= 0.0 || b_atr_pct <= 0.0) && return nothing

    return (s_ret / s_atr_pct) - (b_ret / b_atr_pct)
end

"""
    vars_daily_atr(raw_stock, raw_bench; window = 50, atr_window = 14) -> Union{Float64, Nothing}

Jeff Sun TradingView / Chartink `Atlas 10x` (`435107`) daily-ATR rolling-sum VARS:
`Sum((Close - Close[1]) / ATR(14), N)` for stock minus the same rolling sum for benchmark
(e.g. `MONIFTY500` / `^NSEI`). Positive values (`> 0`) indicate volatility-adjusted outperformance.
"""
function vars_daily_atr(
    raw_stock::OHLCVSeries,
    raw_bench::OHLCVSeries;
    window::Int = 50,
    atr_window::Int = 14,
)::Union{Float64, Nothing}
    s = filter_valid(raw_stock)
    b = filter_valid(raw_bench)
    need = window + atr_window
    (length(s) < need || length(b) < need || window <= 0 || atr_window <= 0) && return nothing

    function _rolling_atr_sum(ser::OHLCVSeries)
        tr = true_range(ser)
        n = length(ser)
        total = 0.0
        for i in (n - window + 1):n
            a = sma_last(@view(tr[1:i]), atr_window)
            (a === nothing || a <= 0.0) && return nothing
            total += (ser.close[i] - ser.close[i - 1]) / a
        end
        return total
    end

    ss = _rolling_atr_sum(s)
    bs = _rolling_atr_sum(b)
    (ss === nothing || bs === nothing) && return nothing
    return round(ss - bs; digits = 3)
end

"""
    ibd_rs_raw(raw_series) -> Union{Float64, Nothing}

Weighted IBD-style raw RS return: `0.40*R63 + 0.20*R126 + 0.20*R189 + 0.20*R252`
(uses trading-day lookbacks; returns `nothing` if fewer than 253 valid bars exist).
"""
function ibd_rs_raw(raw_series::OHLCVSeries)::Union{Float64, Nothing}
    s = filter_valid(raw_series)
    length(s) <= 252 && return nothing
    r63 = return_pct_over(s, 63)
    r126 = return_pct_over(s, 126)
    r189 = return_pct_over(s, 189)
    r252 = return_pct_over(s, 252)
    (r63 === nothing || r126 === nothing || r189 === nothing || r252 === nothing) && return nothing
    return 0.40 * r63 + 0.20 * r126 + 0.20 * r189 + 0.20 * r252
end

"""
    ibd_rs_ratings(raw_scores::AbstractDict{String, Float64}) -> Dict{String, Int}

Cross-sectional `1–99` percentile ratings from raw weighted RS scores.
"""
function ibd_rs_ratings(raw_scores::AbstractDict{String, Float64})::Dict{String, Int}
    out = Dict{String, Int}()
    n = length(raw_scores)
    n == 0 && return out
    ordered = sort!(collect(raw_scores); by = p -> p.second)
    if n == 1
        out[ordered[1].first] = 50
        return out
    end
    for (i, (sym, _)) in enumerate(ordered)
        out[sym] = clamp(round(Int, 1 + 98 * (i - 1) / (n - 1)), 1, 99)
    end
    return out
end

"""
    is_pocket_pivot(series; lookback = 10) -> Bool

Nitin R / Jeff Sun Guide (R51) Pocket Pivot:
today closes higher than prior close AND today's volume exceeds the highest
down-day volume over the preceding `lookback` sessions.
"""
function is_pocket_pivot(raw_series::OHLCVSeries; lookback::Int = 10)::Bool
    s = filter_valid(raw_series)
    n = length(s)
    (n < lookback + 2 || lookback <= 0) && return false
    s.close[n] > s.close[n - 1] || return false
    max_down_vol = 0.0
    @inbounds for i in (n - lookback):(n - 1)
        if s.close[i] < s.close[i - 1] && s.volume[i] > max_down_vol
            max_down_vol = s.volume[i]
        end
    end
    return max_down_vol > 0.0 && s.volume[n] > max_down_vol
end

"""
    ma_bundle(series) -> NamedTuple

Compute Jeff Sun's full 6-moving-average stack from Chapter 2 charts:
`10, 20, 50, 100, 150, 200 DMA`.
"""
function ma_bundle(raw_series::OHLCVSeries)
    s = filter_valid(raw_series)
    return (
        sma10 = sma_last(s.close, 10),
        sma20 = sma_last(s.close, 20),
        sma50 = sma_last(s.close, 50),
        sma100 = sma_last(s.close, 100),
        sma150 = sma_last(s.close, 150),
        sma200 = sma_last(s.close, 200),
    )
end

"""
    ma_contraction_spread(series; windows = (10, 20, 50, 100, 150, 200)) -> Union{Float64, Nothing}

Return the percentage spread `(max(MA) - min(MA)) / min(MA) * 100` across the available
moving averages (tight contraction = low % spread). Returns `nothing` if fewer than 200 bars
are available.
"""
function ma_contraction_spread(raw_series::OHLCVSeries)::Union{Float64, Nothing}
    mb = ma_bundle(raw_series)
    vals = Float64[]
    for v in (mb.sma10, mb.sma20, mb.sma50, mb.sma100, mb.sma150, mb.sma200)
        v === nothing && return nothing
        push!(vals, v)
    end
    lo = minimum(vals)
    lo <= 0.0 && return nothing
    return (maximum(vals) - lo) / lo * 100.0
end

"""
    price_linearity_score(raw_series; window = 20) -> NamedTuple

Quantify Jeff Sun Rule 16 ("Recent Price Linearity is Important") over the trailing
`window` sessions using:
- `r2`: coefficient of determination (`R²`) of log(close) vs session index (`0.0`–`1.0`)
- `efficiency`: Kaufman Efficiency Ratio `|close[end] - close[start]| / sum(|Δclose|)` (`0.0`–`1.0`)
- `score`: weighted composite `0.6 * r2 + 0.4 * efficiency` (`>= 0.65` indicates smooth trend)
"""
function price_linearity_score(raw_series::OHLCVSeries; window::Int = 20)
    s = filter_valid(raw_series)
    n = length(s)
    if n < window + 1 || window < 5
        return (r2 = nothing, efficiency = nothing, score = nothing, is_linear = false)
    end
    closes = @view s.close[(n - window + 1):n]
    all(>(0.0), closes) || return (r2 = nothing, efficiency = nothing, score = nothing, is_linear = false)

    ys = log.(closes)
    xs = collect(1.0:Float64(window))
    mx = mean(xs)
    my = mean(ys)
    sxx = sum((x - mx)^2 for x in xs)
    syy = sum((y - my)^2 for y in ys)
    sxy = sum((xs[i] - mx) * (ys[i] - my) for i in eachindex(xs))
    r2 = (sxx > 0.0 && syy > 0.0) ? clamp((sxy^2) / (sxx * syy), 0.0, 1.0) : 0.0
    # Only reward positive slope trends for long-only setups
    slope_pos = sxy > 0.0

    # Efficiency ratio over window
    prev_slice = @view s.close[(n - window):n]
    net = abs(prev_slice[end] - prev_slice[1])
    path = sum(abs(prev_slice[i] - prev_slice[i - 1]) for i in 2:length(prev_slice))
    eff = path > 0.0 ? clamp(net / path, 0.0, 1.0) : 0.0

    score = slope_pos ? (0.6 * r2 + 0.4 * eff) : 0.0
    return (
        r2 = round(r2; digits = 4),
        efficiency = round(eff; digits = 4),
        score = round(score; digits = 4),
        is_linear = slope_pos && score >= 0.65,
    )
end

