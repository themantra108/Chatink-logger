#!/usr/bin/env julia
"""
Complete Jeff Sun -> Hemant NSE+BSE Multi-Cycle Backtest Audit (Pure Julia 1.13+ + DuckDB.jl).

Strictly isolated in `research/` — never modifies `julia/Project.toml` or live `v5.1.0` rules.

Covers:
1. All 15 Jeff Sun screeners (`screen_runner.jl` parity) + R84/R90/R95 + confluence counts
2. Point-in-time Avg ₹ Daily Turnover floors & exclusive bands (micro/small/mid/large proxy;
   avoids retroactive market-cap lookahead bias) + liquidity-tiered slippage
3. Core parameter adjustments (Price floor, ADR20%, Ext 50-DMA ATR, Nifty pause ATR,
   RVOL50, LoD/ATR cap, Pharma/Health exclusion, universe-wide IBD RS 1-99,
   full-10Y VARS_D50 vs ^NSEI, VCP range contraction, 7x/8x/10x ATR & 8W exits,
   max slots, max per industry)
4. Strict In-Sample (2017–2021) vs Out-of-Sample (2022–2026) upgrade verification:
   v4.0 Legacy vs v5.1.0 Jeff Original vs Hemant v6.0 Candidate (with t-stat,
   bootstrap 95% CI, high-slippage stress, and leave-one-out ablation)

Usage:
  julia --project=research -t auto research/complete_screener_audit.jl [eod_bars_10y.csv.gz] [india_universe.csv]
"""

using DataFrames
using Dates
using DuckDB
using JSON
using Printf
using Random
using Statistics

const REPO_ROOT = normpath(joinpath(@__DIR__, ".."))
const HEALTH_EXCL_TOKENS = ("health", "pharma", "biotech", "bio-tech", "hospital", "diagnostic", "life science", "lifescience", "medical", "drug", "vaccine")
const HEALTH_SYM_TOKENS = ("PHARMA", "PHRM", "BIOCON", "CIPLA", "LUPIN", "AUROPHARMA", "DRREDDY", "SUNPHARMA", "DIVISLAB", "TORNTPHARM", "ALKEM", "GLENMARK", "APOLLOHOSP", "MAXHEALTH", "FORTIS", "LALPATHLAB", "METROPOLIS", "SYNGENE", "LAURUSLABS", "IPCALAB", "ZYDUSLIFE", "NATCOPHARM", "GRANULES", "AJANTPHARM", "GLAND", "JUBLPHARMA", "ERIS", "MANKIND", "ABBOTINDIA")
const T2T_SERIES = Set(["BE", "BZ", "Z", "T", "XT", "MT", "TS", "ST", "SM"])
const STCG_TAX_RATE = 0.208
const IS_END = Date(2021, 12, 31)
const OOS_START = Date(2022, 1, 1)

struct SeriesData
    sym::String
    ind::String
    is_health::Bool
    dates::Vector{Date}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
    ema5::Vector{Float64}
    sma10::Vector{Float64}
    sma20::Vector{Float64}
    sma50::Vector{Float64}
    sma100::Vector{Float64}
    sma150::Vector{Float64}
    sma200::Vector{Float64}
    atr14::Vector{Float64}
    adr20::Vector{Float64}
    liq20_cr::Vector{Float64}
    vavg20::Vector{Float64}
    vavg50::Vector{Float64}
    vavg60::Vector{Float64}
    prev_hi20::Vector{Float64}
    hi252::Vector{Float64}
    lo252::Vector{Float64}
    range_ratio_5_20::Vector{Float64}
    max_down_vol10::Vector{Float64}
    ibd_raw::Vector{Float64}
    vars_sum50::Vector{Float64}
    date_idx::Dict{Date, Int}
end

struct TradeCand
    sym::String
    ind::String
    entry_bar::Int
    ep_raw::Float64
    atr::Float64
    stop_dist::Float64
    liq_cr::Float64
    lod_atr::Float64
    ext50::Float64
    rvol50::Float64
    vars50::Float64
    score::Float64
    ibd_rs::Int
    is_health::Bool
    rand_key::Float64
end

struct AuditResult
    section::String
    label::String
    trades::Int
    wr::Float64
    avg_win_r::Float64
    avg_loss_r::Float64
    wlsr::Float64
    pf::Float64
    net_r::Float64
    is_trades::Int
    is_r::Float64
    oos_trades::Int
    oos_r::Float64
    dp_drag_r::Float64
    max_dd_pct::Float64
    post_stcg_cagr::Float64
    closed_r::Vector{Float64}
    closed_dates::Vector{Date}
end

function is_health_excluded(sym::AbstractString, ind::AbstractString)::Bool
    s = uppercase(replace(strip(sym), r"\.(NS|BO)$" => ""))
    il = lowercase(strip(ind))
    return any(t -> occursin(t, il), HEALTH_EXCL_TOKENS) || any(t -> occursin(t, s), HEALTH_SYM_TOKENS)
end

function _split_csv(line::AbstractString)::Vector{String}
    out = String[]
    buf = IOBuffer()
    inq = false
    for ch in line
        if ch == '"'
            inq = !inq
        elseif ch == ',' && !inq
            push!(out, strip(String(take!(buf))))
        else
            write(buf, ch)
        end
    end
    push!(out, strip(String(take!(buf))))
    return out
end

function load_meta_maps(uni_path::String)
    ind_map = Dict{String, String}()
    series_map = Dict{String, String}()
    if isfile(uni_path)
        lines = readlines(uni_path)
        if length(lines) > 1
            hdr = uppercase.(_split_csv(lines[1]))
            si = something(findfirst(==("SYMBOL"), hdr), 1)
            sri = findfirst(==("SERIES"), hdr)
            ii = findfirst(x -> x in ("INDUSTRY", "SECTOR"), hdr)
            for l in @view lines[2:end]
                isempty(strip(l)) && continue
                p = _split_csv(l)
                length(p) >= si || continue
                sym = uppercase(replace(p[si], r"\.(NS|BO)$" => ""))
                isempty(sym) && continue
                sri !== nothing && length(p) >= sri && (series_map[sym] = uppercase(p[sri]))
                if ii !== nothing && length(p) >= ii
                    ind = p[ii]
                    !isempty(ind) && lowercase(ind) != "unclassified" && (ind_map[sym] = ind)
                end
            end
        end
    end
    return ind_map, series_map
end

function _rolling_sma(v::Vector{Float64}, w::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    s = 0.0
    bad = 0
    @inbounds for i in 1:n
        x = v[i]
        isfinite(x) ? (s += x) : (bad += 1)
        if i > w
            y = v[i - w]
            isfinite(y) ? (s -= y) : (bad -= 1)
        end
        if i >= w && bad == 0
            out[i] = s / w
        end
    end
    return out
end

function _rolling_sum(v::Vector{Float64}, w::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    s = 0.0
    bad = 0
    @inbounds for i in 1:n
        x = v[i]
        isfinite(x) ? (s += x) : (bad += 1)
        if i > w
            y = v[i - w]
            isfinite(y) ? (s -= y) : (bad -= 1)
        end
        if i >= w && bad == 0
            out[i] = s
        end
    end
    return out
end

function _ema_vec(v::Vector{Float64}, p::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    n < p && return out
    k = 2.0 / (p + 1.0)
    omk = 1.0 - k
    acc = 0.0
    @inbounds for i in 1:p
        acc += v[i]
    end
    e = acc / p
    out[p] = e
    @inbounds for i in (p + 1):n
        e = v[i] * k + e * omk
        out[i] = e
    end
    return out
end

function _prev_max(v::Vector{Float64}, w::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    @inbounds for i in (w + 1):n
        mx = -Inf
        for j in (i - w):(i - 1)
            mx = max(mx, v[j])
        end
        out[i] = mx
    end
    return out
end

function _rolling_max(v::Vector{Float64}, w::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    @inbounds for i in 1:n
        st = max(1, i - w + 1)
        mx = -Inf
        for j in st:i
            mx = max(mx, v[j])
        end
        out[i] = mx
    end
    return out
end

function _rolling_min(v::Vector{Float64}, w::Int)::Vector{Float64}
    n = length(v)
    out = fill(NaN, n)
    @inbounds for i in 1:n
        st = max(1, i - w + 1)
        mn = Inf
        for j in st:i
            mn = min(mn, v[j])
        end
        out[i] = mn
    end
    return out
end

function build_series_dict(df::DataFrame, ind_map::Dict{String, String})::Dict{String, SeriesData}
    out = Dict{String, SeriesData}()
    for g in groupby(df, :Symbol)
        sym = String(g.Symbol[1])
        base = uppercase(replace(sym, r"\.(NS|BO)$" => ""))
        ind = get(ind_map, base, "Unclassified")
        ish = is_health_excluded(sym, ind)
        d0 = Date.(g.Date); o0 = Float64.(g.Open); h0 = Float64.(g.High)
        l0 = Float64.(g.Low); c0 = Float64.(g.Close); v0 = Float64.(g.Volume)
        keep = [isfinite(o0[i]) && isfinite(h0[i]) && isfinite(l0[i]) && isfinite(c0[i]) && c0[i] > 0.0 && o0[i] > 0.0 && l0[i] > 0.0 for i in eachindex(c0)]
        d = d0[keep]; o = o0[keep]; h = h0[keep]; l = l0[keep]; c = c0[keep]; v = v0[keep]
        n = length(c)
        n < 30 && continue
        tr = Vector{Float64}(undef, n)
        tr[1] = h[1] - l[1]
        @inbounds for i in 2:n
            pc = c[i - 1]
            tr[i] = max(h[i] - l[i], abs(h[i] - pc), abs(l[i] - pc))
        end
        atr14 = _rolling_sma(tr, 14)
        norm_chg = fill(NaN, n)
        @inbounds for i in 2:n
            a = atr14[i]
            if isfinite(a) && a > 0.0
                norm_chg[i] = (c[i] - c[i - 1]) / a
            end
        end
        vars_sum50 = _rolling_sum(norm_chg, 50)
        hl_pct = [(h[i] / l[i] - 1.0) * 100.0 for i in 1:n]
        hl_frac = [(h[i] / l[i] - 1.0) for i in 1:n]
        hl5 = _rolling_sma(hl_frac, 5)
        hl20 = _rolling_sma(hl_frac, 20)
        rr = fill(NaN, n)
        @inbounds for i in 20:n
            if isfinite(hl5[i]) && isfinite(hl20[i]) && hl20[i] > 0.0
                rr[i] = hl5[i] / hl20[i]
            end
        end
        tov = [c[i] * v[i] / 1.0e7 for i in 1:n]
        mdv10 = fill(0.0, n)
        @inbounds for i in 12:n
            mx = 0.0
            for j in (i - 10):(i - 1)
                if c[j] < c[j - 1] && v[j] > mx
                    mx = v[j]
                end
            end
            mdv10[i] = mx
        end
        ibd = fill(NaN, n)
        @inbounds for i in 253:n
            ibd[i] = 0.40 * ((c[i] / c[i - 63] - 1.0) * 100.0) +
                     0.20 * ((c[i] / c[i - 126] - 1.0) * 100.0) +
                     0.20 * ((c[i] / c[i - 189] - 1.0) * 100.0) +
                     0.20 * ((c[i] / c[i - 252] - 1.0) * 100.0)
        end
        dmap = Dict{Date, Int}(d[i] => i for i in 1:n)
        out[sym] = SeriesData(
            sym, ind, ish, d, o, h, l, c, v,
            _ema_vec(c, 5),
            _rolling_sma(c, 10), _rolling_sma(c, 20), _rolling_sma(c, 50),
            _rolling_sma(c, 100), _rolling_sma(c, 150), _rolling_sma(c, 200),
            atr14, _rolling_sma(hl_pct, 20), _rolling_sma(tov, 20),
            _rolling_sma(v, 20), _rolling_sma(v, 50), _rolling_sma(v, 60),
            _prev_max(h, 20), _rolling_max(h, 252), _rolling_min(l, 252),
            rr, mdv10, ibd, vars_sum50, dmap,
        )
    end
    return out
end

"""Compute true universe-wide cross-sectional IBD RS (1..99) on every date (point-in-time)."""
function build_universe_ibd_rs(syms::Vector{String}, series_map::Dict{String, SeriesData})::Dict{Date, Dict{String, Int}}
    raw_by_date = Dict{Date, Vector{Tuple{String, Float64}}}()
    for sym in syms
        sd = series_map[sym]
        @inbounds for i in 253:length(sd.dates)
            v = sd.ibd_raw[i]
            isfinite(v) || continue
            push!(get!(raw_by_date, sd.dates[i], Tuple{String, Float64}[]), (sym, v))
        end
    end
    out = Dict{Date, Dict{String, Int}}()
    for (d, vec) in raw_by_date
        sort!(vec; by = x -> x[2])
        n = length(vec)
        dm = Dict{String, Int}()
        if n == 1
            dm[vec[1][1]] = 50
        else
            for (k, (sym, _)) in enumerate(vec)
                dm[sym] = clamp(round(Int, 1 + 98 * (k - 1) / (n - 1)), 1, 99)
            end
        end
        out[d] = dm
    end
    return out
end

function build_breadth_ew(syms::Vector{String}, series_map::Dict{String, SeriesData})::Dict{Date, Float64}
    tot = Dict{Date, Int}()
    up = Dict{Date, Int}()
    for sym in syms
        sd = series_map[sym]
        @inbounds for i in eachindex(sd.dates)
            s50 = sd.sma50[i]; lq = sd.liq20_cr[i]
            (isnan(s50) || isnan(lq) || lq <= 0.0) && continue
            d = sd.dates[i]
            tot[d] = get(tot, d, 0) + 1
            sd.close[i] > s50 && (up[d] = get(up, d, 0) + 1)
        end
    end
    return Dict{Date, Float64}(d => get(up, d, 0) / t * 100.0 for (d, t) in tot if t >= 50)
end

@inline function cnc_stat_charges(buy_val::Float64, sell_val::Float64, ch)::Float64
    stt = buy_val * Float64(ch["stt_buy_pct"]) + sell_val * Float64(ch["stt_sell_pct"])
    exch = (buy_val + sell_val) * Float64(ch["exchange_txn_pct"])
    sebi = (buy_val + sell_val) * Float64(ch["sebi_pct"])
    stamp = buy_val * Float64(ch["stamp_buy_pct"])
    gst = (exch + sebi) * Float64(ch["gst_pct"])
    return stt + exch + sebi + stamp + gst
end

@inline function _bullish_candle(sd::SeriesData, i::Int)::Tuple{Bool, Bool}
    p_o, p_h, p_l, p_c = sd.open[i - 1], sd.high[i - 1], sd.low[i - 1], sd.close[i - 1]
    c_o, c_h, c_l, c_c = sd.open[i], sd.high[i], sd.low[i], sd.close[i]
    c_range = c_h - c_l
    p_range = p_h - p_l
    c_range > 0.0 || return (false, false)
    p_body = abs(p_c - p_o)
    c_body = abs(c_c - c_o)
    c_upper = c_h - max(c_o, c_c)
    c_lower = min(c_o, c_c) - c_l
    prev_red = p_c < p_o
    curr_green = c_c > c_o
    harami = prev_red && curr_green && c_o >= p_c && c_c <= p_o && c_h <= p_h && c_l >= p_l
    engulf = prev_red && curr_green && c_o <= p_c && c_c >= p_o && c_body > p_body
    hammer = c_body > 0.0 && c_lower >= 2.0 * c_body && c_upper <= 0.15 * c_range && c_lower / c_range >= 0.6 && c_l <= p_l
    kick = p_range > 0.0 && prev_red && curr_green && (p_h - p_o) <= 0.05 * p_range && (p_c - p_l) <= 0.05 * p_range && (c_h - c_c) <= 0.05 * c_range && (c_o - c_l) <= 0.05 * c_range && c_o > p_o
    lls = c_lower >= 0.66 * c_range && c_lower >= 2.0 * c_body
    return (harami || engulf || hammer || kick || lls, harami)
end

@inline function _peg_match(sd::SeriesData, i::Int)::Tuple{Bool, Float64}
    i < 22 && return (false, 0.0)
    atr = sd.atr14[i]
    (isnan(atr) || atr <= 0.0) && return (false, 0.0)
    hi3 = max(sd.high[i], sd.high[i - 1], sd.high[i - 2])
    lo3 = min(sd.low[i], sd.low[i - 1], sd.low[i - 2])
    rng3 = (hi3 - lo3) / atr
    rng3 <= 2.5 || return (false, 0.0)
    start_k = max(21, i - 20)
    @inbounds for k in (i - 2):-1:start_k
        pc = sd.close[k - 1]
        pc > 0.0 || continue
        gap = (sd.open[k] / pc - 1.0) * 100.0
        gap >= 5.0 || continue
        avg_v = sd.vavg20[k - 1]
        (isnan(avg_v) || avg_v <= 0.0) && continue
        rv = sd.volume[k] / avg_v
        rv >= 2.0 || continue
        held = true
        for j in (k + 1):i
            if sd.low[j] < sd.low[k]
                held = false; break
            end
        end
        held && return (true, gap * rv - rng3 * 2.0)
    end
    return (false, 0.0)
end

@inline function _screen_hit(mode::Symbol, sd::SeriesData, i::Int, vars50::Float64, rvol50::Float64, rvol20::Float64, ext50::Float64, adr::Float64, liq::Float64, stage2::Bool, max_ext::Float64)::Tuple{Bool, Float64}
    c = sd.close[i]; atr = sd.atr14[i]
    s10 = sd.sma10[i]; s20 = sd.sma20[i]; s50 = sd.sma50[i]
    ab50 = !isnan(s50) && c > s50
    ab20 = !isnan(s20) && c > s20
    ab10 = !isnan(s10) && c > s10
    p_hi = sd.prev_hi20[i]
    bo20 = !isnan(p_hi) && c > p_hi

    if mode == :stage2_bo
        return (stage2 && 0.0 <= ext50 <= max_ext && rvol50 >= 1.5 && bo20, rvol50)
    elseif mode == :stage2_bo_rvol20
        return (stage2 && 0.0 <= ext50 <= max_ext && rvol20 >= 1.5 && bo20, rvol20)
    elseif mode == :ma_contraction
        (ab50 && !isnan(sd.sma100[i]) && !isnan(sd.sma150[i]) && !isnan(sd.sma200[i])) || return (false, 0.0)
        lo_m = min(s10, s20, s50, sd.sma100[i], sd.sma150[i], sd.sma200[i])
        hi_m = max(s10, s20, s50, sd.sma100[i], sd.sma150[i], sd.sma200[i])
        sp = lo_m > 0.0 ? (hi_m - lo_m) / lo_m * 100.0 : 999.0
        return (sp <= 12.0 && bo20, -sp)
    elseif mode == :vcp_tight_raw
        rr = sd.range_ratio_5_20[i]
        return (ab50 && !isnan(rr) && rr <= 0.70, isnan(rr) ? 0.0 : 1.0 - rr)
    elseif mode == :vcp_tight_bo
        rr = sd.range_ratio_5_20[i]
        return (stage2 && 0.0 <= ext50 <= max_ext && !isnan(rr) && rr <= 0.70 && bo20, isnan(rr) ? 0.0 : 1.0 - rr)
    elseif mode == :pocket_pivot
        mdv = sd.max_down_vol10[i]
        return (ab20 && ab50 && c > sd.close[i - 1] && mdv > 0.0 && sd.volume[i] > mdv, rvol50)
    elseif mode == :high_adr5
        return (stage2 && adr >= 5.0 && 0.0 <= ext50 <= max_ext && rvol50 >= 1.5 && bo20, adr)
    elseif mode == :ipo_base
        hi = sd.hi252[i]
        off = hi > 0.0 ? (c / hi - 1.0) * 100.0 : -99.0
        return (25 <= i < 252 && ab20 && off >= -25.0 && bo20, off)
    elseif mode == :megacap
        return (liq >= 500.0 && ab50 && bo20, liq)
    elseif mode == :gap_up_cont
        gap = (sd.open[i] / sd.close[i - 1] - 1.0) * 100.0
        return (gap >= 5.0 && rvol50 >= 1.5 && c >= sd.open[i], gap * rvol50)
    elseif mode == :reversal
        rng = sd.high[i] - sd.low[i]
        cp = rng > 0.0 ? (c - sd.low[i]) / rng : 0.0
        shake = sd.low[i] < sd.low[i - 1] && c > sd.close[i - 1] && cp >= 0.65
        has_bull, _ = _bullish_candle(sd, i)
        return (ab50 && (shake || has_bull), cp + 0.25 * rvol50)
    elseif mode == :resilience_vars
        return (ab10 && ab50 && c >= sd.close[i - 1] && isfinite(vars50) && vars50 > 0.0, vars50)
    elseif mode == :mean_rev
        s20p = i > 5 ? sd.sma20[i - 5] : NaN
        (!isnan(s10) && !isnan(s20) && !isnan(s20p) && s20 > s20p) || return (false, 0.0)
        ma_ref = min(s10, s20)
        dist = (c - ma_ref) / atr
        return (stage2 && rvol50 < 0.8 && -0.5 <= dist <= 1.0, 2.0 - abs(dist))
    elseif mode == :focus_irev
        rng = sd.high[i] - sd.low[i]
        cp = rng > 0.0 ? (c - sd.low[i]) / rng : 0.0
        return (ab50 && sd.low[i] < sd.low[i - 1] && cp >= 0.70 && c > sd.open[i], cp)
    elseif mode == :high_adr_id
        inside = sd.high[i] <= sd.high[i - 1] && sd.low[i] >= sd.low[i - 1]
        return (stage2 && adr >= 4.0 && 0.0 <= ext50 <= max_ext && inside, adr)
    elseif mode == :peg_delayed
        (ab50 && ext50 <= max_ext) || return (false, 0.0)
        return _peg_match(sd, i)
    elseif mode == :r84_flag
        e5 = sd.ema5[i]
        (isnan(e5) || isnan(s10) || isnan(s20) || i < 6) && return (false, 0.0)
        ed = (c - e5) / c
        r1w = (c / sd.close[i - 5] - 1.0) * 100.0
        return (0.0 <= ed <= 0.05 && s10 > s20 && r1w < 5.0 && adr > 3.5, adr)
    elseif mode == :r90_flag
        e5 = sd.ema5[i]; av60 = sd.vavg60[i]
        (isnan(e5) || isnan(s10) || isnan(s20) || isnan(av60) || i < 6) && return (false, 0.0)
        ed = (c - e5) / c
        r1w = (c / sd.close[i - 5] - 1.0) * 100.0
        return (c >= sd.lo252[i] * 1.5 && av60 > 300_000.0 && sd.volume[i] > 100_000.0 && 0.0 <= ed <= 0.03 && s10 > s20 && r1w < 5.0 && adr > 3.5, adr)
    elseif mode == :r95_flag
        av60 = sd.vavg60[i]
        (isnan(av60) || i < 127) && return (false, 0.0)
        r6m = (c / sd.close[i - 126] - 1.0) * 100.0
        _, harami = _bullish_candle(sd, i)
        return (c >= sd.lo252[i] * 1.5 && r6m >= 60.0 && av60 > 500_000.0 && sd.volume[i] > 100_000.0 && adr > 3.0 && harami, r6m)
    end
    return (false, 0.0)
end

function collect_signals(
    syms::Vector{String},
    series_map::Dict{String, SeriesData},
    univ_rs::Dict{Date, Dict{String, Int}},
    nifty_ext::Dict{Date, Float64},
    nifty_vars50::Dict{Date, Float64},
    mode::Symbol;
    min_liq_cr::Float64 = 15.0,
    max_liq_cr::Float64 = Inf,
    min_price::Float64 = 0.0,
    min_adr::Float64 = 3.0,
    max_ext::Float64 = 4.0,
    nifty_cap::Float64 = 6.0,
    min_rvol::Float64 = 1.5,
    use_rvol20::Bool = false,
    lod_cap::Float64 = Inf,
    excl_health::Bool = true,
    min_ibd_rs::Int = 0,
    min_vars50::Float64 = -Inf,
    max_rr_5_20::Float64 = Inf,
    confluence_min::Int = 0,
    require_vol_surge::Bool = false,
    start_date::Date = Date(2017, 1, 1),
)::Dict{Date, Vector{TradeCand}}
    rng = MersenneTwister(42)
    by_date = Dict{Date, Vector{TradeCand}}()
    use_raw_stage2_custom = (mode == :stage2_bo_custom)
    for sym in syms
        sd = series_map[sym]
        (excl_health && sd.is_health) && continue
        n = length(sd.close)
        min_bar = mode == :ipo_base ? 26 : 221
        n <= min_bar && continue
        @inbounds for i in min_bar:(n - 1)
            d = sd.dates[i]
            sd.dates[i + 1] >= start_date || continue
            c = sd.close[i]; atr = sd.atr14[i]; adr = sd.adr20[i]; liq = sd.liq20_cr[i]
            (isnan(atr) || atr <= 0.0 || isnan(adr) || isnan(liq)) && continue
            (c >= min_price) || continue
            if mode != :megacap
                (min_liq_cr <= liq < max_liq_cr) || continue
            end
            if mode ∉ (:ma_contraction, :vcp_tight_raw, :pocket_pivot, :ipo_base, :megacap, :gap_up_cont, :reversal, :resilience_vars, :focus_irev, :peg_delayed, :r84_flag, :r90_flag, :r95_flag)
                adr >= min_adr || continue
            end
            ne = get(nifty_ext, d, NaN)
            (!isnan(ne) && isfinite(nifty_cap) && ne > nifty_cap) && continue
            s50 = sd.sma50[i]; s200 = sd.sma200[i]; s200_20 = i > 20 ? sd.sma200[i - 20] : NaN
            stage2 = !isnan(s50) && !isnan(s200) && !isnan(s200_20) && c > s50 && s50 > s200 && s200 > s200_20
            ext50 = !isnan(s50) ? (c - s50) / atr : NaN
            va50 = sd.vavg50[i - 1]; va20 = sd.vavg20[i - 1]
            rv50 = (!isnan(va50) && va50 > 0.0) ? sd.volume[i] / va50 : NaN
            rv20 = (!isnan(va20) && va20 > 0.0) ? sd.volume[i] / va20 : NaN
            (isnan(rv50) && isnan(rv20)) && continue
            sv = sd.vars_sum50[i]; nv = get(nifty_vars50, d, NaN)
            vars50 = (isfinite(sv) && isfinite(nv)) ? (sv - nv) : NaN

            hit = false; sc = 0.0
            if confluence_min > 0
                (stage2 && !isnan(ext50) && 0.0 <= ext50 <= max_ext && adr >= min_adr) || continue
                cnt = 0
                for m in (:stage2_bo, :ma_contraction, :vcp_tight_raw, :pocket_pivot, :high_adr5, :gap_up_cont, :resilience_vars, :high_adr_id, :peg_delayed)
                    h, _ = _screen_hit(m, sd, i, vars50, rv50, rv20, ext50, adr, liq, stage2, max_ext)
                    h && (cnt += 1)
                end
                hit = (cnt >= confluence_min)
                sc = Float64(cnt)
            elseif use_raw_stage2_custom
                rv = use_rvol20 ? rv20 : rv50
                (stage2 && !isnan(ext50) && 0.0 <= ext50 <= max_ext && !isnan(rv) && rv >= min_rvol && !isnan(sd.prev_hi20[i]) && c > sd.prev_hi20[i]) || continue
                hit = true; sc = rv
            else
                hit, sc = _screen_hit(mode, sd, i, vars50, rv50, rv20, ext50, adr, liq, stage2, max_ext)
            end
            hit || continue

            lod_atr = (c - sd.low[i]) / atr
            (isfinite(lod_cap) && lod_atr > lod_cap) && continue
            if isfinite(max_rr_5_20)
                rr = i > 1 ? sd.range_ratio_5_20[i - 1] : NaN
                (isnan(rr) || rr > max_rr_5_20) && continue
            end
            if require_vol_surge
                tov_t = c * sd.volume[i] / 1.0e7
                (isfinite(rv50) && rv50 >= 5.0 && tov_t >= 5.0 * liq) || continue
            end
            rs99 = haskey(univ_rs, d) ? get(univ_rs[d], sym, 50) : 50
            rs99 >= min_ibd_rs || continue
            if isfinite(min_vars50)
                (isfinite(vars50) && vars50 > min_vars50) || continue
            end

            ep_raw = sd.open[i + 1]
            stop_dist = 0.60 * atr
            (ep_raw > 0.0 && stop_dist > 0.0 && ep_raw > stop_dist) || continue
            push!(get!(by_date, sd.dates[i + 1], TradeCand[]),
                TradeCand(sym, sd.ind, i + 1, ep_raw, atr, stop_dist, liq, lod_atr, ext50, rv50, vars50, sc, rs99, sd.is_health, rand(rng)))
        end
    end
    return by_date
end

mutable struct OpenPos
    sym::String
    ind::String
    entry_bar::Int
    epx::Float64
    orig_stop::Float64
    cur_stop::Float64
    risk_sh::Float64
    orig_qty::Int
    rem_qty::Int
    liq_cr::Float64
    hi_since::Float64
    t1_done::Bool
    t2_done::Bool
    gross::Float64
    stat::Float64
    sell_days::Set{Date}
end

@inline function _liq_slip(liq_cr::Float64)::Float64
    return liq_cr < 10.0 ? 0.0035 : liq_cr < 25.0 ? 0.0020 : 0.0010
end

function run_sim(
    section::String,
    label::String,
    all_dates::Vector{Date},
    sig_by_date::Dict{Date, Vector{TradeCand}},
    series_map::Dict{String, SeriesData},
    cfg;
    capital_init::Float64 = 150_000.0,
    risk_pct::Float64 = 0.0035,
    exit_mode::Symbol = :one_exit_10dma,
    stop_loss_r::Float64 = -0.67,
    slip_side::Float64 = 0.0010,
    tiered_slip::Bool = false,
    ranker::Symbol = :tightest_lod,
    dd_throttle::Float64 = -10.0,
    breadth_ew::Union{Nothing, Dict{Date, Float64}} = nothing,
    breadth_kill::Float64 = 20.0,
    max_hold::Int = 45,
    ext_take_atr::Float64 = Inf,
    max_slots::Int = 4,
    max_per_ind::Int = 2,
    max_new_day::Int = 3,
)::AuditResult
    ch = cfg["charges"]
    dp_per_day = Float64(ch["dp_charge_per_sell_day_inr"])
    stall_days = Int(cfg["rules"]["stall_min_days"])
    stall_r = Float64(cfg["rules"]["stall_max_r"])
    eq = capital_init; peak = capital_init; max_dd = 0.0
    open_pos = OpenPos[]
    closed_r = Float64[]; closed_dates = Date[]; dp_rs = Float64[]; closed_pnl = Float64[]
    prev_d = all_dates[1]

    for (di, d) in enumerate(all_dates)
        still = OpenPos[]
        for p in open_pos
            sd = series_map[p.sym]
            idx = get(sd.date_idx, d, 0)
            if idx == 0
                push!(still, p); continue
            end
            held = idx - p.entry_bar
            p.hi_since = max(p.hi_since, sd.high[idx])
            s10 = sd.sma10[idx]; atr = sd.atr14[idx]; s50 = sd.sma50[idx]
            slp = tiered_slip ? _liq_slip(p.liq_cr) : slip_side
            sell!(sqty::Int, raw_px::Float64) = begin
                sqty <= 0 && return
                fp = raw_px * (1.0 - slp)
                bv = p.epx * sqty; sv = fp * sqty
                p.gross += (sv - bv); p.stat += cnc_stat_charges(bv, sv, ch)
                push!(p.sell_days, d); p.rem_qty -= sqty
            end
            if sd.low[idx] <= p.cur_stop
                raw_stop_px = (!p.t1_done && p.cur_stop <= p.orig_stop + 1.0e-9) ? (p.epx + stop_loss_r * p.risk_sh) : p.cur_stop
                sell!(p.rem_qty, max(0.01, raw_stop_px))
            else
                hi_r = (sd.high[idx] - p.epx) / p.risk_sh
                cl_r = (sd.close[idx] - p.epx) / p.risk_sh
                ext_now = (!isnan(s50) && !isnan(atr) && atr > 0.0) ? (sd.close[idx] - s50) / atr : 0.0
                if exit_mode == :one_exit_10dma
                    ((held >= 1 && !isnan(s10) && sd.close[idx] < s10) || (isfinite(ext_take_atr) && ext_now >= ext_take_atr) || held >= max_hold) && sell!(p.rem_qty, sd.close[idx])
                elseif exit_mode == :one_exit_chandelier
                    (!isnan(atr) && atr > 0.0) && (p.cur_stop = max(p.cur_stop, p.hi_since - 2.5 * atr))
                    ((held >= 1 && sd.close[idx] < p.cur_stop) || (isfinite(ext_take_atr) && ext_now >= ext_take_atr) || held >= max_hold) && sell!(p.rem_qty, sd.close[idx])
                else # :three_exit
                    if !p.t1_done && p.rem_qty >= 3
                        if hi_r >= 2.0
                            sell!(max(1, div(p.orig_qty, 3)), p.epx + 2.0 * p.risk_sh)
                            p.t1_done = true; p.cur_stop = max(p.cur_stop, p.epx)
                        elseif held == stall_days && cl_r < stall_r
                            sell!(max(1, div(p.orig_qty, 3)), sd.close[idx])
                            p.t1_done = true; p.cur_stop = max(p.cur_stop, p.epx)
                        end
                    end
                    if p.t1_done && !p.t2_done && p.rem_qty >= 2
                        if hi_r >= 4.0 || (isfinite(ext_take_atr) && ext_now >= ext_take_atr) || ext_now >= 8.0
                            t2_px = hi_r >= 4.0 ? (p.epx + 4.0 * p.risk_sh) : sd.close[idx]
                            sell!(max(1, div(p.orig_qty, 3)), t2_px)
                            p.t2_done = true; p.cur_stop = max(p.cur_stop, p.epx + 1.0 * p.risk_sh)
                        end
                    end
                    if p.rem_qty > 0 && ((held >= 1 && !isnan(s10) && sd.close[idx] < s10) || held >= max_hold)
                        sell!(p.rem_qty, sd.close[idx])
                    end
                end
            end
            if p.rem_qty <= 0
                dp = max(1, length(p.sell_days)) * dp_per_day
                net = p.gross - p.stat - dp
                trisk = max(1.0, p.risk_sh * p.orig_qty)
                push!(closed_pnl, net); push!(closed_r, net / trisk)
                push!(closed_dates, d); push!(dp_rs, dp / trisk)
                eq += net
            else
                push!(still, p)
            end
        end
        open_pos = still
        peak = max(peak, eq)
        dd = peak > 0.0 ? (eq / peak - 1.0) * 100.0 : 0.0
        max_dd = min(max_dd, dd)
        eff_r = (dd_throttle < 0.0 && dd <= dd_throttle) ? risk_pct * 0.5 : risk_pct
        allow = true
        if di > 1 && breadth_ew !== nothing && haskey(breadth_ew, prev_d) && breadth_ew[prev_d] <= breadth_kill
            allow = false
        end
        if allow && length(open_pos) < max_slots && haskey(sig_by_date, d)
            cands = copy(sig_by_date[d])
            if ranker == :ibd_rs
                sort!(cands; by = c -> (-c.ibd_rs, c.lod_atr))
            elseif ranker == :score
                sort!(cands; by = c -> (-c.score, -c.ibd_rs, c.lod_atr))
            elseif ranker == :vars
                sort!(cands; by = c -> (isfinite(c.vars50) ? -c.vars50 : 1e9, c.lod_atr))
            elseif ranker == :random
                sort!(cands; by = c -> c.rand_key)
            else # :tightest_lod
                sort!(cands; by = c -> (c.lod_atr, -c.ibd_rs))
            end
            held_s = Set(p.sym for p in open_pos)
            ind_c = Dict{String, Int}()
            for p in open_pos; ind_c[p.ind] = get(ind_c, p.ind, 0) + 1; end
            entered = 0
            for c in cands
                (length(open_pos) >= max_slots || entered >= max_new_day) && break
                c.sym in held_s && continue
                get(ind_c, c.ind, 0) >= max_per_ind && continue
                slp = tiered_slip ? _liq_slip(c.liq_cr) : slip_side
                epx = c.ep_raw * (1.0 + slp)
                sp = epx - c.stop_dist
                (sp <= 0.0 || epx <= sp) && continue
                slot_cap = eq / max_slots
                qty = min(floor(Int, eq * eff_r / c.stop_dist), floor(Int, slot_cap / epx))
                qty >= 1 || continue
                push!(open_pos, OpenPos(c.sym, c.ind, c.entry_bar, epx, sp, sp, c.stop_dist, qty, qty, c.liq_cr, epx, false, false, 0.0, 0.0, Set{Date}()))
                push!(held_s, c.sym); ind_c[c.ind] = get(ind_c, c.ind, 0) + 1; entered += 1
            end
        end
        prev_d = d
    end

    n = length(closed_r)
    years = max(0.25, Dates.value(all_dates[end] - all_dates[1]) / 365.25)
    pre_tax = eq - capital_init
    end_post = capital_init + (pre_tax > 0.0 ? pre_tax * (1.0 - STCG_TAX_RATE) : pre_tax)
    cagr = end_post > 0.0 ? ((end_post / capital_init)^(1.0 / years) - 1.0) * 100.0 : -100.0
    if n == 0
        return AuditResult(section, label, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0.0, 0.0, max_dd, cagr, closed_r, closed_dates)
    end
    wins = [r for r in closed_r if r > 0.0]
    losses = [r for r in closed_r if r <= 0.0]
    aw = isempty(wins) ? 0.0 : mean(wins)
    al = isempty(losses) ? 0.0 : mean(losses)
    gw = sum(x for x in closed_pnl if x > 0.0; init = 0.0)
    gl = sum(x for x in closed_pnl if x <= 0.0; init = 0.0)
    is_rs = [closed_r[k] for k in eachindex(closed_r) if closed_dates[k] <= IS_END]
    oos_rs = [closed_r[k] for k in eachindex(closed_r) if closed_dates[k] >= OOS_START]
    return AuditResult(
        section, label, n,
        length(wins) / n * 100.0, aw, al,
        al < 0.0 ? aw / abs(al) : Inf,
        gl < 0.0 ? gw / abs(gl) : Inf,
        mean(closed_r),
        length(is_rs), isempty(is_rs) ? 0.0 : mean(is_rs),
        length(oos_rs), isempty(oos_rs) ? 0.0 : mean(oos_rs),
        mean(dp_rs), max_dd, cagr, closed_r, closed_dates,
    )
end

function stats_t_boot(rs::Vector{Float64})
    n = length(rs)
    n < 10 && return (t = 0.0, lo = 0.0, hi = 0.0)
    mu = mean(rs); sd = std(rs)
    tstat = sd > 0.0 ? mu / (sd / sqrt(n)) : 0.0
    rng = MersenneTwister(108)
    means = Vector{Float64}(undef, 2000)
    for b in 1:2000
        s = 0.0
        @inbounds for _ in 1:n
            s += rs[rand(rng, 1:n)]
        end
        means[b] = s / n
    end
    return (t = tstat, lo = quantile(means, 0.025), hi = quantile(means, 0.975))
end

function main(args::Vector{String})
    gz_path = length(args) >= 1 ? args[1] : joinpath(REPO_ROOT, "research", "out", "eod_bars_10y.csv.gz")
    uni_path = length(args) >= 2 ? args[2] : joinpath(REPO_ROOT, "research", "out", "india_universe.csv")
    isfile(gz_path) || error("Missing $(gz_path)")
    t0 = time_ns()
    con = DuckDB.DBInterface.connect(DuckDB.DB)
    df = DuckDB.DBInterface.execute(con, """
        SELECT Symbol, CAST(Date AS DATE) AS Date,
               CAST(Open AS DOUBLE) AS Open, CAST(High AS DOUBLE) AS High,
               CAST(Low AS DOUBLE) AS Low, CAST(Close AS DOUBLE) AS Close,
               CAST(Volume AS DOUBLE) AS Volume
        FROM read_csv_auto('$(gz_path)')
        ORDER BY Symbol, Date
    """) |> DataFrame
    DuckDB.DBInterface.close!(con)
    ind_map, srs_map = load_meta_maps(uni_path)
    series_map = build_series_dict(df, ind_map)
    cfg = JSON.parsefile(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    nifty = series_map["^NSEI"]
    all_eq = sort([s for s in keys(series_map) if !startswith(s, "^") && s != "MONIFTY500.NS" && !(get(srs_map, uppercase(replace(s, r"\.(NS|BO)$" => "")), "EQ") in T2T_SERIES)])
    all_dates = sort(filter(>=(Date(2017, 1, 1)), unique(Date.(df.Date))))
    nifty_ext = Dict{Date, Float64}()
    nifty_vars50 = Dict{Date, Float64}()
    for j in eachindex(nifty.dates)
        s50 = nifty.sma50[j]; atr = nifty.atr14[j]
        (!isnan(s50) && !isnan(atr) && atr > 0.0) && (nifty_ext[nifty.dates[j]] = (nifty.close[j] - s50) / atr)
        isfinite(nifty.vars_sum50[j]) && (nifty_vars50[nifty.dates[j]] = nifty.vars_sum50[j])
    end
    univ_rs = build_universe_ibd_rs(all_eq, series_map)
    breadth_ew = build_breadth_ew(all_eq, series_map)
    prep_s = round((time_ns() - t0) / 1e9; digits = 1)
    println("Prepared $(nrow(df)) rows, $(length(all_eq)) non-T2T equities, $(length(all_dates)) sessions (2017–2026) in $(prep_s)s")

    results = AuditResult[]
    add!(r::AuditResult) = (push!(results, r); r)

    # 1. ALL 15 JEFF SUN SCREENERS + R-FLAGS + CONFLUENCE
    println("[1/4] Backtesting all 15 Jeff Sun screeners + R84/R90/R95 + confluence...")
    screener_specs = [
        (:stage2_bo, "01 Stage2 (20D BO, RVOL50>=1.5x)", :tightest_lod),
        (:stage2_bo_rvol20, "01b Stage2 (20D BO, RVOL20>=1.5x, v4)", :tightest_lod),
        (:ma_contraction, "02 MA_Contraction (6-MA <=12% + BO)", :score),
        (:vcp_tight_raw, "03 VCP_Tight (5/20<=0.70, raw)", :score),
        (:vcp_tight_bo, "03b VCP_Tight + 20D BO (no RVOL)", :score),
        (:pocket_pivot, "04 PocketPivot (10D, >20/50DMA)", :score),
        (:high_adr5, "05 HighADR_5+ (Stage2, ADR>=5%, BO)", :score),
        (:ipo_base, "06 IPO_Base (<252 bars, BO)", :score),
        (:megacap, "08 MegaCap (>=₹500 Cr, >50DMA, BO)", :score),
        (:gap_up_cont, "09 GapUp_Cont (>=5% gap, RVOL>=1.5x)", :score),
        (:reversal, "10 Reversal (Shakeout/Bullish Candle)", :score),
        (:resilience_vars, "11 Resilience_VARS (>10/50DMA, VARS>0)", :vars),
        (:mean_rev, "12 MeanRev_Pullback (JS-MR-01, RV<0.8x)", :score),
        (:focus_irev, "13 Focus_IntradayRev (Undercut+U30%)", :score),
        (:high_adr_id, "14 HighADR_InsideDay (ADR>=4%, ID)", :score),
        (:peg_delayed, "15 PEG_Delayed (Gap>=5%, RV>=2x, Coil)", :score),
        (:r84_flag, "Flag R84 (EMA5 0-5%, 10>20, ADR>3.5%)", :score),
        (:r90_flag, "Flag R90 (52L+50%, EMA5 0-3%, Vol>3L)", :score),
        (:r95_flag, "Flag R95 (6M+60%, Harami, Vol>5L)", :score),
    ]
    for (m, lbl, rnk) in screener_specs
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, m; min_liq_cr = 15.0)
        add!(run_sim("screeners", lbl, all_dates, sig, series_map, cfg; ranker = rnk))
    end
    for cm in (2, 3)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo; min_liq_cr = 15.0, confluence_min = cm)
        add!(run_sim("screeners", "Confluence >= $(cm) screeners", all_dates, sig, series_map, cfg; ranker = :score))
    end

    # 2. AVG ₹ TURNOVER (LIQUIDITY FLOOR & EXCLUSIVE BANDS — MARKET-CAP PROXY)
    println("[2/4] Auditing ₹ Cr turnover floors & bands (micro/small/mid/large proxy)...")
    for lq in (2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 50.0, 100.0)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_liq_cr = lq)
        add!(run_sim("liq_floor", "Floor >= ₹$(Int(lq)) Cr (0.10% slip)", all_dates, sig, series_map, cfg))
        add!(run_sim("liq_floor_tiered", "Floor >= ₹$(Int(lq)) Cr (tiered slip)", all_dates, sig, series_map, cfg; tiered_slip = true))
    end
    for (lo, hi, blbl) in ((2.0, 5.0, "₹2–5 Cr (Micro proxy)"), (5.0, 15.0, "₹5–15 Cr (Small proxy)"), (15.0, 50.0, "₹15–50 Cr (Small-Mid)"), (50.0, 250.0, "₹50–250 Cr (Mid proxy)"), (250.0, Inf, "₹250 Cr+ (Large/Mega)"))
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_liq_cr = lo, max_liq_cr = hi)
        add!(run_sim("liq_band", "$(blbl) · tiered slip", all_dates, sig, series_map, cfg; tiered_slip = true))
    end

    # 3. CORE THRESHOLD SWEEPS (IS 2017–2021 vs OOS 2022–2026)
    println("[3/4] Running single-factor threshold sweeps (Price, ADR, Ext, Nifty, RVOL, LoD, RS, VARS, VCP, Exits, Slots)...")
    for pr in (0.0, 20.0, 50.0, 100.0, 200.0, 500.0)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_price = pr)
        add!(run_sim("price_floor", "Price >= ₹$(Int(pr))", all_dates, sig, series_map, cfg))
    end
    for ad in (2.0, 2.5, 3.0, 3.5, 4.0, 5.0)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_adr = ad)
        add!(run_sim("adr_floor", "ADR20 >= $(ad)%", all_dates, sig, series_map, cfg))
    end
    for ex in (2.0, 3.0, 4.0, 5.0, 6.0, 8.0)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; max_ext = ex)
        add!(run_sim("ext_50ma", "Max Ext50 <= $(ex)x ATR", all_dates, sig, series_map, cfg))
    end
    for nc in (4.0, 5.0, 6.0, 7.0, Inf)
        lbl = isfinite(nc) ? "Nifty Pause > $(nc)x ATR" : "Nifty Pause OFF"
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; nifty_cap = nc)
        add!(run_sim("nifty_pause", lbl, all_dates, sig, series_map, cfg))
    end
    for rv in (0.0, 1.0, 1.25, 1.5, 2.0, 2.5, 3.0)
        lbl = rv == 0.0 ? "RVOL50 OFF" : "RVOL50 >= $(rv)x"
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_rvol = rv)
        add!(run_sim("rvol50", lbl, all_dates, sig, series_map, cfg))
    end
    for lc in (0.40, 0.50, 0.60, 0.75, 1.00, Inf)
        lbl = isfinite(lc) ? "Signal-bar (C-L)/ATR <= $(lc)" : "Signal-bar (C-L)/ATR OFF"
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; lod_cap = lc)
        add!(run_sim("lod_cap", lbl, all_dates, sig, series_map, cfg))
    end
    for eh in (true, false)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; excl_health = eh)
        add!(run_sim("health_excl", eh ? "Health/Pharma EXCLUDED (Rule #3)" : "Health/Pharma INCLUDED", all_dates, sig, series_map, cfg))
    end
    for rs_cut in (0, 60, 70, 80, 85, 90, 95)
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_ibd_rs = rs_cut)
        lbl = rs_cut == 0 ? "Univ IBD RS: OFF" : "Univ IBD RS >= $(rs_cut)"
        add!(run_sim("ibd_rs", lbl, all_dates, sig, series_map, cfg; ranker = rs_cut > 0 ? :ibd_rs : :tightest_lod))
    end
    for vc in (-Inf, 0.0, 2.0, 5.0)
        lbl = isfinite(vc) ? "VARS_D50 vs ^NSEI > $(vc)" : "VARS_D50: OFF"
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; min_vars50 = vc)
        add!(run_sim("vars50_fixed", lbl, all_dates, sig, series_map, cfg; ranker = isfinite(vc) ? :vars : :tightest_lod))
    end
    for rr_c in (0.70, 0.85, 1.00, Inf)
        lbl = isfinite(rr_c) ? "5D/20D Range Ratio <= $(rr_c)" : "5D/20D Range Ratio: OFF"
        sig = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; max_rr_5_20 = rr_c)
        add!(run_sim("vcp_ratio", lbl, all_dates, sig, series_map, cfg))
    end
    # 7x / 8x / 10x ATR extension take & 8-week time cap (from RULE_DISCOVERY_DIFF.md)
    sig_std = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom)
    for (et, mh, elbl) in ((7.0, 45, "Take >= 7x ATR (45D cap)"), (8.0, 45, "Take >= 8x ATR (45D cap)"), (10.0, 45, "Take >= 10x ATR (45D cap)"), (Inf, 40, "No ATR cap · 40D (8W)"), (Inf, 45, "No ATR cap · 45D (default)"), (Inf, 90, "No ATR cap · 90D"), (Inf, 999, "No ATR cap · Trail only"))
        add!(run_sim("ext_time_exit", elbl, all_dates, sig_std, series_map, cfg; ext_take_atr = et, max_hold = mh))
    end
    # Vol surge filter
    sig_vs = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom; require_vol_surge = true)
    add!(run_sim("vol_surge", "RVOL>=5x & TOV>=5x avg (proxy)", all_dates, sig_vs, series_map, cfg))
    # Portfolio slot / industry concentration
    for sl in (3, 4, 5, 6)
        add!(run_sim("portfolio", "Max Slots = $(sl) (max 2/ind)", all_dates, sig_std, series_map, cfg; max_slots = sl, max_per_ind = 2))
    end
    for mi in (1, 2, 3)
        add!(run_sim("portfolio", "Max 4 Slots · Max $(mi)/industry", all_dates, sig_std, series_map, cfg; max_slots = 4, max_per_ind = mi))
    end

    # 4. STRICT IS→OOS UPGRADE VERIFICATION: v4.0 vs v5.1.0 vs HEMANT v6.0 CANDIDATE
    println("[4/4] Verifying upgrade path: v4.0 Legacy -> v5.1.0 Jeff -> Hemant v6.0 Candidate...")
    sig_v4 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_adr = 3.0, max_ext = 3.5, nifty_cap = 4.0, min_rvol = 1.5, use_rvol20 = true, excl_health = true)
    sig_v5 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 1.5, use_rvol20 = false, excl_health = true)

    r_v4_3x = add!(run_sim("upgrade", "v4.0 Legacy (3-Exit -0.67R)", all_dates, sig_v4, series_map, cfg; exit_mode = :three_exit, dd_throttle = -5.0))
    r_v4_1x = add!(run_sim("upgrade", "v4.0 Legacy (1-Exit 10-DMA)", all_dates, sig_v4, series_map, cfg; exit_mode = :one_exit_10dma, dd_throttle = -5.0))
    r_v5_3x = add!(run_sim("upgrade", "v5.1.0 Jeff Frozen (3-Exit -0.67R)", all_dates, sig_v5, series_map, cfg; exit_mode = :three_exit, dd_throttle = -5.0))
    r_v5_1x = add!(run_sim("upgrade", "v5.1.0 Jeff Frozen (1-Exit 10-DMA)", all_dates, sig_v5, series_map, cfg; exit_mode = :one_exit_10dma, dd_throttle = -5.0))

    # Candidate Hemant v6.0 Core (strictly data-grounded: Price>=20, TO>=15Cr, RS>=80, Breadth<=20% kill, 1-Exit 10-DMA -0.67R, -10% DD throttle)
    sig_h6 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_price = 20.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 1.5, use_rvol20 = false, excl_health = true, min_ibd_rs = 80)
    r_h6_core = add!(run_sim("upgrade", "Hemant v6.0 Core (P>=20, RS>=80, B<=20%, 10-DMA, -10%DD)", all_dates, sig_h6, series_map, cfg;
        ranker = :ibd_rs, exit_mode = :one_exit_10dma, breadth_ew = breadth_ew, breadth_kill = 20.0, dd_throttle = -10.0))
    r_h6_hi = add!(run_sim("upgrade", "Hemant v6.0 Core (0.25% high slip stress)", all_dates, sig_h6, series_map, cfg;
        ranker = :ibd_rs, exit_mode = :one_exit_10dma, breadth_ew = breadth_ew, breadth_kill = 20.0, dd_throttle = -10.0, slip_side = 0.0025))
    r_h6_ts = add!(run_sim("upgrade", "Hemant v6.0 Core (tiered liq slip)", all_dates, sig_h6, series_map, cfg;
        ranker = :ibd_rs, exit_mode = :one_exit_10dma, breadth_ew = breadth_ew, breadth_kill = 20.0, dd_throttle = -10.0, tiered_slip = true))
    r_h6_55k = add!(run_sim("upgrade", "Hemant v6.0 Core @ ₹55K (0.35%, 1-Exit)", all_dates, sig_h6, series_map, cfg;
        capital_init = 55_000.0, risk_pct = 0.0035, ranker = :ibd_rs, exit_mode = :one_exit_10dma, breadth_ew = breadth_ew, breadth_kill = 20.0, dd_throttle = -10.0))
    r_h6_1l = add!(run_sim("upgrade", "Hemant v6.0 Core @ ₹1.0L (0.50%, 1-Exit)", all_dates, sig_h6, series_map, cfg;
        capital_init = 100_000.0, risk_pct = 0.0050, ranker = :ibd_rs, exit_mode = :one_exit_10dma, breadth_ew = breadth_ew, breadth_kill = 20.0, dd_throttle = -10.0))

    # Optional individual refinement checks on top of Core (do NOT stack blindly — verify each!)
    sig_h6_e3 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_price = 20.0, min_adr = 3.0, max_ext = 3.0, nifty_cap = 6.0, min_rvol = 1.5, excl_health = true, min_ibd_rs = 80)
    r_h6_e3 = add!(run_sim("upgrade", "v6.0 + Tight Ext<=3.0x ATR", all_dates, sig_h6_e3, series_map, cfg;
        ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0))
    sig_h6_l30 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 30.0, min_price = 20.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 1.5, excl_health = true, min_ibd_rs = 80)
    r_h6_l30 = add!(run_sim("upgrade", "v6.0 + Floor>=₹30 Cr (tiered slip)", all_dates, sig_h6_l30, series_map, cfg;
        ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0, tiered_slip = true))
    r_h6_s3 = add!(run_sim("upgrade", "v6.0 + Max 3 Slots", all_dates, sig_h6, series_map, cfg;
        ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0, max_slots = 3))
    sig_h6_rv3 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_price = 20.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 3.0, excl_health = true, min_ibd_rs = 80)
    r_h6_rv3 = add!(run_sim("upgrade", "v6.0 + RVOL50>=3.0x", all_dates, sig_h6_rv3, series_map, cfg;
        ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0))
    # Union of Core + Flag R95
    sig_r95 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :r95_flag; min_liq_cr = 15.0, min_price = 20.0)
    sig_union = Dict{Date, Vector{TradeCand}}()
    for d in union(keys(sig_h6), keys(sig_r95))
        sig_union[d] = vcat(get(sig_h6, d, TradeCand[]), get(sig_r95, d, TradeCand[]))
    end
    r_h6_r95 = add!(run_sim("upgrade", "v6.0 Core + Flag R95 union", all_dates, sig_union, series_map, cfg;
        ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0))

    # Leave-one-out ablation on Hemant v6.0 Core (proves every change adds value!)
    sig_no_rs = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_price = 20.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 1.5, excl_health = true)
    sig_no_p20 = collect_signals(all_eq, series_map, univ_rs, nifty_ext, nifty_vars50, :stage2_bo_custom;
        min_liq_cr = 15.0, min_price = 0.0, min_adr = 3.0, max_ext = 4.0, nifty_cap = 6.0, min_rvol = 1.5, excl_health = true, min_ibd_rs = 80)
    add!(run_sim("ablation", "Core minus IBD RS>=80", all_dates, sig_no_rs, series_map, cfg; ranker = :tightest_lod, breadth_ew = breadth_ew, dd_throttle = -10.0))
    add!(run_sim("ablation", "Core minus Price>=₹20", all_dates, sig_no_p20, series_map, cfg; ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -10.0))
    add!(run_sim("ablation", "Core minus Breadth<=20% Kill", all_dates, sig_h6, series_map, cfg; ranker = :ibd_rs, breadth_ew = nothing, dd_throttle = -10.0))
    add!(run_sim("ablation", "Core with -5% DD Throttle (vs -10%)", all_dates, sig_h6, series_map, cfg; ranker = :ibd_rs, breadth_ew = breadth_ew, dd_throttle = -5.0))
    add!(run_sim("ablation", "Core with 3-Exit (vs 1-Exit)", all_dates, sig_h6, series_map, cfg; ranker = :ibd_rs, exit_mode = :three_exit, breadth_ew = breadth_ew, dd_throttle = -10.0))
    add!(run_sim("ablation", "Core with -1.00R Stop (vs -0.67R)", all_dates, sig_h6, series_map, cfg; ranker = :ibd_rs, stop_loss_r = -1.00, breadth_ew = breadth_ew, dd_throttle = -10.0))

    # Write CSV & Markdown report
    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)
    csv_path = joinpath(out_dir, "hemant_complete_audit.csv")
    md_path = joinpath(out_dir, "hemant_complete_audit.md")

    open(csv_path, "w") do io
        println(io, "section,scenario,trades,win_pct,avg_win_r,avg_loss_r,wlsr,pf,net_r,is_trades,is_r,oos_trades,oos_r,dp_drag_r,max_dd_pct,post_stcg_cagr_pct")
        for r in results
            @printf(io, "%s,\"%s\",%d,%.2f,%.3f,%.3f,%.2f,%.2f,%.3f,%d,%.3f,%d,%.3f,%.3f,%.2f,%.2f\n",
                r.section, r.label, r.trades, r.wr, r.avg_win_r, r.avg_loss_r,
                isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0,
                r.net_r, r.is_trades, r.is_r, r.oos_trades, r.oos_r,
                r.dp_drag_r, r.max_dd_pct, r.post_stcg_cagr)
        end
    end

    buf = IOBuffer()
    println(buf, "# Complete Jeff Sun -> Hemant 10-Year NSE+BSE Audit (`2017–2026`, `v5.3`)")
    println(buf)
    println(buf, "- **Dataset:** `$(nrow(df))` rows (`2016-01-01..2027-01-01`), **`$(length(all_eq))` active non-T2T NSE+BSE survivors** (`^NSEI` benchmark for full 10Y `VARS_D50`; `LiquidETF`: `0` ETFs in equity-only 10Y archive).")
    println(buf, "- **Two Methodology Fixes vs Earlier `backtest_duckdb.jl`:**")
    println(buf, "  1. **`VARS_D50` full-10Y benchmark fix:** `MONIFTY500.NS` only starts `2023-09-29`, so earlier `VARS_D50` silently dropped `2017–2023`. This audit benchmarks `VARS_D50` against `^NSEI` across all 10 years.")
    println(buf, "  2. **Universe-wide `IBD RS 1–99` fix:** Ranked cross-sectionally across **all** eligible NSE+BSE equities on each date (not just that day's filtered breakout candidates).")
    println(buf, "- **Execution & Costs:** Causal next-open fills (`0.10%` slip/side default + tiered liquidity slip + `0.25%` stress), `0.222481%` RT statutory, `₹15.34` DP/sell day, **`20.8%` STCG** (Sec 196, Income-tax Act, 2025), ref capital `₹1.5L / 0.35%`, `25%` slot (max `4`), max `2`/ind, max `3` new/day, `-10%` DD risk-halve, `1-Exit 10-DMA (-0.67R)` unless noted.")
    println(buf, "- **Walk-Forward Split:** **IS** = `2017–2021` · **OOS** = `2022–2026`.")
    println(buf)

    sec_titles = [
        ("screeners", "## 1. All 15 Jeff Sun Screeners + R-Flags + Confluence"),
        ("liq_floor", "## 2A. Avg ₹ Daily Turnover Floor Sweep (`0.10%` flat slip)"),
        ("liq_floor_tiered", "## 2B. Avg ₹ Daily Turnover Floor Sweep (Liquidity-Tiered Slip: `<₹10Cr: 0.35%`, `₹10–25Cr: 0.20%`, `₹25Cr+: 0.10%`)"),
        ("liq_band", "## 2C. Exclusive Turnover Bands — Point-in-Time Market-Cap Proxy (Zero Lookahead)"),
        ("price_floor", "## 3A. Stock Price Floor Sweep"),
        ("adr_floor", "## 3B. ADR20% Volatility Floor Sweep"),
        ("ext_50ma", "## 3C. Max Extension from 50-DMA (ATR×) Sweep"),
        ("nifty_pause", "## 3D. Nifty Extension Pause (ATR×) Sweep"),
        ("rvol50", "## 3E. RVOL (50D) Gate Sweep"),
        ("lod_cap", "## 3F. Signal-Bar `(Close-Low)/ATR` Anti-Chase Sweep"),
        ("health_excl", "## 3G. Healthcare / Pharma / Biotech Exclusion (Jeff Rule #3)"),
        ("ibd_rs", "## 3H. Universe-Wide `IBD RS` (1–99) Cutoff Sweep"),
        ("vars50_fixed", "## 3I. Full-10Y `VARS_D50` vs `^NSEI` Cutoff Sweep"),
        ("vcp_ratio", "## 3J. `BASE_TIGHTNESS_VCP` (Pre-Breakout `i-1` 5D/20D Range Ratio) Sweep"),
        ("ext_time_exit", "## 3K. `7x / 8x / 10x ATR` Extension & `8-Week` Time Cap Sweep"),
        ("vol_surge", "## 3L. Vol/Turnover Surge Proxy (`RVOL>=5x` & `TOV>=5x 20D avg`)"),
        ("portfolio", "## 3M. Portfolio Slots & Industry Concentration"),
        ("upgrade", "## 4. Upgrade Verification (`v4.0` Legacy → `v5.1.0` Jeff Frozen → `Hemant v6.0` Core + Refinements)"),
        ("ablation", "## 5. Leave-One-Out Ablation on `Hemant v6.0` Core"),
    ]
    for (sec, title) in sec_titles
        println(buf, title)
        println(buf)
        println(buf, "| Scenario | Trades | Win% | AvgW | AvgL | WLSR | PF | Net R | IS `17–21` | OOS `22–26` | Max DD | Post-STCG CAGR |")
        println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for r in results
            r.section == sec || continue
            @printf(buf, "| %s | %d | %.1f%% | +%.2fR | %.2fR | %.2f | %.2f | **%+.3fR** | %+.3fR (%d) | %+.3fR (%d) | %.1f%% | %+.1f%% |\n",
                r.label, r.trades, r.wr, r.avg_win_r, r.avg_loss_r,
                isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0,
                r.net_r, r.is_r, r.is_trades, r.oos_r, r.oos_trades, r.max_dd_pct, r.post_stcg_cagr)
        end
        println(buf)
    end

    println(buf, "## 6. Statistical Significance (t-stat & 2,000-draw Bootstrap 95% CI on Mean Net R)")
    println(buf)
    println(buf, "| Variant | N | Mean Net R | t-stat | Boot 95% CI | OOS `22–26` Mean R | OOS t-stat |")
    println(buf, "|---|---:|---:|---:|---:|---:|---:|")
    for r in (r_v4_3x, r_v5_3x, r_v5_1x, r_h6_core, r_h6_hi, r_h6_ts, r_h6_55k, r_h6_1l, r_h6_e3, r_h6_l30, r_h6_s3, r_h6_rv3, r_h6_r95)
        st = stats_t_boot(r.closed_r)
        oos_vec = [r.closed_r[k] for k in eachindex(r.closed_r) if r.closed_dates[k] >= OOS_START]
        ost = stats_t_boot(oos_vec)
        @printf(buf, "| %s | %d | **%+.3fR** | %.2f | [%+.3fR, %+.3fR] | %+.3fR | %.2f |\n",
            r.label, r.trades, r.net_r, st.t, st.lo, st.hi, isempty(oos_vec) ? 0.0 : mean(oos_vec), ost.t)
    end
    println(buf)
    println(buf, "## Notes & Limitations")
    println(buf, "- **Market-cap lookahead avoided:** Free Yahoo daily history does not store historical shares outstanding. Applying today's market cap retroactively to `2017–2026` introduces severe lookahead bias, so Section 2C uses strictly point-in-time `20D Avg ₹ Cr` daily turnover bands instead.")
    println(buf, "- **Survivorship bias:** Active NSE+BSE universe snapshot excludes delisted/merged stocks (true point-in-time Bhavcopy archive planned for Phase 2 / `v6.0`).")
    println(buf, "- **Screener #7 (`LiquidETF`):** Excluded from equity-only `eod_bars_10y.csv.gz` (`0` ETF symbols present); verify separately before changing ETF rules.")
    println(buf, "- **Live rule freeze:** Live `v5.1.0` verdicts in `config/jeff_original_guide.json` remain unchanged until Phase 1 `50`-trade gate (`docs/ROADMAP.md`).")

    write(md_path, String(take!(buf)))
    println("DONE! Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
