#!/usr/bin/env julia
"""
Jeff-Aligned Causal Portfolio Walk-Forward Backtest (DuckDB.jl, Pure Julia 1.13+).

Strictly isolated in `research/` — never modifies `julia/Project.toml` or `data` branch.
Supports two modes:
  1. Default (`15mo` weekly mode): writes `docs/backtests/duckdb_walkforward_latest.{md,csv}`
  2. `--mode 10y` (2016–2026 multi-cycle mode): writes `docs/backtests/duckdb_walkforward_10y.{md,csv}`

Models:
- Causal next-open fills (`open[i+1] * (1 ± slippage)`) at `0.10%` and `0.25%` per side
- Exact Zerodha Cash CNC statutory fees (`0.222481%` RT) + `₹15.34` DP per distinct sell day + `20.8%` STCG
- Portfolio caps: `25%` slot (max 4 concurrent), max `2` per industry, max `3` new/day

Usage:
  julia --project=research -t auto research/backtest_duckdb.jl <eod_bars.csv.gz> [india_universe.csv] [--mode latest|10y]
"""

using Arrow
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
const STCG_TAX_RATE = 0.208 # Section 196, Income-tax Act, 2025 (excl. surcharge >₹50L)

struct SeriesData
    dates::Vector{Date}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
    tr::Vector{Float64}
    sma10::Vector{Float64}
    sma20::Vector{Float64}
    sma50::Vector{Float64}
    sma200::Vector{Float64}
    atr14::Vector{Float64}
    adr20::Vector{Float64}
    liq20_cr::Vector{Float64}
    vavg50::Vector{Float64}
    ibd_raw::Vector{Float64}
    vars_sum50::Vector{Float64}
    date_idx::Dict{Date, Int}
end

struct SignalCand
    date::Date
    sym::String
    industry::String
    entry_bar::Int
    ep_raw::Float64
    stop_dist::Float64
    lod_atr::Float64
    ibd_rs::Int
    vars_d50::Float64
    rvol::Float64
    vol_surge::Bool
    is_mr::Bool
    rand_key::Float64
end

struct BTResult
    group::String
    label::String
    trades::Int
    wr::Float64
    wlsr::Float64
    pf::Float64
    net_r::Float64
    dp_drag_r::Float64
    max_dd_pct::Float64
    pre_tax_inr::Float64
    post_stcg_cagr_pct::Float64
    end_equity_inr::Float64
    yearly::Dict{Int, NamedTuple{(:trades, :wins, :sum_r, :sum_pnl, :gw, :gl), Tuple{Int, Int, Float64, Float64, Float64, Float64}}}
end

function is_health_excluded(sym::String, ind::String)::Bool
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

function build_series_dict(df::DataFrame)::Dict{String, SeriesData}
    out = Dict{String, SeriesData}()
    for g in groupby(df, :Symbol)
        sym = String(g.Symbol[1])
        d0 = Date.(g.Date); o0 = Float64.(g.Open); h0 = Float64.(g.High)
        l0 = Float64.(g.Low); c0 = Float64.(g.Close); v0 = Float64.(g.Volume)
        keep = [isfinite(o0[i]) && isfinite(h0[i]) && isfinite(l0[i]) && isfinite(c0[i]) && c0[i] > 0.0 && o0[i] > 0.0 for i in eachindex(c0)]
        d = d0[keep]; o = o0[keep]; h = h0[keep]; l = l0[keep]; c = c0[keep]; v = v0[keep]
        n = length(c)
        n < 2 && continue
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
        hl = [(l[i] > 0.0 ? (h[i] / l[i] - 1.0) * 100.0 : NaN) for i in 1:n]
        tov = [c[i] * v[i] / 1.0e7 for i in 1:n]
        ibd = fill(NaN, n)
        @inbounds for i in 253:n
            r63 = (c[i] / c[i - 63] - 1.0) * 100.0
            r126 = (c[i] / c[i - 126] - 1.0) * 100.0
            r189 = (c[i] / c[i - 189] - 1.0) * 100.0
            r252 = (c[i] / c[i - 252] - 1.0) * 100.0
            ibd[i] = 0.40 * r63 + 0.20 * r126 + 0.20 * r189 + 0.20 * r252
        end
        dmap = Dict{Date, Int}(d[i] => i for i in 1:n)
        out[sym] = SeriesData(
            d, o, h, l, c, v, tr,
            _rolling_sma(c, 10), _rolling_sma(c, 20), _rolling_sma(c, 50), _rolling_sma(c, 200),
            atr14, _rolling_sma(hl, 20), _rolling_sma(tov, 20), _rolling_sma(v, 50),
            ibd, vars_sum50, dmap,
        )
    end
    return out
end

function build_breadth_maps(syms::Vector{String}, series_map::Dict{String, SeriesData})
    ew_tot = Dict{Date, Int}()
    ew_up = Dict{Date, Int}()
    cw_tot = Dict{Date, Float64}()
    cw_up = Dict{Date, Float64}()
    for sym in syms
        sd = series_map[sym]
        @inbounds for i in eachindex(sd.dates)
            s50 = sd.sma50[i]; lq = sd.liq20_cr[i]
            (isnan(s50) || isnan(lq) || lq <= 0.0) && continue
            d = sd.dates[i]
            ew_tot[d] = get(ew_tot, d, 0) + 1
            cw_tot[d] = get(cw_tot, d, 0.0) + lq
            if sd.close[i] > s50
                ew_up[d] = get(ew_up, d, 0) + 1
                cw_up[d] = get(cw_up, d, 0.0) + lq
            end
        end
    end
    ew_pct = Dict{Date, Float64}(d => get(ew_up, d, 0) / tot * 100.0 for (d, tot) in ew_tot if tot >= 50)
    cw_pct = Dict{Date, Float64}(d => get(cw_up, d, 0.0) / tot * 100.0 for (d, tot) in cw_tot if tot > 0.0 && get(ew_tot, d, 0) >= 50)
    return ew_pct, cw_pct
end

function cnc_stat_charges(buy_val::Float64, sell_val::Float64, ch)::Float64
    brok = Float64(get(ch, "brokerage_cnc_inr", 0.0)) * 2.0
    stt = buy_val * Float64(ch["stt_buy_pct"]) + sell_val * Float64(ch["stt_sell_pct"])
    exch = (buy_val + sell_val) * Float64(ch["exchange_txn_pct"])
    sebi = (buy_val + sell_val) * Float64(ch["sebi_pct"])
    stamp = buy_val * Float64(ch["stamp_buy_pct"])
    gst = (brok + exch + sebi) * Float64(ch["gst_pct"])
    return brok + stt + exch + sebi + stamp + gst
end

function precompute_signals(
    syms::Vector{String},
    series_map::Dict{String, SeriesData},
    ind_map::Dict{String, String},
    nifty_ext::Dict{Date, Float64},
    bench_vars_sum50::Dict{Date, Float64},
    cfg;
    min_liq_cr::Float64 = 15.0,
    setup_mode::Symbol = :breakout,
    start_date::Date = Date(2017, 1, 1),
)::Dict{Date, Vector{SignalCand}}
    rng = MersenneTwister(42)
    rules = cfg["rules"]
    disp = cfg["dispatch"]["Equity|Selective"]
    lod_cap = Float64(rules["lod_cap_atr"])
    nifty_cap = Float64(rules["nifty_extension_pause_atr"])
    max_ext = Float64(disp["max_ext_50ma_atr"])
    min_adr = Float64(disp["min_adr20_pct"])
    min_rvol = Float64(rules["min_rvol"])

    raw_by_date = Dict{Date, Vector{Tuple{String, String, Int, Float64, Float64, Float64, Float64, Float64, Float64, Bool, Bool}}}()
    for sym in syms
        base = uppercase(replace(sym, r"\.(NS|BO)$" => ""))
        ind = get(ind_map, base, "Unclassified")
        is_health_excluded(sym, ind) && continue
        sd = series_map[sym]
        n = length(sd.close)
        n < 225 && continue
        @inbounds for i in 221:(n - 1)
            d = sd.dates[i]
            sd.dates[i + 1] >= start_date || continue
            s50 = sd.sma50[i]; s200 = sd.sma200[i]; s200_20 = sd.sma200[i - 20]
            (isnan(s50) || isnan(s200) || isnan(s200_20)) && continue
            (sd.close[i] > s50 && s50 > s200 && s200 > s200_20) || continue
            adr = sd.adr20[i]; liq = sd.liq20_cr[i]; atr = sd.atr14[i]
            (isnan(adr) || adr < min_adr || isnan(liq) || liq < min_liq_cr || isnan(atr) || atr <= 0.0) && continue
            ext = (sd.close[i] - s50) / atr
            (0.0 <= ext <= max_ext) || continue
            vavg = sd.vavg50[i - 1]
            (isnan(vavg) || vavg <= 0.0) && continue
            rvol = sd.volume[i] / vavg
            ne = get(nifty_ext, d, NaN)
            (!isnan(ne) && ne > nifty_cap) && continue

            is_mr = false
            if setup_mode == :breakout
                rvol >= min_rvol || continue
                prev_hi = -Inf
                for j in (i - 20):(i - 1)
                    prev_hi = max(prev_hi, sd.high[j])
                end
                sd.close[i] > prev_hi || continue
            else
                s10 = sd.sma10[i]; s20 = sd.sma20[i]; s20p = sd.sma20[i - 5]
                (isnan(s10) || isnan(s20) || isnan(s20p) || s20 <= s20p) && continue
                (rvol < 0.8 && min(abs(sd.close[i] - s10), abs(sd.close[i] - s20)) <= atr) || continue
                is_mr = true
            end
            ep_raw = sd.open[i + 1]
            ep_raw > 0.0 || continue
            stop_dist = lod_cap * atr
            (stop_dist <= 0.0 || ep_raw <= stop_dist) && continue
            lod_atr = (sd.close[i] - sd.low[i]) / atr
            ibd_v = sd.ibd_raw[i]
            bv = get(bench_vars_sum50, d, NaN)
            sv = sd.vars_sum50[i]
            vars50 = (isfinite(sv) && isfinite(bv)) ? (sv - bv) : NaN
            tov_today = sd.close[i] * sd.volume[i] / 1.0e7
            vol_surge = (rvol >= 5.0 && tov_today >= 5.0 * liq)
            push!(get!(raw_by_date, sd.dates[i + 1], Tuple{String, String, Int, Float64, Float64, Float64, Float64, Float64, Float64, Bool, Bool}[]),
                  (sym, ind, i + 1, ep_raw, stop_dist, lod_atr, ibd_v, vars50, rvol, vol_surge, is_mr))
        end
    end

    by_date = Dict{Date, Vector{SignalCand}}()
    for (dt, vec) in raw_by_date
        valid_ibd = sort([x[7] for x in vec if isfinite(x[7])])
        n_ibd = length(valid_ibd)
        cands = SignalCand[]
        for x in vec
            rs99 = if n_ibd >= 2 && isfinite(x[7])
                pos = searchsortedlast(valid_ibd, x[7])
                clamp(round(Int, 1 + 98 * (pos - 1) / (n_ibd - 1)), 1, 99)
            else
                50
            end
            push!(cands, SignalCand(dt, x[1], x[2], x[3], x[4], x[5], x[6], rs99, x[8], x[9], x[10], x[11], rand(rng)))
        end
        by_date[dt] = cands
    end
    return by_date
end

mutable struct OpenPos
    sym::String
    industry::String
    entry_date::Date
    entry_bar::Int
    epx::Float64
    orig_stop::Float64
    cur_stop::Float64
    risk_sh::Float64
    orig_qty::Int
    rem_qty::Int
    hi_since::Float64
    t1_done::Bool
    t2_done::Bool
    realized_gross::Float64
    realized_stat::Float64
    sell_days::Set{Date}
end

function run_portfolio(
    group::String,
    label::String,
    all_dates::Vector{Date},
    sig_by_date::Dict{Date, Vector{SignalCand}},
    series_map::Dict{String, SeriesData},
    cfg;
    capital_init::Float64 = 150_000.0,
    risk_pct_override::Float64 = -1.0,
    exit_mode::Symbol = :one_exit_10dma,
    stop_loss_r_model::Float64 = -0.67,
    slippage_side::Float64 = 0.001,
    ranker::Symbol = :tightest_lod,
    dd_throttle::Float64 = -5.0, # < 0 active, >= 0 disabled
    breadth_ew::Union{Nothing, Dict{Date, Float64}} = nothing,
    breadth_cw::Union{Nothing, Dict{Date, Float64}} = nothing,
    breadth_kill_pct::Float64 = 20.0,
    vix_map::Union{Nothing, Dict{Date, Float64}} = nothing,
    use_vix::Bool = false,
    max_slots::Int = 4,
    max_per_ind::Int = 2,
    max_new_day::Int = 3,
)::BTResult
    ch = cfg["charges"]
    dp_per_day = Float64(ch["dp_charge_per_sell_day_inr"])
    base_risk_pct = risk_pct_override > 0.0 ? risk_pct_override : Float64(cfg["rules"]["risk_pct"]["Selective"])
    stall_days = Int(cfg["rules"]["stall_min_days"])
    stall_r = Float64(cfg["rules"]["stall_max_r"])

    eq = capital_init
    peak_eq = capital_init
    max_dd = 0.0
    open_pos = OpenPos[]
    closed_r = Float64[]
    dp_rs = Float64[]
    closed_pnl = Float64[]
    yearly = Dict{Int, NamedTuple{(:trades, :wins, :sum_r, :sum_pnl, :gw, :gl), Tuple{Int, Int, Float64, Float64, Float64, Float64}}}()
    prev_d = all_dates[1]

    for (di, d) in enumerate(all_dates)
        # 1. Manage existing open positions
        still = OpenPos[]
        for p in open_pos
            sd = series_map[p.sym]
            idx = get(sd.date_idx, d, 0)
            if idx == 0
                push!(still, p)
                continue
            end
            held = idx - p.entry_bar
            p.hi_since = max(p.hi_since, sd.high[idx])
            s10 = sd.sma10[idx]
            atr = sd.atr14[idx]
            s50 = sd.sma50[idx]

            sell!(sqty::Int, raw_px::Float64) = begin
                sqty <= 0 && return
                fill_px = raw_px * (1.0 - slippage_side)
                bv = p.epx * sqty; sv = fill_px * sqty
                p.realized_gross += (sv - bv)
                p.realized_stat += cnc_stat_charges(bv, sv, ch)
                push!(p.sell_days, d)
                p.rem_qty -= sqty
            end

            if sd.low[idx] <= p.cur_stop
                raw_stop_px = (!p.t1_done && p.cur_stop <= p.orig_stop + 1.0e-9) ? (p.epx + stop_loss_r_model * p.risk_sh) : p.cur_stop
                sell!(p.rem_qty, max(0.01, raw_stop_px))
            else
                hi_r = (sd.high[idx] - p.epx) / p.risk_sh
                cl_r = (sd.close[idx] - p.epx) / p.risk_sh
                ext_now = (!isnan(s50) && !isnan(atr) && atr > 0.0) ? (sd.close[idx] - s50) / atr : 0.0
                if exit_mode == :one_exit_10dma
                    ((held >= 1 && !isnan(s10) && sd.close[idx] < s10) || held >= 45) && sell!(p.rem_qty, sd.close[idx])
                elseif exit_mode == :one_exit_chandelier
                    if !isnan(atr) && atr > 0.0
                        p.cur_stop = max(p.cur_stop, p.hi_since - 2.5 * atr)
                    end
                    ((held >= 1 && sd.close[idx] < p.cur_stop) || held >= 45) && sell!(p.rem_qty, sd.close[idx])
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
                        if hi_r >= 4.0 || ext_now >= 8.0
                            t2_px = hi_r >= 4.0 ? (p.epx + 4.0 * p.risk_sh) : sd.close[idx]
                            sell!(max(1, div(p.orig_qty, 3)), t2_px)
                            p.t2_done = true; p.cur_stop = max(p.cur_stop, p.epx + 1.0 * p.risk_sh)
                        end
                    end
                    if p.rem_qty > 0 && ((held >= 1 && !isnan(s10) && sd.close[idx] < s10) || held >= 45)
                        sell!(p.rem_qty, sd.close[idx])
                    end
                end
            end

            if p.rem_qty <= 0
                dp = max(1, length(p.sell_days)) * dp_per_day
                net = p.realized_gross - p.realized_stat - dp
                tot_risk = max(1.0, p.risk_sh * p.orig_qty)
                r_mult = net / tot_risk
                push!(closed_pnl, net)
                push!(closed_r, r_mult)
                push!(dp_rs, dp / tot_risk)
                eq += net
                yr = year(d)
                old_y = get(yearly, yr, (trades = 0, wins = 0, sum_r = 0.0, sum_pnl = 0.0, gw = 0.0, gl = 0.0))
                yearly[yr] = (
                    trades = old_y.trades + 1,
                    wins = old_y.wins + (r_mult > 0.0 ? 1 : 0),
                    sum_r = old_y.sum_r + r_mult,
                    sum_pnl = old_y.sum_pnl + net,
                    gw = old_y.gw + (net > 0.0 ? net : 0.0),
                    gl = old_y.gl + (net < 0.0 ? net : 0.0),
                )
            else
                push!(still, p)
            end
        end
        open_pos = still

        # 2. Mark DD & regime throttles strictly from prior close (`prev_d`)
        peak_eq = max(peak_eq, eq)
        dd = peak_eq > 0.0 ? (eq / peak_eq - 1.0) * 100.0 : 0.0
        max_dd = min(max_dd, dd)
        eff_risk_pct = (dd_throttle < 0.0 && dd <= dd_throttle) ? base_risk_pct * 0.5 : base_risk_pct

        allow_entry = true
        if di > 1
            if breadth_ew !== nothing && haskey(breadth_ew, prev_d) && breadth_ew[prev_d] <= breadth_kill_pct
                allow_entry = false
            end
            if breadth_cw !== nothing && haskey(breadth_cw, prev_d) && breadth_cw[prev_d] <= breadth_kill_pct
                allow_entry = false
            end
            if use_vix && vix_map !== nothing && haskey(vix_map, prev_d)
                vx = vix_map[prev_d]
                if vx > 20.0
                    eff_risk_pct *= 0.50
                elseif vx >= 15.0
                    eff_risk_pct *= 0.75
                end
            end
        end

        # 3. Open new causal next-open positions
        if allow_entry && length(open_pos) < max_slots && haskey(sig_by_date, d)
            cands = copy(sig_by_date[d])
            if ranker == :ibd_rs80
                filter!(c -> c.ibd_rs >= 80, cands)
                sort!(cands; by = c -> (-c.ibd_rs, c.lod_atr))
            elseif ranker == :vars_pos
                filter!(c -> isfinite(c.vars_d50) && c.vars_d50 > 0.0, cands)
                sort!(cands; by = c -> (-c.vars_d50, c.lod_atr))
            elseif ranker == :combined
                filter!(c -> c.ibd_rs >= 80 && isfinite(c.vars_d50) && c.vars_d50 > 0.0, cands)
                sort!(cands; by = c -> (-c.ibd_rs, -c.vars_d50, c.lod_atr))
            elseif ranker == :combined_tight
                filter!(c -> c.ibd_rs >= 80 && isfinite(c.vars_d50) && c.vars_d50 > 0.0, cands)
                sort!(cands; by = c -> (c.lod_atr, -c.ibd_rs))
            elseif ranker == :vol_surge_boost
                sort!(cands; by = c -> (c.vol_surge ? 0 : 1, -c.ibd_rs, c.lod_atr))
            elseif ranker == :random
                sort!(cands; by = c -> c.rand_key)
            else # :tightest_lod
                sort!(cands; by = c -> (c.lod_atr, -c.ibd_rs))
            end

            held_syms = Set(p.sym for p in open_pos)
            ind_cnt = Dict{String, Int}()
            for p in open_pos
                ind_cnt[p.industry] = get(ind_cnt, p.industry, 0) + 1
            end
            entered = 0
            for c in cands
                (length(open_pos) >= max_slots || entered >= max_new_day) && break
                c.sym in held_syms && continue
                get(ind_cnt, c.industry, 0) >= max_per_ind && continue
                epx = c.ep_raw * (1.0 + slippage_side)
                sp = epx - c.stop_dist
                (sp <= 0.0 || epx <= sp) && continue
                risk_inr = eq * eff_risk_pct
                slot_cap = eq * 0.25
                qty = min(floor(Int, risk_inr / c.stop_dist), floor(Int, slot_cap / epx))
                qty >= 1 || continue
                push!(open_pos, OpenPos(c.sym, c.industry, d, c.entry_bar, epx, sp, sp, c.stop_dist, qty, qty, epx, false, false, 0.0, 0.0, Set{Date}()))
                push!(held_syms, c.sym)
                ind_cnt[c.industry] = get(ind_cnt, c.industry, 0) + 1
                entered += 1
            end
        end
        prev_d = d
    end

    n = length(closed_r)
    years = max(0.25, Dates.value(all_dates[end] - all_dates[1]) / 365.25)
    pre_tax = eq - capital_init
    post_tax_profit = pre_tax > 0.0 ? pre_tax * (1.0 - STCG_TAX_RATE) : pre_tax
    end_eq_post = capital_init + post_tax_profit
    cagr = end_eq_post > 0.0 ? ((end_eq_post / capital_init)^(1.0 / years) - 1.0) * 100.0 : -100.0
    if n == 0
        return BTResult(group, label, 0, 0.0, 0.0, 0.0, 0.0, 0.0, max_dd, pre_tax, cagr, end_eq_post, yearly)
    end
    wins = filter(>(0.0), closed_r)
    losses = filter(<=(0.0), closed_r)
    aw = isempty(wins) ? 0.0 : mean(wins)
    al = isempty(losses) ? 0.0 : mean(losses)
    gw = sum(filter(>(0.0), closed_pnl); init = 0.0)
    gl = sum(filter(<=(0.0), closed_pnl); init = 0.0)
    return BTResult(
        group, label, n,
        length(wins) / n * 100.0,
        al < 0.0 ? aw / abs(al) : Inf,
        gl < 0.0 ? gw / abs(gl) : Inf,
        mean(closed_r),
        mean(dp_rs),
        max_dd,
        pre_tax,
        cagr,
        end_eq_post,
        yearly,
    )
end

function run_circuit_shock_mc(wr::Float64, avg_win_r::Float64, avg_loss_r::Float64; risk_pct::Float64 = 0.0035, trades::Int = 250, paths::Int = 10_000, shock_prob::Float64 = 0.02)
    rng = MersenneTwister(2027)
    end_mults = Vector{Float64}(undef, paths)
    max_dds = Vector{Float64}(undef, paths)
    for k in 1:paths
        eq = 1.0; peak = 1.0; mdd = 0.0
        for _ in 1:trades
            r = if rand(rng) < wr
                max(0.5, avg_win_r * (0.4 + 1.2 * rand(rng)^1.3))
            else
                rand(rng) < shock_prob ? -3.0 : -abs(avg_loss_r)
            end
            eq = max(0.05, eq * (1.0 + risk_pct * r))
            peak = max(peak, eq)
            mdd = min(mdd, (eq / peak - 1.0) * 100.0)
        end
        end_mults[k] = eq
        max_dds[k] = mdd
    end
    return (
        p5_eq = quantile(end_mults, 0.05),
        med_eq = median(end_mults),
        p95_eq = quantile(end_mults, 0.95),
        med_dd = median(max_dds),
        p95_dd = quantile(max_dds, 0.05),
    )
end

function _write_csv(path::String, results::Vector{BTResult})
    open(path, "w") do io
        println(io, "group,scenario,trades,win_pct,wlsr,pf,net_r,dp_drag_r,max_dd_pct,pre_tax_inr,post_stcg_cagr_pct,end_equity_inr")
        for r in results
            @printf(io, "%s,\"%s\",%d,%.2f,%.2f,%.2f,%.3f,%.3f,%.2f,%.2f,%.2f,%.2f\n",
                r.group, r.label, r.trades, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0,
                isfinite(r.pf) ? r.pf : 999.0, r.net_r, r.dp_drag_r, r.max_dd_pct,
                r.pre_tax_inr, r.post_stcg_cagr_pct, r.end_equity_inr)
        end
    end
end

function main(args::Vector{String})
    mode = "latest"
    pos = String[]
    i = 1
    while i <= length(args)
        if args[i] == "--mode" && i < length(args)
            mode = lowercase(args[i + 1])
            i += 2
        else
            push!(pos, args[i])
            i += 1
        end
    end

    gz_path = if length(pos) >= 1
        pos[1]
    elseif mode == "10y" && isfile(joinpath(REPO_ROOT, "research", "out", "eod_bars_10y.csv.gz"))
        joinpath(REPO_ROOT, "research", "out", "eod_bars_10y.csv.gz")
    elseif isfile(joinpath(REPO_ROOT, "_data", "eod_bars.csv.gz"))
        joinpath(REPO_ROOT, "_data", "eod_bars.csv.gz")
    else
        joinpath(REPO_ROOT, "research", "out", "eod_bars_10y.csv.gz")
    end
    uni_path = if length(pos) >= 2
        pos[2]
    elseif isfile(joinpath(REPO_ROOT, "_data", "india_universe.csv"))
        joinpath(REPO_ROOT, "_data", "india_universe.csv")
    else
        joinpath(REPO_ROOT, "config", "india_universe.csv")
    end
    isfile(gz_path) || error("Missing input bars file: $(gz_path)")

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
    duck_ms = round((time_ns() - t0) / 1e6; digits = 1)

    series_map = build_series_dict(df)
    nifty = get(series_map, "^NSEI", nothing)
    nifty === nothing && error("^NSEI missing")
    bench_vars = get(series_map, "MONIFTY500.NS", nifty)
    bench_name = haskey(series_map, "MONIFTY500.NS") ? "MONIFTY500.NS" : "^NSEI"
    vix = get(series_map, "^INDIAVIX", nothing)

    nifty_ext = Dict{Date, Float64}()
    for j in 50:length(nifty.close)
        s50 = nifty.sma50[j]; atr = nifty.atr14[j]
        (!isnan(s50) && !isnan(atr) && atr > 0.0) && (nifty_ext[nifty.dates[j]] = (nifty.close[j] - s50) / atr)
    end
    bench_vars_sum50 = Dict{Date, Float64}()
    for j in eachindex(bench_vars.dates)
        v50 = bench_vars.vars_sum50[j]
        isfinite(v50) && (bench_vars_sum50[bench_vars.dates[j]] = v50)
    end
    vix_map = vix === nothing ? nothing : Dict{Date, Float64}(vix.dates[j] => vix.close[j] for j in eachindex(vix.dates))

    ind_map, srs_map = load_meta_maps(uni_path)
    cfg = JSON.parsefile(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    all_eq = sort([s for s in keys(series_map) if !startswith(s, "^") && s != "MONIFTY500.NS" && !(get(srs_map, uppercase(replace(s, r"\.(NS|BO)$" => "")), "EQ") in T2T_SERIES)])
    all_dates = sort(unique(Date.(df.Date)))
    min_d = minimum(all_dates); max_d = maximum(all_dates)
    println("Loaded $(nrow(df)) rows ($(min_d)..$(max_d)) | non-T2T: $(length(all_eq)) | VARS bench: $(bench_name) | VIX: $(vix !== nothing) | DuckDB: $(duck_ms) ms")

    breadth_ew, breadth_cw = build_breadth_maps(all_eq, series_map)
    sig_start = mode == "10y" ? Date(2017, 1, 1) : Date(2025, 1, 1)
    run_dates = filter(>=(sig_start), all_dates)
    isempty(run_dates) && (run_dates = all_dates)
    sig_bo_15 = precompute_signals(all_eq, series_map, ind_map, nifty_ext, bench_vars_sum50, cfg; min_liq_cr = 15.0, setup_mode = :breakout, start_date = sig_start)
    sig_mr = precompute_signals(all_eq, series_map, ind_map, nifty_ext, bench_vars_sum50, cfg; min_liq_cr = 15.0, setup_mode = :mean_reversion, start_date = sig_start)

    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)

    if mode != "10y"
        results = BTResult[]
        for slip in (0.001, 0.0025)
            st = slip == 0.001 ? "0.10%" : "0.25%"
            push!(results, run_portfolio("exits", "3-Exit (-0.67R) · $(st) slip", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, exit_mode = :three_exit, stop_loss_r_model = -0.67, slippage_side = slip))
            push!(results, run_portfolio("exits", "1-Exit 10-DMA (-0.67R) · $(st) slip", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, exit_mode = :one_exit_10dma, stop_loss_r_model = -0.67, slippage_side = slip))
            push!(results, run_portfolio("exits", "1-Exit 2.5x Chandelier (-0.67R) · $(st) slip", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, exit_mode = :one_exit_chandelier, stop_loss_r_model = -0.67, slippage_side = slip))
            push!(results, run_portfolio("exits", "1-Exit 10-DMA (-1.00R ctrl) · $(st) slip", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, exit_mode = :one_exit_10dma, stop_loss_r_model = -1.00, slippage_side = slip))
        end
        push!(results, run_portfolio("rankers", "Rank: Tightest LoD/ATR", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, ranker = :tightest_lod))
        push!(results, run_portfolio("rankers", "Rank: IBD RS >= 80", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, ranker = :ibd_rs80))
        push!(results, run_portfolio("rankers", "Rank: Random (seed 42)", run_dates, sig_bo_15, series_map, cfg; capital_init = 55_000.0, ranker = :random))
        push!(results, run_portfolio("setup", "JS-MR-01 Pullback (RVOL < 0.8x)", run_dates, sig_mr, series_map, cfg; capital_init = 55_000.0))
        for cap in (55_000.0, 150_000.0, 300_000.0, 500_000.0, 1_000_000.0)
            clbl = cap >= 100_000.0 ? "₹$(round(cap / 100_000.0; digits=1))L" : "₹$(Int(cap ÷ 1000))K"
            push!(results, run_portfolio("capital", "$(clbl) · 1-Exit 10-DMA (-0.67R)", run_dates, sig_bo_15, series_map, cfg; capital_init = cap, exit_mode = :one_exit_10dma))
            push!(results, run_portfolio("capital", "$(clbl) · 3-Exit (-0.67R)", run_dates, sig_bo_15, series_map, cfg; capital_init = cap, exit_mode = :three_exit))
        end
        base_res = results[2]
        mc_wr = base_res.trades > 0 ? clamp(base_res.wr / 100.0, 0.15, 0.55) : 0.30
        mc_aw = base_res.wlsr > 0 && isfinite(base_res.wlsr) ? clamp(base_res.wlsr * 0.67, 1.5, 6.0) : 3.5
        mc = run_circuit_shock_mc(mc_wr, mc_aw, 0.67; risk_pct = 0.0035, trades = 250, paths = 10_000, shock_prob = 0.02)
        csv_path = joinpath(out_dir, "duckdb_walkforward_latest.csv")
        md_path = joinpath(out_dir, "duckdb_walkforward_latest.md")
        _write_csv(csv_path, results)
        buf = IOBuffer()
        println(buf, "# DuckDB Causal Portfolio Walk-Forward (`v5.2` — Weekly 15mo Snapshot)")
        println(buf)
        println(buf, "- **Dataset:** `$(nrow(df))` rows (`$(min_d)`..`$(max_d)`), **`$(length(all_eq))` non-T2T survivors** · VARS bench: `$(bench_name)` (`DuckDB: $(duck_ms) ms`)")
        println(buf, "- **Execution:** Causal next-open fills (`0.10%` / `0.25%` slip/side), `0.222481%` RT statutory, `₹15.34` DP/sell day, **`20.8%` STCG**")
        println(buf)
        println(buf, "| Group | Scenario | Trades | Win% | WLSR | PF | Net R | DP Drag | Max DD | Post-STCG CAGR |")
        println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for r in results
            @printf(buf, "| %s | %s | %d | %.1f%% | %.2f | %.2f | **%+.3fR** | -%.3fR | %.1f%% | %+.1f%% |\n",
                r.group, r.label, r.trades, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0,
                isfinite(r.pf) ? r.pf : 999.0, r.net_r, r.dp_drag_r, r.max_dd_pct, r.post_stcg_cagr_pct)
        end
        println(buf)
        println(buf, "## 10,000-Path `-3R` Circuit-Shock Monte Carlo")
        @printf(buf, "- **Ending Equity Multiple:** P5 `%.2fx` · Median **`%.2fx`** · P95 `%.2fx` | **Max DD:** Med **`%.1f%%`** · P95 **`%.1f%%`**\n", mc.p5_eq, mc.med_eq, mc.p95_eq, mc.med_dd, mc.p95_dd)
        write(md_path, String(take!(buf)))
        println("Wrote $(csv_path) and $(md_path)")
        return
    end

    # ---- 10Y MULTI-CYCLE ABLATIONS (2017–2026) ----
    results = BTResult[]
    ref_cap = 150_000.0

    # 1. Core Filters & Rankers (1-Exit 10-DMA, -0.67R, 0.10% slip, ₹1.5L ref capital)
    r_base = run_portfolio("filters", "Unfiltered Baseline (BO RVOL>=1.5x)", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :random)
    r_tight = run_portfolio("filters", "Tightest LoD/ATR Tie-Breaker", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :tightest_lod)
    r_ibd = run_portfolio("filters", "IBD RS >= 80", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :ibd_rs80)
    r_vars = run_portfolio("filters", "VARS_D50 > 0 (vs $(bench_name))", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :vars_pos)
    r_comb = run_portfolio("filters", "Combined (IBD RS>=80 & VARS_D50>0)", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :combined)
    r_ctight = run_portfolio("filters", "Combined + Tightest LoD/ATR", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :combined_tight)
    r_vsurge = run_portfolio("filters", "Vol/Turnover Surge Proxy (>=5x RVOL)", run_dates, sig_bo_15, series_map, cfg; capital_init = ref_cap, ranker = :vol_surge_boost)
    r_mr = run_portfolio("filters", "JS-MR-01 Quiet Pullback (RVOL<0.8x)", run_dates, sig_mr, series_map, cfg; capital_init = ref_cap, ranker = :tightest_lod)
    append!(results, [r_base, r_tight, r_ibd, r_vars, r_comb, r_ctight, r_vsurge, r_mr])

    # Identify winning positive filter variant (by Net R, requiring N >= 100 when available)
    filt_pool = [r for r in results if r.trades >= 100]
    isempty(filt_pool) && (filt_pool = results)
    win_filt_idx = argmax([r.net_r for r in filt_pool])
    win_filt = filt_pool[win_filt_idx]
    win_ranker = win_filt.label == r_ibd.label ? :ibd_rs80 :
                 win_filt.label == r_vars.label ? :vars_pos :
                 win_filt.label == r_comb.label ? :combined :
                 win_filt.label == r_ctight.label ? :combined_tight :
                 win_filt.label == r_vsurge.label ? :vol_surge_boost : :tightest_lod
    win_sig = win_filt.label == r_mr.label ? sig_mr : sig_bo_15

    # 2. Exits & Stops on winning filter (0.10% & 0.25% slip/side)
    for slip in (0.001, 0.0025)
        st = slip == 0.001 ? "0.10%" : "0.25%"
        push!(results, run_portfolio("exits", "3-Exit (-0.67R) · $(st) slip", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, exit_mode = :three_exit, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 10-DMA (-0.67R) · $(st) slip", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, exit_mode = :one_exit_10dma, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 2.5x Chandelier (-0.67R) · $(st) slip", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, exit_mode = :one_exit_chandelier, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 10-DMA (-1.00R ctrl) · $(st) slip", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, exit_mode = :one_exit_10dma, stop_loss_r_model = -1.00, slippage_side = slip))
    end

    # 3. Regime & Drawdown Throttles on winning filter (1-Exit 10-DMA, -0.67R, 0.10% slip)
    push!(results, run_portfolio("regime", "Breadth<=20% Kill (EW)", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, breadth_ew = breadth_ew, breadth_kill_pct = 20.0))
    push!(results, run_portfolio("regime", "Breadth<=20% Kill (CW proxy)", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, breadth_cw = breadth_cw, breadth_kill_pct = 20.0))
    push!(results, run_portfolio("regime", "Breadth<=20% Kill (EW+CW)", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, breadth_ew = breadth_ew, breadth_cw = breadth_cw, breadth_kill_pct = 20.0))
    push!(results, run_portfolio("regime", "INDIAVIX Throttle (<15/15-20/>20)", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, vix_map = vix_map, use_vix = true))
    push!(results, run_portfolio("regime", "DD Throttle: -5% risk-halve", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, dd_throttle = -5.0))
    push!(results, run_portfolio("regime", "DD Throttle: -10% risk-halve", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, dd_throttle = -10.0))
    push!(results, run_portfolio("regime", "DD Throttle: OFF", run_dates, win_sig, series_map, cfg; capital_init = ref_cap, ranker = win_ranker, dd_throttle = 0.0))

    # 4. Capital x Risk Ladder (₹55K..₹10L x 0.25%..1.00%) for 1-Exit vs 3-Exit
    caps = (55_000.0, 100_000.0, 150_000.0, 300_000.0, 500_000.0, 1_000_000.0)
    risks = (0.0025, 0.0035, 0.0050, 0.0075, 0.0100)
    ladder_rows = NamedTuple[]
    three_exit_crossover = "Not reached <= ₹10L"
    crossover_found = false
    for cap in caps
        clbl = cap >= 100_000.0 ? "₹$(round(cap / 100_000.0; digits=1))L" : "₹$(Int(cap ÷ 1000))K"
        for rk in risks
            rlbl = @sprintf("%.2f%%", rk * 100.0)
            r1 = run_portfolio("ladder_1x", "$(clbl) · $(rlbl) · 1-Exit", run_dates, win_sig, series_map, cfg; capital_init = cap, risk_pct_override = rk, ranker = win_ranker, exit_mode = :one_exit_10dma, dd_throttle = -10.0)
            r3 = run_portfolio("ladder_3x", "$(clbl) · $(rlbl) · 3-Exit", run_dates, win_sig, series_map, cfg; capital_init = cap, risk_pct_override = rk, ranker = win_ranker, exit_mode = :three_exit, dd_throttle = -10.0)
            push!(results, r1, r3)
            one_r_inr = cap * rk
            dp1_pct = 15.34 / one_r_inr * 100.0
            dp3_pct = 46.02 / one_r_inr * 100.0
            push!(ladder_rows, (cap = cap, clbl = clbl, rk = rk, rlbl = rlbl, dp1_pct = dp1_pct, dp3_pct = dp3_pct, r1_nr = r1.net_r, r1_cagr = r1.post_stcg_cagr_pct, r1_dd = r1.max_dd_pct, r3_nr = r3.net_r, r3_cagr = r3.post_stcg_cagr_pct, r3_dd = r3.max_dd_pct))
            if !crossover_found && rk == 0.0050 && r3.post_stcg_cagr_pct > r1.post_stcg_cagr_pct && r3.net_r > r1.net_r
                three_exit_crossover = "$(clbl) (at 0.50% risk, DP3=$(round(dp3_pct; digits=1))% of 1R)"
                crossover_found = true
            end
        end
    end

    # 5. 10,000-path -3R circuit-shock Monte Carlo on winning variant across risk tiers
    mc_wr = clamp(win_filt.wr / 100.0, 0.10, 0.65)
    mc_aw = (isfinite(win_filt.wlsr) && win_filt.wlsr > 0.0) ? clamp(win_filt.wlsr * 0.67, 1.0, 8.0) : 3.0
    mc_tiers = [(rk, run_circuit_shock_mc(mc_wr, mc_aw, 0.67; risk_pct = rk, trades = 250, paths = 10_000, shock_prob = 0.02)) for rk in risks]

    # Pick clean winning 1-Exit / 3-Exit for year-by-year table
    win_y = win_filt.yearly
    base_y = r_base.yearly

    csv_path = joinpath(out_dir, "duckdb_walkforward_10y.csv")
    md_path = joinpath(out_dir, "duckdb_walkforward_10y.md")
    _write_csv(csv_path, results)

    buf = IOBuffer()
    println(buf, "# 10-Year Multi-Cycle All-India DuckDB Walk-Forward (`2017–2026`, `v5.3`)")
    println(buf)
    println(buf, "- **Dataset:** `$(nrow(df))` rows (`$(min_d)`..`$(max_d)`), **`$(length(all_eq))` active non-T2T NSE+BSE survivors** + `^NSEI` + `$(bench_name)` + `^INDIAVIX` (`$(vix !== nothing ? "loaded" : "missing")`) · `DuckDB: $(duck_ms) ms`")
    println(buf, "- **Execution:** Causal next-open fills (`0.10%` / `0.25%` slip/side), `0.222481%` RT statutory, `₹15.34` DP/sell day, **`20.8%` STCG** (Sec 196, Income-tax Act, 2025)")
    println(buf, "- **Reference Capital for Filter/Exit/Regime Ablations:** `₹1.5L` (`0.35%` base risk, `25%` slot / max `4`, max `2`/industry, max `3` new/day)")
    println(buf, "- **Winning Filter Variant Tested Further:** **`$(win_filt.label)`** (`$(win_filt.trades)` trades, Net R **`$(@sprintf("%+.3fR", win_filt.net_r))`**, PF **`$(@sprintf("%.2f", win_filt.pf))`**)")
    println(buf, "- **3-Exit vs 1-Exit Crossover (net of DP + STCG):** **`$(three_exit_crossover)`**")
    println(buf)

    for (grp, title) in (
        ("filters", "## 1. Core Filters & Rankers (`₹1.5L`, 1-Exit 10-DMA `-0.67R`, `0.10%` slip)"),
        ("exits", "## 2. Exits & Stops on Winning Filter (`$(win_filt.label)`)"),
        ("regime", "## 3. Regime & Drawdown Throttles on Winning Filter"),
    )
        println(buf, title)
        println(buf)
        println(buf, "| Scenario | Trades | Win% | WLSR | PF | Net R | DP Drag | Max DD | Post-STCG CAGR |")
        println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for r in results
            r.group == grp || continue
            @printf(buf, "| %s | %d | %.1f%% | %.2f | %.2f | **%+.3fR** | -%.3fR | %.1f%% | %+.1f%% |\n",
                r.label, r.trades, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0,
                isfinite(r.pf) ? r.pf : 999.0, r.net_r, r.dp_drag_r, r.max_dd_pct, r.post_stcg_cagr_pct)
        end
        println(buf)
    end

    println(buf, "## 4. Year-by-Year Breakdown (`2017–2026`: Winning Filter vs Unfiltered Baseline)")
    println(buf)
    println(buf, "| Year | Market Character | Win-Filter Trades | Win% | Net R | Base Trades | Base Net R |")
    println(buf, "|---:|---|---:|---:|---:|---:|---:|")
    mkt_chars = Dict(2017 => "Bull", 2018 => "Midcap Bear", 2019 => "Narrow / Chop", 2020 => "COVID Crash + V-Bull", 2021 => "Broad Bull", 2022 => "Rate-Hike Chop", 2023 => "Broad Bull", 2024 => "Bull + Election/Peak", 2025 => "Chop / Correction", 2026 => "Chop / Rotation")
    for yr in 2017:2026
        wy = get(win_y, yr, (trades = 0, wins = 0, sum_r = 0.0, sum_pnl = 0.0, gw = 0.0, gl = 0.0))
        by = get(base_y, yr, (trades = 0, wins = 0, sum_r = 0.0, sum_pnl = 0.0, gw = 0.0, gl = 0.0))
        wwr = wy.trades > 0 ? wy.wins / wy.trades * 100.0 : 0.0
        wnr = wy.trades > 0 ? wy.sum_r / wy.trades : 0.0
        bnr = by.trades > 0 ? by.sum_r / by.trades : 0.0
        @printf(buf, "| %d | %s | %d | %.1f%% | **%+.3fR** | %d | %+.3fR |\n", yr, get(mkt_chars, yr, "—"), wy.trades, wwr, wnr, by.trades, bnr)
    end
    println(buf)

    println(buf, "## 5. Capital × Risk Ladder (`1-Exit` vs `3-Exit`, `-10%` DD throttle, post-STCG `20.8%`)")
    println(buf)
    println(buf, "| Capital | Risk% | 1R (₹) | DP% of 1R (1x / 3x) | 1-Exit Net R | 1-Exit CAGR | 1-Exit DD | 3-Exit Net R | 3-Exit CAGR | 3-Exit DD |")
    println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for lr in ladder_rows
        @printf(buf, "| %s | %s | ₹%.0f | %.1f%% / %.1f%% | %+.3fR | %+.1f%% | %.1f%% | %+.3fR | %+.1f%% | %.1f%% |\n",
            lr.clbl, lr.rlbl, lr.cap * lr.rk, lr.dp1_pct, lr.dp3_pct,
            lr.r1_nr, lr.r1_cagr, lr.r1_dd, lr.r3_nr, lr.r3_cagr, lr.r3_dd)
    end
    println(buf)

    println(buf, "## 6. 10,000-Path `-3R` Circuit-Shock Monte Carlo (`250` trades, `2%` shock prob, Win=`$(round(mc_wr*100;digits=1))%`, AvgWin=`+$(round(mc_aw;digits=2))R`)")
    println(buf)
    println(buf, "| Risk / Trade | P5 Eq Mult | Median Eq Mult | P95 Eq Mult | Median Max DD | P95 Max DD |")
    println(buf, "|---:|---:|---:|---:|---:|---:|")
    for (rk, m) in mc_tiers
        @printf(buf, "| %.2f%% | %.2fx | **%.2fx** | %.2fx | %.1f%% | **%.1f%%** |\n", rk * 100.0, m.p5_eq, m.med_eq, m.p95_eq, m.med_dd, m.p95_dd)
    end
    println(buf)

    println(buf, "## Biases & Limitations")
    println(buf, "- **Survivorship bias:** Uses current active NSE+BSE universe snapshot retrospectively; delisted/merged stocks are absent (inflates long-run returns vs true point-in-time data).")
    println(buf, "- **Open proxy:** Next-day open approximates `09:45 IST` M30 ORH fills; circuit-lock gaps are stress-tested in the `-3R` Monte Carlo.")
    println(buf, "- **Turnover-surge proxy:** Historical point-in-time market-cap/float shares are absent in free Yahoo bars, so `>= 10% Vol/MCap` is proxied by `RVOL >= 5.0x` AND `turnover >= 5x 20D avg`.")
    println(buf, "- **Live rule freeze:** Live `v5.1.0` verdicts remain untouched pending `50`-trade live verification (`docs/ROADMAP.md`).")

    write(md_path, String(take!(buf)))
    println("Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
