#!/usr/bin/env julia
"""
Jeff-Aligned Causal Portfolio Walk-Forward Backtest (DuckDB.jl + Arrow.jl Zstd).

Strictly isolated in `research/` — never modifies `julia/Project.toml` or `data` branch.
Models:
- Causal next-open fills (`open[i+1] * (1 ± slippage)`) at `0.10%` and `0.25%` per side
- Exact Zerodha Cash CNC statutory fees (`0.222481%` RT) + `₹15.34` DP per distinct sell day + `20.8%` STCG
- Portfolio caps: `25%` slot (max 4 concurrent), max `2` per industry, max `3` new/day, `-5%` DD risk-halve
- Ablations: exits (`3-Exit`, `1-Exit 10-DMA`, `1-Exit 2.5x Chandelier`, `-1.0R` control),
  rankers (`Tightest LoD/ATR`, `IBD RS >= 80`, `Random`), liquidity (`₹5/10/15/20 Cr`),
  setup (`Breakout RVOL >= 1.5x` vs `JS-MR-01` `< 0.8x`), capital ladder (`₹55K..₹10L`),
  and 10,000-path `-3R` circuit-shock Monte Carlo.

Usage:
  julia --project=research -t auto research/backtest_duckdb.jl <eod_bars.csv.gz> [india_universe.csv]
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
    rvol::Float64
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
            _rolling_sma(tr, 14), _rolling_sma(hl, 20), _rolling_sma(tov, 20), _rolling_sma(v, 50),
            ibd, dmap,
        )
    end
    return out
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
    cfg;
    min_liq_cr::Float64 = 15.0,
    setup_mode::Symbol = :breakout,
)::Dict{Date, Vector{SignalCand}}
    rng = MersenneTwister(42)
    rules = cfg["rules"]
    disp = cfg["dispatch"]["Equity|Selective"]
    lod_cap = Float64(rules["lod_cap_atr"])
    nifty_cap = Float64(rules["nifty_extension_pause_atr"])
    max_ext = Float64(disp["max_ext_50ma_atr"])
    min_adr = Float64(disp["min_adr20_pct"])
    min_rvol = Float64(rules["min_rvol"])

    raw_by_date = Dict{Date, Vector{Tuple{String, String, Int, Float64, Float64, Float64, Float64, Float64, Bool}}}()
    for sym in syms
        base = uppercase(replace(sym, r"\.(NS|BO)$" => ""))
        ind = get(ind_map, base, "Unclassified")
        is_health_excluded(sym, ind) && continue
        sd = series_map[sym]
        n = length(sd.close)
        n < 225 && continue
        @inbounds for i in 221:(n - 1)
            d = sd.dates[i]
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
                # Causal pivot check (fresh day-0 breakout or tight range)
                prev_hi = -Inf
                for j in (i - 20):(i - 1)
                    prev_hi = max(prev_hi, sd.high[j])
                end
                sd.close[i] > prev_hi || continue
            else
                # JS-MR-01 pullback: low RVOL (< 0.8x) within 1x ATR of rising 10/20-DMA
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
            push!(get!(raw_by_date, sd.dates[i + 1], Tuple{String, String, Int, Float64, Float64, Float64, Float64, Float64, Bool}[]),
                  (sym, ind, i + 1, ep_raw, stop_dist, lod_atr, ibd_v, rvol, is_mr))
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
            push!(cands, SignalCand(dt, x[1], x[2], x[3], x[4], x[5], x[6], rs99, x[8], x[9], rand(rng)))
        end
        by_date[dt] = cands
    end
    return by_date
end

mutable struct OpenPos
    sym::String
    industry::String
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
    capital_init::Float64 = 55_000.0,
    exit_mode::Symbol = :one_exit_10dma,
    stop_loss_r_model::Float64 = -0.67,
    slippage_side::Float64 = 0.001,
    ranker::Symbol = :tightest_lod,
    max_slots::Int = 4,
    max_per_ind::Int = 2,
    max_new_day::Int = 3,
)::BTResult
    ch = cfg["charges"]
    dp_per_day = Float64(ch["dp_charge_per_sell_day_inr"])
    base_risk_pct = Float64(cfg["rules"]["risk_pct"]["Selective"])
    stall_days = Int(cfg["rules"]["stall_min_days"])
    stall_r = Float64(cfg["rules"]["stall_max_r"])

    eq = capital_init
    peak_eq = capital_init
    max_dd = 0.0
    open_pos = OpenPos[]
    closed_r = Float64[]
    dp_rs = Float64[]
    closed_pnl = Float64[]

    for d in all_dates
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
                        ch_stop = p.hi_since - 2.5 * atr
                        p.cur_stop = max(p.cur_stop, ch_stop)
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
                push!(closed_pnl, net)
                push!(closed_r, net / tot_risk)
                push!(dp_rs, dp / tot_risk)
                eq += net
            else
                push!(still, p)
            end
        end
        open_pos = still

        # 2. Mark DD & risk-halve below -5% DD
        peak_eq = max(peak_eq, eq)
        dd = peak_eq > 0.0 ? (eq / peak_eq - 1.0) * 100.0 : 0.0
        max_dd = min(max_dd, dd)
        eff_risk_pct = dd <= -5.0 ? base_risk_pct * 0.5 : base_risk_pct

        # 3. Open new causal next-open positions respecting portfolio caps
        if length(open_pos) < max_slots && haskey(sig_by_date, d)
            cands = sig_by_date[d]
            if ranker == :ibd_rs80
                cands = filter(c -> c.ibd_rs >= 80, cands)
                sort!(cands; by = c -> (-c.ibd_rs, c.lod_atr))
            elseif ranker == :random
                sort!(cands; by = c -> c.rand_key)
            else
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
                push!(open_pos, OpenPos(c.sym, c.industry, c.entry_bar, epx, sp, sp, c.stop_dist, qty, qty, epx, false, false, 0.0, 0.0, Set{Date}()))
                push!(held_syms, c.sym)
                ind_cnt[c.industry] = get(ind_cnt, c.industry, 0) + 1
                entered += 1
            end
        end
    end

    n = length(closed_r)
    years = max(0.25, Dates.value(all_dates[end] - all_dates[1]) / 365.25)
    pre_tax = eq - capital_init
    post_tax_profit = pre_tax > 0.0 ? pre_tax * (1.0 - STCG_TAX_RATE) : pre_tax
    end_eq_post = capital_init + post_tax_profit
    cagr = end_eq_post > 0.0 ? ((end_eq_post / capital_init)^(1.0 / years) - 1.0) * 100.0 : -100.0
    if n == 0
        return BTResult(group, label, 0, 0.0, 0.0, 0.0, 0.0, 0.0, max_dd, pre_tax, cagr, end_eq_post)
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

function main(args::Vector{String})
    gz_path = if length(args) >= 1
        args[1]
    elseif isfile(joinpath(REPO_ROOT, "_data", "eod_bars.csv.gz"))
        joinpath(REPO_ROOT, "_data", "eod_bars.csv.gz")
    else
        joinpath(REPO_ROOT, "julia", "out", "eod_bars_allindia_5y.csv.gz")
    end
    uni_path = if length(args) >= 2
        args[2]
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
    nifty_ext = Dict{Date, Float64}()
    for j in 50:length(nifty.close)
        s50 = nifty.sma50[j]; atr = nifty.atr14[j]
        (!isnan(s50) && !isnan(atr) && atr > 0.0) && (nifty_ext[nifty.dates[j]] = (nifty.close[j] - s50) / atr)
    end

    ind_map, srs_map = load_meta_maps(uni_path)
    cfg = JSON.parsefile(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    all_eq = sort([s for s in keys(series_map) if !startswith(s, "^") && !(get(srs_map, uppercase(replace(s, r"\.(NS|BO)$" => "")), "EQ") in T2T_SERIES)])
    all_dates = sort(unique(Date.(df.Date)))
    min_d = minimum(all_dates); max_d = maximum(all_dates)
    println("Loaded $(nrow(df)) rows ($(min_d)..$(max_d)) | non-T2T: $(length(all_eq)) | DuckDB: $(duck_ms) ms")

    sig_bo_15 = precompute_signals(all_eq, series_map, ind_map, nifty_ext, cfg; min_liq_cr = 15.0, setup_mode = :breakout)
    results = BTResult[]

    # 1. Exits ablation at 0.10% and 0.25% slippage/side
    for slip in (0.001, 0.0025)
        st = slip == 0.001 ? "0.10%" : "0.25%"
        push!(results, run_portfolio("exits", "3-Exit (-0.67R) · $(st) slip", all_dates, sig_bo_15, series_map, cfg; exit_mode = :three_exit, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 10-DMA (-0.67R) · $(st) slip", all_dates, sig_bo_15, series_map, cfg; exit_mode = :one_exit_10dma, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 2.5x Chandelier (-0.67R) · $(st) slip", all_dates, sig_bo_15, series_map, cfg; exit_mode = :one_exit_chandelier, stop_loss_r_model = -0.67, slippage_side = slip))
        push!(results, run_portfolio("exits", "1-Exit 10-DMA (-1.00R ctrl) · $(st) slip", all_dates, sig_bo_15, series_map, cfg; exit_mode = :one_exit_10dma, stop_loss_r_model = -1.00, slippage_side = slip))
    end

    # 2. Rankers & filters (1-Exit 10-DMA, -0.67R, 0.10% slip)
    push!(results, run_portfolio("rankers", "Rank: Tightest LoD/ATR", all_dates, sig_bo_15, series_map, cfg; ranker = :tightest_lod))
    push!(results, run_portfolio("rankers", "Rank: IBD RS >= 80", all_dates, sig_bo_15, series_map, cfg; ranker = :ibd_rs80))
    push!(results, run_portfolio("rankers", "Rank: Random (seed 42)", all_dates, sig_bo_15, series_map, cfg; ranker = :random))

    for lq in (5.0, 10.0, 15.0, 20.0)
        sig_lq = lq == 15.0 ? sig_bo_15 : precompute_signals(all_eq, series_map, ind_map, nifty_ext, cfg; min_liq_cr = lq, setup_mode = :breakout)
        push!(results, run_portfolio("liquidity", "Liquidity >= ₹$(Int(lq)) Cr (BO RVOL>=1.5x)", all_dates, sig_lq, series_map, cfg))
    end
    sig_mr = precompute_signals(all_eq, series_map, ind_map, nifty_ext, cfg; min_liq_cr = 15.0, setup_mode = :mean_reversion)
    push!(results, run_portfolio("setup", "JS-MR-01 Pullback (RVOL < 0.8x)", all_dates, sig_mr, series_map, cfg))

    # 3. Capital ladder (post-STCG 20.8%)
    for cap in (55_000.0, 150_000.0, 300_000.0, 500_000.0, 1_000_000.0)
        clbl = cap >= 100_000.0 ? "₹$(round(cap / 100_000.0; digits=1))L" : "₹$(Int(cap ÷ 1000))K"
        push!(results, run_portfolio("capital", "$(clbl) · 1-Exit 10-DMA (-0.67R)", all_dates, sig_bo_15, series_map, cfg; capital_init = cap, exit_mode = :one_exit_10dma))
        push!(results, run_portfolio("capital", "$(clbl) · 3-Exit (-0.67R)", all_dates, sig_bo_15, series_map, cfg; capital_init = cap, exit_mode = :three_exit))
    end

    # 4. 10,000-path -3R circuit-shock Monte Carlo
    base_res = results[2] # 1-Exit 10-DMA (-0.67R) | 0.10% slip
    mc_wr = base_res.trades > 0 ? clamp(base_res.wr / 100.0, 0.15, 0.55) : 0.30
    mc_aw = base_res.wlsr > 0 && isfinite(base_res.wlsr) ? clamp(base_res.wlsr * 0.67, 1.5, 6.0) : 3.5
    mc = run_circuit_shock_mc(mc_wr, mc_aw, 0.67; risk_pct = 0.0035, trades = 250, paths = 10_000, shock_prob = 0.02)

    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)
    csv_path = joinpath(out_dir, "duckdb_walkforward_latest.csv")
    md_path = joinpath(out_dir, "duckdb_walkforward_latest.md")

    open(csv_path, "w") do io
        println(io, "group,scenario,trades,win_pct,wlsr,pf,net_r,dp_drag_r,max_dd_pct,pre_tax_inr,post_stcg_cagr_pct,end_equity_inr")
        for r in results
            @printf(io, "%s,\"%s\",%d,%.2f,%.2f,%.2f,%.3f,%.3f,%.2f,%.2f,%.2f,%.2f\n",
                r.group, r.label, r.trades, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0,
                isfinite(r.pf) ? r.pf : 999.0, r.net_r, r.dp_drag_r, r.max_dd_pct,
                r.pre_tax_inr, r.post_stcg_cagr_pct, r.end_equity_inr)
        end
    end

    buf = IOBuffer()
    println(buf, "# DuckDB Causal Portfolio Walk-Forward (`v5.2` — NSE Cash CNC)")
    println(buf)
    println(buf, "- **Dataset:** `$(nrow(df))` rows (`$(min_d)`..`$(max_d)`), **`$(length(all_eq))` non-T2T NSE+BSE survivors** + `^NSEI` (`DuckDB: $(duck_ms) ms`)")
    println(buf, "- **Execution:** Causal next-open fills (`0.10%` / `0.25%` slip/side), `0.222481%` RT statutory, `₹15.34` DP/sell day, **`20.8%` STCG** (Sec 196, Income-tax Act, 2025)")
    println(buf, "- **Portfolio caps:** `25%` slot (max 4), max `2`/industry, max `3` new/day, `-5%` DD risk-halve")
    println(buf)
    println(buf, "| Group | Scenario | Trades | Win% | WLSR | PF | Net R | DP Drag | Max DD | Post-STCG CAGR |")
    println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in results
        @printf(buf, "| %s | %s | %d | %.1f%% | %.2f | %.2f | **%+.3fR** | -%.3fR | %.1f%% | %+.1f%% |\n",
            r.group, r.label, r.trades, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0,
            isfinite(r.pf) ? r.pf : 999.0, r.net_r, r.dp_drag_r, r.max_dd_pct, r.post_stcg_cagr_pct)
    end
    println(buf)
    println(buf, "## 10,000-Path `-3R` Circuit-Shock Monte Carlo (250 trades, `0.35%` risk, `2%` shock prob)")
    @printf(buf, "- **Win%% / Avg Win R (from baseline):** `%.1f%%` / `+%.2fR` (vs `-0.67R` / `-3R` shock)\n", mc_wr * 100.0, mc_aw)
    @printf(buf, "- **Ending Equity Multiple:** P5 `%.2fx` · Median **`%.2fx`** · P95 `%.2fx`\n", mc.p5_eq, mc.med_eq, mc.p95_eq)
    @printf(buf, "- **Max Drawdown:** Median **`%.1f%%`** · P95 **`%.1f%%`**\n", mc.med_dd, mc.p95_dd)
    println(buf)
    println(buf, "## Biases & Limitations")
    println(buf, "- **Survivorship bias:** Uses current active universe snapshot retrospectively; delisted stocks are absent.")
    println(buf, "- **Open proxy:** Next-day open approximates `09:45 IST` M30 ORH fills; circuit-lock gaps are stress-tested in the `-3R` Monte Carlo.")
    println(buf, "- **IBD RS warmup:** `IBD RS >= 80` requires `253` bars of history, so on shorter `15mo` archives it activates only during the final months (earlier bars default to neutral `50`).")
    write(md_path, String(take!(buf)))
    println("Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
