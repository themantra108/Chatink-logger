#!/usr/bin/env julia
"""
Jeff-Aligned Multi-Year Walk-Forward Backtest (Nifty 500 vs Full All-India),
DP-Charge & Exit-Structure Ablation (1/2/3-exit under -1.0R & -0.67R),
RVOL Threshold Sweep (off | 1.0x | 1.25x | 1.5x | 2.0x), and Market-Regime Breakdown
via DuckDB.jl (+ Arrow.jl Zstd benchmark).

Strictly isolated in `research/` — never modifies `julia/Project.toml` or `data` branch.
Usage:
  julia --project=research -t auto research/backtest_duckdb.jl <allindia_5y.csv.gz> [india_universe.csv]
"""

using Arrow
using DataFrames
using Dates
using DuckDB
using JSON
using Printf
using Statistics

const REPO_ROOT = normpath(joinpath(@__DIR__, ".."))
const HEALTH_EXCL_TOKENS = ("health", "pharma", "biotech", "bio-tech", "hospital", "diagnostic", "life science", "lifescience", "medical", "drug", "vaccine")
const HEALTH_SYM_TOKENS = ("PHARMA", "PHRM", "BIOCON", "CIPLA", "LUPIN", "AUROPHARMA", "DRREDDY", "SUNPHARMA", "DIVISLAB", "TORNTPHARM", "ALKEM", "GLENMARK", "APOLLOHOSP", "MAXHEALTH", "FORTIS", "LALPATHLAB", "METROPOLIS", "SYNGENE", "LAURUSLABS", "IPCALAB", "ZYDUSLIFE", "NATCOPHARM", "GRANULES", "AJANTPHARM", "GLAND", "JUBLPHARMA", "ERIS", "MANKIND", "ABBOTINDIA")
const T2T_SERIES = Set(["BE", "BZ", "Z", "T", "XT", "MT", "TS", "ST", "SM"])

struct BTTrade
    symbol::String
    entry_date::Date
    exit_date::Date
    entry_regime::String
    held_days::Int
    sell_days::Int
    gross_pnl::Float64
    stat_cost::Float64
    dp_cost::Float64
    net_pnl::Float64
    risk_inr::Float64
    gross_r::Float64
    stat_r::Float64
    dp_r::Float64
    net_r::Float64
end

struct SeriesData
    dates::Vector{Date}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
end

load_cfg(path::String) = JSON.parsefile(path)

function is_health_excluded(sym::String, ind::String)::Bool
    s = uppercase(replace(strip(sym), r"\.(NS|BO)$" => ""))
    il = lowercase(strip(ind))
    any(tok -> occursin(tok, il), HEALTH_EXCL_TOKENS) && return true
    any(tok -> occursin(tok, s), HEALTH_SYM_TOKENS) && return true
    return false
end

function load_meta_maps(uni_path::String, n500_path::String)
    ind_map = Dict{String, String}()
    series_map = Dict{String, String}()
    n500_syms = Set{String}()
    if isfile(n500_path)
        for l in readlines(n500_path)[2:end]
            isempty(strip(l)) && continue
            p = split(l, ',')
            sym = uppercase(replace(strip(replace(p[1], '"' => "")), r"\.(NS|BO)$" => ""))
            isempty(sym) && continue
            push!(n500_syms, sym)
            if length(p) >= 2
                ind = strip(replace(p[2], '"' => ""))
                !isempty(ind) && lowercase(ind) != "unclassified" && (ind_map[sym] = ind)
            end
        end
    end
    if isfile(uni_path)
        lines = readlines(uni_path)
        if length(lines) > 1
            hdr = [uppercase(strip(replace(x, '"' => ""))) for x in split(lines[1], ',')]
            si = something(findfirst(==("SYMBOL"), hdr), 1)
            sri = findfirst(==("SERIES"), hdr)
            ii = findfirst(x -> x in ("INDUSTRY", "SECTOR"), hdr)
            for l in @view lines[2:end]
                isempty(strip(l)) && continue
                p = split(l, ',')
                length(p) >= si || continue
                sym = uppercase(replace(strip(replace(p[si], '"' => "")), r"\.(NS|BO)$" => ""))
                isempty(sym) && continue
                if sri !== nothing && length(p) >= sri
                    series_map[sym] = uppercase(strip(replace(p[sri], '"' => "")))
                end
                if ii !== nothing && length(p) >= ii
                    ind = strip(replace(p[ii], '"' => ""))
                    !isempty(ind) && lowercase(ind) != "unclassified" && (ind_map[sym] = ind)
                end
            end
        end
    end
    return ind_map, series_map, n500_syms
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

@inline function sma_end(v::AbstractVector{Float64}, idx::Int, w::Int)::Float64
    idx < w && return NaN
    s = 0.0
    @inbounds for k in (idx - w + 1):idx
        s += v[k]
    end
    return s / w
end

function compute_true_range(sd::SeriesData)::Vector{Float64}
    n = length(sd.close)
    tr = Vector{Float64}(undef, n)
    tr[1] = sd.high[1] - sd.low[1]
    @inbounds for i in 2:n
        pc = sd.close[i - 1]
        tr[i] = max(sd.high[i] - sd.low[i], abs(sd.high[i] - pc), abs(sd.low[i] - pc))
    end
    return tr
end

function days_since_pivot_at(sd::SeriesData, i::Int; breakout_window::Int = 20, lookback::Int = 10)::Int
    i < breakout_window + 2 && return -1
    start_k = max(breakout_window + 1, i - lookback + 1)
    @inbounds for k in start_k:i
        prev_hi = -Inf
        for j in (k - breakout_window):(k - 1)
            prev_hi = max(prev_hi, sd.high[j])
        end
        if sd.close[k] > prev_hi && sd.close[k - 1] <= prev_hi
            return i - k
        end
    end
    return -1
end

function simulate_series(
    sym::String,
    sd::SeriesData,
    nifty_ext::Dict{Date, Float64},
    nifty_gap::Dict{Date, Float64},
    regime_by_date::Dict{Date, String},
    cfg;
    exit_mode::Symbol = :three_exit,
    rvol_lookback::Int = 50,
    min_rvol_override::Union{Float64, Nothing} = nothing,
    use_rvol_gate::Bool = true,
    use_chase_gate::Bool = true,
    stop_loss_r_model::Float64 = -1.0,
    min_bars_warmup::Int = 220,
)::Vector{BTTrade}
    trades = BTTrade[]
    n = length(sd.close)
    n < min_bars_warmup + 2 && return trades

    rules = cfg["rules"]
    disp = cfg["dispatch"]["Equity|Selective"]
    ch = cfg["charges"]
    dp_per_day = Float64(ch["dp_charge_per_sell_day_inr"])
    cap = Float64(rules["capital_inr"])
    risk_inr_cfg = cap * Float64(rules["risk_pct"]["Selective"])
    max_pos_inr = cap * Float64(rules["max_single_pos_pct"])
    lod_cap = Float64(rules["lod_cap_atr"])
    min_rvol = min_rvol_override === nothing ? Float64(rules["min_rvol"]) : min_rvol_override
    nifty_ext_cap = Float64(rules["nifty_extension_pause_atr"])
    gap_caution = Float64(rules["nifty_gap_caution"])
    stall_days = Int(rules["stall_min_days"])
    stall_r = Float64(rules["stall_max_r"])
    max_ext = Float64(disp["max_ext_50ma_atr"])
    min_adr = Float64(disp["min_adr20_pct"])
    min_liq_cr = Float64(disp["min_liq_cr"])

    tr = compute_true_range(sd)
    hl_ratio = [(sd.low[i] > 0 ? sd.high[i] / sd.low[i] - 1.0 : NaN) for i in 1:n]
    to_val = [sd.close[i] * sd.volume[i] for i in 1:n]

    in_pos = false; ei = 0; edate = sd.dates[1]; eregime = "Selective"
    epx = 0.0; orig_stop = 0.0; cur_stop = 0.0; orig_qty = 0; rem_qty = 0
    t1_done = false; t2_done = false
    realized_gross = 0.0; realized_stat = 0.0; sell_dates = Set{Date}()

    record_sell!(day::Date, sqty::Int, px::Float64) = begin
        sqty <= 0 && return
        bv = epx * sqty; sv = px * sqty
        realized_gross += (sv - bv)
        realized_stat += cnc_stat_charges(bv, sv, ch)
        push!(sell_dates, day)
        rem_qty -= sqty
    end

    @inbounds for i in min_bars_warmup:(n - 1)
        d = sd.dates[i]
        if in_pos
            held = i - ei
            risk_sh = epx - orig_stop
            sma10 = sma_end(sd.close, i, 10)
            sma50_now = sma_end(sd.close, i, 50)
            atr_now = sma_end(tr, i, 14)

            if sd.low[i] <= cur_stop
                fill_px = !t1_done ? (epx + stop_loss_r_model * risk_sh) : cur_stop
                record_sell!(d, rem_qty, fill_px)
            else
                hi_r = (sd.high[i] - epx) / risk_sh
                cl_r = (sd.close[i] - epx) / risk_sh
                ext_now = (!isnan(sma50_now) && !isnan(atr_now) && atr_now > 0) ? (sd.close[i] - sma50_now) / atr_now : 0.0
                if exit_mode == :one_exit
                    if (held >= 1 && !isnan(sma10) && sd.close[i] < sma10) || held >= 45
                        record_sell!(d, rem_qty, sd.close[i])
                    end
                elseif exit_mode == :two_exit
                    if !t1_done && rem_qty >= 2
                        if hi_r >= 2.0
                            record_sell!(d, div(orig_qty, 2), epx + 2.0 * risk_sh)
                            t1_done = true; cur_stop = max(cur_stop, epx)
                        elseif held == stall_days && cl_r < stall_r
                            record_sell!(d, div(orig_qty, 2), sd.close[i])
                            t1_done = true; cur_stop = max(cur_stop, epx)
                        end
                    end
                    if rem_qty > 0 && ((held >= 1 && !isnan(sma10) && sd.close[i] < sma10) || held >= 45)
                        record_sell!(d, rem_qty, sd.close[i])
                    end
                else
                    if !t1_done && rem_qty >= 3
                        if hi_r >= 2.0
                            record_sell!(d, max(1, div(orig_qty, 3)), epx + 2.0 * risk_sh)
                            t1_done = true; cur_stop = max(cur_stop, epx)
                        elseif held == stall_days && cl_r < stall_r
                            record_sell!(d, max(1, div(orig_qty, 3)), sd.close[i])
                            t1_done = true; cur_stop = max(cur_stop, epx)
                        end
                    end
                    if t1_done && !t2_done && rem_qty >= 2
                        if hi_r >= 4.0 || ext_now >= 8.0
                            t2_px = hi_r >= 4.0 ? (epx + 4.0 * risk_sh) : sd.close[i]
                            record_sell!(d, max(1, div(orig_qty, 3)), t2_px)
                            t2_done = true; cur_stop = max(cur_stop, epx + 1.0 * risk_sh)
                        end
                    end
                    if rem_qty > 0 && ((held >= 1 && !isnan(sma10) && sd.close[i] < sma10) || held >= 45)
                        record_sell!(d, rem_qty, sd.close[i])
                    end
                end
            end

            if rem_qty <= 0
                n_sdays = max(1, length(sell_dates))
                dp_cost = n_sdays * dp_per_day
                net_pnl = realized_gross - realized_stat - dp_cost
                total_risk = risk_sh * orig_qty
                push!(trades, BTTrade(
                    sym, edate, d, eregime, held, n_sdays,
                    realized_gross, realized_stat, dp_cost, net_pnl, total_risk,
                    realized_gross / total_risk, realized_stat / total_risk,
                    dp_cost / total_risk, net_pnl / total_risk,
                ))
                in_pos = false
            end
            continue
        end

        sma50 = sma_end(sd.close, i, 50)
        sma200 = sma_end(sd.close, i, 200)
        sma200_20 = sma_end(sd.close, i - 20, 200)
        (isnan(sma50) || isnan(sma200) || isnan(sma200_20)) && continue
        (sd.close[i] > sma50 && sma50 > sma200 && sma200 > sma200_20) || continue

        adr20 = sma_end(hl_ratio, i, 20) * 100.0
        (!isnan(adr20) && adr20 >= min_adr) || continue
        liq_cr = sma_end(to_val, i, 20) / 1.0e7
        (!isnan(liq_cr) && liq_cr >= min_liq_cr) || continue

        atr = sma_end(tr, i, 14)
        (!isnan(atr) && atr > 0.0) || continue
        ext = (sd.close[i] - sma50) / atr
        (0.0 <= ext <= max_ext) || continue

        if use_rvol_gate && i > rvol_lookback
            avg_v = sma_end(sd.volume, i - 1, rvol_lookback)
            (!isnan(avg_v) && avg_v > 0.0 && sd.volume[i] / avg_v >= min_rvol) || continue
        end
        if use_chase_gate
            days_since_pivot_at(sd, i; breakout_window = 20, lookback = 10) > 0 && continue
        end
        ne = get(nifty_ext, d, NaN)
        (!isnan(ne) && ne > nifty_ext_cap) && continue
        ng = get(nifty_gap, d, NaN)
        (!isnan(ng) && ng > gap_caution) && continue

        ep = sd.close[i]; sp = ep - lod_cap * atr
        (sp > 0.0 && ep > sp) || continue
        q = max(0, min(floor(Int, risk_inr_cfg / (ep - sp)), floor(Int, max_pos_inr / ep)))
        q >= 1 || continue

        in_pos = true; ei = i; edate = d; eregime = get(regime_by_date, d, "Selective")
        epx = ep; orig_stop = sp; cur_stop = sp; orig_qty = q; rem_qty = q
        t1_done = false; t2_done = false; realized_gross = 0.0; realized_stat = 0.0; empty!(sell_dates)
    end
    return trades
end

function summarize(group::String, label::String, exit_lbl::String, trades::Vector{BTTrade})
    n = length(trades)
    if n == 0
        return (group = group, label = label, exit_lbl = exit_lbl, trades = 0, wr = 0.0, avg_win_r = 0.0, avg_loss_r = 0.0,
                wlsr = 0.0, pf = 0.0, max_streak = 0, sell_days = 0.0,
                gross_r = 0.0, stat_r = 0.0, dp_r = 0.0, net_r = 0.0, net_inr = 0.0)
    end
    ord = sort(trades; by = t -> (t.exit_date, t.symbol))
    wins = filter(t -> t.net_pnl > 0.0, ord)
    losses = filter(t -> t.net_pnl <= 0.0, ord)
    aw = isempty(wins) ? 0.0 : mean(t.net_r for t in wins)
    al = isempty(losses) ? 0.0 : mean(t.net_r for t in losses)
    gw = sum(t.net_pnl for t in wins; init = 0.0)
    gl = sum(t.net_pnl for t in losses; init = 0.0)
    mx = 0; cur = 0
    for t in ord
        t.net_pnl <= 0.0 ? (cur += 1; mx = max(mx, cur)) : (cur = 0)
    end
    return (
        group = group, label = label, exit_lbl = exit_lbl, trades = n, wr = length(wins) / n * 100.0,
        avg_win_r = aw, avg_loss_r = al, wlsr = al < 0 ? aw / abs(al) : Inf,
        pf = gl < 0 ? gw / abs(gl) : Inf, max_streak = mx, sell_days = mean(t.sell_days for t in ord),
        gross_r = mean(t.gross_r for t in ord), stat_r = mean(t.stat_r for t in ord),
        dp_r = mean(t.dp_r for t in ord), net_r = mean(t.net_r for t in ord),
        net_inr = sum(t.net_pnl for t in ord),
    )
end

function build_series_dict(df::DataFrame)::Dict{String, SeriesData}
    out = Dict{String, SeriesData}()
    for g in groupby(df, :Symbol)
        sym = String(g.Symbol[1])
        d = Date.(g.Date); o = Float64.(g.Open); h = Float64.(g.High); l = Float64.(g.Low); c = Float64.(g.Close); v = Float64.(g.Volume)
        keep = [isfinite(o[i]) && isfinite(h[i]) && isfinite(l[i]) && isfinite(c[i]) && c[i] > 0 for i in eachindex(c)]
        out[sym] = SeriesData(d[keep], o[keep], h[keep], l[keep], c[keep], v[keep])
    end
    return out
end

function run_batch(syms, series_map, ind_map, nifty_ext, nifty_gap, regime_by_date, cfg; excl_hp::Bool = true, kwargs...)
    ts = BTTrade[]
    for sym in syms
        base = uppercase(replace(sym, r"\.(NS|BO)$" => ""))
        ind = get(ind_map, base, "")
        excl_hp && is_health_excluded(sym, ind) && continue
        append!(ts, simulate_series(sym, series_map[sym], nifty_ext, nifty_gap, regime_by_date, cfg; kwargs...))
    end
    return ts
end

function main(args::Vector{String})
    gz_path = length(args) >= 1 ? args[1] : joinpath(REPO_ROOT, "julia", "out", "eod_bars_allindia_5y.csv.gz")
    uni_path = length(args) >= 2 ? args[2] : joinpath(REPO_ROOT, "config", "india_universe.csv")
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
    duck_ms = round((time_ns() - t0) / 1e6; digits = 1)

    breadth_df = DuckDB.DBInterface.execute(con, """
        WITH ma AS (
            SELECT Symbol, CAST(Date AS DATE) AS Date, CAST(Close AS DOUBLE) AS Close,
                   AVG(CAST(Close AS DOUBLE)) OVER (PARTITION BY Symbol ORDER BY CAST(Date AS DATE) ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) AS sma50,
                   COUNT(*) OVER (PARTITION BY Symbol ORDER BY CAST(Date AS DATE) ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) AS cnt50
            FROM read_csv_auto('$(gz_path)') WHERE Symbol NOT LIKE '^%'
        )
        SELECT Date, 100.0 * AVG(CASE WHEN Close > sma50 THEN 1.0 ELSE 0.0 END) AS pct_gt_50dma
        FROM ma WHERE cnt50 = 50 GROUP BY Date ORDER BY Date
    """) |> DataFrame
    DuckDB.DBInterface.close!(con)

    arrow_path = tempname() * ".arrow"
    arrow_read_ms = 0.0; arrow_bytes = 0
    try
        Arrow.write(arrow_path, df; compress = :zstd)
        arrow_bytes = filesize(arrow_path)
        t1 = time_ns()
        _ = DataFrame(Arrow.Table(arrow_path))
        arrow_read_ms = round((time_ns() - t1) / 1e6; digits = 1)
    finally
        rm(arrow_path; force = true)
    end
    gz_bytes = filesize(gz_path)

    series_map = build_series_dict(df)
    nifty = get(series_map, "^NSEI", nothing)
    nifty === nothing && error("^NSEI missing")
    breadth_map = Dict{Date, Float64}(Date(r.Date) => Float64(r.pct_gt_50dma) for r in eachrow(breadth_df))

    n_tr = compute_true_range(nifty)
    nifty_ext = Dict{Date, Float64}(); nifty_gap = Dict{Date, Float64}(); regime_by_date = Dict{Date, String}()
    for j in 50:length(nifty.close)
        d = nifty.dates[j]; s50 = sma_end(nifty.close, j, 50)
        s50_prev = j >= 60 ? sma_end(nifty.close, j - 10, 50) : s50
        atr = sma_end(n_tr, j, 14)
        (!isnan(s50) && !isnan(atr) && atr > 0) && (nifty_ext[d] = (nifty.close[j] - s50) / atr)
        (j >= 2 && nifty.close[j - 1] > 0) && (nifty_gap[d] = nifty.open[j] / nifty.close[j - 1] - 1.0)
        br = get(breadth_map, d, 50.0)
        regime_by_date[d] = (nifty.close[j] > s50 && !isnan(s50_prev) && s50 > s50_prev && br > 55.0) ? "Aggressive" :
                            (nifty.close[j] < s50 || br < 40.0) ? "Defensive" : "Selective"
    end

    ind_map, srs_map, n500_set = load_meta_maps(uni_path, joinpath(REPO_ROOT, "config", "nifty500.csv"))
    cfg_jeff = load_cfg(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    cfg_leg = load_cfg(joinpath(REPO_ROOT, "config", "tracker.json"))

    all_eq = sort([s for s in keys(series_map) if !startswith(s, "^") && !(get(srs_map, uppercase(replace(s, r"\.(NS|BO)$" => "")), "EQ") in T2T_SERIES)])
    n500_eq = [s for s in all_eq if uppercase(replace(s, r"\.(NS|BO)$" => "")) in n500_set]
    println("Loaded $(nrow(df)) rows | All-India non-T2T: $(length(all_eq)) | Nifty 500: $(length(n500_eq)) | DuckDB: $(duck_ms) ms | Arrow-Zstd: $(arrow_read_ms) ms")

    # 1. Nifty 500 vs Full All-India side-by-side (1/2/3-exit under -1.0R and -0.67R)
    cmp_rows = []
    ai_1_067 = BTTrade[]; ai_3_067 = BTTrade[]; ai_1_10 = BTTrade[]
    for (univ_name, syms) in (("Nifty 500", n500_eq), ("All-India", all_eq))
        for (ex_lbl, ex_m, stop_r) in (
            ("1-exit (10-DMA)", :one_exit, -1.0),
            ("2-exit (50%+trail)", :two_exit, -1.0),
            ("3-exit (1/3 ladder)", :three_exit, -1.0),
            ("1-exit (10-DMA)", :one_exit, -0.67),
            ("2-exit (50%+trail)", :two_exit, -0.67),
            ("3-exit (1/3 ladder)", :three_exit, -0.67),
        )
            ts = run_batch(syms, series_map, ind_map, nifty_ext, nifty_gap, regime_by_date, cfg_jeff;
                exit_mode = ex_m, rvol_lookback = 50, use_rvol_gate = true, use_chase_gate = true, stop_loss_r_model = stop_r)
            stop_tag = stop_r == -1.0 ? "-1.0R" : "-0.67R"
            push!(cmp_rows, summarize("universe_cmp", "$(univ_name) | Jeff ($(stop_tag))", ex_lbl, ts))
            if univ_name == "All-India" && ex_m == :one_exit && stop_r == -0.67
                ai_1_067 = ts
            elseif univ_name == "All-India" && ex_m == :three_exit && stop_r == -0.67
                ai_3_067 = ts
            elseif univ_name == "All-India" && ex_m == :one_exit && stop_r == -1.0
                ai_1_10 = ts
            end
        end
        # Legacy tracker.json baseline
        for (ex_lbl, ex_m) in (("1-exit (10-DMA)", :one_exit), ("3-exit (1/3 ladder)", :three_exit))
            ts_leg = run_batch(syms, series_map, ind_map, nifty_ext, nifty_gap, regime_by_date, cfg_leg;
                excl_hp = false, exit_mode = ex_m, rvol_lookback = 20, use_rvol_gate = true, use_chase_gate = false, stop_loss_r_model = -1.0)
            push!(cmp_rows, summarize("universe_cmp", "$(univ_name) | Legacy (-1.0R)", ex_lbl, ts_leg))
        end
    end

    # 2. RVOL threshold sweep (off | 1.0x | 1.25x | 1.5x | 2.0x) on All-India 1-exit & 3-exit (-0.67R)
    rvol_rows = []
    for (ex_lbl, ex_m) in (("1-exit (-0.67R)", :one_exit), ("3-exit (-0.67R)", :three_exit))
        for (rv_lbl, use_rv, rv_val) in (
            ("off", false, nothing),
            ("1.0x", true, 1.0),
            ("1.25x", true, 1.25),
            ("1.5x (active)", true, 1.5),
            ("2.0x", true, 2.0),
        )
            ts = run_batch(all_eq, series_map, ind_map, nifty_ext, nifty_gap, regime_by_date, cfg_jeff;
                exit_mode = ex_m, rvol_lookback = 50, use_rvol_gate = use_rv, min_rvol_override = rv_val,
                use_chase_gate = true, stop_loss_r_model = -0.67)
            push!(rvol_rows, summarize("rvol_sweep", "All-India | RVOL=$(rv_lbl)", ex_lbl, ts))
        end
    end

    # 3. Market Regime Breakdown on All-India
    regime_rows = []
    for (tag, ts) in (("All-India 1-exit (-1.0R)", ai_1_10), ("All-India 1-exit (-0.67R)", ai_1_067), ("All-India 3-exit (-0.67R)", ai_3_067))
        for reg in ("Aggressive", "Selective", "Defensive")
            push!(regime_rows, summarize("regime", "$(tag) | $(reg)", reg, filter(t -> t.entry_regime == reg, ts)))
        end
    end

    # 4. Capital thresholds for 3-exit DP cost (3 * 15.34 = 46.02)
    dp3 = 3.0 * Float64(cfg_jeff["charges"]["dp_charge_per_sell_day_inr"])
    cap_thresholds = [(risk_pct = rp * 100.0, dp_55k = dp3 / (55_000.0 * rp) * 100.0, c10 = dp3 / (0.10 * rp), c5 = dp3 / (0.05 * rp), c2 = dp3 / (0.02 * rp))
                      for rp in (0.0025, 0.0035, 0.0050, 0.0075, 0.0100)]

    min_d = minimum(df.Date); max_d = maximum(df.Date)
    reg_days = Dict("Aggressive" => 0, "Selective" => 0, "Defensive" => 0)
    for (_, r) in regime_by_date
        reg_days[r] = get(reg_days, r, 0) + 1
    end

    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)
    csv_path = joinpath(out_dir, "duckdb_walkforward_latest.csv")
    md_path = joinpath(out_dir, "duckdb_walkforward_latest.md")

    open(csv_path, "w") do io
        println(io, "section,scenario,exit_structure,trades,win_rate_net_pct,avg_win_r,avg_loss_r,wlsr,profit_factor,max_losing_streak,avg_sell_days,gross_r,stat_drag_r,dp_drag_r,net_r,net_pnl_inr")
        for r in vcat(cmp_rows, rvol_rows, regime_rows)
            @printf(io, "%s,\"%s\",\"%s\",%d,%.2f,%.3f,%.3f,%.3f,%.3f,%d,%.2f,%.3f,%.3f,%.3f,%.3f,%.2f\n",
                r.group, r.label, r.exit_lbl, r.trades, r.wr, r.avg_win_r, r.avg_loss_r,
                isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0,
                r.max_streak, r.sell_days, r.gross_r, r.stat_r, r.dp_r, r.net_r, r.net_inr)
        end
    end

    buf = IOBuffer()
    println(buf, "# DuckDB 5-Year Walk-Forward — Nifty 500 vs Full All-India, Exit Structure & RVOL Sweep")
    println(buf)
    println(buf, "> Research output only (isolated `research/` env; `julia/Project.toml`, live Sheet formulas, and `data` branch untouched).")
    println(buf)
    println(buf, "- **Dataset:** Local 5-year split/dividend-adjusted daily archive (`$(nrow(df))` rows, **`$(min_d)`..`$(max_d)`**): **`$(length(all_eq))` All-India non-T2T NSE+BSE survivors** (incl. **`$(length(n500_eq))` Nifty 500**) + `^NSEI`")
    println(buf, "- **Filters:** Excludes Healthcare/Pharma/Biotech (Rule #3) + T2T/surveillance series (`BE/BZ/Z/T/XT/MT/TS/ST/SM`) where `series` flags exist; dynamic `>= ₹15 Cr` 20D turnover gate at entry.")
    println(buf, "- **Engine:** `DuckDB.jl` (`$(duck_ms) ms` gzip-CSV SQL, `$(round(gz_bytes/1048576; digits=2)) MB`) | `Arrow.jl` Zstd read: `$(arrow_read_ms) ms` (`$(round(arrow_bytes/1048576; digits=2)) MB`)")
    println(buf, "- **Costs:** Exact Zerodha Cash CNC statutory (`0` brokerage, `0.1%` STT buy/sell, exch/SEBI/stamp/GST) + **`₹15.34` CDSL DP per distinct sell day** (`₹55K`, `0.35%` risk → `1R = ₹192.50`).")
    println(buf)
    println(buf, "## 1. Nifty 500 vs Full All-India — 1-Exit vs 2-Exit vs 3-Exit (`-1.0R` & `-0.67R`)")
    println(buf)
    println(buf, "| Universe / Config | Exit Structure | Trades | Sell D/Tr | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Net P&L (₹) |")
    println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in cmp_rows
        @printf(buf, "| %s | %s | %d | %.2f | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | %.2f | %.2f | ₹%.0f |\n",
            r.label, r.exit_lbl, r.trades, r.sell_days, r.wr, r.gross_r, r.stat_r, r.dp_r, r.net_r,
            isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0, r.net_inr)
    end
    println(buf)
    println(buf, "## 2. RVOL Threshold Sweep on Full All-India (50D Lookback, `-0.67R` 3-Stop)")
    println(buf)
    println(buf, "| RVOL Cutoff | Exit | Trades | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |")
    println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rvol_rows
        @printf(buf, "| %s | %s | %d | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | %.2f | %.2f | %d | ₹%.0f |\n",
            r.label, r.exit_lbl, r.trades, r.wr, r.gross_r, r.stat_r, r.dp_r, r.net_r,
            isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0, r.max_streak, r.net_inr)
    end
    println(buf)
    println(buf, "## 3. Market Regime Breakdown — Full All-India (`Aggressive` `$(reg_days["Aggressive"])`d · `Selective` `$(reg_days["Selective"])`d · `Defensive` `$(reg_days["Defensive"])`d)")
    println(buf)
    println(buf, "| Setup \\| Regime | Trades | Win% | Gross R | Stat | DP | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |")
    println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in regime_rows
        @printf(buf, "| %s | %d | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | %.2f | %.2f | %d | ₹%.0f |\n",
            r.label, r.trades, r.wr, r.gross_r, r.stat_r, r.dp_r, r.net_r,
            isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0, r.max_streak, r.net_inr)
    end
    println(buf)
    println(buf, "## 4. Minimum Capital Thresholds for 3-Exit Ladder (`3 × ₹15.34 = ₹46.02` DP)")
    println(buf)
    println(buf, "| Risk / Trade | DP on ₹55K (% of 1R) | DP ≤ 10% of 1R | DP ≤ 5% of 1R | DP ≤ 2% of 1R |")
    println(buf, "|---:|---:|---:|---:|---:|")
    for t in cap_thresholds
        @printf(buf, "| %.2f%% | **%.1f%% of 1R** | ₹%.0f | ₹%.0f | ₹%.0f |\n", t.risk_pct, t.dp_55k, t.c10, t.c5, t.c2)
    end
    println(buf)
    println(buf, "## Biases, Proxies & Limitations")
    println(buf, "- **Survivorship bias:** Uses current `india_universe.csv` / `nifty500.csv` active listings retrospectively; delisted names are missing, biasing absolute returns slightly upward.")
    println(buf, "- **Daily-bar vs M30 ORH proxy:** End-of-day closes approximate intraday `09:45 IST` M30 ORH entries and cannot capture real bid-ask spread, circuit locks, or A-rated Focus chart discretion.")
    println(buf, "- **Liquidity & slippage on mid/small-caps:** Expanding beyond Nifty 500 adds higher-ADR names with wider intraday spreads; real Kite fills on `₹15–₹50 Cr` turnover stocks typically carry `0.1–0.3%` extra slippage not modeled here.")
    println(buf, "- **Privacy:** Raw 5-year bars remain strictly local/gitignored. Zero private `Trade Journal`, live P&L, or secrets touched.")
    write(md_path, String(take!(buf)))
    println("Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
