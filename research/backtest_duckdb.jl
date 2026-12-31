#!/usr/bin/env julia
"""
Jeff-Aligned Multi-Year Walk-Forward Backtest, DP-Charge & Exit-Structure Ablation,
and Market-Regime Breakdown via DuckDB.jl (+ Arrow.jl Zstd benchmark).

Compares across 1-exit (10-DMA trail), 2-exit (50% @ +2R/T+3 + trail), and
3-exit (Jeff's 1/3 + 1/3 + 1/3 ladder), separating:
  - Gross R (before costs)
  - Statutory Cost Drag R (Zerodha CNC STT/exchange/SEBI/stamp/GST)
  - CDSL DP Drag R (₹15.34 per DISTINCT sell day!)
  - Net R (after all real friction)

Also breaks down results by Market Regime (`Aggressive` / `Selective` / `Defensive`)
using Nifty 50-DMA slope + DuckDB SQL breadth (`% > 50-DMA`), reports the exact
minimum capital / risk-% threshold for 3-exit viability, and highlights the
`2025-09-30..2026-12-30` sub-window alongside the full multi-year window.

Strictly isolated in `research/` — never modifies `julia/Project.toml` or `data` branch.
Usage:
  julia --project=research -t auto research/backtest_duckdb.jl <eod_bars.csv.gz> [india_universe.csv]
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

function load_industry_map(uni_path::String, n500_path::String)::Dict{String, String}
    out = Dict{String, String}()
    for p in (n500_path, uni_path)
        isfile(p) || continue
        lines = readlines(p)
        length(lines) <= 1 && continue
        hdr = [uppercase(strip(replace(x, '"' => ""))) for x in split(lines[1], ',')]
        si = something(findfirst(==("SYMBOL"), hdr), 1)
        ii = findfirst(x -> x in ("INDUSTRY", "SECTOR"), hdr)
        ii === nothing && continue
        for l in @view lines[2:end]
            isempty(strip(l)) && continue
            parts = split(l, ',')
            length(parts) >= max(si, ii) || continue
            sym = uppercase(replace(strip(replace(parts[si], '"' => "")), r"\.(NS|BO)$" => ""))
            ind = strip(replace(parts[ii], '"' => ""))
            if !isempty(sym) && !isempty(ind) && lowercase(ind) != "unclassified"
                out[sym] = ind
            end
        end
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

"""
Simulate a single symbol under 1-exit, 2-exit, or 3-exit staggered partial profit/trim rules.
Each DISTINCT exit date records one ₹15.34 CDSL DP charge.
"""
function simulate_series(
    sym::String,
    sd::SeriesData,
    nifty_ext::Dict{Date, Float64},
    nifty_gap::Dict{Date, Float64},
    regime_by_date::Dict{Date, String},
    cfg;
    exit_mode::Symbol = :three_exit,  # :one_exit | :two_exit | :three_exit
    rvol_lookback::Int = 50,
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
    min_rvol = Float64(rules["min_rvol"])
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

    in_pos = false
    ei = 0
    edate = sd.dates[1]
    eregime = "Selective"
    epx = 0.0
    orig_stop = 0.0
    cur_stop = 0.0
    orig_qty = 0
    rem_qty = 0
    t1_done = false
    t2_done = false
    realized_gross = 0.0
    realized_stat = 0.0
    sell_dates = Set{Date}()

    record_sell!(day::Date, sqty::Int, px::Float64) = begin
        sqty <= 0 && return
        bv = epx * sqty
        sv = px * sqty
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

            # 1. Stop check (hard LoD stop before first trim; BE stop after first trim)
            if sd.low[i] <= cur_stop
                fill_px = if !t1_done
                    epx + stop_loss_r_model * risk_sh
                else
                    cur_stop
                end
                record_sell!(d, rem_qty, fill_px)
            else
                hi_r = (sd.high[i] - epx) / risk_sh
                cl_r = (sd.close[i] - epx) / risk_sh
                ext_now = (!isnan(sma50_now) && !isnan(atr_now) && atr_now > 0) ? (sd.close[i] - sma50_now) / atr_now : 0.0

                if exit_mode == :one_exit
                    # 1-exit: all-out on 10-DMA closing breach (or 45-day max hold)
                    if held >= 1 && !isnan(sma10) && sd.close[i] < sma10
                        record_sell!(d, rem_qty, sd.close[i])
                    elseif held >= 45
                        record_sell!(d, rem_qty, sd.close[i])
                    end
                elseif exit_mode == :two_exit
                    # 2-exit: 50% at +2R (or T+3 weak/flat trim), 50% on 10-DMA closing breach
                    if !t1_done && rem_qty >= 2
                        if hi_r >= 2.0
                            record_sell!(d, div(orig_qty, 2), epx + 2.0 * risk_sh)
                            t1_done = true
                            cur_stop = max(cur_stop, epx)
                        elseif held == stall_days && cl_r < stall_r
                            record_sell!(d, div(orig_qty, 2), sd.close[i])
                            t1_done = true
                            cur_stop = max(cur_stop, epx)
                        end
                    end
                    if rem_qty > 0 && held >= 1 && !isnan(sma10) && sd.close[i] < sma10
                        record_sell!(d, rem_qty, sd.close[i])
                    elseif rem_qty > 0 && held >= 45
                        record_sell!(d, rem_qty, sd.close[i])
                    end
                else
                    # 3-exit: Jeff's standard 1/3 + 1/3 + 1/3 ladder
                    if !t1_done && rem_qty >= 3
                        if hi_r >= 2.0
                            record_sell!(d, max(1, div(orig_qty, 3)), epx + 2.0 * risk_sh)
                            t1_done = true
                            cur_stop = max(cur_stop, epx)
                        elseif held == stall_days && cl_r < stall_r
                            record_sell!(d, max(1, div(orig_qty, 3)), sd.close[i])
                            t1_done = true
                            cur_stop = max(cur_stop, epx)
                        end
                    end
                    if t1_done && !t2_done && rem_qty >= 2
                        if hi_r >= 4.0 || ext_now >= 8.0
                            t2_px = hi_r >= 4.0 ? (epx + 4.0 * risk_sh) : sd.close[i]
                            record_sell!(d, max(1, div(orig_qty, 3)), t2_px)
                            t2_done = true
                            cur_stop = max(cur_stop, epx + 1.0 * risk_sh)
                        end
                    end
                    if rem_qty > 0 && held >= 1 && !isnan(sma10) && sd.close[i] < sma10
                        record_sell!(d, rem_qty, sd.close[i])
                    elseif rem_qty > 0 && held >= 45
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
            dsp = days_since_pivot_at(sd, i; breakout_window = 20, lookback = 10)
            dsp > 0 && continue
        end

        ne = get(nifty_ext, d, NaN)
        (!isnan(ne) && ne > nifty_ext_cap) && continue
        ng = get(nifty_gap, d, NaN)
        (!isnan(ng) && ng > gap_caution) && continue

        ep = sd.close[i]
        sp = ep - lod_cap * atr
        (sp > 0.0 && ep > sp) || continue
        q = max(0, min(floor(Int, risk_inr_cfg / (ep - sp)), floor(Int, max_pos_inr / ep)))
        q >= 1 || continue

        in_pos = true
        ei = i
        edate = d
        eregime = get(regime_by_date, d, "Selective")
        epx = ep
        orig_stop = sp
        cur_stop = sp
        orig_qty = q
        rem_qty = q
        t1_done = false
        t2_done = false
        realized_gross = 0.0
        realized_stat = 0.0
        empty!(sell_dates)
    end
    return trades
end

function summarize(label::String, exit_lbl::String, trades::Vector{BTTrade})
    n = length(trades)
    if n == 0
        return (label = label, exit_lbl = exit_lbl, trades = 0, wr_net = 0.0, avg_win_r = 0.0, avg_loss_r = 0.0,
                wlsr = 0.0, pf = 0.0, max_streak = 0, avg_sell_days = 0.0,
                gross_r = 0.0, stat_r = 0.0, dp_r = 0.0, net_r = 0.0, net_inr = 0.0)
    end
    ord = sort(trades; by = t -> (t.exit_date, t.symbol))
    wins = filter(t -> t.net_pnl > 0.0, ord)
    losses = filter(t -> t.net_pnl <= 0.0, ord)
    wr = length(wins) / n * 100.0
    avg_win_r = isempty(wins) ? 0.0 : mean(t.net_r for t in wins)
    avg_loss_r = isempty(losses) ? 0.0 : mean(t.net_r for t in losses)
    wlsr = avg_loss_r < 0.0 ? avg_win_r / abs(avg_loss_r) : Inf
    gw = sum(t.net_pnl for t in wins; init = 0.0)
    gl = sum(t.net_pnl for t in losses; init = 0.0)
    pf = gl < 0.0 ? gw / abs(gl) : Inf
    max_st = 0; cur_st = 0
    for t in ord
        if t.net_pnl <= 0.0
            cur_st += 1; max_st = max(max_st, cur_st)
        else
            cur_st = 0
        end
    end
    return (
        label = label, exit_lbl = exit_lbl, trades = n, wr_net = wr,
        avg_win_r = avg_win_r, avg_loss_r = avg_loss_r, wlsr = wlsr, pf = pf,
        max_streak = max_st, avg_sell_days = mean(t.sell_days for t in ord),
        gross_r = mean(t.gross_r for t in ord), stat_r = mean(t.stat_r for t in ord),
        dp_r = mean(t.dp_r for t in ord), net_r = mean(t.net_r for t in ord),
        net_inr = sum(t.net_pnl for t in ord),
    )
end

function build_series_dict(df::DataFrame)::Dict{String, SeriesData}
    out = Dict{String, SeriesData}()
    for g in groupby(df, :Symbol)
        sym = String(g.Symbol[1])
        d = Date.(g.Date)
        o = Float64.(g.Open); h = Float64.(g.High); l = Float64.(g.Low); c = Float64.(g.Close); v = Float64.(g.Volume)
        keep = [isfinite(o[i]) && isfinite(h[i]) && isfinite(l[i]) && isfinite(c[i]) && c[i] > 0 for i in eachindex(c)]
        out[sym] = SeriesData(d[keep], o[keep], h[keep], l[keep], c[keep], v[keep])
    end
    return out
end

function main(args::Vector{String})
    gz_path = length(args) >= 1 ? args[1] : joinpath(REPO_ROOT, "julia", "out", "eod_bars.csv.gz")
    uni_path = length(args) >= 2 ? args[2] : joinpath(REPO_ROOT, "config", "india_universe.csv")
    isfile(gz_path) || error("Missing input bars file: $(gz_path)")

    # 1. DuckDB SQL load + SQL-computed daily breadth (% > 50-DMA) + Arrow Zstd benchmark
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
                   AVG(CAST(Close AS DOUBLE)) OVER (
                       PARTITION BY Symbol ORDER BY CAST(Date AS DATE)
                       ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
                   ) AS sma50,
                   COUNT(*) OVER (
                       PARTITION BY Symbol ORDER BY CAST(Date AS DATE)
                       ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
                   ) AS cnt50
            FROM read_csv_auto('$(gz_path)')
            WHERE Symbol NOT LIKE '^%'
        )
        SELECT Date,
               100.0 * AVG(CASE WHEN Close > sma50 THEN 1.0 ELSE 0.0 END) AS pct_gt_50dma,
               COUNT(*) AS stocks
        FROM ma
        WHERE cnt50 = 50
        GROUP BY Date
        ORDER BY Date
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

    println("Loaded $(nrow(df)) rows / $(length(unique(df.Symbol))) syms | DuckDB gzip-CSV: $(duck_ms) ms ($(round(gz_bytes/1048576; digits=2)) MB) | Arrow-Zstd read: $(arrow_read_ms) ms ($(round(arrow_bytes/1048576; digits=2)) MB)")

    series_map = build_series_dict(df)
    nifty = get(series_map, "^NSEI", nothing)
    nifty === nothing && error("^NSEI benchmark missing")

    breadth_map = Dict{Date, Float64}(Date(r.Date) => Float64(r.pct_gt_50dma) for r in eachrow(breadth_df))

    n_tr = compute_true_range(nifty)
    nifty_ext = Dict{Date, Float64}()
    nifty_gap = Dict{Date, Float64}()
    regime_by_date = Dict{Date, String}()
    for j in 50:length(nifty.close)
        d = nifty.dates[j]
        s50 = sma_end(nifty.close, j, 50)
        s50_prev = j >= 60 ? sma_end(nifty.close, j - 10, 50) : s50
        atr = sma_end(n_tr, j, 14)
        (!isnan(s50) && !isnan(atr) && atr > 0) && (nifty_ext[d] = (nifty.close[j] - s50) / atr)
        (j >= 2 && nifty.close[j - 1] > 0) && (nifty_gap[d] = nifty.open[j] / nifty.close[j - 1] - 1.0)
        br = get(breadth_map, d, 50.0)
        slope_up = !isnan(s50_prev) && s50 > s50_prev
        regime_by_date[d] = if nifty.close[j] > s50 && slope_up && br > 55.0
            "Aggressive"
        elseif nifty.close[j] < s50 || br < 40.0
            "Defensive"
        else
            "Selective"
        end
    end

    ind_map = load_industry_map(uni_path, joinpath(REPO_ROOT, "config", "nifty500.csv"))
    cfg_jeff = load_cfg(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    cfg_leg = load_cfg(joinpath(REPO_ROOT, "config", "tracker.json"))
    eq_syms = sort([s for s in keys(series_map) if !startswith(s, "^")])
    min_d = minimum(df.Date); max_d = maximum(df.Date)
    sub_start = Date(2025, 9, 30)

    # 2. DP-charge & exit-structure ablation (Gross R vs Stat Drag R vs DP Drag R vs Net R)
    ablation_specs = [
        ("Jeff Original (50D, -1.0R stop)", "1-exit (10-DMA trail)", cfg_jeff, :one_exit, 50, true, true, true, -1.0),
        ("Jeff Original (50D, -1.0R stop)", "2-exit (50% @ +2R/T+3 + trail)", cfg_jeff, :two_exit, 50, true, true, true, -1.0),
        ("Jeff Original (50D, -1.0R stop)", "3-exit (1/3+1/3+1/3 ladder)", cfg_jeff, :three_exit, 50, true, true, true, -1.0),
        ("Jeff Original (50D, 3-stop -0.67R)", "3-exit (1/3+1/3+1/3 ladder)", cfg_jeff, :three_exit, 50, true, true, true, -0.67),
        ("Jeff Original (no RVOL, -0.67R)", "1-exit (10-DMA trail)", cfg_jeff, :one_exit, 50, false, true, true, -0.67),
        ("Jeff Original (no RVOL, -0.67R)", "2-exit (50% @ +2R/T+3 + trail)", cfg_jeff, :two_exit, 50, false, true, true, -0.67),
        ("Jeff Original (no RVOL, -0.67R)", "3-exit (1/3+1/3+1/3 ladder)", cfg_jeff, :three_exit, 50, false, true, true, -0.67),
        ("Jeff Original (no CHASE, -0.67R)", "3-exit (1/3+1/3+1/3 ladder)", cfg_jeff, :three_exit, 50, true, false, true, -0.67),
        ("Legacy tracker.json (20D, -1.0R)", "1-exit (10-DMA trail)", cfg_leg, :one_exit, 20, true, false, false, -1.0),
        ("Legacy tracker.json (20D, -1.0R)", "3-exit (1/3+1/3+1/3 ladder)", cfg_leg, :three_exit, 20, true, false, false, -1.0),
    ]

    full_results = []
    sub_results = []
    jeff3_trades = BTTrade[]
    jeff1_trades = BTTrade[]
    for (lbl, ex_lbl, cfg, ex_mode, rv_lb, use_rv, use_chase, excl_hp, stop_r) in ablation_specs
        ts = BTTrade[]
        for sym in eq_syms
            ind = get(ind_map, uppercase(replace(sym, r"\.(NS|BO)$" => "")), "")
            excl_hp && is_health_excluded(sym, ind) && continue
            append!(ts, simulate_series(sym, series_map[sym], nifty_ext, nifty_gap, regime_by_date, cfg;
                exit_mode = ex_mode, rvol_lookback = rv_lb, use_rvol_gate = use_rv,
                use_chase_gate = use_chase, stop_loss_r_model = stop_r))
        end
        push!(full_results, summarize(lbl, ex_lbl, ts))
        ts_sub = filter(t -> t.entry_date >= sub_start, ts)
        push!(sub_results, summarize(lbl, ex_lbl, ts_sub))
        if lbl == "Jeff Original (50D, 3-stop -0.67R)" && ex_mode == :three_exit
            jeff3_trades = ts
        elseif lbl == "Jeff Original (50D, -1.0R stop)" && ex_mode == :one_exit
            jeff1_trades = ts
        end
    end

    # 3. Market Regime Breakdown on Jeff Original (3-exit -0.67R vs 1-exit -1.0R)
    regime_rows = []
    for (tag, ts) in (("Jeff 3-exit (-0.67R)", jeff3_trades), ("Jeff 1-exit (-1.0R)", jeff1_trades))
        for reg in ("Aggressive", "Selective", "Defensive")
            push!(regime_rows, summarize("$(tag) | $(reg)", reg, filter(t -> t.entry_regime == reg, ts)))
        end
    end

    # Count regime days post-warmup
    reg_days = Dict("Aggressive" => 0, "Selective" => 0, "Defensive" => 0)
    for (d, r) in regime_by_date
        reg_days[r] = get(reg_days, r, 0) + 1
    end

    # 4. Closed-form minimum capital where 3-exit DP cost (3 * ₹15.34 = ₹46.02) <= target % of 1R
    dp3 = 3.0 * Float64(cfg_jeff["charges"]["dp_charge_per_sell_day_inr"])
    cap_thresholds = []
    for r_pct in (0.0025, 0.0035, 0.0050, 0.0075, 0.0100)
        push!(cap_thresholds, (
            risk_pct = r_pct * 100.0,
            dp_at_55k_r = dp3 / (55_000.0 * r_pct) * 100.0,
            cap_10pct = dp3 / (0.10 * r_pct),
            cap_5pct = dp3 / (0.05 * r_pct),
            cap_2pct = dp3 / (0.02 * r_pct),
        ))
    end

    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)
    csv_path = joinpath(out_dir, "duckdb_walkforward_latest.csv")
    md_path = joinpath(out_dir, "duckdb_walkforward_latest.md")

    open(csv_path, "w") do io
        println(io, "window,scenario,exit_structure,trades,win_rate_net_pct,avg_win_r,avg_loss_r,wlsr,profit_factor,max_losing_streak,avg_sell_days,gross_r,stat_drag_r,dp_drag_r,net_r,net_pnl_inr")
        for (win_lbl, res_vec) in (("full_5y", full_results), ("sub_2025_09_to_2026_12", sub_results))
            for r in res_vec
                @printf(io, "%s,\"%s\",\"%s\",%d,%.2f,%.3f,%.3f,%.3f,%.3f,%d,%.2f,%.3f,%.3f,%.3f,%.3f,%.2f\n",
                    win_lbl, r.label, r.exit_lbl, r.trades, r.wr_net, r.avg_win_r, r.avg_loss_r,
                    isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0,
                    r.max_streak, r.avg_sell_days, r.gross_r, r.stat_r, r.dp_r, r.net_r, r.net_inr)
            end
        end
    end

    buf = IOBuffer()
    println(buf, "# DuckDB Multi-Year Walk-Forward Backtest — DP Charges, Exit Structure & Regime Analysis")
    println(buf)
    println(buf, "> Research output only (isolated `research/` env — zero impact on `julia/Project.toml`, `data` branch, or live thresholds).")
    println(buf)
    println(buf, "- **Dataset:** Local 5-year daily NSE archive (`$(nrow(df))` rows, `$(length(eq_syms))` equities + `^NSEI`, **`$(min_d)` .. `$(max_d)`**, split/dividend adjusted)")
    println(buf, "- **Survivorship bias note:** Uses current `config/nifty500.csv` membership retrospectively; delisted/removed constituents are absent, so long-run absolute returns are biased slightly upward.")
    println(buf, "- **Engine & I/O:** `DuckDB.jl` (`$(duck_ms) ms` direct gzip-CSV SQL load, `$(round(gz_bytes/1048576; digits=2)) MB`) | **`Arrow.jl` Zstd read:** `$(arrow_read_ms) ms` (`$(round(arrow_bytes/1048576; digits=2)) MB`)")
    println(buf, "- **Costs:** Exact Zerodha Cash CNC statutory charges (`0` brokerage, `0.1%` STT buy/sell, `0.00297%` exchange, `0.0001%` SEBI, `0.015%` stamp buy, `18%` GST) + **`₹15.34` CDSL DP charge per distinct sell day** (`₹55,000` capital, `0.35%` risk → `1R = ₹192.50`).")
    println(buf)
    println(buf, "## 1. Full Multi-Year Exit-Structure & DP-Charge Ablation (`$(min_d)`..`$(max_d)`, post-220-bar warmup)")
    println(buf)
    println(buf, "| Scenario | Exit Structure | Trades | Sell Days/Tr | Win% | Gross R | Stat Drag | DP Drag | **Net R** | Avg Win / Loss | WLSR | PF | Net P&L (₹) |")
    println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|")
    for r in full_results
        wlsr_s = isfinite(r.wlsr) ? @sprintf("%.2f", r.wlsr) : "∞"
        pf_s = isfinite(r.pf) ? @sprintf("%.2f", r.pf) : "∞"
        @printf(buf, "| %s | %s | %d | %.2f | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | +%.2fR / %.2fR | %s | %s | ₹%.0f |\n",
            r.label, r.exit_lbl, r.trades, r.avg_sell_days, r.wr_net, r.gross_r, r.stat_r, r.dp_r, r.net_r,
            r.avg_win_r, r.avg_loss_r, wlsr_s, pf_s, r.net_inr)
    end
    println(buf)
    println(buf, "## 2. Recent Sub-Window Check (`2025-09-30` .. `$(max_d)`)")
    println(buf)
    println(buf, "| Scenario | Exit Structure | Trades | Win% | Gross R | Stat Drag | DP Drag | **Net R** | WLSR | PF | Net P&L (₹) |")
    println(buf, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in sub_results
        wlsr_s = isfinite(r.wlsr) ? @sprintf("%.2f", r.wlsr) : "∞"
        pf_s = isfinite(r.pf) ? @sprintf("%.2f", r.pf) : "∞"
        @printf(buf, "| %s | %s | %d | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | %s | %s | ₹%.0f |\n",
            r.label, r.exit_lbl, r.trades, r.wr_net, r.gross_r, r.stat_r, r.dp_r, r.net_r, wlsr_s, pf_s, r.net_inr)
    end
    println(buf)
    println(buf, "## 3. Market Regime Breakdown (Nifty 50-DMA Slope + DuckDB SQL Breadth `%>50-DMA`)")
    println(buf)
    println(buf, "- Trading-day regime distribution (`$(sum(values(reg_days)))` post-50D days): **Aggressive** `$(reg_days["Aggressive"])`d | **Selective** `$(reg_days["Selective"])`d | **Defensive** `$(reg_days["Defensive"])`d")
    println(buf)
    println(buf, "| Setup \\| Entry Regime | Trades | Win% | Gross R | Stat Drag | DP Drag | **Net R** | WLSR | PF | Max Streak | Net P&L (₹) |")
    println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in regime_rows
        wlsr_s = isfinite(r.wlsr) ? @sprintf("%.2f", r.wlsr) : "∞"
        pf_s = isfinite(r.pf) ? @sprintf("%.2f", r.pf) : "∞"
        @printf(buf, "| %s | %d | %.1f%% | %+.3fR | -%.3fR | -%.3fR | **%+.3fR** | %s | %s | %d | ₹%.0f |\n",
            r.label, r.trades, r.wr_net, r.gross_r, r.stat_r, r.dp_r, r.net_r, wlsr_s, pf_s, r.max_streak, r.net_inr)
    end
    println(buf)
    println(buf, "## 4. Minimum Capital Thresholds for 3-Exit Ladder (`3 × ₹15.34 = ₹46.02` DP Cost)")
    println(buf)
    println(buf, "| Risk / Trade | DP Cost on ₹55K (% of 1R) | Min Capital (DP ≤ 10% of 1R) | Min Capital (DP ≤ 5% of 1R) | Min Capital (DP ≤ 2% of 1R) |")
    println(buf, "|---:|---:|---:|---:|---:|")
    for t in cap_thresholds
        @printf(buf, "| %.2f%% | **%.1f%% of 1R** | ₹%.0f | ₹%.0f | ₹%.0f |\n",
            t.risk_pct, t.dp_at_55k_r, t.cap_10pct, t.cap_5pct, t.cap_2pct)
    end
    println(buf)
    println(buf, "## Notes & Privacy")
    println(buf, "- Raw 5-year bar cache stays strictly local/gitignored (not pushed to `data` branch). Private `Trade Journal`, live P&L, and credentials are never read or written.")
    println(buf, "- Daily bars approximate `09:45 IST` M30 ORH entries with end-of-day closes and do not capture intraday VCP/linear A-rated Focus discretion.")
    write(md_path, String(take!(buf)))
    println("Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
