#!/usr/bin/env julia
"""
Real Jeff-Aligned Walk-Forward Backtest via DuckDB.jl (+ Arrow.jl Zstd benchmark).

Reads compressed `eod_bars.csv.gz` from the public `data` branch directly through DuckDB SQL,
benchmarks gzip-CSV vs Arrow-Zstd columnar load times, and compares:
  (a) `config/jeff_original_guide.json` (6.0x Nifty pause, 4.0x stock ext, 50D RVOL,
      Healthcare/Pharma excluded, <=60% ATR LoD cap, JS-CHASE-01 never-chase)
  (b) Legacy `config/tracker.json` (4.0x Nifty pause, 3.5x stock ext, 20D RVOL,
      Healthcare/Pharma included, no JS-CHASE-01 gate)
  (c) Targeted ablations isolating 3-stop (-0.67R vs -1.0R), RVOL gate, and JS-CHASE-01.

Computes exact Ch. 8/9 Jeff Sun metrics net of Zerodha Cash CNC charges:
  Win Rate %, Avg Win R, Avg Loss R, WLSR, Profit Factor, Max Losing Streak,
  Net P&L (INR), and Net R-Expectancy.

Usage:
  julia --project=research -t auto research/backtest_duckdb.jl [path/to/eod_bars.csv.gz] [path/to/india_universe.csv]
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
    entry::Float64
    stop::Float64
    exit::Float64
    qty::Int
    held_days::Int
    reason::String
    net_pnl::Float64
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

function load_cfg(path::String)
    return JSON.parsefile(path)
end

function is_health_excluded(sym::String, ind::String)::Bool
    s = uppercase(replace(strip(sym), r"\.(NS|BO)$" => ""))
    il = lowercase(strip(ind))
    for tok in HEALTH_EXCL_TOKENS
        occursin(tok, il) && return true
    end
    for tok in HEALTH_SYM_TOKENS
        occursin(tok, s) && return true
    end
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
            (length(parts) >= max(si, ii)) || continue
            sym = uppercase(replace(strip(replace(parts[si], '"' => "")), r"\.(NS|BO)$" => ""))
            ind = strip(replace(parts[ii], '"' => ""))
            if !isempty(sym) && !isempty(ind) && lowercase(ind) != "unclassified"
                out[sym] = ind
            end
        end
    end
    return out
end

function cnc_charges(buy_val::Float64, sell_val::Float64, ch)::Float64
    brok = Float64(get(ch, "brokerage_cnc_inr", 0.0)) * 2.0
    stt = buy_val * Float64(ch["stt_buy_pct"]) + sell_val * Float64(ch["stt_sell_pct"])
    exch = (buy_val + sell_val) * Float64(ch["exchange_txn_pct"])
    sebi = (buy_val + sell_val) * Float64(ch["sebi_pct"])
    stamp = buy_val * Float64(ch["stamp_buy_pct"])
    gst = (brok + exch + sebi) * Float64(ch["gst_pct"])
    dp = Float64(ch["dp_charge_per_sell_day_inr"])
    return brok + stt + exch + sebi + stamp + gst + dp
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
    cfg;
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
    cap = Float64(rules["capital_inr"])
    risk_inr = cap * Float64(rules["risk_pct"]["Selective"])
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
    epx = 0.0
    spx = 0.0
    qty = 0

    @inbounds for i in min_bars_warmup:(n - 1)
        d = sd.dates[i]
        if in_pos
            held = i - ei
            risk = epx - spx
            exit_px = sd.close[i]
            r_now = (exit_px - epx) / risk
            reason = ""
            if sd.low[i] <= spx
                # Model either hard -1.0R LoD stop or Jeff's 3-stop staggered ladder (-0.67R average loss)
                exit_px = epx + stop_loss_r_model * risk
                reason = "stop"
            elseif held >= stall_days && r_now < stall_r
                reason = "stall"
            elseif held >= 20
                reason = "time"
            end
            if !isempty(reason)
                bv = epx * qty
                sv = exit_px * qty
                net = sv - bv - cnc_charges(bv, sv, ch)
                net_r = net / (risk * qty)
                push!(trades, BTTrade(sym, edate, d, epx, spx, exit_px, qty, held, reason, net, net_r))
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
            dsp > 0 && continue # JS-CHASE-01: never chase missed pivot (>0d late)
        end

        ne = get(nifty_ext, d, NaN)
        (!isnan(ne) && ne > nifty_ext_cap) && continue
        ng = get(nifty_gap, d, NaN)
        (!isnan(ng) && ng > gap_caution) && continue

        ep = sd.close[i]
        sp = ep - lod_cap * atr
        (sp > 0.0 && ep > sp) || continue
        q = max(0, min(floor(Int, risk_inr / (ep - sp)), floor(Int, max_pos_inr / ep)))
        q >= 1 || continue

        in_pos = true
        ei = i
        edate = d
        epx = ep
        spx = sp
        qty = q
    end
    return trades
end

function summarize_trades(label::String, cfg_name::String, trades::Vector{BTTrade})
    n = length(trades)
    if n == 0
        return (label = label, cfg = cfg_name, trades = 0, wins = 0, losses = 0, wr = 0.0,
                avg_win_r = 0.0, avg_loss_r = 0.0, wlsr = 0.0, pf = 0.0,
                max_streak = 0, net_inr = 0.0, exp_r = 0.0, gross_charges_note = "0 trades")
    end
    ordered = sort(trades; by = t -> (t.exit_date, t.symbol))
    wins = filter(t -> t.net_pnl > 0.0, ordered)
    losses = filter(t -> t.net_pnl <= 0.0, ordered)
    wr = length(wins) / n * 100.0
    avg_win_r = isempty(wins) ? 0.0 : mean(t.net_r for t in wins)
    avg_loss_r = isempty(losses) ? 0.0 : mean(t.net_r for t in losses)
    wlsr = avg_loss_r < 0.0 ? avg_win_r / abs(avg_loss_r) : Inf
    gw = sum(t.net_pnl for t in wins; init = 0.0)
    gl = sum(t.net_pnl for t in losses; init = 0.0)
    pf = gl < 0.0 ? gw / abs(gl) : Inf
    max_st = 0
    cur_st = 0
    for t in ordered
        if t.net_pnl <= 0.0
            cur_st += 1
            max_st = max(max_st, cur_st)
        else
            cur_st = 0
        end
    end
    net_inr = sum(t.net_pnl for t in ordered)
    exp_r = mean(t.net_r for t in ordered)
    return (label = label, cfg = cfg_name, trades = n, wins = length(wins), losses = length(losses),
            wr = wr, avg_win_r = avg_win_r, avg_loss_r = avg_loss_r, wlsr = wlsr, pf = pf,
            max_streak = max_st, net_inr = net_inr, exp_r = exp_r,
            gross_charges_note = @sprintf("Net ₹%.0f", net_inr))
end

function build_series_dict(df::DataFrame)::Dict{String, SeriesData}
    out = Dict{String, SeriesData}()
    for g in groupby(df, :Symbol)
        sym = String(g.Symbol[1])
        d = Date.(g.Date)
        o = Float64.(g.Open)
        h = Float64.(g.High)
        l = Float64.(g.Low)
        c = Float64.(g.Close)
        v = Float64.(g.Volume)
        keep = [isfinite(o[i]) && isfinite(h[i]) && isfinite(l[i]) && isfinite(c[i]) && c[i] > 0 for i in eachindex(c)]
        out[sym] = SeriesData(d[keep], o[keep], h[keep], l[keep], c[keep], v[keep])
    end
    return out
end

function main(args::Vector{String})
    gz_path = length(args) >= 1 ? args[1] : joinpath(REPO_ROOT, "julia", "out", "eod_bars.csv.gz")
    uni_path = length(args) >= 2 ? args[2] : joinpath(REPO_ROOT, "config", "india_universe.csv")
    isfile(gz_path) || error("Missing input bars file: $(gz_path)")

    # 1. Load via DuckDB SQL directly from gzip-compressed CSV + benchmark Arrow (Zstd)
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
    DuckDB.DBInterface.close!(con)

    arrow_path = tempname() * ".arrow"
    arrow_read_ms = 0.0
    arrow_bytes = 0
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

    println("Loaded $(nrow(df)) rows / $(length(unique(df.Symbol))) symbols | DuckDB gzip-CSV: $(duck_ms) ms ($(round(gz_bytes/1048576; digits=2)) MB) | Arrow-Zstd read: $(arrow_read_ms) ms ($(round(arrow_bytes/1048576; digits=2)) MB)")

    series_map = build_series_dict(df)
    nifty = get(series_map, "^NSEI", nothing)
    nifty === nothing && error("^NSEI benchmark missing in $(gz_path)")

    n_tr = compute_true_range(nifty)
    nifty_ext = Dict{Date, Float64}()
    nifty_gap = Dict{Date, Float64}()
    for j in 50:length(nifty.close)
        s50 = sma_end(nifty.close, j, 50)
        atr = sma_end(n_tr, j, 14)
        (!isnan(s50) && !isnan(atr) && atr > 0) && (nifty_ext[nifty.dates[j]] = (nifty.close[j] - s50) / atr)
        (j >= 2 && nifty.close[j - 1] > 0) && (nifty_gap[nifty.dates[j]] = nifty.open[j] / nifty.close[j - 1] - 1.0)
    end

    ind_map = load_industry_map(uni_path, joinpath(REPO_ROOT, "config", "nifty500.csv"))
    cfg_jeff = load_cfg(joinpath(REPO_ROOT, "config", "jeff_original_guide.json"))
    cfg_leg = load_cfg(joinpath(REPO_ROOT, "config", "tracker.json"))

    eq_syms = sort([s for s in keys(series_map) if !startswith(s, "^")])
    min_d = minimum(df.Date)
    max_d = maximum(df.Date)

    scenarios = [
        ("Jeff Original (50D RVOL, Ch.1-16, -1.0R stop)", "jeff_original_guide.json", cfg_jeff, 50, true, true, true, -1.0),
        ("Jeff Original (50D RVOL, 3-stop -0.67R)", "jeff_original_guide.json", cfg_jeff, 50, true, true, true, -0.67),
        ("Jeff Original (no RVOL gate, -0.67R)", "jeff_original_guide.json", cfg_jeff, 50, false, true, true, -0.67),
        ("Jeff Original (no JS-CHASE-01, -0.67R)", "jeff_original_guide.json", cfg_jeff, 50, true, false, true, -0.67),
        ("Legacy tracker.json (20D RVOL, -1.0R stop)", "tracker.json", cfg_leg, 20, true, false, false, -1.0),
        ("Legacy tracker.json (no RVOL, -1.0R stop)", "tracker.json", cfg_leg, 20, false, false, false, -1.0),
    ]

    results = []
    for (label, cfg_name, cfg, rv_lb, use_rv, use_chase, excl_hp, stop_r) in scenarios
        ts = BTTrade[]
        for sym in eq_syms
            ind = get(ind_map, uppercase(replace(sym, r"\.(NS|BO)$" => "")), "")
            excl_hp && is_health_excluded(sym, ind) && continue
            append!(ts, simulate_series(sym, series_map[sym], nifty_ext, nifty_gap, cfg;
                rvol_lookback = rv_lb, use_rvol_gate = use_rv, use_chase_gate = use_chase, stop_loss_r_model = stop_r))
        end
        push!(results, summarize_trades(label, cfg_name, ts))
    end

    out_dir = joinpath(REPO_ROOT, "docs", "backtests")
    mkpath(out_dir)
    csv_path = joinpath(out_dir, "duckdb_walkforward_latest.csv")
    md_path = joinpath(out_dir, "duckdb_walkforward_latest.md")

    open(csv_path, "w") do io
        println(io, "scenario,config,trades,wins,losses,win_rate_pct,avg_win_r,avg_loss_r,wlsr,profit_factor,max_losing_streak,net_pnl_inr,expectancy_r")
        for r in results
            @printf(io, "\"%s\",%s,%d,%d,%d,%.2f,%.3f,%.3f,%.3f,%.3f,%d,%.2f,%.3f\n",
                r.label, r.cfg, r.trades, r.wins, r.losses, r.wr, r.avg_win_r, r.avg_loss_r,
                isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0, r.max_streak, r.net_inr, r.exp_r)
        end
    end

    buf = IOBuffer()
    println(buf, "# DuckDB Walk-Forward Backtest — Jeff Sun Original vs Legacy Baseline")
    println(buf)
    println(buf, "> Research output only (isolated `research/` environment — zero impact on `julia/Project.toml` or live thresholds).")
    println(buf)
    println(buf, "- **Data source:** `data` branch `eod_bars.csv.gz` (`$(nrow(df))` rows, `$(length(eq_syms))` equities + `^NSEI`, **`$(min_d)` .. `$(max_d)`**)")
    println(buf, "- **Warmup:** 220 trading bars (200-DMA + 20-bar rising 200-DMA slope), leaving ~85–90 out-of-sample walk-forward sessions in this 15-month cache window.")
    println(buf, "- **Engine:** `DuckDB.jl` (`$(duck_ms) ms` direct gzip-CSV SQL load, `$(round(gz_bytes/1048576; digits=2)) MB`) | **`Arrow.jl` (Zstd) benchmark:** `$(arrow_read_ms) ms` read (`$(round(arrow_bytes/1048576; digits=2)) MB`)")
    println(buf, "- **Costs:** Exact Zerodha Cash CNC charges (`0` brokerage, `0.1%` STT buy/sell, `0.00297%` exchange, `0.0001%` SEBI, `0.015%` stamp buy, `18%` GST, **`₹15.34` DP per sell day**).")
    println(buf)
    println(buf, "| Scenario | Config | Trades | Win% | Avg Win R | Avg Loss R | WLSR | PF | Max Loss Streak | Net P&L (₹) | Expectancy R |")
    println(buf, "|---|---|---|---|---|---|---|---|---|---|---|")
    for r in results
        wlsr_s = isfinite(r.wlsr) ? @sprintf("%.2f", r.wlsr) : "∞"
        pf_s = isfinite(r.pf) ? @sprintf("%.2f", r.pf) : "∞"
        @printf(buf, "| %s | `%s` | %d | %.1f%% | +%.2fR | %.2fR | %s | %s | %d | ₹%.2f | %+.3fR |\n",
            r.label, r.cfg, r.trades, r.wr, r.avg_win_r, r.avg_loss_r, wlsr_s, pf_s, r.max_streak, r.net_inr, r.exp_r)
    end
    println(buf)
    println(buf, "## Caveats & Next Steps")
    println(buf, "- The public `data` branch holds a rolling **15-month** window (`$(min_d)`..`$(max_d)`), so the post-220-bar walk-forward sample is short (~4 months). Treat small-sample differences as directional until tested on a 5-year local Arrow-Zstd archive.")
    println(buf, "- Daily bars approximate intraday `09:45 IST` M30 ORH entries with end-of-day closes and LoD hard stops (`0.60× ATR14`); the `-0.67R` rows model Jeff's 3-stop staggered ladder target from Ch. 6.")
    println(buf, "- Private `Trade Journal`, live P&L, and credentials are never loaded or written here.")
    write(md_path, String(take!(buf)))
    println("Wrote $(csv_path) and $(md_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
