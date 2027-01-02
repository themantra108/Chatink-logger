#!/usr/bin/env julia
"""
10-Year NSE LiquidETF (Screener #7) Backtest (Pure Julia 1.13+, ResearchCore).

Tests the ETFs configured in `config/jeff_original_guide.json` (`scanner_symbols` +
`sector_etfs`) under Jeff Sun's RVOL-exempt `ETF|Selective` rule (`ADR20 >= 1.5%`,
`Avg TO >= ₹5 Cr`, `Ext <= 4.0x ATR` from 50-DMA, `1-Exit 10-DMA -0.67R`,
causal next-open fills at `0.10%` slip/side, `₹15.34` DP, `20.8%` STCG).

Reports both:
- Conservative equity statutory fees (`0.222481%` RT)
- Realistic NSE equity ETF fees (`0.0235%` RT: `0.001%` sell STT + exch + SEBI + stamp + GST)

Usage:
  julia --project=research research/backtest_etfs.jl
"""

using Dates
using Downloads
using JSON
using Printf
using Statistics

include(joinpath(@__DIR__, "ResearchCore.jl"))
using .ResearchCore: REPO_ROOT, STCG_TAX_RATE, rolling_sma, prev_max

const CORE_ETFS = ["NIFTYBEES.NS", "MID150BEES.NS", "PSUBNKBEES.NS", "GOLDBEES.NS", "SILVERBEES.NS", "MON100.NS"]
const SECTOR_ETFS = ["BANKBEES.NS", "ITBEES.NS", "AUTOBEES.NS", "INFRABEES.NS"]
const PHARMA_ETFS = ["PHARMABEES.NS"]
const START_UNIX = Int64(floor(Dates.datetime2unix(DateTime(2016, 1, 1, 0, 0, 0))))
const IST_OFFSET = Second(19_800)

struct ETFSeries
    sym::String
    dates::Vector{Date}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
    sma10::Vector{Float64}
    sma50::Vector{Float64}
    sma200::Vector{Float64}
    atr14::Vector{Float64}
    adr20::Vector{Float64}
    liq20_cr::Vector{Float64}
    prev_hi20::Vector{Float64}
    date_idx::Dict{Date, Int}
end

function fetch_etf(sym::String)::Union{ETFSeries, Nothing}
    now_u = Int64(floor(time()))
    url = "https://query1.finance.yahoo.com/v8/finance/chart/$(sym)?period1=$(START_UNIX)&period2=$(now_u)&interval=1d&events=div%2Csplits"
    buf = IOBuffer()
    try
        Downloads.download(url, buf; headers = ["User-Agent" => "JeffSunNSE-Research/5.3"])
    catch
        return nothing
    end
    obj = try
        JSON.parse(String(take!(buf)))
    catch
        return nothing
    end
    res = get(get(obj, "chart", Dict()), "result", nothing)
    (res === nothing || isempty(res)) && return nothing
    r0 = res[1]
    ts = get(r0, "timestamp", nothing)
    ind = get(r0, "indicators", Dict())
    qs = get(ind, "quote", nothing)
    (ts === nothing || qs === nothing || isempty(qs)) && return nothing
    q = qs[1]
    adj_arr = get(ind, "adjclose", nothing)
    ac = (adj_arr !== nothing && !isempty(adj_arr)) ? get(adj_arr[1], "adjclose", nothing) : nothing

    dates = Date[]; o = Float64[]; h = Float64[]; l = Float64[]; c = Float64[]; v = Float64[]
    for i in eachindex(ts)
        ov, hv, lv, cv = q["open"][i], q["high"][i], q["low"][i], q["close"][i]
        (ov === nothing || hv === nothing || lv === nothing || cv === nothing) && continue
        (cv <= 0.0 || ov <= 0.0 || lv <= 0.0) && continue
        adj_f = (ac !== nothing && i <= length(ac) && ac[i] !== nothing && cv > 0.0) ? Float64(ac[i]) / Float64(cv) : 1.0
        dt = Date(Dates.unix2datetime(Int64(ts[i])) + IST_OFFSET)
        if !isempty(dates) && dt <= dates[end]
            continue
        end
        vv = q["volume"][i] === nothing ? 0.0 : Float64(q["volume"][i])
        push!(dates, dt)
        push!(o, Float64(ov) * adj_f); push!(h, Float64(hv) * adj_f)
        push!(l, Float64(lv) * adj_f); push!(c, Float64(cv) * adj_f)
        push!(v, vv)
    end
    n = length(c)
    n < 60 && return nothing
    tr = Vector{Float64}(undef, n)
    tr[1] = h[1] - l[1]
    @inbounds for i in 2:n
        pc = c[i - 1]
        tr[i] = max(h[i] - l[i], abs(h[i] - pc), abs(l[i] - pc))
    end
    hl = [(h[i] / l[i] - 1.0) * 100.0 for i in eachindex(c)]
    tov = [c[i] * v[i] / 1.0e7 for i in eachindex(c)]
    return ETFSeries(
        sym, dates, o, h, l, c, v,
        rolling_sma(c, 10), rolling_sma(c, 50), rolling_sma(c, 200),
        rolling_sma(tr, 14), rolling_sma(hl, 20), rolling_sma(tov, 20),
        prev_max(h, 20), Dict{Date, Int}(dates[i] => i for i in eachindex(dates)),
    )
end

function run_etf_portfolio(
    label::String,
    syms::Vector{String},
    smap::Dict{String, ETFSeries},
    all_dates::Vector{Date};
    entry_mode::Symbol = :bo20,
    min_adr::Float64 = 1.5,
    min_liq::Float64 = 5.0,
    max_ext::Float64 = 4.0,
    rt_stat_pct::Float64 = 0.000235,
    capital_init::Float64 = 150_000.0,
    risk_pct::Float64 = 0.0035,
    slip_side::Float64 = 0.0010,
    stop_loss_r::Float64 = -0.67,
    dp_inr::Float64 = 15.34,
    max_slots::Int = 4,
    exit_mode::Symbol = :dma10,
)
    eq = capital_init; peak = capital_init; max_dd = 0.0
    pos = Vector{NamedTuple{(:sym, :eb, :epx, :stop, :risk_sh, :qty), Tuple{String, Int, Float64, Float64, Float64, Int}}}()
    closed_r = Float64[]; closed_pnl = Float64[]; closed_dates = Date[]
    is_end = Date(2021, 12, 31)

    for d in all_dates
        still = empty(pos)
        for p in pos
            sd = smap[p.sym]
            idx = get(sd.date_idx, d, 0)
            if idx == 0
                push!(still, p); continue
            end
            held = idx - p.eb
            s10 = sd.sma10[idx]; s50 = sd.sma50[idx]
            exit_px = 0.0
            if sd.low[idx] <= p.stop
                exit_px = max(0.01, p.epx + stop_loss_r * p.risk_sh)
            elseif held >= 1 && ((exit_mode == :dma10 && !isnan(s10) && sd.close[idx] < s10) ||
                                 (exit_mode == :dma50 && !isnan(s50) && sd.close[idx] < s50))
                exit_px = sd.close[idx]
            end
            if exit_px > 0.0
                fp = exit_px * (1.0 - slip_side)
                bv = p.epx * p.qty; sv = fp * p.qty
                net = (sv - bv) - (bv + sv) * (rt_stat_pct * 0.5) - dp_inr
                push!(closed_pnl, net)
                push!(closed_r, net / max(1.0, p.risk_sh * p.qty))
                push!(closed_dates, d)
                eq += net
            else
                push!(still, p)
            end
        end
        pos = still
        peak = max(peak, eq)
        max_dd = min(max_dd, peak > 0.0 ? (eq / peak - 1.0) * 100.0 : 0.0)

        if length(pos) < max_slots
            held_s = Set(p.sym for p in pos)
            cands = Tuple{String, Int, Float64, Float64, Float64}[]
            for sym in syms
                (sym in held_s || !haskey(smap, sym)) && continue
                sd = smap[sym]
                di = get(sd.date_idx, d, 0)
                (di < 52 || di >= length(sd.dates)) && continue
                i = di # signal on prior bar? Use di-1 to remain strictly causal!
                (i < 51 || i >= length(sd.dates)) && continue
                prev_idx = i - 1
                s50 = sd.sma50[prev_idx]; atr = sd.atr14[prev_idx]
                adr = sd.adr20[prev_idx]; liq = sd.liq20_cr[prev_idx]
                (isnan(s50) || isnan(atr) || atr <= 0.0 || isnan(adr) || isnan(liq)) && continue
                (adr >= min_adr && liq >= min_liq) || continue
                c = sd.close[prev_idx]
                ext = (c - s50) / atr
                (0.0 <= ext <= max_ext) || continue
                ok = if entry_mode == :bo20
                    ph = sd.prev_hi20[prev_idx]
                    !isnan(ph) && c > ph
                elseif entry_mode == :stage2_bo
                    s200 = sd.sma200[prev_idx]; s200_20 = prev_idx > 20 ? sd.sma200[prev_idx - 20] : NaN
                    ph = sd.prev_hi20[prev_idx]
                    !isnan(s200) && !isnan(s200_20) && s50 > s200 && s200 > s200_20 && !isnan(ph) && c > ph
                else # :above50_mom
                    c > s50 && prev_idx > 21 && c > sd.close[prev_idx - 21]
                end
                ok || continue
                ret21 = prev_idx > 21 ? (c / sd.close[prev_idx - 21] - 1.0) : 0.0
                epx = sd.open[i] * (1.0 + slip_side)
                stop_d = 0.60 * atr
                (epx > stop_d && stop_d > 0.0) || continue
                push!(cands, (sym, i, epx, stop_d, ret21))
            end
            sort!(cands; by = x -> -x[5])
            for (sym, i, epx, stop_d, _) in cands
                length(pos) >= max_slots && break
                qty = min(floor(Int, eq * risk_pct / stop_d), floor(Int, (eq / max_slots) / epx))
                qty >= 1 || continue
                push!(pos, (sym = sym, eb = i, epx = epx, stop = epx - stop_d, risk_sh = stop_d, qty = qty))
                push!(held_s, sym)
            end
        end
    end

    n = length(closed_r)
    years = max(0.25, Dates.value(all_dates[end] - all_dates[1]) / 365.25)
    pre_tax = eq - capital_init
    end_post = capital_init + (pre_tax > 0.0 ? pre_tax * (1.0 - STCG_TAX_RATE) : pre_tax)
    cagr = end_post > 0.0 ? ((end_post / capital_init)^(1.0 / years) - 1.0) * 100.0 : -100.0
    if n == 0
        return (label = label, n = 0, wr = 0.0, wlsr = 0.0, pf = 0.0, net_r = 0.0, is_r = 0.0, oos_r = 0.0, dd = max_dd, cagr = cagr)
    end
    wins = filter(>(0.0), closed_r); losses = filter(<=(0.0), closed_r)
    aw = isempty(wins) ? 0.0 : mean(wins); al = isempty(losses) ? 0.0 : mean(losses)
    gw = sum(x for x in closed_pnl if x > 0.0; init = 0.0)
    gl = sum(x for x in closed_pnl if x <= 0.0; init = 0.0)
    isr = [closed_r[k] for k in eachindex(closed_r) if closed_dates[k] <= is_end]
    oosr = [closed_r[k] for k in eachindex(closed_r) if closed_dates[k] > is_end]
    return (
        label = label, n = n, wr = length(wins) / n * 100.0,
        wlsr = al < 0.0 ? aw / abs(al) : Inf,
        pf = gl < 0.0 ? gw / abs(gl) : Inf,
        net_r = mean(closed_r),
        is_r = isempty(isr) ? 0.0 : mean(isr),
        oos_r = isempty(oosr) ? 0.0 : mean(oosr),
        dd = max_dd, cagr = cagr,
    )
end

function main()
    all_syms = vcat(CORE_ETFS, SECTOR_ETFS, PHARMA_ETFS)
    smap = Dict{String, ETFSeries}()
    for sym in all_syms
        sd = fetch_etf(sym)
        if sd !== nothing
            smap[sym] = sd
            @printf("Fetched %-14s %4d bars (%s..%s)\n", sym, length(sd.dates), sd.dates[1], sd.dates[end])
        else
            println("Skipped $(sym) (no data)")
        end
    end
    isempty(smap) && error("No ETF data fetched.")
    all_dates = sort(filter(>=(Date(2017, 1, 1)), unique(reduce(vcat, [sd.dates for sd in values(smap)]))))
    non_pharma = [s for s in vcat(CORE_ETFS, SECTOR_ETFS) if haskey(smap, s)]
    with_pharma = [s for s in all_syms if haskey(smap, s)]

    rows = [
        run_etf_portfolio("Core+Sector (non-Pharma) · 20D BO · 10-DMA · ETF fee", non_pharma, smap, all_dates; entry_mode = :bo20, rt_stat_pct = 0.000235, exit_mode = :dma10),
        run_etf_portfolio("Core+Sector (non-Pharma) · 20D BO · 10-DMA · Eq fee", non_pharma, smap, all_dates; entry_mode = :bo20, rt_stat_pct = 0.00222481, exit_mode = :dma10),
        run_etf_portfolio("Core+Sector (non-Pharma) · Stage2 BO · 10-DMA · ETF fee", non_pharma, smap, all_dates; entry_mode = :stage2_bo, rt_stat_pct = 0.000235, exit_mode = :dma10),
        run_etf_portfolio("Core+Sector (non-Pharma) · >50DMA+1M · 50-DMA · ETF fee", non_pharma, smap, all_dates; entry_mode = :above50_mom, rt_stat_pct = 0.000235, exit_mode = :dma50),
        run_etf_portfolio("Core+Sector (non-Pharma) · ADR>=1.0% · 20D BO · ETF fee", non_pharma, smap, all_dates; entry_mode = :bo20, min_adr = 1.0, rt_stat_pct = 0.000235, exit_mode = :dma10),
        run_etf_portfolio("All incl. PHARMABEES · 20D BO · 10-DMA · ETF fee", with_pharma, smap, all_dates; entry_mode = :bo20, rt_stat_pct = 0.000235, exit_mode = :dma10),
    ]

    out_path = joinpath(REPO_ROOT, "docs", "backtests", "liquid_etf_10y.md")
    mkpath(dirname(out_path))
    buf = IOBuffer()
    println(buf, "# 10-Year NSE `LiquidETF` (Screener #7) Backtest (`2017–2026`, `v5.3`)")
    println(buf)
    println(buf, "- **ETFs loaded (`$(length(smap))/$(length(all_syms))`):** `$(join(sort(collect(keys(smap))), ", "))`")
    println(buf, "- **Config rule (`ETF|Selective`):** RVOL-exempt, `ADR20 >= 1.5%`, `Avg TO >= ₹5 Cr`, `Ext <= 4.0x ATR` from 50-DMA, causal next-open fills (`0.10%` slip/side), `-0.67R` 3-stop ladder, `₹1.5L / 0.35%`, `₹15.34` DP, `20.8%` STCG.")
    println(buf, "- **Fee comparison:** NSE equity ETFs charge `0.001%` STT on **sell only** (`~0.0235%` RT stat, commodity ETFs `0%` STT) vs `0.222481%` RT equity conservative bound.")
    println(buf)
    println(buf, "| Scenario | Trades | Win% | WLSR | PF | Net R | IS `17–21` | OOS `22–26` | Max DD | Post-STCG CAGR |")
    println(buf, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows
        @printf(buf, "| %s | %d | %.1f%% | %.2f | %.2f | **%+.3fR** | %+.3fR | %+.3fR | %.1f%% | %+.1f%% |\n",
            r.label, r.n, r.wr, isfinite(r.wlsr) ? r.wlsr : 999.0, isfinite(r.pf) ? r.pf : 999.0,
            r.net_r, r.is_r, r.oos_r, r.dd, r.cagr)
    end
    println(buf)
    println(buf, "## Per-ETF Coverage & Avg Daily Turnover (`20D` latest)")
    println(buf)
    println(buf, "| ETF | Bars | From | To | Latest `ADR20%` | Latest `Avg TO (₹ Cr)` |")
    println(buf, "|---|---:|---|---|---:|---:|")
    for sym in sort(collect(keys(smap)))
        sd = smap[sym]
        @printf(buf, "| `%s` | %d | %s | %s | %.2f%% | ₹%.1f Cr |\n",
            sym, length(sd.dates), sd.dates[1], sd.dates[end], sd.adr20[end], sd.liq20_cr[end])
    end
    write(out_path, String(take!(buf)))
    println("Wrote $(out_path)")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main()
end
